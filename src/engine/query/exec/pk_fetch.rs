//! Fetch exact PK hits after checking their snapshot visibility.
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt64Array};
use arrow_schema::SchemaRef;
use arrow_select::take;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};

use super::scan::ScanContext;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::CommitBody;
use crate::index::{MemRef, TailVersion};
use crate::query::access::{FileProjection, ProjectionSlot};
use crate::query::dynamic::extract as dynamic_extract;
use crate::query::error::{from_datafusion, to_datafusion};
use crate::query::source::{FileScan, Pushdown, ScanOptions, conform};

/// The newest version of one key at the snapshot.
pub(in crate::query) enum KeyHit {
    Tail(Arc<TailVersion>),
    Base(ExactLocation),
    Absent,
}

pub(in crate::query) struct RowFetch<'a> {
    pub context: &'a ScanContext,
    pub projection: &'a FileProjection,
    pub output: &'a SchemaRef,
}

impl RowFetch<'_> {
    /// Group hits by raw revision or data file. Each base stream reads one
    /// selection and only projected columns. The query's partition limit bounds concurrent files.
    /// Mutations carry the original input slot through each permutation.
    /// SQL uses a zero-sized tag and pays no slot allocation.
    pub(in crate::query) async fn fetch<S: Copy + Send + 'static>(
        &self,
        hits: Vec<KeyHit>,
        task: Arc<TaskContext>,
        tag: impl Fn(usize) -> S,
    ) -> Result<BoxStream<'static, datafusion::error::Result<(RecordBatch, Vec<S>)>>, EngineError>
    {
        let pool: Arc<dyn MemoryPool> = self.context.base.reads.registration.memory().clone();
        let charge = Arc::new(MemoryConsumer::new("PK row groups").register(&pool));
        let tail_count = hits
            .iter()
            .filter(|hit| matches!(hit, KeyHit::Tail(_)))
            .count();
        let base_count = hits
            .iter()
            .filter(|hit| matches!(hit, KeyHit::Base(_)))
            .count();
        let key_bytes: usize = hits
            .iter()
            .map(|hit| match hit {
                KeyHit::Base(location) => location.file.encoded().len(),
                _ => 0,
            })
            .sum();
        charge
            .try_grow(
                tail_count * size_of::<(MemRef, S)>()
                    + base_count * size_of::<(ExactLocation, S)>()
                    + (tail_count + 2 * base_count) * size_of::<S>()
                    + key_bytes,
            )
            .map_err(from_datafusion)?;
        let view = self.context.snapshot.view();
        let mut tail = Vec::with_capacity(tail_count);
        let mut base = Vec::with_capacity(base_count);
        for (slot, hit) in hits.into_iter().enumerate() {
            match hit {
                KeyHit::Absent => {}
                KeyHit::Tail(version) => {
                    let location = version
                        .location
                        .ok_or_else(|| failure::corrupt("Tail PK hit without location"))?;
                    if version.stamp.csn != location.csn {
                        return Err(failure::corrupt("Tail PK revision differs from location"));
                    }
                    tail.push((location, tag(slot)));
                }
                KeyHit::Base(location) => {
                    if location.stamp.csn > view.checkpoint_csn() {
                        return Err(failure::corrupt("exact PK revision exceeds checkpoint"));
                    }
                    base.push((location, tag(slot)));
                }
            }
        }
        tail.sort_unstable_by_key(|(location, _)| location.csn);
        base.sort_unstable_by(|(left, _), (right, _)| {
            (&left.file, left.ordinal).cmp(&(&right.file, right.ordinal))
        });
        let tail_groups = tail
            .chunk_by(|(left, _), (right, _)| left.csn == right.csn)
            .count();
        let base_groups = base
            .chunk_by(|(left, _), (right, _)| left.file == right.file)
            .count();
        charge
            .try_grow(
                tail_groups * size_of::<datafusion::error::Result<(RecordBatch, Vec<S>)>>()
                    + base_groups * size_of::<(FileScan, Vec<u64>, Vec<S>)>()
                    + base_count * size_of::<u64>(),
            )
            .map_err(from_datafusion)?;
        let mut batches = Vec::with_capacity(tail_groups);
        for locations in tail.chunk_by(|(left, _), (right, _)| left.csn == right.csn) {
            let csn = locations[0].0.csn;
            if self.context.base.reads.registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let raw = view
                .tail()
                .record(csn)
                .ok_or_else(|| failure::corrupt("Tail PK hit without raw record"))?;
            let CommitBody::Data {
                payload: Some(payload),
                ..
            } = &raw.record.body
            else {
                return Err(failure::corrupt("Tail PK hit without payload"));
            };
            if locations.iter().any(|(location, _)| {
                location.run != raw.run || location.row >= payload.num_rows() as u64
            }) {
                return Err(failure::corrupt("Tail PK location outside raw record"));
            }
            let indices =
                UInt64Array::from_iter_values(locations.iter().map(|(location, _)| location.row));
            let take_column = |index: usize, column: &arrow_array::ArrayRef| {
                let values =
                    take::take(column.as_ref(), &indices, None).map_err(failure::corrupt)?;
                view.roots().updates().overlay(
                    view.schema().fields()[index].id,
                    &crate::index::Container::Tail(raw.record.csn),
                    values,
                    indices.values().iter().copied(),
                )
            };
            let batch = if self.output.fields().is_empty() {
                RecordBatch::try_new_with_options(
                    self.output.clone(),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(locations.len())),
                )
                .map_err(failure::corrupt)?
            } else {
                let slots = self.projection.slots_or_all(payload.num_columns());
                let mut taken_dynamic: Option<(usize, arrow_array::ArrayRef)> = None;
                let mut columns = Vec::with_capacity(slots.len());
                for slot in &slots {
                    match slot {
                        ProjectionSlot::Real(index) => {
                            let column = payload.columns().get(*index).ok_or_else(|| {
                                failure::corrupt("Tail PK projection outside payload")
                            })?;
                            columns.push(take_column(*index, column)?);
                        }
                        ProjectionSlot::Virtual(spec) => {
                            let raw_value = match &taken_dynamic {
                                Some((cached_index, array))
                                    if *cached_index == spec.source_index =>
                                {
                                    array.clone()
                                }
                                _ => {
                                    let column = payload
                                        .columns()
                                        .get(spec.source_index)
                                        .ok_or_else(|| {
                                            failure::corrupt(
                                                "Tail PK virtual source outside payload",
                                            )
                                        })?;
                                    let array = take_column(spec.source_index, column)?;
                                    taken_dynamic = Some((spec.source_index, array.clone()));
                                    array
                                }
                            };
                            columns
                                .push(dynamic_extract::extract_from_unshredded(&raw_value, spec)?);
                        }
                    }
                }
                conform::conform(columns, self.output)?
            };
            charge
                .try_grow(batch.get_array_memory_size())
                .map_err(from_datafusion)?;
            batches.push(Ok((
                batch,
                locations.iter().map(|(_, slot)| *slot).collect(),
            )));
        }
        let mut files = Vec::with_capacity(base_groups);
        for locations in base.chunk_by(|(left, _), (right, _)| left.file == right.file) {
            let key = &locations[0].0.file;
            let ordinals: Vec<_> = locations
                .iter()
                .map(|(location, _)| location.ordinal)
                .collect();
            let state = view
                .directories()
                .and_then(|directories| directories.files.as_ref())
                .ok_or_else(|| failure::corrupt("exact PK file missing from manifest"))?
                .file(key)
                .map_err(failure::corrupt)?
                .ok_or_else(|| failure::corrupt("exact PK file missing from manifest"))?;
            if ordinals.iter().any(|&row| row >= state.data().row_count()) {
                return Err(failure::corrupt("exact PK ordinal outside file"));
            }
            if ordinals.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(failure::corrupt(
                    "distinct exact keys reference the same row",
                ));
            }
            files.push((
                FileScan::new(self.context.snapshot.visible_rows().file_for_key(state)),
                ordinals,
                locations.iter().map(|(_, slot)| *slot).collect::<Vec<_>>(),
            ));
        }
        let base = self.context.base.clone();
        let stored = conform::file_schema(view.schema(), &self.context.schema);
        let projection = self.projection.clone();
        let output = self.output.clone();
        base.reads.registration.record_selected(files.len());
        let reads = stream::iter(files)
            .map(move |(file, ordinals, slots)| {
                let base = base.clone();
                let stored = stored.clone();
                let projection = projection.clone();
                let output = output.clone();
                let task = task.clone();
                let pool = pool.clone();
                async move {
                    file.start(&base.reads);
                    let buffers = MemoryConsumer::new("PK file buffers").register(&pool);
                    let mut batches = Vec::new();
                    let mut slots = slots.into_iter();
                    let range = ordinals[0]..ordinals[ordinals.len() - 1] + 1;
                    let split = file.mixed_windows(&projection, None, &range);
                    for group in ordinals.chunk_by(|a, b| {
                        !split || a / crate::format::PATCH_ROWS == b / crate::format::PATCH_ROWS
                    }) {
                        let mut stream = base
                            .rows(
                                &file,
                                group,
                                ScanOptions {
                                    projection: &projection,
                                    stored: &stored,
                                    output: &output,
                                    pushdown: &Pushdown::default(),
                                    fetch: None,
                                },
                                task.clone(),
                            )
                            .await
                            .map_err(to_datafusion)?;
                        while let Some(batch) = stream.try_next().await? {
                            buffers.try_grow(batch.get_array_memory_size())?;
                            let selected =
                                slots.by_ref().take(batch.num_rows()).collect::<Vec<_>>();
                            if selected.len() != batch.num_rows() {
                                return Err(to_datafusion(failure::corrupt("extra exact PK row")));
                            }
                            batches.push((batch, selected));
                        }
                    }
                    if slots.next().is_some() {
                        return Err(to_datafusion(failure::corrupt("missing exact PK row")));
                    }
                    Ok::<_, datafusion::error::DataFusionError>(stream::iter(
                        batches.into_iter().map(move |batch| {
                            let _buffers = &buffers;
                            Ok(batch)
                        }),
                    ))
                }
            })
            .buffer_unordered(self.context.partitions)
            .try_flatten();
        let stream = stream::iter(batches).chain(reads).map(move |batch| {
            let _charge = &charge;
            batch
        });
        Ok(stream.boxed())
    }
}
