//! Ordered whole-column fills and snapshot-specific base scan output.
use std::cell::RefCell;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::expr::{Expression, col, pack};
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::Nullability;
use vortex::file::VortexFile;
use vortex::layout::scan::split_by::SplitBy;
use vortex::scan::selection::Selection;

use super::{BaseScan, FileScan, ScanOptions};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::access::ProjectionSlot;
use crate::query::cache::columns::{
    self, ColumnCache, ColumnFill, ColumnKey, ColumnRead, PhysicalColumn,
};
use crate::query::dynamic::extract::{self, ColumnExtraction};
use crate::query::error::from_vortex;
use crate::query::source::filter::ScanFilter;
use crate::storage;

mod sizing;

const WINDOW: usize = 8192;

#[derive(Clone)]
struct FieldRead {
    expr: Expression,
    field: Field,
    key: ColumnKey,
}

impl BaseScan {
    pub(super) async fn decoded(
        &self,
        cache: &Arc<ColumnCache>,
        file: &FileScan,
        rows: &Range<u64>,
        selection: &Selection,
        options: &ScanOptions<'_>,
        filter: &Arc<ScanFilter>,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        let data = file.visibility.file().data();
        // Admission starts only after the ordinary path has verified and cached this footer.
        let Some(footer) = self.cache.footer(data.data()) else {
            return Ok(None);
        };
        let schema = self
            .session
            .arrow()
            .to_arrow_schema(footer.footer.dtype())
            .map_err(from_vortex)?;
        let slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        let mut keys = Vec::with_capacity(slots.len());
        let mut fields = Vec::with_capacity(slots.len());
        for (index, (slot, output)) in slots.iter().zip(options.output.fields()).enumerate() {
            let target = output.data_type();
            let (source, path, physical, expr) = match slot {
                ProjectionSlot::Real(index) => {
                    let name = options.stored.field(*index).name();
                    let Ok(stored) = schema.field_with_name(name) else {
                        return Ok(None);
                    };
                    if stored.data_type() != target
                        && !(target == &DataType::Utf8 && stored.data_type() == &DataType::Utf8View)
                    {
                        return Ok(None);
                    }
                    (name, Vec::new(), target.clone(), col(name.as_str()))
                }
                ProjectionSlot::Virtual(spec) => {
                    let name = options.stored.field(spec.source_index).name();
                    let Ok(stored) = schema.field_with_name(name) else {
                        return Ok(None);
                    };
                    let ColumnExtraction::CompleteShredded { physical } =
                        extract::classify_for_file(spec, stored, &file.visibility)
                    else {
                        return Ok(None);
                    };
                    (
                        name,
                        spec.field_names.clone(),
                        physical,
                        extract::vortex_typed_expr(name, &spec.field_names),
                    )
                }
            };
            let key = ColumnKey {
                object: data.data().clone(),
                field: source.clone(),
                path,
                physical: physical.clone(),
                target: target.clone(),
            };
            keys.push(key.clone());
            fields.push(FieldRead {
                expr,
                field: Field::new(index.to_string(), physical, output.is_nullable()),
                key,
            });
        }
        let Some(election) = cache.elect(&keys)? else {
            return Ok(None);
        };
        let pool = self.reads.registration.memory();
        let mut windows = Windows {
            columns: (0..slots.len()).map(|_| None).collect(),
            slots: &slots,
            filter,
            selection,
            pool,
        };
        let range = rows.start as usize..rows.end as usize;
        let workspace = MemoryConsumer::new("decoded scan window").register(pool);
        let mut waits = Vec::new();
        let mut owners = Vec::new();
        for (index, read) in election.into_iter().enumerate() {
            match read {
                ColumnRead::Ready(column) => {
                    windows.columns[index] = Some(PinnedColumn::new(column))
                }
                ColumnRead::Wait(wait) => waits.push((index, wait)),
                ColumnRead::Fill(owner) => owners.push((index, owner)),
            }
        }
        if !owners.is_empty() {
            if windows.columns.iter().any(Option::is_some)
                && filter.has_row_filter()
                && !windows.amortizes(range.clone(), &workspace)?
            {
                return Ok(None);
            }
            let elected = owners
                .into_iter()
                .map(|(index, owner)| (index, owner, fields[index].clone()))
                .collect();
            let base = self.clone();
            let file = file.clone();
            let cache = cache.clone();
            let work = self.prepare(async move { base.fill_elected(&file, cache, elected).await });
            let result = tokio::select! {
                biased;
                _ = self.reads.registration.cancelled() => return Err(self.reads.registration.stop_reason()),
                result = work => result.map_err(|_| failure::corrupt("decoded fill task stopped"))?,
            };
            let Ok(Some(filled)) = result else {
                return Ok(None);
            };
            for (index, column) in filled {
                windows.columns[index] = Some(PinnedColumn::new(column));
            }
        }
        for (index, wait) in waits {
            let Some(column) = columns::join(wait, &self.reads.registration).await? else {
                return Ok(None);
            };
            windows.columns[index] = Some(PinnedColumn::new(column));
        }
        // Complete the speculative file before exposing a batch. If pinning or
        // gathering fails, the ordinary scan can safely restart at the first row.
        let mut batches = Vec::new();
        for rows in windows.ranges(range) {
            let result = windows.batch(rows, options.output, &workspace);
            match result {
                Ok(Some(batch)) => batches.push(Ok(batch)),
                Ok(None) => (),
                Err(_) => return Ok(None),
            }
        }
        #[cfg(test)]
        {
            let projection = pack(
                fields
                    .iter()
                    .map(|read| (read.field.name().as_str(), read.expr.clone())),
                Nullability::NonNullable,
            );
            crate::query::dynamic::probe::record(
                file.visibility.schema.identity(),
                data.file_id(),
                Some(&projection),
                options.pushdown.path_filter(&file.visibility).is_some(),
            );
        }
        Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
            options.output.clone(),
            stream::iter(batches),
        ))))
    }

    /// The elected task owns its reservations and completes before its waiters
    /// can attempt another fill. Dropping an individual waiter leaves it running.
    async fn fill_elected(
        &self,
        file: &FileScan,
        cache: Arc<ColumnCache>,
        elected: Vec<(usize, ColumnFill, FieldRead)>,
    ) -> Result<Option<Vec<(usize, Arc<PhysicalColumn>)>>, EngineError> {
        let pool = self.reads.registration.memory();
        let charge = Arc::new(MemoryConsumer::new("decoded input segments").register(pool));
        let opened = self.open(file, charge).await?;
        let staging = MemoryConsumer::new("ordered column fill").register(pool);
        let missing = elected
            .iter()
            .map(|(_, _, field)| field)
            .collect::<Vec<_>>();
        let total = file.visibility.file().data().row_count() as usize;
        let Some(filled) = self
            .fill_columns(&opened, &missing, total, &staging, &cache)
            .await?
        else {
            return Ok(None);
        };
        elected
            .into_iter()
            .zip(filled)
            .map(|((index, owner, _), column)| Ok((index, owner.publish(column)?)))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn fill_columns(
        &self,
        opened: &VortexFile,
        fields: &[&FieldRead],
        total: usize,
        staging: &MemoryReservation,
        cache: &ColumnCache,
    ) -> Result<Option<Vec<PhysicalColumn>>, EngineError> {
        let projection = pack(
            fields
                .iter()
                .map(|read| (read.field.name().as_str(), read.expr.clone())),
            Nullability::NonNullable,
        );
        let mut stream = opened
            .scan()
            .map_err(from_vortex)?
            .with_projection(projection.bind(opened.dtype()).map_err(from_vortex)?)
            .with_ordered(true)
            .with_concurrency(1)
            .with_split_by(SplitBy::LayoutSubSplitting {
                max_rows: WINDOW as u64,
            })
            .into_array_stream()
            .map_err(from_vortex)?;
        let mut columns: Vec<_> = fields
            .iter()
            .map(|field| PhysicalColumn::for_key(&field.key))
            .collect();
        while let Some(chunk) = stream.next().await {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let chunk = chunk.map_err(from_vortex)?;
            if chunk.is_empty() {
                continue;
            }
            if chunk.len() > WINDOW {
                return Ok(None);
            }
            let mut ctx = self.session.create_execution_ctx();
            let record = chunk
                .execute::<StructArray>(&mut ctx)
                .map_err(from_vortex)?;
            for ((read, array), column) in fields
                .iter()
                .zip(record.iter_unmasked_fields())
                .zip(&mut columns)
            {
                let work = staging.new_empty();
                if work
                    .try_grow(array.len().saturating_mul(96) + 1024)
                    .is_err()
                {
                    return Ok(None);
                }
                let payload = sizing::payload(array, &read.key.target, &self.session, &mut ctx)?;
                let Some(payload) = payload.filter(|&size| size <= cache.entry_limit) else {
                    cache.exclude(&read.key)?;
                    return Ok(None);
                };
                if work.try_grow(payload.saturating_mul(4)).is_err() {
                    return Ok(None);
                }
                let arrow = self
                    .session
                    .arrow()
                    .execute_arrow(array.clone(), Some(&read.field), &mut ctx)
                    .map_err(from_vortex)?;
                let arrow = if arrow.data_type() == &read.key.target {
                    arrow
                } else {
                    extract::widen_typed_array(&arrow, &read.key.target)?
                };
                if !column.append(&arrow, cache, staging)? {
                    cache.exclude(&read.key)?;
                    return Ok(None);
                }
            }
        }
        if columns.iter().any(|column| column.rows() != total) {
            return Err(failure::corrupt("decoded column row count"));
        }
        Ok(Some(columns))
    }
}

/// Hold the current native part only. An escaping slice retains its own pins.
struct PinnedColumn {
    data: Arc<PhysicalColumn>,
    current: RefCell<Option<(usize, ArrayRef)>>,
}

impl PinnedColumn {
    fn new(data: Arc<PhysicalColumn>) -> Self {
        Self {
            data,
            current: RefCell::default(),
        }
    }

    /// A zero-copy slice must stop at this physical chunk boundary.
    fn chunk_end(&self, row: usize) -> usize {
        self.data.locate(row).2
    }

    fn slice(&self, rows: Range<usize>, pool: &Arc<dyn MemoryPool>) -> Option<ArrayRef> {
        let (index, offset, _) = self.data.locate(rows.start);
        let mut current = self.current.borrow_mut();
        if current.as_ref().is_none_or(|(part, _)| *part != index) {
            *current = Some((index, self.data.pin_part(index, pool)?));
        }
        Some(current.as_ref()?.1.slice(offset, rows.len()))
    }
}

struct Windows<'a> {
    columns: Vec<Option<PinnedColumn>>,
    slots: &'a [ProjectionSlot],
    filter: &'a ScanFilter,
    selection: &'a Selection,
    pool: &'a Arc<dyn MemoryPool>,
}

impl Windows<'_> {
    fn ranges(&self, mut rows: Range<usize>) -> impl Iterator<Item = Range<usize>> {
        std::iter::from_fn(move || {
            if rows.is_empty() {
                return None;
            }
            let end = self
                .columns
                .iter()
                .flatten()
                .map(|column| column.chunk_end(rows.start))
                .fold(rows.end.min(rows.start + WINDOW), usize::min);
            Some(std::mem::replace(&mut rows.start, end)..end)
        })
    }

    /// Use a pushed scan if all windows are sparse even before the missing
    /// payload is available. Unknown filter inputs leave a superset of survivors.
    fn amortizes(
        &self,
        rows: Range<usize>,
        charge: &MemoryReservation,
    ) -> Result<bool, EngineError> {
        for window in self.ranges(rows) {
            let temporary = charge.new_empty();
            if temporary.try_grow(window.len() * 8).is_err() {
                return Ok(false);
            }
            let survivors = self.mask(&window)?.count_set_bits();
            if survivors >= 256 || survivors * 4 >= window.len() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn mask(&self, rows: &Range<usize>) -> Result<BooleanBuffer, EngineError> {
        let range = rows.start as u64..rows.end as u64;
        let count = self.selection.row_count_in_range(&range) as usize;
        if count == 0 {
            return Ok(BooleanBuffer::new_unset(rows.len()));
        }
        let keep = if count == rows.len() {
            BooleanBuffer::new_set(count)
        } else {
            let mask = self.selection.row_mask(&range);
            let bits = mask.mask().to_bit_buffer();
            BooleanBuffer::new(
                arrow_buffer::Buffer::from_slice_ref(bits.inner().as_slice()),
                bits.offset(),
                bits.len(),
            )
        };
        let slice = |i: usize| self.columns[i].as_ref()?.slice(rows.clone(), self.pool);
        self.filter.base_mask(
            keep,
            |index| {
                self.slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Real(i) if *i==index))
                    .and_then(slice)
            },
            |spec| {
                self.slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Virtual(v) if v==spec))
                    .and_then(slice)
            },
        )
    }

    fn batch(
        &self,
        rows: Range<usize>,
        output: &SchemaRef,
        charge: &MemoryReservation,
    ) -> Result<Option<RecordBatch>, EngineError> {
        let temp = charge.new_empty();
        temp.try_grow(rows.len() * 8)
            .map_err(crate::query::error::from_datafusion)?;
        let mask = self.mask(&rows)?;
        let slice = |column: &Option<PinnedColumn>, range| {
            column
                .as_ref()
                .and_then(|col| col.slice(range, self.pool))
                .ok_or(EngineError::ResourceExhausted {
                    resource: "decoded column pin",
                })
        };
        let mut runs = mask.set_slices();
        let Some((lo, hi)) = runs.next() else {
            return Ok(None);
        };
        if runs.next().is_none() {
            let arrays = self
                .columns
                .iter()
                .map(|column| slice(column, rows.start + lo..rows.start + hi))
                .collect::<Result<_, _>>()?;
            return super::conform::conform(arrays, output).map(Some);
        }
        let indices = UInt32Array::from_iter_values(mask.set_indices_u32());
        let mut arrays = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let input = slice(column, rows.clone())?;
            let owned = charge.new_empty();
            let bound = sizing::gather_bytes(&input, &indices);
            owned
                .try_grow(bound)
                .map_err(crate::query::error::from_datafusion)?;
            let result = arrow_select::take::take(input.as_ref(), &indices, None)
                .map_err(failure::corrupt)?;
            let actual = result.get_array_memory_size();
            owned
                .try_resize(actual)
                .map_err(crate::query::error::from_datafusion)?;
            let pin = Arc::new(AssertUnwindSafe(owned));
            let data = storage::pin_data(result.to_data(), &mut |_| Ok(pin.clone()))
                .map_err(failure::corrupt)?;
            arrays.push(arrow_array::make_array(data));
        }
        super::conform::conform(arrays, output).map(Some)
    }
}
