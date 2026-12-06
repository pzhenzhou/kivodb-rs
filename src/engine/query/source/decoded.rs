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

use super::{BaseScan, FileScan, ScanOptions};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::access::ProjectionSlot;
use crate::query::cache::columns::{
    self, ColumnCache, ColumnFill, ColumnKey, ColumnRead, PhysicalColumn,
};
use crate::query::dynamic::extract::{self, ColumnExtraction};
use crate::query::error::from_vortex;
use crate::query::snapshot::{BLOCK_ROWS, BlockVisibility};
use crate::query::source::filter::ScanFilter;
use crate::storage;

mod sizing;

const WINDOW: usize = BLOCK_ROWS;

mod fill;
#[derive(Clone)]
struct FieldRead {
    expr: Expression,
    field: Field,
    conversion: Conversion,
    key: ColumnKey,
}

#[derive(Clone)]
enum Conversion {
    Declared(Arc<Field>),
    Typed,
    Partial(extract::VirtualDynamicColumn),
    Path(Arc<Field>, extract::VirtualDynamicColumn),
}

impl BaseScan {
    fn fields(
        &self,
        file: &FileScan,
        options: &ScanOptions<'_>,
        slots: &[ProjectionSlot],
        keys: &[ColumnKey],
    ) -> Result<Option<Vec<FieldRead>>, EngineError> {
        let data = file.visibility.file().data();
        let Some(footer) = self.cache.footer(data.data()) else {
            return Ok(None);
        };
        let schema = self
            .session
            .arrow()
            .to_arrow_schema(footer.footer.dtype())
            .map_err(from_vortex)?;
        // A strict or untyped path can have a narrower lossless physical
        // projection than a whole Variant. Preserve its metadata/residual plan.
        if !options.projection.has_virtuals()
            && options
                .projection
                .path_projection(options.stored, &schema, &file.visibility)
                .is_some()
        {
            return Ok(None);
        }
        let stored = storage::shredding::file_schema(options.stored, &schema);
        let mut reads = Vec::with_capacity(slots.len());
        for (index, slot) in slots.iter().enumerate() {
            let src = match slot {
                ProjectionSlot::Real(i) => *i,
                ProjectionSlot::Virtual(v) => v.source_index,
            };
            let declared = options.stored.fields()[src].clone();
            let name = declared.name();
            let actual = schema.field_with_name(name).map_err(failure::corrupt)?;
            let stored_type = stored.field(src).data_type();
            let (expr, mut physical, conversion) = match slot {
                ProjectionSlot::Real(_) => (
                    col(name.as_str()),
                    stored_type.clone(),
                    Conversion::Declared(declared.clone()),
                ),
                ProjectionSlot::Virtual(spec) => {
                    match extract::classify_for_file(spec, actual, &file.visibility) {
                        ColumnExtraction::CompleteShredded { physical } => {
                            (spec.typed_projection(name), physical, Conversion::Typed)
                        }
                        ColumnExtraction::PartialShredded => {
                            let expr = pack(
                                [
                                    (
                                        "metadata",
                                        vortex::array::expr::get_item(
                                            "metadata",
                                            col(name.as_str()),
                                        ),
                                    ),
                                    ("leaf", extract::vortex_leaf_expr(name, &spec.field_names)),
                                ],
                                Nullability::NonNullable,
                            );
                            let dtype = expr
                                .return_dtype(footer.footer.dtype())
                                .map_err(from_vortex)?;
                            let field = self
                                .session
                                .arrow()
                                .to_arrow_field("partial", &dtype)
                                .map_err(from_vortex)?;
                            (
                                expr,
                                field.data_type().clone(),
                                Conversion::Partial(spec.clone()),
                            )
                        }
                        ColumnExtraction::Unshredded => (
                            col(name.as_str()),
                            stored_type.clone(),
                            Conversion::Path(declared.clone(), spec.clone()),
                        ),
                    }
                }
            };
            if physical == DataType::Utf8 {
                physical = DataType::Utf8View;
            }
            reads.push(FieldRead {
                expr,
                field: Field::new(index.to_string(), physical, true),
                key: keys[index].clone(),
                conversion,
            });
        }
        Ok(Some(reads))
    }

    pub(super) async fn decoded(
        &self,
        cache: &Arc<ColumnCache>,
        file: &FileScan,
        rows: &Range<u64>,
        options: &ScanOptions<'_>,
        filter: &Arc<ScanFilter>,
        exact: Option<&[u64]>,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        #[cfg(test)]
        if crate::query::dynamic::probe::reference(file.visibility.schema.identity()) {
            return Ok(None);
        }
        if rows.is_empty() {
            return Ok(Some(super::empty(options.output)));
        }
        let slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        if options.fetch.is_some() && (filter.has_row_filter() || filter.prefer_pushed) {
            return Ok(None);
        }
        let object = file.visibility.file().data().data();
        let slot_keys = slots
            .iter()
            .zip(options.output.fields())
            .map(|(slot, out)| {
                let (src, path) = match slot {
                    ProjectionSlot::Real(i) => (*i, Vec::new()),
                    ProjectionSlot::Virtual(v) => (v.source_index, v.field_names.clone()),
                };
                let nested = match slot {
                    ProjectionSlot::Virtual(v) if v.declared_path => {
                        v.declared_field_path(&file.visibility.schema)
                            .ok_or_else(|| failure::corrupt("declared field path"))?
                            .0
                    }
                    _ => Vec::new(),
                };
                Ok(ColumnKey {
                    nested,
                    digest: *object.digest(),
                    length: object.length(),
                    schema: *file.visibility.schema.fingerprint(),
                    block: 0,
                    field: file.visibility.schema.fields()[src].id,
                    path,
                    target: if out.data_type() == &DataType::Utf8View {
                        DataType::Utf8
                    } else {
                        out.data_type().clone()
                    },
                })
            })
            .collect::<Result<Vec<_>, EngineError>>()?;

        let mut stop = rows.end;
        if let Some(limit) = options.fetch
            && exact.is_none()
        {
            let visibility = self.block_visibility(file).await?;
            let mut left = limit;
            let mut first = rows.start;
            while first < rows.end {
                let end = ((first / WINDOW as u64 + 1) * WINDOW as u64).min(rows.end);
                let count = visibility
                    .mask(first as usize..end as usize)?
                    .count_set_bits();
                if count >= left {
                    stop = end;
                    break;
                }
                left -= count;
                first = end;
            }
        }
        let block_count = exact.map_or(
            ((stop - 1) / WINDOW as u64 - rows.start / WINDOW as u64 + 1) as usize,
            <[u64]>::len,
        );
        let plan =
            MemoryConsumer::new("block elections").register(self.reads.registration.memory());
        let bytes_per_block = slot_keys
            .iter()
            .map(ColumnKey::resident_bytes)
            .fold(0usize, usize::saturating_add);
        if plan
            .try_grow(block_count.saturating_mul(bytes_per_block))
            .is_err()
        {
            return Ok(None);
        }
        let mut blocks: Vec<u64> = match exact {
            Some(ids) => ids.iter().map(|&id| id / WINDOW as u64).collect(),
            None => (rows.start / WINDOW as u64..=(stop - 1) / WINDOW as u64).collect(),
        };
        blocks.dedup();
        let keys = blocks
            .iter()
            .flat_map(|&block| {
                slot_keys.iter().map(move |key| ColumnKey {
                    block,
                    ..key.clone()
                })
            })
            .collect::<Vec<_>>();
        let election = if exact.is_some() || options.fetch.is_some() || filter.prefer_pushed {
            let Some(hits) = keys
                .iter()
                .map(|key| cache.lookup(key).map(ColumnRead::Ready))
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            hits
        } else {
            let Some(election) = cache.elect(&keys)? else {
                return Ok(None);
            };
            election
        };
        let mut ready = vec![None; keys.len()];
        let mut waits = Vec::new();
        let mut owners = Vec::new();
        for (i, read) in election.into_iter().enumerate() {
            match read {
                ColumnRead::Ready(c) => ready[i] = Some(c),
                ColumnRead::Wait(f) => waits.push((i, f)),
                ColumnRead::Fill(f) => owners.push((i, f)),
            }
        }
        if !owners.is_empty() {
            let base = self.clone();
            let file = file.clone();
            let cache = cache.clone();
            let Some(reads) = self.fields(&file, options, &slots, &slot_keys)? else {
                return Ok(None);
            };
            let n = reads.len();
            let elected = owners
                .into_iter()
                .map(|(i, f)| {
                    let mut r = reads[i % n].clone();
                    r.key = keys[i].clone();
                    (i, f, r)
                })
                .collect();
            let rx = self.prepare(async move { base.fill_elected(&file, cache, elected).await });
            let result = tokio::select! {
                biased;
                _=self.reads.registration.cancelled()=>return Err(self.reads.registration.stop_reason()),
                result=rx=>result.map_err(|_|failure::corrupt("block fill task stopped"))?,
            };
            match result {
                Ok(Some(filled)) => {
                    for (i, c) in filled {
                        ready[i] = Some(c);
                    }
                }
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        for (i, wait) in waits {
            let Some(c) = columns::join(wait, &self.reads.registration).await? else {
                return Ok(None);
            };
            ready[i] = Some(c);
        }
        let visible = self.block_visibility(file).await?;
        let pool = self.reads.registration.memory();
        let charge = MemoryConsumer::new("Arrow scan output").register(pool);
        let mut batches = Vec::new();
        let mut remaining = options.fetch.unwrap_or(usize::MAX);
        for (&b, columns) in blocks.iter().zip(ready.chunks_mut(slots.len())) {
            let start = b as usize * WINDOW;
            let stop = (start + WINDOW).min(rows.end as usize);
            let range = start.max(rows.start as usize)..stop;
            let windows = Windows {
                columns: columns
                    .iter_mut()
                    .map(|c| c.take().map(|data| PinnedColumn::new(data, start)))
                    .collect(),
                slots: &slots,
                filter,
                selection: &visible,
                pool,
            };
            for r in windows.ranges(range) {
                let take = exact.map(|ids| {
                    &ids[ids.partition_point(|&i| i < r.start as u64)
                        ..ids.partition_point(|&i| i < r.end as u64)]
                });
                let mut batch = match windows.batch(r, options.output, &charge, take) {
                    Ok(Some(batch)) => batch,
                    Ok(None) => continue,
                    Err(EngineError::ResourceExhausted { .. }) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if batch.num_rows() > remaining {
                    batch = batch.slice(0, remaining);
                }
                remaining -= batch.num_rows();
                batches.push(Ok(batch));
                if remaining == 0 {
                    break;
                }
            }
            if remaining == 0 {
                break;
            }
        }
        #[cfg(test)]
        if let Some(fields) = self.fields(file, options, &slots, &slot_keys)? {
            let projection = pack(
                fields
                    .iter()
                    .map(|r| (r.field.name().as_str(), r.expr.clone())),
                Nullability::NonNullable,
            );
            crate::query::dynamic::probe::record(
                file.visibility.schema.identity(),
                file.visibility.file().data().file_id(),
                Some(&projection),
                options.pushdown.path_filter(&file.visibility).is_some(),
            );
        }
        Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
            options.output.clone(),
            stream::iter(batches),
        ))))
    }
}

/// Hold the current native part only. An escaping slice retains its own pins.
struct PinnedColumn {
    data: Arc<PhysicalColumn>,
    origin: usize,
    current: RefCell<Option<(usize, ArrayRef)>>,
}

impl PinnedColumn {
    fn new(data: Arc<PhysicalColumn>, origin: usize) -> Self {
        Self {
            data,
            origin,
            current: RefCell::default(),
        }
    }

    /// A zero-copy slice must stop at this physical chunk boundary.
    fn chunk_end(&self, row: usize) -> usize {
        self.origin + self.data.locate(row - self.origin).2
    }

    fn slice(&self, rows: Range<usize>, pool: &Arc<dyn MemoryPool>) -> Option<ArrayRef> {
        let (index, offset, _) = self.data.locate(rows.start - self.origin);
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
    selection: &'a BlockVisibility,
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
                .fold(rows.end.min((rows.start / WINDOW + 1) * WINDOW), usize::min);
            Some(std::mem::replace(&mut rows.start, end)..end)
        })
    }

    fn mask(&self, rows: &Range<usize>) -> Result<BooleanBuffer, EngineError> {
        let keep = self.selection.mask(rows.clone())?;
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
        exact: Option<&[u64]>,
    ) -> Result<Option<RecordBatch>, EngineError> {
        let temp = charge.new_empty();
        temp.try_grow(rows.len() * 8)
            .map_err(crate::query::error::from_datafusion)?;
        let mut mask = self.mask(&rows)?;
        if let Some(ids) = exact {
            let mut selected = arrow_buffer::BooleanBufferBuilder::new(rows.len());
            selected.append_n(rows.len(), false);
            for &id in ids {
                let i = id as usize - rows.start;
                if !mask.value(i) {
                    return Err(failure::corrupt("exact PK references an invisible row"));
                }
                selected.set_bit(i, true);
            }
            mask = selected.finish();
        }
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
            let arrays: Vec<ArrayRef> = self
                .columns
                .iter()
                .map(|column| slice(column, rows.start + lo..rows.start + hi))
                .collect::<Result<_, _>>()?;
            return canonical_batch(arrays, output, charge).map(Some);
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
            if result.data_type() == &DataType::Utf8View {
                // The take can share source data. Keep descriptor scratch charged until
                // canonical_batch copies the selected values and validity bitmap.
                let pin = Arc::new(AssertUnwindSafe(owned));
                let data = storage::pin_data(result.to_data(), &mut |_| Ok(pin.clone()))
                    .map_err(failure::corrupt)?;
                arrays.push(arrow_array::make_array(data));
                continue;
            }
            let actual = result.get_array_memory_size();
            owned
                .try_resize(actual)
                .map_err(crate::query::error::from_datafusion)?;
            let pin = Arc::new(AssertUnwindSafe(owned));
            let data = storage::pin_data(result.to_data(), &mut |_| Ok(pin.clone()))
                .map_err(failure::corrupt)?;
            arrays.push(arrow_array::make_array(data));
        }
        canonical_batch(arrays, output, charge).map(Some)
    }
}

/// The public relation owns canonical Utf8. Build independent survivors including
/// offsets and nulls so even a one-row result releases all source view buffers.
fn canonical_batch(
    arrays: Vec<ArrayRef>,
    schema: &SchemaRef,
    charge: &MemoryReservation,
) -> Result<RecordBatch, EngineError> {
    if arrays.len() != schema.fields().len() {
        return Err(failure::corrupt("relation column count"));
    }
    let out = arrays
        .into_iter()
        .zip(schema.fields())
        .map(|(array, field)| {
            if field.data_type() == &DataType::Utf8 && array.data_type() == &DataType::Utf8View {
                crate::query::cache::strings::canonical(array, charge)
            } else {
                Ok(array)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    super::conform::conform(out, schema)
}

#[cfg(test)]
#[test]
fn sparse_string_outputs_release_the_source_view_and_validity() {
    use arrow_array::{StringArray, StringViewArray};
    use arrow_schema::Schema;
    let source = Arc::new(StringViewArray::from_iter(
        (0..8192).map(|i| (i != 17).then(|| format!("row-{i:032}"))),
    ));
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
    let registration = crate::query::tests::registration();
    let charge = MemoryConsumer::new("sparse result").register(registration.memory());
    for i in [17, 128] {
        let batch = canonical_batch(vec![Arc::new(source.slice(i, 1))], &schema, &charge).unwrap();
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(a.is_null(0), i == 17);
        if i != 17 {
            assert_eq!(a.value(0), source.value(i));
        }
        assert!(a.get_buffer_memory_size() < 4096);
        let parent = source.to_data();
        for b in a.to_data().buffers() {
            assert!(parent.buffers().iter().all(|p| p.as_ptr() != b.as_ptr()));
        }
    }
}

#[cfg(test)]
#[test]
fn canonical_batch_converts_each_declared_string_independently() {
    use arrow_array::{StringArray, StringViewArray};
    use arrow_schema::Schema;
    let view: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("longer-than-inline-string"),
        None,
    ]));
    let registration = crate::query::tests::registration();
    let charge = MemoryConsumer::new("mixed result").register(registration.memory());
    for types in [
        [DataType::Utf8View, DataType::Utf8],
        [DataType::Utf8, DataType::Utf8View],
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", types[0].clone(), true),
            Field::new("second", types[1].clone(), true),
        ]));
        assert!(canonical_batch(vec![view.clone(); 3], &schema, &charge).is_err());
        assert!(canonical_batch(vec![view.clone()], &schema, &charge).is_err());
        let batch = canonical_batch(vec![view.clone(), view.clone()], &schema, &charge).unwrap();
        for (array, field) in batch.columns().iter().zip(schema.fields()) {
            assert_eq!(array.data_type(), field.data_type());
            assert!(array.is_null(1));
            if field.data_type() == &DataType::Utf8View {
                assert!(Arc::ptr_eq(array, &view));
            } else {
                assert_eq!(
                    array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    "longer-than-inline-string"
                );
                assert!(!Arc::ptr_eq(array, &view));
            }
        }
    }
}
