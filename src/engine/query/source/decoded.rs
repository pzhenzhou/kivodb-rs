//! Ordered whole-column fills and snapshot-specific base scan output.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::stream;
use tokio::sync::OnceCell;
use vortex::array::expr::{Expression, col, pack};
use vortex::dtype::Nullability;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::{BaseScan, FileScan, ScanOptions};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::access::ProjectionSlot;
use crate::query::cache::columns::{BorrowedColumn, ColumnCache, ColumnKey};
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::{ReadCache, strings};
use crate::query::dynamic::extract::{self, ColumnExtraction};
use crate::query::error::{from_datafusion, from_vortex};
use crate::query::memory;
use crate::query::snapshot::{BLOCK_ROWS, BlockVisibility};
use crate::query::source::filter::ScanFilter;
use crate::storage::{self, Provenance};

mod sizing;

const WINDOW: usize = BLOCK_ROWS;

mod exact;
mod fill;
mod load;
mod materialize;
mod selection;
#[derive(Clone)]
struct FieldRead {
    expr: Expression,
    field: Field,
    materialization: Materialization,
    key: ColumnKey,
}

#[derive(Clone)]
enum Materialization {
    Declared(Arc<Field>),
    Typed(DataType),
    Partial(extract::VirtualDynamicColumn),
    Path(Arc<Field>, extract::VirtualDynamicColumn),
}

// Variant kernels consume offset-backed wire bytes. Internal shredded fields
// do not use DataFusion view kernels; standalone string slots still do.
fn variant_physical_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::BinaryView => DataType::Binary,
        DataType::Utf8View => DataType::Utf8,
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(variant_physical_type(field.data_type())),
                    )
                })
                .collect(),
        ),
        _ => data_type.clone(),
    }
}

#[cfg(test)]
#[test]
fn variant_export_uses_compact_children_within_fill_budget() {
    use arrow_array::{BinaryViewArray, StringViewArray, StructArray};
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::arrow::ArrowSessionExt;
    use vortex::session::VortexSession;

    let binary: ArrayRef = Arc::new(BinaryViewArray::from_iter(
        (0..WINDOW).map(|i| (i % 8 == 0).then_some(b"residual".as_slice())),
    ));
    let one = StringViewArray::from(vec!["x".repeat(4096)]);
    let text =
        arrow_select::take::take(&one, &arrow_array::UInt32Array::from(vec![0; WINDOW]), None)
            .unwrap();
    let input: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("value", DataType::BinaryView, true)),
            binary,
        ),
        (
            Arc::new(Field::new("typed_value", DataType::Utf8View, true)),
            text,
        ),
    ]));
    let target = variant_physical_type(input.data_type());
    let DataType::Struct(fields) = &target else {
        panic!("struct projection")
    };
    assert_eq!(fields[0].data_type(), &DataType::Binary);
    assert_eq!(fields[1].data_type(), &DataType::Utf8);
    let session = VortexSession::default();
    let encoded = session.arrow().from_arrow_array(input, true).unwrap();
    let mut ctx = session.create_execution_ctx();
    let bytes = sizing::payload(&encoded, &target, &session, &mut ctx)
        .unwrap()
        .unwrap();
    let reservation = WINDOW * 96 + 1024 + bytes * 4;
    let output = session
        .arrow()
        .execute_arrow(
            encoded,
            Some(&Field::new("v", target.clone(), true)),
            &mut ctx,
        )
        .unwrap();
    assert_eq!(output.data_type(), &target);
    assert!(output.get_array_memory_size() <= reservation);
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
        let Some(footer) = self
            .cache
            .footer(data.data(), self.reads.registration.memory())?
        else {
            return Ok(None);
        };
        let schema = self
            .schemas
            .arrow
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
            let (expr, mut physical, materialization) = match slot {
                ProjectionSlot::Real(_) => (
                    col(name.as_str()),
                    stored_type.clone(),
                    Materialization::Declared(declared.clone()),
                ),
                ProjectionSlot::Virtual(spec) => {
                    match extract::classify_for_file(spec, actual, &file.visibility) {
                        ColumnExtraction::CompleteShredded { physical } => (
                            spec.typed_projection(name),
                            physical,
                            Materialization::Typed(spec.target_type.clone()),
                        ),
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
                                .schemas
                                .arrow
                                .to_arrow_field("partial", &dtype)
                                .map_err(from_vortex)?;
                            (
                                expr,
                                field.data_type().clone(),
                                Materialization::Partial(spec.clone()),
                            )
                        }
                        ColumnExtraction::Unshredded => (
                            col(name.as_str()),
                            stored_type.clone(),
                            Materialization::Path(declared.clone(), spec.clone()),
                        ),
                    }
                }
            };
            let composite_variant = match &materialization {
                Materialization::Declared(root) | Materialization::Path(root, _) => {
                    storage::shredding::is_shredded(root, &physical)
                }
                Materialization::Partial(_) => true,
                Materialization::Typed(_) => false,
            };
            if composite_variant {
                physical = variant_physical_type(&physical);
            }
            if physical == DataType::Utf8 {
                physical = DataType::Utf8View;
            }
            let mut key = keys[index].clone();
            key.target = physical.clone();
            if matches!(materialization, Materialization::Path(..)) {
                key.path.clear();
                key.nested.clear();
            }
            reads.push(FieldRead {
                expr,
                field: Field::new(index.to_string(), physical, true),
                key,
                materialization,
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
        exact: Option<&StrictSortedBuffer<u64>>,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        match self
            .try_decoded(cache, file, rows, options, filter, exact)
            .await
        {
            Err(EngineError::ResourceExhausted { .. }) => Ok(None),
            result => result,
        }
    }

    async fn try_decoded(
        &self,
        cache: &Arc<ColumnCache>,
        file: &FileScan,
        rows: &Range<u64>,
        options: &ScanOptions<'_>,
        filter: &Arc<ScanFilter>,
        exact: Option<&StrictSortedBuffer<u64>>,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        #[cfg(test)]
        if crate::query::dynamic::probe::reference(file.visibility.schema.identity()) {
            return Ok(None);
        }
        if rows.is_empty() || options.fetch == Some(0) {
            return Ok(Some(super::empty(options.output)));
        }
        let output_slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        if options.fetch.is_some() && (filter.has_row_filter() || filter.prefer_pushed) {
            return Ok(None);
        }
        if output_slots.is_empty() {
            return Ok(None);
        }
        let projection = options
            .projection
            .with_inputs(&filter.inputs(), options.stored.fields().len());
        let slots = projection.slots_or_all(options.stored.fields().len());
        let mut fields = options.output.fields().to_vec();
        for slot in &slots[output_slots.len()..] {
            fields.push(match slot {
                ProjectionSlot::Real(index) => options.stored.field(*index).clone().into(),
                ProjectionSlot::Virtual(spec) => {
                    Arc::new(Field::new(&spec.name, spec.target_type.clone(), true))
                }
            });
        }
        let refs = file.visibility.file().overrides();
        if refs.dynamic().is_some()
            && slots.iter().any(|slot| {
                let src = match slot {
                    ProjectionSlot::Real(i) => *i,
                    ProjectionSlot::Virtual(v) => v.source_index,
                };
                matches!(
                    file.visibility.schema.fields()[src].logical_type,
                    crate::common::schema::LogicalType::Dynamic
                )
            })
        {
            return Ok(None);
        }
        let object = file.visibility.file().data().data();
        let slot_keys = slots
            .iter()
            .zip(&fields)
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
                let id = file.visibility.schema.fields()[src].id;
                let object = refs
                    .fixed()
                    .filter(|_| refs.fields().contains(&id))
                    .unwrap_or(object);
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
            |ids| {
                ids.chunk_by(|a, b| a / WINDOW as u64 == b / WINDOW as u64)
                    .count()
            },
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
        let Some(reads) = self.fields(file, options, &slots, &slot_keys)? else {
            return Ok(None);
        };
        let physical_plan_bytes = reads
            .iter()
            .map(|r| r.key.resident_bytes())
            .fold(0usize, usize::saturating_add)
            .saturating_mul(block_count);
        plan.try_resize(physical_plan_bytes)
            .map_err(from_datafusion)?;
        if let Some(ids) = exact {
            return self
                .exact_columns(file, cache, ids, reads, options, plan)
                .await;
        }
        let blocks: Vec<_> = (rows.start / WINDOW as u64..=(stop - 1) / WINDOW as u64).collect();
        let keys: Vec<_> = blocks
            .iter()
            .flat_map(|&block| {
                reads.iter().map(move |r| ColumnKey {
                    block,
                    ..r.key.clone()
                })
            })
            .collect();
        let lookup_only = options.fetch.is_some() || filter.prefer_pushed;
        if !lookup_only && !cache.observe(&keys, refs.fixed().map(|o| o.digest()))? {
            return Ok(None);
        }
        let inputs = filter.inputs();
        let mut predicate = vec![false; slots.len()];
        for input in inputs {
            let Some(index) = slots.iter().position(|slot| slot == &input) else {
                return Ok(None);
            };
            predicate[index] = true;
        }
        let opened = Arc::new(OnceCell::new());
        let phase = load::Phase {
            file,
            cache,
            input: opened,
            lookup_only,
        };
        let predicate_reads: Vec<_> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| predicate[i % slots.len()])
            .map(|(i, key)| {
                (
                    i,
                    FieldRead {
                        key: key.clone(),
                        ..reads[i % slots.len()].clone()
                    },
                )
            })
            .collect();
        let mut ready = vec![None; keys.len()];
        if !self
            .load_columns(&phase, predicate_reads, &mut ready, ColumnPhase::Predicate)
            .await?
        {
            return Ok(None);
        }
        let visible = self.block_visibility(file).await?;
        let pool = self.reads.registration.memory();
        let charge = MemoryConsumer::new("Arrow scan output").register(pool);
        let masks_charge = charge.new_empty();
        masks_charge
            .try_grow(blocks.len().saturating_mul(WINDOW / 8 + 256))
            .map_err(from_datafusion)?;
        let mut masks = Vec::with_capacity(blocks.len());
        for (&b, columns) in blocks.iter().zip(ready.chunks(slots.len())) {
            let start = b as usize * WINDOW;
            let range = start.max(rows.start as usize)..(start + WINDOW).min(stop as usize);
            let windows = Windows {
                columns: columns
                    .iter()
                    .map(|c| c.clone().map(|data| PinnedColumn::new(data, start)))
                    .collect(),
                slots: &slots,
                filter,
                selection: &visible,
            };
            let mut mask = BooleanBufferBuilder::new(range.len());
            for r in windows.ranges(range.clone()) {
                let keep = windows.mask(&r, &reads, &charge, &self.cache, &file.visibility)?;
                mask.append_buffer(&keep);
            }
            let mask = mask.finish();
            masks.push((range, mask));
        }
        #[cfg(test)]
        crate::query::dynamic::probe::pause_output(file.visibility.schema.identity()).await;
        let output_reads = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                !predicate[i % slots.len()] && masks[i / slots.len()].1.count_set_bits() > 0
            })
            .map(|(i, key)| {
                (
                    i,
                    FieldRead {
                        key: key.clone(),
                        ..reads[i % slots.len()].clone()
                    },
                )
            })
            .collect();
        if !self
            .load_columns(&phase, output_reads, &mut ready, ColumnPhase::Output)
            .await?
        {
            return Ok(None);
        }
        let mut batches = Vec::new();
        let mut remaining = options.fetch.unwrap_or(usize::MAX);
        for ((&b, columns), (range, mask)) in
            blocks.iter().zip(ready.chunks_mut(slots.len())).zip(masks)
        {
            if mask.count_set_bits() == 0 {
                continue;
            }
            let windows = Windows {
                columns: columns
                    .iter_mut()
                    .map(|c| {
                        c.take()
                            .map(|data| PinnedColumn::new(data, b as usize * WINDOW))
                    })
                    .collect(),
                slots: &slots,
                filter,
                selection: &visible,
            };
            for r in windows.ranges(range.clone()) {
                let selected = mask.slice(r.start - range.start, r.len());
                if selected.count_set_bits() == 0 {
                    continue;
                }
                let provenance = memory::provenance(self.reads.registration.memory());
                let selected = selection::Selection::output(
                    selected,
                    remaining,
                    &charge,
                    options.output.fields(),
                )?;
                let mut arrays = Vec::with_capacity(reads.len());
                for ((column, read), field) in windows
                    .columns
                    .iter()
                    .zip(&reads)
                    .zip(options.output.fields())
                {
                    let column = column
                        .as_ref()
                        .ok_or_else(|| failure::corrupt("missing decoded output column"))?;
                    let (part, offset, _) = column.data.locate(r.start - column.origin);
                    let array = materialize::cached(
                        &column.data,
                        part,
                        offset,
                        &selected,
                        read,
                        field.data_type(),
                        &charge,
                        &self.cache,
                        provenance.as_ref(),
                    )?;
                    arrays.push(file.visibility.replace(
                        &slots[arrays.len()],
                        array,
                        selected.ordinals(r.start),
                    )?);
                }
                let batch = canonical_batch(arrays, options.output, &charge, provenance.as_ref())?;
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

/// Windows holds the column lease through predicate evaluation or detached output.
struct PinnedColumn {
    data: BorrowedColumn,
    origin: usize,
}

impl PinnedColumn {
    fn new(data: BorrowedColumn, origin: usize) -> Self {
        Self { data, origin }
    }

    /// A zero-copy slice must stop at this physical chunk boundary.
    fn chunk_end(&self, row: usize) -> usize {
        self.origin + self.data.locate(row - self.origin).2
    }

    fn slice(&self, rows: Range<usize>) -> ArrayRef {
        let (index, offset, _) = self.data.locate(rows.start - self.origin);
        self.data.part(index).slice(offset, rows.len())
    }
}

struct Windows<'a> {
    columns: Vec<Option<PinnedColumn>>,
    slots: &'a [ProjectionSlot],
    filter: &'a ScanFilter,
    selection: &'a BlockVisibility,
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

    fn mask(
        &self,
        rows: &Range<usize>,
        reads: &[FieldRead],
        charge: &MemoryReservation,
        work: &ReadCache,
        visibility: &super::FileVisibility,
    ) -> Result<BooleanBuffer, EngineError> {
        let keep = self.selection.mask(rows.clone())?;
        if keep.count_set_bits() == 0 {
            return Ok(keep);
        }
        let mut arrays = Vec::with_capacity(self.columns.len());
        for (column, read) in self.columns.iter().zip(reads) {
            let array = match column {
                Some(column) => {
                    let array = column.slice(rows.clone());
                    let value = materialize::predicate(array, read, charge, work)?;
                    Some(visibility.replace_range(
                        &self.slots[arrays.len()],
                        value,
                        rows.start as u64..rows.end as u64,
                    )?)
                }
                None => None,
            };
            arrays.push(array);
        }
        self.filter.base_mask(
            keep,
            |index| {
                self.slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Real(i) if *i==index))
                    .and_then(|i| arrays[i].clone())
            },
            |spec| {
                self.slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Virtual(v) if v==spec))
                    .and_then(|i| arrays[i].clone())
            },
        )
    }
}

/// The public relation owns canonical Utf8. Build independent survivors including
/// offsets and nulls so even a one-row result releases all source view buffers.
fn canonical_batch(
    arrays: Vec<ArrayRef>,
    schema: &SchemaRef,
    charge: &MemoryReservation,
    provenance: Option<&Arc<Provenance>>,
) -> Result<RecordBatch, EngineError> {
    if arrays.len() != schema.fields().len() {
        return Err(failure::corrupt("relation column count"));
    }
    let out = arrays
        .into_iter()
        .zip(schema.fields())
        .map(|(array, field)| {
            if field.data_type() == &DataType::Utf8 && array.data_type() == &DataType::Utf8View {
                strings::canonical(array, charge, provenance)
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
        let batch =
            canonical_batch(vec![Arc::new(source.slice(i, 1))], &schema, &charge, None).unwrap();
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
        assert!(canonical_batch(vec![view.clone(); 3], &schema, &charge, None).is_err());
        assert!(canonical_batch(vec![view.clone()], &schema, &charge, None).is_err());
        let batch =
            canonical_batch(vec![view.clone(), view.clone()], &schema, &charge, None).unwrap();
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
