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
use vortex::dtype::Nullability;
use vortex::expr::{Expression, col, pack};
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::{BaseScan, FileScan, ScanOptions, patches, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::path::CanonicalPath;
use crate::query::access::ProjectionSlot;
use crate::query::cache::columns::{BorrowedColumn, ColumnCache, ColumnKey};
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::strings;
use crate::query::dynamic::extract::{self, ColumnExtraction};
use crate::query::dynamic::projection::variant_physical_type;
use crate::query::error::{from_datafusion, from_vortex, to_datafusion};
use crate::query::memory;
use crate::query::snapshot::{BLOCK_ROWS, BlockVisibility};
use crate::query::source::filter::ScanFilter;
use crate::storage::{self, Provenance};

const WINDOW: usize = BLOCK_ROWS;

#[cfg(test)]
mod exact_tests;
mod fill;
mod load;
mod materialize;
mod narrow;
mod resolved;
mod selection;
pub(super) mod zones;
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

#[cfg(test)]
#[test]
fn variant_export_uses_compact_children_within_fill_budget() {
    use arrow_array::{BinaryViewArray, StringViewArray, StructArray};
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};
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
    let bytes = sizing::payload(&encoded, &target, &mut ctx)
        .unwrap()
        .unwrap();
    let reservation = WINDOW * 96 + 1024 + bytes * 4;
    let output = encoded
        .execute_arrow(Some(&Field::new("v", target.clone(), true)), &mut ctx)
        .unwrap();
    assert_eq!(output.data_type(), &target);
    assert!(output.get_array_memory_size() <= reservation);
}

impl FieldRead {
    fn extraction(&self) -> Option<&extract::VirtualDynamicColumn> {
        match &self.materialization {
            Materialization::Partial(v) | Materialization::Path(_, v) if !v.json_root() => Some(v),
            _ => None,
        }
    }

    fn cached(&self) -> std::borrow::Cow<'_, Self> {
        if let Some(spec) = self.extraction() {
            let mut read = self.clone();
            read.resolve_path(spec);
            std::borrow::Cow::Owned(read)
        } else {
            std::borrow::Cow::Borrowed(self)
        }
    }

    fn fixed(&self, file: &FileScan) -> bool {
        file.visibility
            .file()
            .patches()
            .legacy(crate::format::LegacyPatch::Fixed)
            .is_some_and(|o| *o.digest() == self.key.digest)
    }

    fn output_type<'a>(&'a self, target: &'a DataType) -> &'a DataType {
        match &self.materialization {
            Materialization::Declared(field)
                if field.metadata().contains_key("kivodb.variant_encoding") =>
            {
                field.data_type()
            }
            _ => target,
        }
    }

    fn predicate_type(&self) -> &DataType {
        match &self.materialization {
            Materialization::Declared(field) => field.data_type(),
            Materialization::Typed(target) => target,
            Materialization::Partial(v) | Materialization::Path(_, v) => &v.target_type,
        }
    }
}

type Exact = (StrictSortedBuffer<u64>, Arc<MemoryReservation>);

impl BaseScan {
    fn fields(
        &self,
        file: &FileScan,
        options: &ScanOptions<'_>,
        slots: &[ProjectionSlot],
        keys: &[ColumnKey],
    ) -> Result<Option<Vec<FieldRead>>, EngineError> {
        let footer = file
            .footers
            .base
            .cached
            .get()
            .ok_or_else(|| failure::corrupt("missing block footer"))?;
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
                                        vortex::expr::get_item("metadata", col(name.as_str())),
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
                        ColumnExtraction::Unshredded => {
                            let (expr, dtype) = if let Some(expr) =
                                crate::query::dynamic::projection::Paths::residual(actual, [spec])
                            {
                                let dtype = expr
                                    .return_dtype(footer.footer.dtype())
                                    .map_err(from_vortex)?;
                                let field = self
                                    .schemas
                                    .arrow
                                    .to_arrow_field(name, &dtype)
                                    .map_err(from_vortex)?;
                                (expr, field.data_type().clone())
                            } else {
                                (col(name.as_str()), stored_type.clone())
                            };
                            (
                                expr,
                                dtype,
                                Materialization::Path(declared.clone(), spec.clone()),
                            )
                        }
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
            if matches!(&materialization,Materialization::Path(_,v) if v.json_root())
                || !matches!(
                    materialization,
                    Materialization::Path(..) | Materialization::Partial(_)
                )
            {
                key.target = physical.clone();
            }
            if matches!(slot, ProjectionSlot::Virtual(v) if v.json_root()) {
                debug_assert!(key.path.is_empty() && matches!(key.target, DataType::Struct(_)));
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
}
impl BaseScan {
    pub(super) async fn decoded(
        &self,
        cache: &Arc<ColumnCache>,
        file: &FileScan,
        rows: &Range<u64>,
        options: &ScanOptions<'_>,
        filter: &Arc<ScanFilter>,
        exact: Option<Exact>,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        #[cfg(test)]
        if crate::query::dynamic::probe::reference(file.visibility.schema.identity())
            || crate::query::dynamic::probe::force_residual(file.visibility.schema.identity())
        {
            return Ok(None);
        }
        if rows.is_empty() || options.fetch == Some(0) {
            return Ok(Some(super::empty(options.output)));
        }
        // Only Vortex can push a complete physical path beneath a strict
        // Variant residual. The residual must still run above this scan.
        if !filter.has_row_filter() && options.pushdown.path_filter(&file.visibility).is_some() {
            return Ok(None);
        }
        let output_slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        if output_slots.is_empty() {
            return Ok(None);
        }
        let projection = options
            .projection
            .with_inputs(&filter.inputs(), options.stored.fields().len());
        let slots = projection.slots_or_all(options.stored.fields().len());
        // Complex overlaps use the streaming reducer, including predicate inputs.
        if slots.iter().any(|s| {
            matches!(s, ProjectionSlot::Virtual(v) if !v.json_root())
                && patches::needs_document(&file.visibility, s, rows)
        }) {
            return Ok(None);
        }
        let mut fields = options.output.fields().to_vec();
        for slot in &slots[output_slots.len()..] {
            fields.push(match slot {
                ProjectionSlot::Real(index) => options.stored.field(*index).clone().into(),
                ProjectionSlot::Virtual(spec) => Arc::new(spec.field()),
            });
        }
        let refs = file.visibility.file().patches();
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
                    .legacy(crate::format::LegacyPatch::Fixed)
                    .filter(|_| refs.fields().contains(&id))
                    .unwrap_or(object);
                Ok(ColumnKey {
                    sparse: None,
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

        let input = if exact.is_none() {
            file.footers.base_input.clone()
        } else {
            Arc::new(OnceCell::new())
        };
        let footer = async {
            if file.footers.base.cached.get().is_none() {
                if let Some(footer) = self
                    .cache
                    .footer(object, self.reads.registration.memory())?
                {
                    let _ = file.footers.base.cached.set(Arc::new(footer));
                } else {
                    self.block_input(file, &input, false).await?;
                }
            }
            Ok::<_, EngineError>(())
        };
        let (visible, ()) = futures_util::try_join!(self.block_visibility(file), footer)?;
        let Some(mut reads) = self.fields(file, options, &slots, &slot_keys)? else {
            return Ok(None);
        };
        // A patched JSON projection still owns a physical root. Materialize
        // selected Variant rows and render only after the ordered overlays.
        for (slot, read) in slots.iter().zip(&mut reads) {
            if matches!(slot,ProjectionSlot::Virtual(v) if v.json_root())
                && patches::needs_document(&file.visibility, slot, rows)
                && let Materialization::Path(field, _) = &read.materialization
            {
                read.materialization = Materialization::Declared(field.clone());
            }
        }
        let plan =
            MemoryConsumer::new("physical block plan").register(self.reads.registration.memory());
        let bytes = reads.iter().fold(0usize, |n, r| {
            n.saturating_add(r.key.resident_bytes().saturating_mul(6).saturating_add(512))
        });
        if plan.try_grow(bytes).is_err() {
            return Ok(None);
        }
        let inputs = filter.inputs();
        let predicate: Vec<bool> = slots.iter().map(|slot| inputs.contains(slot)).collect();
        if let Some((ids, charge)) = &exact {
            Self::validate_exact(&visible, ids.as_ref(), charge)?;
        }
        #[cfg(test)]
        {
            let projection = pack(
                reads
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

        let excluded = if exact.is_none()
            && filter.has_row_filter()
            && file.visibility.file().data().row_count() > WINDOW as u64
        {
            self.excluded_blocks(file, filter, options, &plan, rows)
                .await
        } else {
            Vec::new()
        };
        let cursor = Cursor {
            phases: load::PhasePlan::build(&reads, &predicate),
            clean_block: false,
            first_block: rows.start as usize / WINDOW,
            excluded,
            sparse_blocks: Default::default(),
            resolved: vec![None; reads.len()],
            file: file.clone(),
            input,
            cache: cache.clone(),
            reads,
            slots,
            predicate,
            filter: filter.clone(),
            visible,
            output: options.output.clone(),
            rows: rows.clone(),
            remaining: options.fetch.unwrap_or(usize::MAX),
            exact,
            position: 0,
            plan,
            provenance: memory::provenance(self.reads.registration.memory()),
        };
        let batches = stream::try_unfold(
            (self.clone(), cursor, None::<OutputBlock>),
            |(base, mut cursor, mut output)| async move {
                while cursor.remaining > 0 {
                    if base.reads.registration.is_cancelled() {
                        return Err(to_datafusion(base.reads.registration.stop_reason()));
                    }
                    if let Some(block) = &mut output {
                        if let Some(batch) = base
                            .next_batch(&cursor, block)
                            .await
                            .map_err(to_datafusion)?
                        {
                            cursor.remaining -= batch.num_rows();
                            return Ok(Some((batch, (base, cursor, output))));
                        }
                        drop(output.take());
                    }
                    if cursor.rows.is_empty() {
                        break;
                    }
                    output = base.next_block(&mut cursor).await.map_err(to_datafusion)?;
                    if output.is_none() {
                        tokio::task::yield_now().await;
                    }
                }
                Ok(None)
            },
        );
        Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
            options.output.clone(),
            batches,
        ))))
    }

    fn validate_exact(
        visible: &BlockVisibility,
        ordinals: &[u64],
        reservation: &MemoryReservation,
    ) -> Result<(), EngineError> {
        let scratch = reservation.new_empty();
        scratch.try_grow(WINDOW / 8 + 64).map_err(from_datafusion)?;
        for ids in ordinals.chunk_by(|a, b| a / WINDOW as u64 == b / WINDOW as u64) {
            let first = ids[0] as usize;
            let last = ids[ids.len() - 1] as usize;
            let mask = visible.mask(first..last + 1)?;
            if ids.iter().any(|&id| !mask.value(id as usize - first)) {
                return Err(failure::corrupt("exact PK references an invisible row"));
            }
        }
        Ok(())
    }
}

type PatchKey = (u64, Option<CanonicalPath>);

/// A cursor owns only the current block's leases and the file-scoped input state.
struct Cursor {
    phases: [load::PhasePlan; 2],
    clean_block: bool,
    first_block: usize,
    excluded: Vec<bool>,
    resolved: Vec<Option<FieldRead>>,
    sparse_blocks: std::collections::BTreeMap<PatchKey, Arc<super::columns::SparseInput>>,
    file: FileScan,
    input: Arc<OnceCell<vortex::file::VortexFile>>,
    cache: Arc<ColumnCache>,
    reads: Vec<FieldRead>,
    slots: Vec<ProjectionSlot>,
    predicate: Vec<bool>,
    filter: Arc<ScanFilter>,
    visible: Arc<BlockVisibility>,
    output: SchemaRef,
    rows: Range<u64>,
    remaining: usize,
    exact: Option<Exact>,
    position: usize,
    plan: MemoryReservation,
    provenance: Option<Arc<Provenance>>,
}

/// Pin the physical parts only until the last un-emitted window is consumed.
struct OutputBlock {
    windows: Windows,
    mask: BooleanBuffer,
    start: usize,
    rows: Range<usize>,
    work: MemoryReservation,
}

impl Cursor {
    fn needs_sparse(&self, i: usize) -> bool {
        let src = match &self.slots[i] {
            ProjectionSlot::Real(i) => *i,
            ProjectionSlot::Virtual(v) => v.source_index,
        };
        self.file
            .visibility
            .file()
            .patches()
            .legacy(crate::format::LegacyPatch::Dynamic)
            .is_some()
            && matches!(
                self.file.visibility.schema.fields()[src].logical_type,
                crate::common::schema::LogicalType::Dynamic
            )
    }

    fn overlay(
        &self,
        i: usize,
        base: ArrayRef,
        range: &Range<usize>,
        selection: Option<&selection::Selection>,
        work: &MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        let deferred = match (&self.slots[i], &self.reads[i].materialization) {
            (ProjectionSlot::Virtual(spec), Materialization::Declared(_)) if spec.json_root() => {
                Some(spec)
            }
            _ => None,
        };
        let physical = deferred.map(|v| ProjectionSlot::Real(v.source_index));
        let slot = physical.as_ref().unwrap_or(&self.slots[i]);
        let ordinals = range.start as u64..range.end as u64;
        let sparse = if self.needs_sparse(i) {
            Some(
                self.file
                    .footers
                    .sparse
                    .get()
                    .ok_or_else(|| failure::corrupt("unloaded sparse projection"))?,
            )
        } else if self.resolved[i].is_some() || !self.file.visibility.patched(slot) {
            None
        } else {
            self.sparse_blocks.get(&self.patch_key(i))
        };
        let persisted = if let Some(sparse) = sparse {
            #[cfg(test)]
            crate::query::dynamic::probe::sparse_work(
                self.file.visibility.schema.identity(),
                "overlay",
            );
            #[cfg(test)]
            if matches!(slot, ProjectionSlot::Real(index)
                if matches!(self.file.visibility.schema.fields()[*index].logical_type,
                    crate::common::schema::LogicalType::Dynamic))
            {
                crate::query::dynamic::probe::root_overlay(
                    self.file.visibility.schema.identity(),
                    base.len(),
                );
            }
            let charge = work.new_empty();
            let merged = match selection {
                Some(sel) => sparse.overlay(
                    base.clone(),
                    ordinals.clone(),
                    sel.ordinals(range.start),
                    slot,
                    &charge,
                )?,
                None => sparse.overlay(
                    base.clone(),
                    ordinals.clone(),
                    ordinals.clone(),
                    slot,
                    &charge,
                )?,
            };
            if Arc::ptr_eq(&base, &merged) {
                base
            } else {
                selection::own(merged, charge, self.provenance.as_ref())?
            }
        } else {
            base
        };
        let updated = match selection {
            Some(sel) => self
                .file
                .visibility
                .replace(slot, persisted, sel.ordinals(range.start)),
            None => self
                .file
                .visibility
                .replace_range(slot, persisted, ordinals),
        }?;
        match deferred {
            Some(spec) => extract::extract_from_unshredded(&updated, spec),
            None => Ok(updated),
        }
    }
}
impl BaseScan {
    async fn unresolved(
        &self,
        cursor: &Cursor,
        i: usize,
        range: &Range<usize>,
        work: &MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        #[cfg(test)]
        crate::query::dynamic::probe::sparse_work(
            cursor.file.visibility.schema.identity(),
            "stream",
        );
        let read = &cursor.reads[i];
        let (opened, origin) = if let Some((p, span)) = cursor
            .file
            .visibility
            .file()
            .patches()
            .block(read.key.field, read.key.block)
            && p.dense()
        {
            (self.pack_input(&cursor.file, p).await?, span.start)
        } else {
            (
                self.block_input(&cursor.file, &cursor.input, read.fixed(&cursor.file))
                    .await?,
                read.key.block * WINDOW as u64,
            )
        };
        let scratch = work.new_empty();
        scratch.try_grow(range.len() * 8).map_err(from_datafusion)?;
        let ids = range
            .clone()
            .map(|id| origin + (id % WINDOW) as u64)
            .collect();
        self.stream_field(opened, read, ids, read.predicate_type(), &scratch)
            .await
    }

    async fn next_block(&self, cursor: &mut Cursor) -> Result<Option<OutputBlock>, EngineError> {
        let start = cursor.rows.start as usize;
        let block = start / WINDOW;
        let origin = block * WINDOW;
        let end = (origin + WINDOW).min(cursor.rows.end as usize);
        let range = start..end;
        cursor.rows.start = end as u64;
        if cursor.excluded.get(block - cursor.first_block) == Some(&true) {
            self.cache.observations().record_skipped_block();
            return Ok(None);
        }
        let work = cursor.plan.new_empty();
        work.try_grow(cursor.filter.mask_bytes(range.len()) + WINDOW / 2 + 512)
            .map_err(from_datafusion)?;
        let visible = if let Some((ids, _)) = &cursor.exact {
            let mut mask = BooleanBufferBuilder::new(range.len());
            mask.append_n(range.len(), false);
            while cursor.position < ids.len() && ids[cursor.position] < end as u64 {
                mask.set_bit(ids[cursor.position] as usize - start, true);
                cursor.position += 1;
            }
            if cursor.position < ids.len() {
                cursor.rows.start = ids[cursor.position];
            }
            mask.finish()
        } else {
            cursor.visible.mask(range.clone())?
        };
        if visible.count_set_bits() == 0 {
            return Ok(None);
        }
        cursor.sparse_blocks.clear();
        cursor.resolved.fill(None);
        for read in &mut cursor.reads {
            read.key.block = block as u64;
        }
        let patches = cursor.file.visibility.file().patches();
        cursor.clean_block = patches
            .legacy(crate::format::LegacyPatch::Dynamic)
            .is_none()
            && !cursor.reads.iter().any(|read| {
                patches
                    .packs()
                    .any(|p| p.field() == read.key.field && p.span(block as u64).is_some())
            });
        let mut ready = vec![None; cursor.reads.len()];
        self.phase(cursor, &mut ready, ColumnPhase::Predicate, 0)
            .await?;
        let mask = if cursor.filter.has_row_filter() {
            let columns = Windows::new(&ready, origin);
            let mut mask = BooleanBufferBuilder::new(range.len());
            for r in columns.ranges(range.clone()) {
                let keep = visible.slice(r.start - start, r.len());
                let keep = self.mask(cursor, &columns, &r, keep, &work).await?;
                mask.append_buffer(&keep);
            }
            mask.finish()
        } else {
            visible
        };
        let surviving = mask.count_set_bits().min(cursor.remaining);
        if surviving == 0 {
            return Ok(None);
        }
        #[cfg(test)]
        crate::query::dynamic::probe::pause_output(cursor.file.visibility.schema.identity()).await;
        self.phase(cursor, &mut ready, ColumnPhase::Output, surviving)
            .await?;
        Ok(Some(OutputBlock {
            windows: Windows::new(&ready[..cursor.output.fields().len()], origin),
            mask,
            start,
            rows: range,
            work,
        }))
    }

    async fn next_batch(
        &self,
        cursor: &Cursor,
        block: &mut OutputBlock,
    ) -> Result<Option<RecordBatch>, EngineError> {
        while let Some(mut r) = block.windows.ranges(block.rows.clone()).next() {
            loop {
                let keep = block.mask.slice(r.start - block.start, r.len());
                if keep.count_set_bits() == 0 {
                    block.rows.start = r.end;
                    break;
                }
                match self.project_window(cursor, block, &r, keep).await {
                    Ok(batch) => {
                        block.rows.start = r.end;
                        return Ok(Some(batch));
                    }
                    // Split only un-emitted output. Never reacquire a cache entry,
                    // restart the predicate, or retry transport and integrity errors.
                    Err(EngineError::ResourceExhausted {
                        resource: "query memory",
                    }) if r.len() > 1 => {
                        r.end = r.start + r.len() / 2;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(None)
    }

    async fn project_window(
        &self,
        cursor: &Cursor,
        block: &OutputBlock,
        r: &Range<usize>,
        keep: BooleanBuffer,
    ) -> Result<RecordBatch, EngineError> {
        let work = &block.work;
        let windows = &block.windows;
        let provenance = cursor.provenance.as_ref();
        let selected =
            selection::Selection::output(keep, cursor.remaining, work, cursor.output.fields())?;
        let mut streamed = if windows.columns.iter().any(Option::is_none) {
            self.stream_output(cursor, block, r.start, &selected)
                .await?
        } else {
            Vec::new()
        };
        let mut arrays = Vec::with_capacity(cursor.output.fields().len());
        for (i, field) in cursor.output.fields().iter().enumerate() {
            let array = if let Some(column) = &windows.columns[i] {
                column.output(
                    r.start,
                    &selected,
                    &cursor.cached_read(i).cached(),
                    cursor.reads[i].output_type(field.data_type()),
                    work,
                    &self.cache,
                    provenance,
                )?
            } else {
                streamed[i]
                    .take()
                    .ok_or_else(|| failure::corrupt("missing streamed output column"))?
            };
            arrays.push(cursor.overlay(i, array, r, Some(&selected), work)?);
        }
        canonical_batch(arrays, &cursor.output, work, provenance)
    }

    async fn mask(
        &self,
        cursor: &Cursor,
        columns: &Windows,
        rows: &Range<usize>,
        keep: BooleanBuffer,
        charge: &MemoryReservation,
    ) -> Result<BooleanBuffer, EngineError> {
        if keep.count_set_bits() == 0 {
            return Ok(keep);
        }
        let mut arrays = vec![None; cursor.reads.len()];
        for (i, &predicate) in cursor.predicate.iter().enumerate() {
            if !predicate {
                continue;
            }
            let value = if let Some(column) = &columns.columns[i] {
                materialize::all(
                    column.slice(rows.clone()),
                    &cursor.cached_read(i).cached(),
                    charge,
                    &self.cache,
                    ColumnPhase::Predicate,
                )?
            } else {
                self.unresolved(cursor, i, rows, charge).await?
            };
            arrays[i] = Some(cursor.overlay(i, value, rows, None, charge)?);
        }
        cursor.filter.base_mask(
            keep,
            |index| {
                cursor
                    .slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Real(i) if *i==index))
                    .and_then(|i| arrays[i].clone())
            },
            |spec| {
                cursor
                    .slots
                    .iter()
                    .position(|s| matches!(s,ProjectionSlot::Virtual(v) if v==spec))
                    .and_then(|i| arrays[i].clone())
            },
        )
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

    #[allow(clippy::too_many_arguments)]
    fn output(
        &self,
        start: usize,
        selected: &selection::Selection,
        read: &FieldRead,
        target: &DataType,
        work: &MemoryReservation,
        cache: &crate::query::cache::ReadCache,
        provenance: Option<&Arc<Provenance>>,
    ) -> Result<ArrayRef, EngineError> {
        let (part, offset, _) = self.data.locate(start - self.origin);
        materialize::cached(
            &self.data, part, offset, selected, read, target, work, cache, provenance,
        )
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

struct Windows {
    columns: Vec<Option<PinnedColumn>>,
}

impl Windows {
    fn new(ready: &[Option<BorrowedColumn>], origin: usize) -> Self {
        Self {
            columns: ready
                .iter()
                .map(|c| c.clone().map(|data| PinnedColumn::new(data, origin)))
                .collect(),
        }
    }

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
