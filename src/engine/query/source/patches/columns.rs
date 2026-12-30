//! Cold Vortex projections use the original row index after selection and filtering.
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures_util::{StreamExt, stream};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::expr::{Expression, col};
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::path::CanonicalPath;
use crate::format::PatchPack;
use crate::query::access::ProjectionSlot;
use crate::query::error::from_vortex;
use crate::query::sample::ScanInput;
use crate::query::source::{
    BaseScan, FileScan, OutputBuild, SendableRecordBatchStream, VirtualDynamicColumn,
    dynamic_extract, from_datafusion, sizing, to_datafusion,
};
use crate::storage::analytics::columns::{SparseValues, fixed_schema, sparse_schema};
use crate::storage::analytics::member_stream;
use crate::storage::shredding;

enum SparseData {
    Column(SparseValues),
    Leaf(CanonicalPath, SparseValues),
    Members(member_stream::Rows),
}

pub(in crate::query::source) struct SparseInput {
    #[cfg(test)]
    cache: Arc<crate::query::cache::ReadCache>,
    data: SparseData,
    variant: Option<Arc<Field>>,
    charge: MemoryReservation,
}

impl SparseInput {
    pub(in crate::query::source) fn overlay(
        &self,
        base: ArrayRef,
        range: Range<u64>,
        ids: impl Iterator<Item = u64>,
        slot: &crate::query::access::ProjectionSlot,
        work: &MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        self.merge(base, range, ids, slot, work, None)
    }

    pub(in crate::query::source) fn merge(
        &self,
        base: ArrayRef,
        range: Range<u64>,
        ids: impl Iterator<Item = u64>,
        slot: &crate::query::access::ProjectionSlot,
        work: &MemoryReservation,
        shredded: Option<&DataType>,
    ) -> Result<ArrayRef, EngineError> {
        if !match &self.data {
            SparseData::Column(data) | SparseData::Leaf(_, data) => data.intersects(range),
            SparseData::Members(data) => data.0.range(range).next().is_some(),
        } {
            return Ok(base);
        }
        // Reserve the position map, sparse gather, path conversion and merged output
        // before building any of them. Clean blocks incur no such charge.
        let bytes = base
            .get_array_memory_size()
            .saturating_add(self.charge.size());
        work.try_grow(
            bytes
                .saturating_mul(4)
                .saturating_add(base.len().saturating_mul(64))
                .saturating_add(4096),
        )
        .map_err(from_datafusion)?;
        let ids = ids.collect::<Vec<_>>();
        let data = match &self.data {
            SparseData::Column(data) => data,
            SparseData::Leaf(_, data) => {
                let ProjectionSlot::Virtual(spec) = slot else {
                    return Err(failure::corrupt("member projection target"));
                };
                return data.apply_with(base, &ids, |values| {
                    dynamic_extract::extract_member(&values, spec)
                });
            }
            SparseData::Members(rows) => {
                let base = shredding::decode(base, &crate::storage::variant_field("", true))
                    .map_err(failure::corrupt)?;
                let values = rows.apply(base, &ids)?;
                if let Some(layout) = shredded {
                    work.try_grow(shredding::replacement_workspace(&values, layout))
                        .map_err(from_datafusion)?;
                    return shredding::shred_replacements(&values, layout)
                        .map_err(failure::corrupt);
                }
                return Ok(values);
            }
        };
        data.apply_with(base, &ids, |values| match slot {
            ProjectionSlot::Real(_) => {
                let values = match &self.variant {
                    Some(field) => shredding::decode(values, field).map_err(failure::corrupt)?,
                    None => values,
                };
                if let Some(layout) = shredded {
                    work.try_grow(shredding::replacement_workspace(&values, layout))
                        .map_err(from_datafusion)?;
                    shredding::shred_replacements(&values, layout).map_err(failure::corrupt)
                } else {
                    Ok(values)
                }
            }
            crate::query::access::ProjectionSlot::Virtual(path) => {
                #[cfg(test)]
                self.cache.observations().extraction(values.len());
                let values = if self
                    .variant
                    .as_ref()
                    .is_some_and(|field| shredding::is_shredded(field, values.data_type()))
                {
                    shredding::variant_view(&values).map_err(failure::corrupt)?
                } else {
                    values
                };
                dynamic_extract::extract_from_unshredded(&values, path)
            }
        })
    }
}

impl BaseScan {
    pub(in crate::query::source) async fn sparse_input<'a>(
        &self,
        file: &'a FileScan,
    ) -> Result<&'a Arc<SparseInput>, EngineError> {
        file.footers
            .sparse
            .get_or_try_init(|| async {
                let state = file.visibility.file();
                let pool = self.reads.registration.memory();
                let charge = MemoryConsumer::new("sparse replacements").register(pool);
                let opened = self
                    .open_object(
                        ScanInput::Patch,
                        state
                            .patches()
                            .legacy(crate::format::LegacyPatch::Dynamic)
                            .ok_or_else(|| failure::corrupt("missing sparse object"))?,
                        &file.footers.dynamic,
                        Arc::new(charge.new_empty()),
                    )
                    .await?;
                let schema = sparse_schema(&file.visibility.schema)?;
                let batch = self
                    .read_patch_span(&opened, schema, None, 0..opened.row_count(), &charge)
                    .await?;
                Ok(Arc::new(SparseInput {
                    #[cfg(test)]
                    cache: self.cache.clone(),
                    variant: None,
                    data: SparseData::Column(SparseValues::decode(
                        &batch,
                        state.data().row_count(),
                    )?),
                    charge,
                }))
            })
            .await
    }

    async fn read_patch_span(
        &self,
        opened: &vortex::file::VortexFile,
        schema: Schema,
        projection: Option<Expression>,
        range: Range<u64>,
        charge: &MemoryReservation,
    ) -> Result<RecordBatch, EngineError> {
        let target = Field::new(
            "",
            arrow_schema::DataType::Struct(schema.fields().clone()),
            false,
        );
        let session = self.executor.session();
        let scan = match projection {
            Some(expr) => opened
                .scan()
                .map_err(from_vortex)?
                .with_projection(expr.bind(opened.dtype()).map_err(from_vortex)?),
            None => crate::storage::analytics::columns::scan(opened, &schema)?,
        };
        let mut stream = scan
            .with_row_range(range.clone())
            .with_ordered(true)
            .with_concurrency(1)
            .into_array_stream()
            .map_err(crate::storage::analytics::columns::scan_error)?;
        let mut chunks = Vec::new();
        let mut retained = 0usize;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(crate::storage::analytics::columns::scan_error)?;
            let mut ctx = session.create_execution_ctx();
            let scratch = charge.new_empty();
            let dtype = target.data_type();
            scratch
                .try_grow(sizing::metadata_space(dtype, chunk.len()))
                .map_err(from_datafusion)?;
            let estimate = sizing::payload(&chunk, dtype, &mut ctx)?
                .and_then(|bytes| bytes.checked_add(sizing::conversion_space(dtype, chunk.len())?))
                .ok_or(EngineError::ResourceExhausted {
                    resource: "sparse projection",
                })?;
            charge.try_grow(estimate).map_err(from_datafusion)?;
            let a = chunk
                .execute_arrow(Some(&target), &mut ctx)
                .map_err(crate::storage::analytics::columns::scan_error)?;
            #[cfg(test)]
            self.cache.observations().decoded(&a);
            retained = retained
                .checked_add(a.get_array_memory_size())
                .filter(|&size| size as u64 <= crate::common::config::ANALYTICS_DATA_MAX_BYTES)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "sparse projection",
                })?;
            charge.try_resize(retained).map_err(from_datafusion)?;
            chunks.push(RecordBatch::from(a.as_struct()));
        }
        let batch = if chunks.len() == 1 {
            chunks.pop().unwrap()
        } else {
            charge
                .try_grow(retained.saturating_mul(2))
                .map_err(from_datafusion)?;
            let batch = arrow_select::concat::concat_batches(&Arc::new(schema), &chunks)
                .map_err(failure::corrupt)?;
            drop(chunks);
            charge
                .try_resize(batch.get_array_memory_size())
                .map_err(from_datafusion)?;
            batch
        };
        if batch.num_rows() as u64 != range.end - range.start {
            return Err(failure::corrupt("short sparse projection"));
        }

        Ok(batch)
    }

    pub(in crate::query::source) async fn pack_input<'a>(
        &self,
        file: &'a FileScan,
        pack: &crate::format::PatchPack,
    ) -> Result<&'a vortex::file::VortexFile, EngineError> {
        let index = file
            .visibility
            .file()
            .patches()
            .groups()
            .position(|g| g[0].source().0 == pack.source().0)
            .ok_or_else(|| failure::corrupt("unbound patch object"))?;
        let (source, packed_rows) = pack.source();
        let state = &file.footers.packs.get_or_init(|| {
            file.visibility
                .file()
                .patches()
                .groups()
                .map(|_| Default::default())
                .collect()
        })[index];
        state
            .input
            .get_or_try_init(|| async {
                let pool = self.reads.registration.memory();
                if state.footer.cached.get().is_none()
                    && let Some(footer) = self.cache.footer(source, pool)?
                {
                    let _ = state.footer.cached.set(Arc::new(footer));
                }
                let charge = MemoryConsumer::new("patch segments").register(pool);
                let kind = if file.visibility.schema.fields().iter().any(|f| {
                    f.id == pack.field()
                        && matches!(f.logical_type, crate::common::schema::LogicalType::Dynamic)
                }) {
                    ScanInput::DynamicPatch
                } else {
                    ScanInput::Patch
                };
                let opened = self
                    .open_object(kind, source, &state.footer, Arc::new(charge))
                    .await?;
                if opened.row_count() != packed_rows {
                    return Err(failure::corrupt("patch object extent"));
                }
                Ok(opened)
            })
            .await
    }

    async fn member_span(
        &self,
        file: &FileScan,
        pack: &PatchPack,
        span: Range<u64>,
        scratch: &MemoryReservation,
    ) -> Result<(RecordBatch, u64), EngineError> {
        let opened = self.pack_input(file, pack).await?;
        let schema = pack.member_schema();
        let saved = crate::storage::analytics::columns::project(
            opened,
            self.executor.session(),
            schema,
            span,
            None,
            crate::common::config::ANALYTICS_DATA_MAX_BYTES,
        )
        .await?;
        scratch
            .try_grow(saved.get_array_memory_size() + saved.num_rows() * 256)
            .map_err(from_datafusion)?;
        let checkpoint = file
            .visibility
            .directories
            .as_ref()
            .ok_or_else(|| failure::corrupt("missing member directory"))?
            .checkpoint;
        Ok((saved, checkpoint))
    }

    pub(in crate::query::source) async fn leaf_block(
        &self,
        file: &FileScan,
        pack: &PatchPack,
        block: u64,
    ) -> Result<Arc<SparseInput>, EngineError> {
        let Some(path) = pack.member_path() else {
            return Err(failure::corrupt("expected leaf pack"));
        };
        let span = pack
            .span(block)
            .ok_or_else(|| failure::corrupt("missing leaf span"))?;
        let charge = MemoryConsumer::new("member leaf").register(self.reads.registration.memory());
        let (saved, checkpoint) = self.member_span(file, pack, span, &charge).await?;
        let values = pack.decode_leaf(
            &saved,
            block,
            file.visibility.file().data().row_count(),
            checkpoint,
        )?;
        Ok(Arc::new(SparseInput {
            #[cfg(test)]
            cache: self.cache.clone(),
            data: SparseData::Leaf(path.clone(), values),
            variant: None,
            charge,
        }))
    }

    async fn read_members(
        &self,
        file: &FileScan,
        id: u64,
        block: u64,
        scratch: &MemoryReservation,
        rows: &mut member_stream::Rows,
    ) -> Result<(), EngineError> {
        let state = file.visibility.file();
        for pack in state.patches().packs().filter(|p| p.field() == id) {
            let Some(span) = pack.span(block) else {
                continue;
            };
            let (saved, checkpoint) = self.member_span(file, pack, span, scratch).await?;
            pack.decode_members(
                rows,
                &saved,
                block,
                state.data().row_count(),
                checkpoint,
                state.patches().residual_validator(),
            )?;
        }
        Ok(())
    }

    pub(in crate::query::source) async fn member_block(
        &self,
        file: &FileScan,
        id: u64,
        block: u64,
    ) -> Result<Arc<SparseInput>, EngineError> {
        let charge =
            MemoryConsumer::new("member projection").register(self.reads.registration.memory());
        let mut rows = member_stream::Rows::default();
        self.read_members(file, id, block, &charge, &mut rows)
            .await?;
        Ok(Arc::new(SparseInput {
            #[cfg(test)]
            cache: self.cache.clone(),
            data: SparseData::Members(rows),
            variant: None,
            charge,
        }))
    }

    pub(in crate::query::source) async fn block_patch(
        &self,
        file: &FileScan,
        pack: &crate::format::PatchPack,
        block: u64,
        slots: &[ProjectionSlot],
    ) -> Result<Arc<SparseInput>, EngineError> {
        let opened = self.pack_input(file, pack).await?;
        let charge =
            MemoryConsumer::new("patch projection").register(self.reads.registration.memory());
        let range = pack
            .span(block)
            .ok_or_else(|| failure::corrupt("patch span"))?;
        let schema = if pack.stream().selector == crate::format::Selector::Root {
            pack.member_schema()
                .project(&[0, 1])
                .map_err(failure::corrupt)?
        } else {
            crate::storage::analytics::columns::block_schema(
                &file.visibility.schema,
                pack.field(),
                pack.dense(),
            )?
        };
        // The patch owns its layout. Base bounds say nothing about replacements.
        let variant = schema
            .fields()
            .get(1)
            .filter(|field| field.metadata().contains_key("kivodb.variant_encoding"))
            .cloned();
        let (schema, projection) = if let Some(declared) = &variant {
            #[cfg(test)]
            crate::query::dynamic::probe::patch_projection(
                file.visibility.schema.identity(),
                &schema,
            );
            let physical = self
                .schemas
                .arrow
                .to_arrow_schema(opened.dtype())
                .map_err(from_vortex)?;
            let actual = physical
                .field_with_name(declared.name())
                .map_err(failure::corrupt)?;
            let selected = slots
                .iter()
                .filter(|s| file.visibility.slot_field(s) == pack.field())
                .map(|s| match s {
                    ProjectionSlot::Virtual(spec) => Some(spec),
                    ProjectionSlot::Real(_) => None,
                })
                .collect::<Option<Vec<_>>>();
            if let Some(paths) = selected
                && let Some(value) =
                    crate::query::dynamic::projection::Paths::residual(actual, paths)
            {
                let pos = schema.field(0).name().as_str();
                let name = actual.name().as_str();
                let dtype = value.return_dtype(opened.dtype()).map_err(from_vortex)?;
                let field = self
                    .schemas
                    .arrow
                    .to_arrow_field(name, &dtype)
                    .map_err(from_vortex)?;
                let field = field.clone().with_data_type(
                    crate::query::dynamic::projection::variant_physical_type(field.data_type()),
                );
                let expr =
                    vortex::expr::pack([(pos, col(pos)), (name, value)], Nullability::NonNullable);
                #[cfg(test)]
                crate::query::dynamic::probe::physical_projection(
                    file.visibility.schema.identity(),
                    &expr,
                );
                (
                    Schema::new(vec![schema.field(0).clone(), field]),
                    Some(expr),
                )
            } else {
                (
                    shredding::file_schema(&Arc::new(schema), &physical)
                        .as_ref()
                        .clone(),
                    None,
                )
            }
        } else {
            (schema, None)
        };
        let batch = self
            .read_patch_span(opened, schema, projection, range, &charge)
            .await?;
        charge
            .try_grow(batch.num_rows() * 8 + 512)
            .map_err(from_datafusion)?;
        #[cfg(test)]
        crate::query::dynamic::probe::fixed_projection(
            file.visibility.schema.identity(),
            batch.num_rows(),
        );
        let data = crate::storage::analytics::columns::block_values(
            &batch,
            block,
            file.visibility.file().data().row_count(),
            pack.dense(),
        )?;
        Ok(Arc::new(SparseInput {
            #[cfg(test)]
            cache: self.cache.clone(),
            data: SparseData::Column(data),
            variant,
            charge,
        }))
    }
}

#[derive(Default)]
pub(in crate::query::source) struct Persisted {
    members: std::collections::BTreeMap<u64, crate::storage::analytics::member_stream::Rows>,
    blocks: Vec<(u64, Arc<SparseInput>)>,
    start: u64,
    selected: Option<StrictSortedBuffer<u64>>,
    fixed: Option<RecordBatch>,
    dynamic: Option<Arc<SparseInput>>,
}

// Range tasks can return chunks out of order. Cache a dense projection in the
// original domain, or gather only the current sparse chunk in physical order.
pub(super) struct Projection {
    fields: BTreeSet<u64>,
    slots: Vec<ProjectionSlot>,
    file: FileScan,
    range: Range<u64>,
    fixed: Option<Schema>,
    dynamic: bool,
    charge: Arc<MemoryReservation>,
    data: Persisted,
}

impl BaseScan {
    pub(super) fn persisted(
        &self,
        file: &FileScan,
        builds: &[OutputBuild],
        slots: &[crate::query::access::ProjectionSlot],
        range: Range<u64>,
        exact: Option<&Selection>,
        charge: Arc<MemoryReservation>,
    ) -> Result<Projection, EngineError> {
        let ids = builds
            .iter()
            .filter_map(|build| {
                if let OutputBuild::Dense(id, _) = build {
                    Some(*id)
                } else {
                    None
                }
            })
            .collect::<BTreeSet<_>>();
        let fixed = if ids.is_empty() {
            None
        } else {
            Some(fixed_schema(
                &file.visibility.schema,
                &ids.into_iter().collect::<Vec<_>>(),
            )?)
        };
        Ok(Projection {
            slots: slots.to_vec(),
            fields: slots
                .iter()
                .map(|s| file.visibility.slot_field(s))
                .collect(),
            file: file.clone(),
            fixed,
            dynamic: builds.iter().any(|b| matches!(b, OutputBuild::Sparse(..))),
            charge,
            data: Persisted {
                start: range.start,
                selected: match exact {
                    Some(Selection::IncludeByIndex(ids)) => Some(ids.clone()),
                    _ => None,
                },
                ..Default::default()
            },
            range,
        })
    }
}

fn sparse_indices(ids: &[u64]) -> Result<StrictSortedBuffer<u64>, EngineError> {
    let mut sorted = ids.to_vec();
    if !ids.is_sorted() {
        sorted.sort_unstable();
    }
    StrictSortedBuffer::try_new(Buffer::from(sorted)).map_err(failure::corrupt)
}

impl BaseScan {
    pub(super) fn project_batches(
        self,
        projection: Projection,
        batches: SendableRecordBatchStream,
        ordinal: Option<usize>,
        selective: bool,
        map: impl Fn(RecordBatch, &Persisted) -> datafusion::error::Result<RecordBatch> + Send + 'static,
    ) -> impl futures_util::Stream<Item = datafusion::error::Result<RecordBatch>> + Send {
        stream::try_unfold(
            (batches, self, projection, map),
            move |(mut batches, base, mut projection, map)| async move {
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(|error| to_datafusion(from_datafusion(error)))?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let scratch = projection.charge.new_empty();
                    let transient = base
                        .load_patches(&mut projection, &batch, ordinal, selective, &scratch)
                        .await
                        .map_err(to_datafusion)?;
                    let result = map(batch, &projection.data)?;
                    if transient {
                        projection.data.fixed = None;
                        projection.data.selected = None;
                    }
                    return Ok(Some((result, (batches, base, projection, map))));
                }
                Ok(None)
            },
        )
    }

    async fn load_patches(
        &self,
        projection: &mut Projection,
        batch: &RecordBatch,
        ordinal: Option<usize>,
        selective: bool,
        scratch: &MemoryReservation,
    ) -> Result<bool, EngineError> {
        let registration = &self.reads.registration;
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        let session = self.executor.session();
        projection.data.blocks.clear();
        projection.data.members.clear();
        if let Some(i) = ordinal
            && projection
                .file
                .visibility
                .file()
                .patches()
                .packs()
                .next()
                .is_some()
        {
            let ids = batch
                .column(i)
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| failure::corrupt("patch ordinal"))?;
            if ids.null_count() != 0 || ids.values().iter().any(|n| !projection.range.contains(n)) {
                return Err(failure::corrupt("patch ordinal range"));
            }
            scratch
                .try_grow(ids.len().saturating_mul(32))
                .map_err(from_datafusion)?;
            let blocks = ids
                .values()
                .iter()
                .map(|n| n / crate::format::PATCH_ROWS)
                .collect::<BTreeSet<_>>();
            for id in &projection.fields {
                for &block in &blocks {
                    let visibility = &projection.file.visibility;
                    if super::needs_members(visibility, *id, &(block..block + 1)) {
                        if projection.slots.iter().any(|s| {
                            matches!(s, ProjectionSlot::Real(_)) && visibility.slot_field(s) == *id
                        }) {
                            self.read_members(
                                &projection.file,
                                *id,
                                block,
                                scratch,
                                projection.data.members.entry(*id).or_default(),
                            )
                            .await?;
                        }
                        for pack in visibility
                            .file()
                            .patches()
                            .packs()
                            .filter(|p| p.field() == *id && p.span(block).is_some())
                        {
                            if let Some(path) = pack.member_path()
                                && projection.slots.iter().any(|s| {
                                    visibility.slot_field(s) == *id && s.matches_member(path)
                                })
                            {
                                let leaf = self.leaf_block(&projection.file, pack, block).await?;
                                projection.data.blocks.push((*id, leaf));
                            }
                        }
                        continue;
                    }
                    if let Some((pack, _)) = projection
                        .file
                        .visibility
                        .file()
                        .patches()
                        .block(*id, block)
                    {
                        let input = self
                            .block_patch(&projection.file, pack, block, &projection.slots)
                            .await?;
                        projection.data.blocks.push((*id, input));
                    }
                }
            }
        }
        if projection.dynamic && projection.data.dynamic.is_none() {
            projection.data.dynamic = Some(self.sparse_input(&projection.file).await?.clone());
        }
        let Some(schema) = &projection.fixed else {
            return Ok(false);
        };
        if projection.data.fixed.is_some() {
            return Ok(false);
        }
        let ids = batch
            .column(ordinal.expect("dense ordinals"))
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| failure::corrupt("dense ordinal type"))?;
        if ids.null_count() != 0 || ids.values().iter().any(|id| !projection.range.contains(id)) {
            return Err(failure::corrupt("dense ordinal outside range"));
        }
        let transient = projection.data.selected.is_none()
            && selective
            && (ids.len() as u64).saturating_mul(4) < projection.range.end - projection.range.start;
        if transient {
            scratch
                .try_grow(ids.len().saturating_mul(16))
                .map_err(from_datafusion)?;
            projection.data.selected = Some(sparse_indices(ids.values())?);
        }
        let opened = self.open_fixed(&projection.file).await?;
        let data = crate::storage::analytics::columns::project(
            opened,
            session,
            schema.clone(),
            projection.range.clone(),
            projection.data.selected.as_ref(),
            crate::common::config::ANALYTICS_DATA_MAX_BYTES,
        )
        .await?;
        // Output slices can retain projected buffers after this chunk.
        projection
            .charge
            .try_grow(data.get_array_memory_size())
            .map_err(from_datafusion)?;
        #[cfg(test)]
        crate::query::dynamic::probe::fixed_projection(
            projection.file.visibility.schema.identity(),
            data.num_rows(),
        );
        projection.data.fixed = Some(data);
        Ok(transient)
    }
}

fn output(
    values: ArrayRef,
    path: Option<&VirtualDynamicColumn>,
    target: &Field,
) -> Result<ArrayRef, EngineError> {
    let values = match path {
        Some(spec) => dynamic_extract::extract_from_unshredded(&values, spec)?,
        None => values,
    };
    if values.data_type() == target.data_type() {
        Ok(values)
    } else {
        arrow_cast::cast(&values, target.data_type()).map_err(failure::corrupt)
    }
}

impl Persisted {
    pub(super) fn apply_blocks(
        &self,
        visibility: &crate::query::source::FileVisibility,
        slots: &[crate::query::access::ProjectionSlot],
        batch: RecordBatch,
        ids: &[u64],
    ) -> Result<RecordBatch, EngineError> {
        if (self.members.is_empty() && self.blocks.is_empty()) || ids.is_empty() {
            return Ok(batch);
        }
        let mut arrays = batch.columns().to_vec();
        for (slot, a) in slots.iter().zip(&mut arrays) {
            if matches!(slot, ProjectionSlot::Real(_))
                && let Some(m) = self.members.get(&visibility.slot_field(slot))
            {
                *a = m.apply(a.clone(), ids)?;
            }
            for (id, values) in &self.blocks {
                if *id == visibility.slot_field(slot)
                    && !matches!(&values.data, SparseData::Leaf(path, _) if !slot.matches_member(path))
                {
                    let work = values.charge.new_empty();
                    *a = values.overlay(
                        a.clone(),
                        0..visibility.file().data().row_count(),
                        ids.iter().copied(),
                        slot,
                        &work,
                    )?;
                }
            }
        }
        RecordBatch::try_new(batch.schema(), arrays).map_err(failure::corrupt)
    }

    pub(in crate::query::source) fn dense(
        &self,
        id: u64,
        path: Option<&VirtualDynamicColumn>,
        ids: Option<&ArrayRef>,
        target: &Field,
    ) -> Result<ArrayRef, EngineError> {
        let ids = ids
            .expect("override plan has row indices")
            .as_primitive::<UInt64Type>();
        let array = self
            .fixed
            .as_ref()
            .and_then(|b| b.column_by_name(&format!("f_{id}")))
            .ok_or_else(|| failure::corrupt("dense field"))?;
        let local = if let Some(selected) = &self.selected {
            let first = ids
                .values()
                .first()
                .map_or(0, |n| selected.partition_point(|i| i < n));
            if selected.get(first..first + ids.len()) == Some(ids.values().as_ref()) {
                return output(array.slice(first, ids.len()), path, target);
            }
            let positions = ids
                .values()
                .iter()
                .map(|id| {
                    selected
                        .binary_search(id)
                        .map(|pos| pos as u64)
                        .map_err(|_| failure::corrupt("missing dense ordinal"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            UInt64Array::from(positions)
        } else {
            UInt64Array::from_iter_values(ids.values().iter().map(|n| n - self.start))
        };
        output(
            arrow_select::take::take(array, &local, None).map_err(failure::corrupt)?,
            path,
            target,
        )
    }

    pub(in crate::query::source) fn sparse(
        &self,
        raw: &ArrayRef,
        source: &Field,
        path: Option<&VirtualDynamicColumn>,
        ids: Option<&ArrayRef>,
        target: &Field,
    ) -> Result<ArrayRef, EngineError> {
        let ids = ids
            .expect("override plan has row indices")
            .as_primitive::<UInt64Type>();
        let decoded =
            crate::storage::shredding::decode(raw.clone(), source).map_err(failure::corrupt)?;
        let SparseData::Column(data) = &self.dynamic.as_ref().expect("sparse column").data else {
            return Err(failure::corrupt("unexpected sparse stream"));
        };
        let values = data.apply(decoded, ids.values())?;
        output(values, path, target)
    }
}

#[test]
fn filtered_range_uses_physical_dense_positions() {
    use arrow_schema::{DataType, Schema};
    let field = Field::new("f_7", DataType::UInt64, false);
    let fixed = RecordBatch::try_new(
        Arc::new(Schema::new(vec![field.clone()])),
        vec![Arc::new(UInt64Array::from_iter_values(100..110))],
    )
    .unwrap();
    let dense = Persisted {
        start: 100,
        fixed: Some(fixed),
        ..Default::default()
    };
    // Visibility includes 100, 103, 105, 107. A pushed predicate removes 103.
    let ids: ArrayRef = Arc::new(UInt64Array::from(vec![100, 105, 107]));
    assert_eq!(
        dense.dense(7, None, Some(&ids), &field).unwrap().as_ref(),
        ids.as_ref()
    );
}

#[test]
fn sparse_chunks_restore_original_order() {
    use arrow_schema::DataType;
    let field = Field::new("f_7", DataType::UInt64, false);
    for values in [vec![16383], vec![70, 1, 22], vec![6, 8]] {
        let selected = sparse_indices(&values).unwrap();
        let fixed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field.clone()])),
            vec![Arc::new(UInt64Array::from_iter_values(
                selected.iter().copied(),
            ))],
        )
        .unwrap();
        let dense = Persisted {
            selected: Some(selected),
            fixed: Some(fixed),
            ..Default::default()
        };
        let ids: ArrayRef = Arc::new(UInt64Array::from(values));
        assert_eq!(
            dense.dense(7, None, Some(&ids), &field).unwrap().as_ref(),
            ids.as_ref()
        );
    }
}
