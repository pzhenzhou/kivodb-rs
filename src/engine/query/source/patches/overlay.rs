//! Apply the captured generation after physical cache access and before predicates.
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_select::filter::FilterBuilder;
use datafusion::physical_expr::{PhysicalExpr, utils};

use super::columns::Persisted;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::source::filter::predicate_mask;
use crate::query::source::{
    ArrowSessionExt, BaseScan, FileScan, FileVisibility, OutputBuild, PreparedRows, ProjectionSlot,
    RecordBatchOptions, RecordBatchStreamAdapter, ScanOptions, SendableRecordBatchStream,
    StreamExt, TaskContext, VisibleFileSource, VortexDataSource, batch_filter,
    build_virtual_arrow_schema, build_virtual_vortex_plan, conform, dynamic_extract,
    from_datafusion, from_vortex, materialize_virtual_batch, open_adapter, to_datafusion,
};

impl FileVisibility {
    fn has_runtime_update(&self, slot: &ProjectionSlot) -> bool {
        self.patched(slot) && self.updates.touches(&self.container, self.slot_field(slot))
    }

    pub(in crate::query::source) fn replace_range(
        &self,
        slot: &ProjectionSlot,
        base: ArrayRef,
        rows: std::ops::Range<u64>,
    ) -> Result<ArrayRef, EngineError> {
        match slot {
            ProjectionSlot::Real(i) => {
                self.updates
                    .overlay_range(self.schema.fields()[*i].id, &self.container, base, rows)
            }
            ProjectionSlot::Virtual(_) => self.replace(slot, base, rows),
        }
    }

    pub(in crate::query::source) fn replace(
        &self,
        slot: &ProjectionSlot,
        array: ArrayRef,
        rows: impl Iterator<Item = u64>,
    ) -> Result<ArrayRef, EngineError> {
        #[cfg(test)]
        if self.has_runtime_update(slot) {
            crate::query::dynamic::probe::runtime_overlay(self.schema.identity());
        }
        match slot {
            ProjectionSlot::Real(i) => {
                self.updates
                    .overlay(self.schema.fields()[*i].id, &self.container, array, rows)
            }
            ProjectionSlot::Virtual(v) => dynamic_extract::overlay_virtual(
                &self.updates,
                self.schema.fields()[v.source_index].id,
                &self.container,
                array,
                rows,
                v,
            )
            .map(|(array, _)| array),
        }
    }

    pub(in crate::query::source) fn apply_patches(
        &self,
        batch: RecordBatch,
        slots: &[ProjectionSlot],
        ids: &[u64],
    ) -> Result<RecordBatch, EngineError> {
        if !slots.iter().any(|s| self.has_runtime_update(s)) {
            return Ok(batch);
        }
        let columns = slots
            .iter()
            .zip(batch.columns())
            .map(|(slot, array)| {
                if self.has_runtime_update(slot) {
                    self.replace(slot, array.clone(), ids.iter().copied())
                } else {
                    Ok(array.clone())
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(batch.schema(), columns).map_err(failure::corrupt)
    }
}

impl BaseScan {
    pub(in crate::query::source) async fn project_inner(
        &self,
        file: &FileScan,
        prepared: PreparedRows,
        options: ScanOptions<'_>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let PreparedRows {
            ordered,
            opened,
            selection,
            rows,
            charge,
        } = prepared;
        let single_output =
            ordered || rows.start != 0 || rows.end != file.visibility.file().data().row_count();
        let inferred = self
            .executor
            .session()
            .arrow()
            .to_arrow_schema(opened.dtype())
            .map_err(from_vortex)?;
        let path_filter = options.pushdown.path_filter(&file.visibility);
        let patched = options
            .projection
            .slots_or_all(options.stored.fields().len())
            .iter()
            .any(|slot| file.visibility.patched(slot));
        if !patched && !options.projection.has_virtuals() {
            let projection =
                options
                    .projection
                    .path_projection(options.stored, &inferred, &file.visibility);
            let dtype = projection
                .as_ref()
                .map(|p| p.return_dtype(opened.dtype()))
                .transpose()
                .map_err(from_vortex)?;
            let inferred = match &dtype {
                Some(dtype) => self
                    .executor
                    .session()
                    .arrow()
                    .to_arrow_schema(dtype)
                    .map_err(from_vortex)?,
                None => inferred,
            };
            let stored = crate::storage::shredding::file_schema(options.stored, &inferred);
            let output = options.output;
            #[cfg(test)]
            crate::query::dynamic::probe::record(
                file.visibility.schema.identity(),
                file.visibility.file().data().file_id(),
                projection.as_ref(),
                path_filter.is_some(),
            );
            let source = Arc::new(VisibleFileSource {
                ordered,
                #[cfg(test)]
                history: Some(file.visibility.schema.identity().clone()),
                path_filter,
                projection,
                dtype,
                inner: opened.data_source().map_err(from_vortex)?,
                selection,
                row_range: rows,
            });
            let adapter = VortexDataSource::builder(source, self.executor.session().clone())
                .with_arrow_schema(stored)
                .with_some_projection(options.projection.for_file(file.visibility.file()))
                .build()
                .await
                .map_err(from_vortex)?;
            let applied = options
                .pushdown
                .apply_visible(
                    Arc::new(adapter),
                    context.session_config().options(),
                    Some(&file.visibility),
                )
                .map_err(from_datafusion)?;
            let residual = applied.residual_for(output).map_err(from_datafusion)?;
            let adapter = applied.source;
            let adapter =
                match options.fetch.filter(|_| residual.is_none()) {
                    Some(fetch) => adapter.with_fetch(Some(fetch)).ok_or_else(|| {
                        EngineError::ComponentFailed {
                            component: "query file scan",
                            reason: "the Vortex adapter rejected its fetch bound".into(),
                        }
                    })?,
                    None => adapter,
                };
            let batches = open_adapter(adapter.as_ref(), context, single_output)?;
            let schema = output.clone();
            #[cfg(test)]
            let history = file.visibility.schema.identity().clone();
            let batches = batches.map(move |batch| {
                let _charge = &charge;
                // Classify file errors before the PK or scan stream reaches SQL evaluation.
                let batch = batch.map_err(|error| to_datafusion(from_datafusion(error)))?;
                if schema.fields().is_empty() {
                    return RecordBatch::try_new_with_options(
                        schema.clone(),
                        Vec::new(),
                        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                    )
                    .map_err(Into::into);
                }
                #[cfg(test)]
                for (column, field) in batch.columns().iter().zip(schema.fields()) {
                    if crate::storage::shredding::is_shredded(field, column.data_type()) {
                        crate::query::dynamic::probe::record_unshred(&history);
                    }
                }
                let batch =
                    conform::conform(batch.columns().to_vec(), &schema).map_err(to_datafusion)?;
                match &residual {
                    Some(predicate) => batch_filter(&batch, predicate),
                    None => Ok(batch),
                }
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                output.clone(),
                batches,
            )));
        }

        // Virtual Dynamic projection: emit complete-shredded paths directly from Vortex
        // as native typed Arrow columns without calling `unshred_variant`.
        let slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        let physical = slots
            .iter()
            .map(|s| match s {
                ProjectionSlot::Virtual(v) if super::needs_document(&file.visibility, s, &rows) => {
                    ProjectionSlot::Real(v.source_index)
                }
                _ => s.clone(),
            })
            .collect::<Vec<_>>();
        let plan =
            build_virtual_vortex_plan(&physical, options.stored, &inferred, &file.visibility)?;
        let persisted = self.persisted(
            file,
            &plan.output_builds,
            &physical,
            rows.clone(),
            ordered.then_some(&selection),
            charge,
        )?;
        let selective = path_filter.is_some()
            || matches!(
                &selection,
                vortex::scan::selection::Selection::IncludeByIndex(_)
            );
        let projected_rows = rows.clone();
        let projection = Some(plan.pack_expr);
        let dtype = projection
            .as_ref()
            .map(|p| p.return_dtype(opened.dtype()))
            .transpose()
            .map_err(from_vortex)?;
        let projected_inferred = match &dtype {
            Some(dtype) => self
                .executor
                .session()
                .arrow()
                .to_arrow_schema(dtype)
                .map_err(from_vortex)?,
            None => inferred,
        };
        let stored = build_virtual_arrow_schema(
            options.stored,
            &projected_inferred,
            &plan.appended_arrow_overrides,
        );
        let output = options.output;
        #[cfg(test)]
        crate::query::dynamic::probe::record(
            file.visibility.schema.identity(),
            file.visibility.file().data().file_id(),
            projection.as_ref(),
            path_filter.is_some(),
        );
        let source = Arc::new(VisibleFileSource {
            ordered,
            #[cfg(test)]
            history: Some(file.visibility.schema.identity().clone()),
            path_filter,
            projection,
            dtype,
            inner: opened.data_source().map_err(from_vortex)?,
            selection,
            row_range: rows,
        });
        let adapter = VortexDataSource::builder(source, self.executor.session().clone())
            .with_arrow_schema(stored)
            .with_some_projection(Some(plan.vortex_projection))
            .build()
            .await
            .map_err(from_vortex)?;
        let applied = options
            .pushdown
            .apply_visible(
                Arc::new(adapter),
                context.session_config().options(),
                Some(&file.visibility),
            )
            .map_err(from_datafusion)?;
        let mut residual = applied.residual_for(output).map_err(from_datafusion)?;
        let adapter = applied.source;
        let adapter = match options.fetch.filter(|_| residual.is_none()) {
            Some(fetch) => {
                adapter
                    .with_fetch(Some(fetch))
                    .ok_or_else(|| EngineError::ComponentFailed {
                        component: "query file scan",
                        reason: "the Vortex adapter rejected its fetch bound".into(),
                    })?
            }
            None => adapter,
        };
        let batches = open_adapter(adapter.as_ref(), context, single_output)?;
        let schema = output.clone();
        let visibility = file.visibility.clone();
        let (early, late) = OutputGroup::split(&schema, slots, plan.output_builds, &mut residual)
            .map_err(from_datafusion)?;
        let batches = self.clone().project_batches(
            persisted,
            batches,
            plan.ordinal,
            selective || applied.pushed,
            move |batch, persisted| {
                let first = early.evaluate(
                    &batch,
                    plan.ordinal,
                    persisted,
                    &visibility,
                    &projected_rows,
                )?;
                let Some(predicate) = &residual else {
                    return Ok(first);
                };
                let Some(late) = &late else {
                    return batch_filter(&first, predicate);
                };

                // The predicate sees final real and virtual columns after persisted and live
                // overlays. Select physical roots and their original row IDs together.
                let mask = predicate_mask(predicate, &first).map_err(to_datafusion)?;
                if mask.count_set_bits() == 0 {
                    return Ok(RecordBatch::new_empty(schema.clone()));
                }
                let keep = FilterBuilder::new(&BooleanArray::new(mask, None))
                    .optimize()
                    .build();
                let first = keep.filter_record_batch(&first)?;
                let selected = keep.filter_record_batch(&batch)?;
                #[cfg(test)]
                crate::query::dynamic::probe::residual_rows(
                    visibility.schema.identity(),
                    selected.num_rows(),
                );
                let last = late.evaluate(
                    &selected,
                    plan.ordinal,
                    persisted,
                    &visibility,
                    &projected_rows,
                )?;
                late.combine(&schema, &first, &last)
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output.clone(),
            batches,
        )))
    }
}

// Partition once per file. With no JSON residual the original projection is
// materialized in a single pass.
struct OutputGroup {
    schema: SchemaRef,
    slots: Vec<ProjectionSlot>,
    builds: Vec<OutputBuild>,
    positions: Vec<usize>,
}

impl OutputGroup {
    fn split(
        schema: &SchemaRef,
        slots: Vec<ProjectionSlot>,
        builds: Vec<OutputBuild>,
        residual: &mut Option<Arc<dyn PhysicalExpr>>,
    ) -> datafusion::error::Result<(Self, Option<Self>)> {
        let mut early = Self {
            schema: schema.clone(),
            slots,
            builds,
            positions: Vec::new(),
        };
        let is_json =
            |slot: &ProjectionSlot| matches!(slot, ProjectionSlot::Virtual(v) if v.json_root());
        if residual.is_none() || !early.slots.iter().any(is_json) {
            return Ok((early, None));
        }
        let mut late = Self {
            schema: schema.clone(),
            slots: Vec::new(),
            builds: Vec::new(),
            positions: Vec::new(),
        };
        let slots = std::mem::take(&mut early.slots);
        let builds = std::mem::take(&mut early.builds);
        for (i, (slot, build)) in slots.into_iter().zip(builds).enumerate() {
            let target = if is_json(&slot) {
                &mut late
            } else {
                &mut early
            };
            target.positions.push(i);
            target.slots.push(slot);
            target.builds.push(build);
        }
        early.schema = Arc::new(schema.project(&early.positions)?);
        late.schema = Arc::new(schema.project(&late.positions)?);
        *residual = residual
            .take()
            .map(|expr| utils::reassign_expr_columns(expr, &early.schema))
            .transpose()?;
        Ok((early, Some(late)))
    }

    fn combine(
        &self,
        schema: &SchemaRef,
        first: &RecordBatch,
        last: &RecordBatch,
    ) -> datafusion::error::Result<RecordBatch> {
        let mut left = first.columns().iter();
        let mut right = last.columns().iter();
        let mut deferred = self.positions.iter().copied().peekable();
        let columns = (0..schema.fields().len())
            .map(|i| {
                if deferred.next_if_eq(&i).is_some() {
                    right.next()
                } else {
                    left.next()
                }
                .expect("partitioned output slot")
                .clone()
            })
            .collect();
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    fn evaluate(
        &self,
        batch: &RecordBatch,
        ordinal: Option<usize>,
        persisted: &Persisted,
        visibility: &FileVisibility,
        rows: &std::ops::Range<u64>,
    ) -> datafusion::error::Result<RecordBatch> {
        if self.schema.fields().is_empty() {
            return RecordBatch::try_new_with_options(
                self.schema.clone(),
                Vec::new(),
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .map_err(Into::into);
        }
        let ordinals = ordinal.map(|i| batch.column(i));
        let mut fields = self.schema.fields().to_vec();
        let mut slots = self.slots.clone();
        for (i, slot) in self.slots.iter().enumerate() {
            if let ProjectionSlot::Virtual(v) = slot
                && super::needs_document(visibility, slot, rows)
            {
                slots[i] = ProjectionSlot::Real(v.source_index);
                fields[i] = Arc::new(crate::storage::variant_field(&v.name, true));
            }
        }
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let batch = materialize_virtual_batch(
            batch,
            &self.builds,
            persisted,
            ordinals,
            &schema,
            #[cfg(test)]
            visibility.schema.identity(),
        )
        .map_err(to_datafusion)?;
        let Some(ids) = ordinals else {
            return Ok(batch);
        };
        let ids = ids
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| to_datafusion(failure::corrupt("Vortex ordinal type")))?;
        let batch = persisted
            .apply_blocks(visibility, &slots, batch, ids.values())
            .map_err(to_datafusion)?;
        let batch = visibility
            .apply_patches(batch, &slots, ids.values())
            .map_err(to_datafusion)?;
        let mut columns = batch.columns().to_vec();
        for (i, slot) in self.slots.iter().enumerate() {
            if let ProjectionSlot::Virtual(v) = slot
                && slots[i] != *slot
            {
                columns[i] = dynamic_extract::extract_from_unshredded(&columns[i], v)
                    .map_err(to_datafusion)?;
            }
        }
        conform::conform(columns, &self.schema).map_err(to_datafusion)
    }
}
