//! Apply the captured generation after physical cache access and before predicates.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::source::{
    ArrowSessionExt, BaseScan, FileScan, FileVisibility, PreparedRows, ProjectionSlot,
    RecordBatchOptions, RecordBatchStreamAdapter, ScanOptions, SendableRecordBatchStream,
    StreamExt, TASK_SPLITS, TaskContext, VisibleFileSource, VortexDataSource, batch_filter,
    build_virtual_arrow_schema, build_virtual_vortex_plan, conform, dynamic_extract,
    from_datafusion, from_vortex, materialize_virtual_batch, to_datafusion,
};

impl FileVisibility {
    fn slot_field(&self, slot: &ProjectionSlot) -> crate::common::schema::FieldId {
        let i = match slot {
            ProjectionSlot::Real(i) => *i,
            ProjectionSlot::Virtual(v) => v.source_index,
        };
        self.schema.fields()[i].id
    }

    pub(in crate::query::source) fn assigned(&self, slot: &ProjectionSlot) -> bool {
        self.field_assigned(self.slot_field(slot))
    }

    fn has_runtime_update(&self, slot: &ProjectionSlot) -> bool {
        self.updates.touches(&self.container, self.slot_field(slot))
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
            ProjectionSlot::Virtual(v) => self.updates.overlay_with(
                self.schema.fields()[v.source_index].id,
                &self.container,
                array,
                rows,
                Some(&|values| dynamic_extract::extract_from_unshredded(values, v)),
            ),
        }
    }

    pub(in crate::query::source) fn assign_batch(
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
        let inferred = self
            .executor
            .session()
            .arrow()
            .to_arrow_schema(opened.dtype())
            .map_err(from_vortex)?;
        let path_filter = options.pushdown.path_filter(&file.visibility);
        let assigned = options
            .projection
            .slots_or_all(options.stored.fields().len())
            .iter()
            .any(|slot| file.visibility.assigned(slot));
        if !assigned && !options.projection.has_virtuals() {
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
            let adapter = adapter
                .repartitioned(TASK_SPLITS, 0, None)
                .map_err(from_datafusion)?
                .ok_or_else(|| EngineError::ComponentFailed {
                    component: "query file scan",
                    reason: "the Vortex adapter rejected its split bound".into(),
                })?;
            let batches = adapter.open(0, context).map_err(from_datafusion)?;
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
        let plan = build_virtual_vortex_plan(&slots, options.stored, &inferred, &file.visibility)?;
        let persisted = self.persisted(
            file,
            &plan.output_builds,
            rows.clone(),
            ordered.then_some(&selection),
            charge,
        )?;
        let selective = path_filter.is_some()
            || matches!(
                &selection,
                vortex::scan::selection::Selection::IncludeByIndex(_)
            );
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
        let residual = applied.residual_for(output).map_err(from_datafusion)?;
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
        let adapter = adapter
            .repartitioned(TASK_SPLITS, 0, None)
            .map_err(from_datafusion)?
            .ok_or_else(|| EngineError::ComponentFailed {
                component: "query file scan",
                reason: "the Vortex adapter rejected its split bound".into(),
            })?;
        let batches = adapter.open(0, context).map_err(from_datafusion)?;
        let schema = output.clone();
        let output_builds = plan.output_builds;
        let visibility = file.visibility.clone();
        #[cfg(test)]
        let history = file.visibility.schema.identity().clone();
        let batches = self.clone().project_batches(
            persisted,
            batches,
            plan.ordinal,
            selective || applied.pushed,
            move |batch, persisted| {
                if schema.fields().is_empty() {
                    return RecordBatch::try_new_with_options(
                        schema.clone(),
                        Vec::new(),
                        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                    )
                    .map_err(Into::into);
                }
                let ordinals = plan.ordinal.map(|i| batch.column(i).clone());
                let batch = materialize_virtual_batch(
                    &batch,
                    &output_builds,
                    persisted,
                    ordinals.as_ref(),
                    &schema,
                    #[cfg(test)]
                    &history,
                )
                .map_err(to_datafusion)?;
                let batch = if let Some(ids) = ordinals {
                    let ids = ids
                        .as_any()
                        .downcast_ref::<arrow_array::UInt64Array>()
                        .ok_or_else(|| to_datafusion(failure::corrupt("Vortex ordinal type")))?;
                    visibility
                        .assign_batch(batch, &slots, ids.values())
                        .map_err(to_datafusion)?
                } else {
                    batch
                };
                match &residual {
                    Some(predicate) => batch_filter(&batch, predicate),
                    None => Ok(batch),
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output.clone(),
            batches,
        )))
    }
}
