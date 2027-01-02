//! Prepare descriptor replacements on the compaction worker. Projection may
//! borrow verified segments. Only the query owner can admit cache entries.
use super::*;
use crate::checkpoint::compaction::catalog::Entry;
use crate::common::schema::TableDef;
use crate::write::table_core::check_compaction_enabled;

pub(super) fn remember_widths(
    schema: &TableDef,
    rows: u64,
    outputs: &Outputs,
    plan: &mut Replacement,
    remaining: &mut u64,
) -> Result<(), EngineError> {
    let Some(fixed) = outputs.get(&Domain::Fixed) else {
        return Ok(());
    };
    for (&(id, dense), blocks) in fixed {
        if dense {
            continue;
        }
        let field = schema
            .fields()
            .iter()
            .find(|f| f.id == id)
            .ok_or_else(|| corrupt("patch field"))?;
        for (&block, batch) in blocks {
            let values = batch.column(1);
            if values.data_type().primitive_width().is_some()
                || matches!(values.data_type(), arrow_schema::DataType::Boolean)
            {
                continue;
            }
            let width = (rows - u64::from(block) * PATCH_ROWS).min(PATCH_ROWS);
            debit(remaining, size_of::<((u64, u32), bool)>() as u64)?;
            plan.widths.insert(
                (id, block),
                prefer_dense(values, width as usize, field.nullable),
            );
        }
    }
    Ok(())
}

pub(in crate::write::checkpoint_build) async fn maintain<S: DataObjects>(
    table: &Table,
    view: &ReadView,
    writer: &Arc<FileWriter<S>>,
    cfg: &CheckpointConfig,
    deadline: Instant,
    inputs: &[Arc<Entry>],
) -> Result<Changes, EngineError> {
    let files = view
        .directories()
        .and_then(|d| d.files.as_ref())
        .ok_or_else(|| corrupt("ordinal file directory"))?;
    let builder = Builder {
        view,
        writer,
        reader: Reader {
            objects: writer.objects(),
            schema: view.schema().clone(),
            format: view
                .history_format()
                .ok_or_else(|| corrupt("ordinal history"))?
                .clone(),
            selection_cache: Some(table.service.queries.read_cache()),
        }
        .object_reader(),
        budget: cfg.analytics_materialize_bytes() / 2,
        defer: false,
        deadline,
    };
    let mut result = Changes::new();
    for input in inputs {
        tokio::task::yield_now().await;
        check_compaction_enabled(table)?;
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "ordinal maintenance",
            });
        }
        let pos = files
            .directory
            .position(input.key.file_id())
            .ok_or(EngineError::CompactionNoBenefit)?;
        let entry = files
            .directory
            .stored(pos.shard)
            .map_err(format_error)?
            .shard
            .entry(&files.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
        if entry.patches != *input.state.patches() || &entry.file != input.state.data() {
            return Err(EngineError::CompactionNoBenefit);
        }
        let debt = input
            .ordinal
            .get()
            .ok_or_else(|| corrupt("missing ordinal classification"))?;
        match builder.repack(&entry, debt).await {
            Ok(Some(change)) => {
                result.insert(input.key.clone(), change);
            }
            Ok(None)
            | Err(EngineError::ResourceExhausted {
                resource:
                    "column patch workspace"
                    | "analytics encoding shape"
                    | "flat Vortex encoding"
                    | "single analytics row"
                    | "analytics file limit"
                    | "data file footer",
            })
            | Err(EngineError::CheckpointCapacity {
                resource: "override projection" | "analytics range",
                ..
            }) => debt.block(),
            Err(e) => return Err(e),
        }
    }
    if result.is_empty() {
        return Err(EngineError::CompactionNoBenefit);
    }
    Ok(result)
}

impl<S: DataObjects> Builder<'_, S> {
    async fn repack(
        &self,
        entry: &zonemap::Entry,
        debt: &crate::checkpoint::compaction::ordinal::Debt,
    ) -> Result<Option<Replacement>, EngineError> {
        let mut remaining = self.budget;
        let mut outputs = Outputs::new();
        let def = self.view.schema();
        let rows = entry.file.row_count();
        for span in debt.promotions() {
            let id = span.field;
            let block = u64::from(span.block);
            let origin = block * PATCH_ROWS;
            let end = rows.min(origin + PATCH_ROWS);
            let width = (end - origin) as usize;
            let (pack, _) = entry
                .patches
                .block(id, block)
                .ok_or_else(|| corrupt("missing ordinal span"))?;
            let field = def
                .fields()
                .iter()
                .find(|f| f.id == id)
                .ok_or_else(|| corrupt("ordinal field"))?;
            if pack.dense() || Domain::of(field) != Domain::Fixed {
                return Err(corrupt("invalid promotion"));
            }
            let sparse =
                readers::project_block(&self.reader, pack, block, remaining, self.deadline).await?;
            debit(&mut remaining, sparse.get_array_memory_size() as u64)?;
            let values = sparse.column(1);
            if !*span
                .dense
                .get_or_init(|| prefer_dense(values, width, field.nullable))
            {
                continue;
            }
            let positions = columns::sparse_positions(&sparse, end - origin)?;
            let dense = if positions.len() == width {
                values.clone()
            } else {
                let base = readers::project_columns(
                    &self.reader,
                    entry.file.data(),
                    columns::fixed_schema(def, &[id])?,
                    Some(rows),
                    Some(origin..end),
                    remaining,
                    self.deadline,
                )
                .await?;
                debit(
                    &mut remaining,
                    base.get_array_memory_size() as u64
                        + (width * size_of::<(usize, usize)>()) as u64,
                )?;
                super::materialize(base.column(0), values, positions)?
            };
            let batch =
                RecordBatch::try_new(Arc::new(columns::block_schema(def, id, true)?), vec![dense])
                    .map_err(corrupt)?;
            debit(&mut remaining, batch.get_array_memory_size() as u64)?;
            outputs
                .entry(Domain::Fixed)
                .or_default()
                .entry((id, true))
                .or_default()
                .insert(span.block, batch);
        }
        if outputs.is_empty() && !debt.repack {
            return Ok(None);
        }
        let legacy = entry.patches.objects().count() - entry.patches.groups().count();
        let plan = Replacement {
            prior: entry.patches.clone(),
            proof: entry.patches.proof().clone(),
            widths: BTreeMap::new(),
            kept: Vec::new(),
            pending: Vec::new(),
            migrated: false,
            statistics: entry.statistics.clone(),
            removed: BTreeSet::new(),
            _lease: None,
        };
        self.finish(entry, plan, outputs, legacy, &mut remaining, true)
            .await
    }
}
