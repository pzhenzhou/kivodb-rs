//! The table provider: one table at one query snapshot.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
#[cfg(test)]
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use arrow_schema::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;

use super::pk::PkLookupExec;
use super::scan::description::ScanDescription;
use super::scan::{PendingScan, ScanContext, ScanExec, ScanTask};
use super::tail;
use crate::common::schema::TableDef;
use crate::query::access::{BloomReader, FileProjection, PkKeys};
use crate::query::dynamic::extract::{self as dynamic_extract, DynamicPlan};
#[cfg(test)]
use crate::query::dynamic::probe as path_probe;
use crate::query::dynamic::projection as path_projection;
use crate::query::error::to_datafusion;
use crate::query::source::FileScan;

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct PlanningWork {
    pub(crate) state_builds: AtomicUsize,
    pub(crate) table_registrations: AtomicUsize,
    counts: [AtomicUsize; 4],
    pub(crate) grant: AtomicUsize,
    pub(crate) trace_tree: std::sync::atomic::AtomicBool,
    pub(crate) tree: Mutex<Vec<(String, usize)>>,
    pub(crate) legacy: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl PlanningWork {
    pub(crate) fn counts(&self) -> [usize; 4] {
        self.counts.each_ref().map(|v| v.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
impl KivoTable {
    pub(super) fn record_registration(&self) {
        self.work
            .table_registrations
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_tree(&self, plan: &dyn datafusion::physical_plan::ExecutionPlan) {
        if self.work.trace_tree.load(Ordering::Relaxed) {
            fn visit(
                plan: &dyn datafusion::physical_plan::ExecutionPlan,
                tree: &mut Vec<(String, usize)>,
            ) {
                tree.push((
                    plan.name().into(),
                    plan.properties().partitioning.partition_count(),
                ));
                for child in plan.children() {
                    visit(child.as_ref(), tree);
                }
            }
            let mut tree = Vec::new();
            visit(plan, &mut tree);
            *self.work.tree.lock().unwrap() = tree;
        }
    }

    pub(super) fn reference(&self) -> bool {
        self.work.legacy.load(Ordering::Relaxed)
    }

    pub(super) fn parsed(&self) {
        self.work.counts[0].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn optimized(&self) {
        self.work.counts[1].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn built(&self) {
        self.work.counts[2].fetch_add(1, Ordering::Relaxed);
    }

    fn selected(&self) {
        self.work.counts[3].fetch_add(1, Ordering::Relaxed);
    }
}

/// The table at one snapshot. Every reference to the table in one query uses
/// this snapshot.
#[derive(Debug)]
pub(in crate::query) struct KivoTable {
    schema: SchemaRef,
    #[cfg(test)]
    work: Arc<PlanningWork>,
    views: OnceLock<()>,
    defer_filtered: OnceLock<Arc<TableDef>>,
    pending: OnceLock<()>,
    context: OnceLock<Arc<ScanContext>>,
    paths: OnceLock<Arc<path_projection::Paths>>,
    dynamic_plan: OnceLock<Arc<DynamicPlan>>,
}

impl KivoTable {
    pub(in crate::query) fn unbound(schema: SchemaRef) -> Self {
        Self::from_schema(
            schema,
            #[cfg(test)]
            Arc::default(),
        )
    }

    fn from_schema(schema: SchemaRef, #[cfg(test)] work: Arc<PlanningWork>) -> Self {
        Self {
            schema,
            #[cfg(test)]
            work,
            paths: OnceLock::new(),
            defer_filtered: OnceLock::new(),
            pending: OnceLock::new(),
            views: OnceLock::new(),
            context: OnceLock::new(),
            dynamic_plan: OnceLock::new(),
        }
    }

    #[cfg(test)]
    pub(in crate::query) fn with_work(mut self, work: Arc<PlanningWork>) -> Self {
        self.work = work;
        self
    }

    pub(in crate::query) fn bind_dynamic_plan(
        &self,
        plan: LogicalPlan,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        state: &datafusion::execution::SessionState,
        table: &TableDef,
    ) -> DataFusionResult<LogicalPlan> {
        let (plan, dynamic_plan) = dynamic_extract::rewrite_plan(
            plan,
            &self.schema,
            pool,
            &|filter, input, paths| {
                let schema = Arc::new(input.as_arrow().clone());
                // A point lookup may use only a subset of the conjuncts.
                if PkKeys::recognize(std::slice::from_ref(&filter), table, &schema).is_some() {
                    return false;
                }
                state.create_physical_expr(filter, input).is_ok_and(|expr| {
                    let stages = crate::query::source::filter::ScanFilter::new(
                        Some(&expr),
                        &schema,
                        self.schema.fields().len(),
                        Some(paths),
                    );
                    !stages.has_residual
                        && stages.has_row_filter()
                        && datafusion::physical_expr::utils::split_conjunction(&expr)
                            .iter()
                            .all(|part| {
                                crate::query::source::predicate::exact(
                                    part,
                                    &schema,
                                    schema.fields().len(),
                                )
                            })
                })
            },
            #[cfg(test)]
            table.identity(),
        )?;
        if let Some(dynamic_plan) = dynamic_plan {
            self.dynamic_plan
                .set(dynamic_plan)
                .expect("dynamic plan bound once");
        }
        Ok(plan)
    }

    pub(super) fn use_views(&self) {
        let _ = self.views.set(());
    }

    fn effective_schema(&self) -> SchemaRef {
        let schema = match self.dynamic_plan.get() {
            Some(plan) => plan.augmented_schema(&self.schema),
            None => self.schema.clone(),
        };
        if self.views.get().is_some() {
            super::views::schema(&schema)
        } else {
            schema
        }
    }

    pub(in crate::query) fn collect_paths(
        &self,
        plan: &datafusion::logical_expr::LogicalPlan,
    ) -> DataFusionResult<()> {
        if let Some(f) = self
            .schema
            .fields()
            .iter()
            .find(|f| f.metadata().contains_key("kivodb.variant_encoding"))
        {
            let paths = path_projection::Paths::collect(plan, f.name())?;
            self.paths
                .set(Arc::new(paths))
                .expect("query SQL bound once");
        }
        Ok(())
    }

    pub(in crate::query) fn bind(
        &self,
        context: Arc<ScanContext>,
    ) -> Result<(), crate::domain::error::EngineError> {
        self.context
            .set(context)
            .map_err(|_| crate::domain::failure::corrupt("query table bound twice"))
    }

    #[cfg(test)]
    pub(in crate::query) fn new(context: Arc<ScanContext>) -> Self {
        Self::observed(context, Arc::default())
    }

    #[cfg(test)]
    pub(super) fn observed(context: Arc<ScanContext>, work: Arc<PlanningWork>) -> Self {
        let table = Self::from_schema(context.schema.clone(), work);
        table.context.set(context).expect("new query table");
        table
    }

    pub(super) fn defer_filtered(&self, table: Arc<TableDef>) {
        self.defer_filtered.set(table).expect("one admission plan");
    }

    pub(super) fn has_pending(&self) -> bool {
        self.pending.get().is_some()
    }

    pub(super) async fn finish_scan(&self, plan: &Arc<dyn ExecutionPlan>) -> DataFusionResult<()> {
        let mut active = None;
        plan.apply(|node| {
            if node.downcast_ref::<PendingScan>().is_some() {
                if active.is_some() {
                    return Err(DataFusionError::Internal(
                        "multiple active pending scans".into(),
                    ));
                }
                active = Some(node.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if let Some(active) = active {
            let pending = active
                .downcast_ref::<PendingScan>()
                .expect("located pending scan");
            let scan = self.plan_scan(pending.description.clone(), false).await?;
            #[cfg(test)]
            pending.check_properties(scan.as_ref())?;
            pending.bind(scan)?;
        }
        Ok(())
    }

    fn describe(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<ScanDescription> {
        let effective = self.effective_schema();
        let predicate = conjunction(filters.iter().cloned())
            .map(|filter| {
                let input = DFSchema::try_from(effective.as_ref().clone())?;
                state.create_physical_expr(filter, &input)
            })
            .transpose()?;
        let paths = self.paths.get().cloned();
        let real_columns = self.schema.fields().len();
        #[cfg(test)]
        let reference = self
            .context
            .get()
            .map(|context| context.snapshot.view().schema())
            .or_else(|| self.defer_filtered.get())
            .is_some_and(|table| path_probe::reference(table.identity()));
        #[cfg(test)]
        let predicate = predicate.filter(|_| !reference);
        #[cfg(test)]
        let paths = paths.filter(|_| !reference);
        #[cfg(test)]
        let real_columns = if reference { 0 } else { real_columns };
        let columns = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..effective.fields().len()).collect());
        Ok(ScanDescription::new(
            effective,
            columns,
            predicate,
            real_columns,
            self.dynamic_plan.get().cloned(),
            paths,
            limit.filter(|_| filters.is_empty()),
        ))
    }

    async fn plan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let effective = self.effective_schema();
        let Some(context) = self.context.get() else {
            if let Some(table) = self.defer_filtered.get()
                && !filters.is_empty()
                && PkKeys::recognize(filters, table, &effective).is_none()
            {
                let pending = Arc::new(PendingScan::new(
                    self.describe(state, projection, filters, limit)?,
                    state.config().target_partitions(),
                )?);
                self.pending.set(()).map_err(|_| {
                    DataFusionError::Internal("multiple pending scans in single scan plan".into())
                })?;
                return Ok(pending);
            }
            // Use the same partition ceiling as the real scan. The budget plan
            // has no snapshot, file statistics, range source or executable input.
            use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
            let partition: Arc<dyn PartitionStream> = Arc::new(BudgetPartition(effective.clone()));
            let partitions = vec![partition; state.config().target_partitions()];
            return Ok(Arc::new(StreamingTableExec::try_new(
                effective,
                partitions,
                projection,
                [],
                false,
                limit,
            )?));
        };
        let projected = match projection {
            Some(columns) => Arc::new(effective.project(columns)?),
            None => effective.clone(),
        };
        let table = context.snapshot.view().schema();
        let paths = self.paths.get();
        let dynamic_plan = self.dynamic_plan.get();
        #[cfg(test)]
        let paths = paths.filter(|_| !path_probe::reference(table.identity()));
        let scan_indices: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..effective.fields().len()).collect());
        let file_projection =
            FileProjection::from_indices(Some(&scan_indices), dynamic_plan.map(Arc::as_ref))
                .with_paths(paths);
        if let Some(keys) = PkKeys::recognize(filters, table, &effective) {
            return Ok(Arc::new(PkLookupExec::new(
                context.clone(),
                keys,
                projected,
                file_projection,
            )));
        }
        self.plan_scan(
            self.describe(state, projection, filters, limit)?,
            filters.is_empty() && limit.is_none(),
        )
        .await
    }

    async fn plan_scan(
        &self,
        description: ScanDescription,
        exact_count: bool,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let context = self
            .context
            .get()
            .ok_or_else(|| DataFusionError::Internal("finishing scan without snapshot".into()))?;
        let rows = context.snapshot.visible_rows();
        let count = if exact_count {
            Some(rows.count().map_err(to_datafusion)?)
        } else {
            None
        };
        let limit = description.limit;
        let tail_filter = description.filter();
        let blooms = BloomReader {
            cache: context.base.cache.clone(),
            reads: context.base.reads.clone(),
            partitions: context.partitions,
        };
        #[cfg(test)]
        self.selected();
        let selected = description
            .select(&context.snapshot, &blooms)
            .await
            .map_err(to_datafusion)?;
        debug_assert_eq!(
            selected.files.len() as u64 + selected.pruned,
            context
                .snapshot
                .view()
                .directories()
                .and_then(|directories| directories.files.as_ref())
                .map_or(0, |files| files.directory.len() as u64),
            "selection must account for every base file"
        );
        let mut tasks: Vec<ScanTask> = selected
            .files
            .into_iter()
            .filter_map(|file| {
                let count = file.data().row_count();
                if count == 0 {
                    return None;
                }
                let file = Arc::new(FileScan::new(rows.file(file)));
                Some(ScanTask::Base {
                    file,
                    rows: 0..count,
                })
            })
            .collect();
        context.base.reads.registration.record_selected(tasks.len());
        let tail_pages = tail::prune_pages(&context.snapshot, rows.tail(), &tail_filter);
        let tail = tail::groups(tail_pages);
        if let Some(limit) = limit {
            let tail_rows: u64 = tail
                .iter()
                .flat_map(|pages| pages.iter())
                .map(|page| page.live.cardinality())
                .sum();
            // All Tail rows are visible and unfiltered. Avoid admitting base
            // work on another partition before the first Tail batch arrives.
            if tail_rows >= limit as u64 {
                tasks.clear();
            }
            tasks = tail.into_iter().map(ScanTask::Tail).chain(tasks).collect();
        } else {
            tasks.extend(tail.into_iter().map(ScanTask::Tail));
        }
        Ok(Arc::new(ScanExec::new(
            context.clone(),
            tasks,
            description,
            count,
        )?))
    }
}

type Boxed<'a, T> = Pin<Box<dyn Future<Output = DataFusionResult<T>> + Send + 'a>>;

impl TableProvider for KivoTable {
    fn schema(&self) -> SchemaRef {
        self.effective_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // Expanded form of the `#[async_trait]` signature declared by DataFusion.
    fn scan<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        projection: Option<&'life2 [usize]>,
        filters: &'life3 [Expr],
        limit: Option<usize>,
    ) -> Boxed<'async_trait, Arc<dyn ExecutionPlan>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(self.plan(state, projection, filters, limit))
    }

    /// `Inexact`: the scan receives every filter for access-path choice and
    /// pruning, and DataFusion still applies every filter to the rows.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

#[derive(Debug)]
struct BudgetPartition(SchemaRef);
impl datafusion::physical_plan::streaming::PartitionStream for BudgetPartition {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }

    fn execute(
        &self,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        let error = datafusion::error::DataFusionError::Internal(
            "executed the memory planning input".into(),
        );
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                self.0.clone(),
                futures_util::stream::once(async { Err(error) }),
            ),
        )
    }
}

#[tokio::test]
async fn m9_json_root_plan() {
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Schema};
    use datafusion::prelude::SessionContext;
    let session = SessionContext::new();
    for udf in crate::query::dynamic::functions() {
        session.register_udf(udf);
    }
    let schema = Arc::new(Schema::new(vec![
        arrow_schema::Field::new("id", DataType::Int64, false),
        arrow_schema::Field::new("event_name", DataType::Utf8, false),
        arrow_schema::Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        crate::storage::variant_field("value", true),
    ]));
    session
        .register_batch("events", RecordBatch::new_empty(schema.clone()))
        .unwrap();
    let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
        "name":"events","columns":{"id":{"type":"int64"},"event_name":{"type":"utf8"},"ts":{"type":"timestamp_us_utc"}},
        "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
    })).unwrap();
    let table = spec
        .compile(
            crate::common::identity::TableHistory {
                table_id: "events".into(),
                history_id: "json-plan".into(),
            },
            &Default::default(),
        )
        .unwrap();
    for (expression, suffix, hoist) in [
        (
            "variant_to_json(value)",
            "where id=3 and try_variant_get(value,'$.a','VARCHAR')='x'",
            false,
        ),
        ("variant_to_json(value) as doc", "", true),
        (
            "event_name, count(*) as events, sum(octet_length(variant_to_json(value))) as document_bytes",
            "where ts >= $1 and ts < $2 and event_name <> 'probe' group by event_name order by event_name limit 4",
            true,
        ),
        ("sum(octet_length(variant_to_json(value))) as n", "", true),
        (
            "id, count(*), sum(octet_length(variant_to_json(value))) as n",
            "where id >= 17 and id < 27 group by id order by id limit 4",
            true,
        ),
        (
            "id, variant_to_json(value) as doc",
            "where id >= 17 and id < 27 order by id limit 5",
            true,
        ),
        (
            "lower(variant_to_json(value))",
            "where id > 0 limit 3",
            true,
        ),
        (
            "variant_to_json(value)",
            "where variant_to_json(value) <> 'null'",
            false,
        ),
        (
            "id, ts, variant_to_json(value) AS document",
            "where ts >= $1 and ts < $2 and event_name='error' and try_variant_get(value,'$.category','VARCHAR') in ('checkout','transfer','purchase','register') order by ts desc limit 100",
            true,
        ),
        (
            "variant_to_json(value)",
            "where variant_get(value,'$.category','VARCHAR')='a'",
            false,
        ),
        (
            "variant_to_json(value)",
            "where try_variant_get(value,'$.a','BIGINT')>0 and random()>0.1",
            false,
        ),
        (
            "variant_to_json(value)",
            "where case when id>0 then try_variant_get(value,'$.a','BIGINT')>0 else false end",
            false,
        ),
        (
            "variant_to_json(value)",
            "where lower(try_variant_get(value,'$.a','VARCHAR'))='a'",
            false,
        ),
        ("variant_to_json(value)", "where id / 0 > 1", false),
        ("coalesce('ok', variant_to_json(value))", "", false),
        ("value is null", "", false),
        (
            "case when value is null then null else variant_to_json(value) end",
            "",
            false,
        ),
        ("value, variant_to_json(value)", "", false),
    ] {
        let frame = session
            .sql(&format!("select {expression} from events {suffix}"))
            .await
            .unwrap();
        let plan = if suffix.contains("$1") {
            let timestamp = |t| {
                datafusion::common::ScalarValue::TimestampMicrosecond(Some(t), Some("UTC".into()))
            };
            frame
                .with_param_values(vec![timestamp(1), timestamp(9)])
                .unwrap()
        } else {
            frame
        }
        .into_unoptimized_plan();
        let old = plan.schema().clone();
        let provider = KivoTable::unbound(schema.clone());
        let new = provider
            .bind_dynamic_plan(
                plan,
                &session.runtime_env().memory_pool,
                &session.state(),
                &table,
            )
            .unwrap();
        assert_eq!(new.schema(), &old);
        assert_eq!(
            provider
                .dynamic_plan
                .get()
                .is_some_and(|s| s.columns().iter().any(|c| c.json_root())),
            hoist,
            "{expression} {suffix}"
        );
    }
}
