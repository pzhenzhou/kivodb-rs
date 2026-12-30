//! Scan partitions share one task queue. A partition takes its next range
//! as soon as it finishes. This keeps concurrency bounded by the query
//! worker limit even when the snapshot contains many files.
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_schema::SchemaRef;
use datafusion::common::Statistics;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
#[cfg(test)]
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures_util::{StreamExt, TryStreamExt, stream};

use self::description::ScanDescription;
use super::tail;
use super::tail_cache::TailCache;
use crate::domain::error::EngineError;
use crate::query::access::FileProjection;
use crate::query::error::{self, to_datafusion};
use crate::query::snapshot::{QuerySnapshot, TailPage, VisibleCount};
use crate::query::source::filter::ScanFilter;
use crate::query::source::{BaseScan, FileScan, Pushdown, QueryExecutor, ScanOptions, conform};

/// What every operator of one query shares.
pub(in crate::query) struct ScanContext {
    pub snapshot: Arc<QuerySnapshot>,
    /// The table schema of the query relation.
    pub schema: SchemaRef,
    pub base: BaseScan,
    pub tail_cache: Arc<TailCache>,
    /// Keeps the Vortex runtime alive while a plan exists.
    pub _executor: Arc<QueryExecutor>,
    /// Maximum number of scan partitions for this query.
    pub partitions: usize,
    #[cfg(test)]
    pub probe: Arc<crate::runtime::probe::Probe>,
}

impl fmt::Debug for ScanContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScanContext")
            .field("partitions", &self.partitions)
            .finish_non_exhaustive()
    }
}

/// One unit of scan work. Resolved increment rows use ordinary Tail tasks.
#[derive(Clone)]
pub(in crate::query) enum ScanTask {
    /// The visible rows of one base file.
    Base {
        file: Arc<FileScan>,
        rows: Range<u64>,
    },
    /// A bounded group of live Tail pages.
    Tail(Arc<[TailPage]>),
}

/// Tasks in planning order. A partition takes the next index without a lock.
/// One queue serves one execution of the plan.
struct TaskQueue {
    tasks: Arc<[ScanTask]>,
    next: AtomicUsize,
    emitted: AtomicU64,
}

impl TaskQueue {
    fn new(tasks: Arc<[ScanTask]>) -> Self {
        Self {
            tasks,
            next: AtomicUsize::new(0),
            emitted: AtomicU64::new(0),
        }
    }

    fn remaining(&self, limit: Option<usize>) -> Option<usize> {
        limit.map(|limit| {
            limit.saturating_sub(
                usize::try_from(self.emitted.load(Ordering::Acquire)).unwrap_or(usize::MAX),
            )
        })
    }

    fn next(&self, limit: Option<usize>) -> Option<ScanTask> {
        if self.remaining(limit) == Some(0) {
            return None;
        }
        self.tasks
            .get(self.next.fetch_add(1, Ordering::Relaxed))
            .cloned()
    }

    fn len(&self) -> usize {
        self.tasks.len()
    }

    fn reset(&self) -> Self {
        Self::new(self.tasks.clone())
    }

    fn record_emitted(&self, rows: u64) {
        self.emitted.fetch_add(rows, Ordering::AcqRel);
    }
}

pub(in crate::query) struct ScanExec {
    context: Arc<ScanContext>,
    description: ScanDescription,
    queue: Arc<TaskQueue>,
    projection: FileProjection,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    pushdown: Arc<Pushdown>,
    tail_filter: Arc<ScanFilter>,
    limit: Option<usize>,
    rows: Option<VisibleCount>,
}

impl ScanExec {
    pub(in crate::query) fn new(
        context: Arc<ScanContext>,
        tasks: Vec<ScanTask>,
        description: ScanDescription,
        rows: Option<VisibleCount>,
    ) -> DataFusionResult<Self> {
        let properties = Arc::new(description.properties(context.partitions)?);
        let schema = description.output()?;
        let projection = description.projection();
        let pushdown = Arc::new(description.pushdown(context.snapshot.view().schema()));
        let tail_filter = description.filter();
        let limit = description.limit;
        Ok(Self {
            context,
            description,
            queue: Arc::new(TaskQueue::new(tasks.into())),
            projection,
            schema,
            properties,
            pushdown,
            tail_filter,
            limit,
            rows,
        })
    }

    fn with_description(&self, description: ScanDescription) -> DataFusionResult<Self> {
        let properties = Arc::new(description.properties(self.context.partitions)?);
        let schema = description.output()?;
        let projection = description.projection();
        let pushdown = Arc::new(description.pushdown(self.context.snapshot.view().schema()));
        let tail_filter = description.filter();
        let limit = description.limit;
        Ok(Self {
            context: self.context.clone(),
            description,
            queue: self.queue.clone(),
            projection,
            schema,
            properties,
            pushdown,
            tail_filter,
            limit,
            rows: None,
        })
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    context: Arc<ScanContext>,
    projection: FileProjection,
    output: SchemaRef,
    task: ScanTask,
    task_context: Arc<TaskContext>,
    pushdown: Arc<Pushdown>,
    tail_filter: Arc<ScanFilter>,
    fetch: Option<usize>,
) -> Result<SendableRecordBatchStream, EngineError> {
    #[cfg(test)]
    context.probe.record("scan");
    match task {
        ScanTask::Base { file, rows } => {
            file.start(&context.base.reads);
            let stored = conform::file_schema(context.snapshot.view().schema(), &context.schema);
            context
                .base
                .range(
                    &file,
                    rows,
                    ScanOptions {
                        projection: &projection,
                        stored: &stored,
                        output: &output,
                        pushdown: &pushdown,
                        fetch,
                    },
                    &tail_filter,
                    task_context,
                )
                .await
        }
        ScanTask::Tail(pages) => {
            context.base.reads.registration.record_tail_task();
            Ok(tail::scan(
                context.snapshot.clone(),
                context.base.reads.registration.clone(),
                context.tail_cache.clone(),
                pages,
                projection,
                output,
                tail_filter,
                task_context.session_config().batch_size(),
            ))
        }
    }
}

impl fmt::Debug for ScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScanExec")
            .field("tasks", &self.queue.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "ScanExec: tasks={}, partitions={}",
            self.queue.len(),
            self.context.partitions
        )
    }
}

impl ExecutionPlan for ScanExec {
    fn name(&self) -> &str {
        "ScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        self.description.visit(visit)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        leaf(self, children)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if phase != FilterPushdownPhase::Pre || result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::all_unsupported(result));
        }
        let filters = result
            .parent_filters
            .iter()
            .map(|filter| filter.filter.clone())
            .collect::<Vec<_>>();
        let (description, filters) = self.description.absorb(&filters)?;
        let updated_node = if filters
            .iter()
            .any(|result| matches!(result, PushedDown::Yes))
        {
            Some(Arc::new(self.with_description(description)?) as Arc<dyn ExecutionPlan>)
        } else {
            None
        };
        Ok(FilterPushdownPropagation {
            filters,
            updated_node,
        })
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        self.description
            .project(projection)?
            .map(|description| {
                Ok(Arc::new(self.with_description(description)?) as Arc<dyn ExecutionPlan>)
            })
            .transpose()
    }

    /// A recursive query executes its recursive term again after this reset.
    /// The new execution needs a new queue: the consumed queue would end the
    /// scan at once and return an empty relation instead of the rows.
    fn reset_state(self: Arc<Self>) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            context: self.context.clone(),
            description: self.description.clone(),
            queue: Arc::new(self.queue.reset()),
            projection: self.projection.clone(),
            schema: self.schema.clone(),
            properties: self.properties.clone(),
            pushdown: self.pushdown.clone(),
            tail_filter: self.tail_filter.clone(),
            limit: self.limit,
            rows: self.rows,
        }))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.schema);
        if args.partition().is_none()
            && let Some(count) = self.rows
            && let Ok(rows) = usize::try_from(count.rows)
        {
            statistics.num_rows = if count.exact {
                Precision::Exact(rows)
            } else {
                Precision::Inexact(rows)
            };
        }
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        _partition: usize,
        task_context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let queue = self.queue.clone();
        let context = self.context.clone();
        let projection = self.projection.clone();
        let output = self.schema.clone();
        let pushdown = self.pushdown.clone();
        let tail_filter = self.tail_filter.clone();
        let limit = self.limit;
        let fetch_queue = queue.clone();
        let completed = queue.clone();
        let reads = context.base.reads.registration.clone();
        let registration = reads.clone();
        let mut service = PartitionService {
            registration: reads.clone(),
            polls: 0,
            active: 0,
            longest: 0,
        };
        // Keep one pending range per partition. Each block still observes
        // cancellation and the remaining fetch before it opens any input.
        let mut pending: Option<ScanTask> = None;
        let fields = self.projection.clone();
        let filter = self.tail_filter.clone();
        let batches = stream::iter(std::iter::from_fn(move || {
            if reads.is_cancelled() || queue.remaining(limit) == Some(0) {
                return None;
            }
            let continuing = pending.is_some();
            let mut task = pending.take().or_else(|| queue.next(limit))?;
            if let ScanTask::Base { file, rows } = &mut task
                && (continuing || file.mixed_windows(&fields, Some(&filter), rows))
            {
                let width = crate::format::PATCH_ROWS;
                let end = rows.start.saturating_add(width - rows.start % width);
                if end < rows.end {
                    pending = Some(ScanTask::Base {
                        file: file.clone(),
                        rows: end..rows.end,
                    });
                    rows.end = end;
                }
            }
            Some(task)
        }))
        .then(move |task| {
            run(
                context.clone(),
                projection.clone(),
                output.clone(),
                task,
                task_context.clone(),
                pushdown.clone(),
                tail_filter.clone(),
                fetch_queue.remaining(limit),
            )
        })
        .map_err(to_datafusion)
        .try_flatten()
        .map_err(move |error| {
            let error = error::from_datafusion(error);
            registration.fail("query -> scan partition", &error);
            to_datafusion(error)
        })
        .map_ok(move |batch| {
            if limit.is_some() {
                // Publish completed output before another partition admits
                // more work. Already accepted tasks retain their owners.
                completed.record_emitted(batch.num_rows() as u64);
            }
            batch
        });
        let mut inner = Box::pin(batches);
        let batches = stream::poll_fn(move |cx| {
            let start = std::time::Instant::now();
            let result = inner.as_mut().poll_next_unpin(cx);
            service.record(start.elapsed());
            result
        });
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            batches,
        ))))
    }
}

/// Aggregate locally so even a cancelled partition reports its completed
/// polls once, without a shared counter update per batch.
struct PartitionService {
    registration: Arc<crate::query::registry::Registration>,
    polls: u64,
    active: u64,
    longest: u64,
}

impl PartitionService {
    fn record(&mut self, elapsed: std::time::Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.polls += 1;
        self.active = self.active.saturating_add(ns);
        self.longest = self.longest.max(ns);
    }
}

impl Drop for PartitionService {
    fn drop(&mut self) {
        self.registration
            .record_partition(self.polls, self.active, self.longest);
    }
}

/// `with_new_children` of an operator without children.
pub(super) fn leaf(
    plan: Arc<dyn ExecutionPlan>,
    children: Vec<Arc<dyn ExecutionPlan>>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if children.is_empty() {
        Ok(plan)
    } else {
        Err(to_datafusion(EngineError::ComponentFailed {
            component: "query plan",
            reason: format!("{} has no children", plan.name()),
        }))
    }
}

/// Filtered scan with final properties and post-admission execution state.
#[derive(Debug)]
pub(super) struct PendingScan {
    pub(super) description: ScanDescription,
    partitions: usize,
    properties: Arc<PlanProperties>,
    ready: OnceLock<Arc<dyn ExecutionPlan>>,
}

impl PendingScan {
    pub(super) fn new(description: ScanDescription, partitions: usize) -> DataFusionResult<Self> {
        let properties = Arc::new(description.properties(partitions)?);
        Ok(Self {
            description,
            partitions,
            properties,
            ready: OnceLock::new(),
        })
    }

    fn with_description(&self, description: ScanDescription) -> DataFusionResult<Self> {
        Self::new(description, self.partitions)
    }

    #[cfg(test)]
    pub(super) fn check_properties(&self, scan: &dyn ExecutionPlan) -> DataFusionResult<()> {
        assert_eq!(self.schema(), scan.schema());
        let expected = &self.properties().eq_properties;
        let actual = &scan.properties().eq_properties;
        let classes = |properties: &datafusion::physical_expr::EquivalenceProperties| {
            properties
                .eq_group()
                .iter()
                .map(|class| class.iter().cloned().collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
        assert_eq!(classes(expected), classes(actual));
        assert_eq!(expected.constants(), actual.constants());
        assert_eq!(expected.constraints(), actual.constraints());
        assert_eq!(expected.oeq_class(), actual.oeq_class());
        assert!(
            matches!((&self.properties().partitioning,&scan.properties().partitioning),
                (Partitioning::UnknownPartitioning(left),Partitioning::UnknownPartitioning(right)) if left==right)
        );
        assert_eq!(
            self.properties().output_ordering(),
            scan.properties().output_ordering()
        );
        assert_eq!(self.properties().boundedness, scan.properties().boundedness);
        assert_eq!(
            self.properties().emission_type,
            scan.properties().emission_type
        );
        assert_eq!(
            self.properties().scheduling_type,
            scan.properties().scheduling_type
        );
        assert_eq!(self.fetch(), scan.fetch());
        assert_eq!(self.limit_behavior(), scan.limit_behavior());
        let args = StatisticsArgs::new();
        assert_eq!(
            self.statistics_from_inputs(&[], &args)?,
            scan.statistics_from_inputs(&[], &args)?
        );
        Ok(())
    }

    pub(super) fn bind(&self, scan: Arc<dyn ExecutionPlan>) -> DataFusionResult<()> {
        self.ready
            .set(scan)
            .map_err(|_| DataFusionError::Internal("query scan bound twice".into()))
    }
}

impl DisplayAs for PendingScan {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("ScanExec")
    }
}

impl ExecutionPlan for PendingScan {
    fn name(&self) -> &str {
        "ScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        leaf(self, children)
    }

    fn apply_expressions(
        &self,
        visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        self.description.visit(visit)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if phase != FilterPushdownPhase::Pre || result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::all_unsupported(result));
        }
        let filters = result
            .parent_filters
            .iter()
            .map(|filter| filter.filter.clone())
            .collect::<Vec<_>>();
        let (description, filters) = self.description.absorb(&filters)?;
        let updated_node = if filters
            .iter()
            .any(|result| matches!(result, PushedDown::Yes))
        {
            Some(Arc::new(self.with_description(description)?) as Arc<dyn ExecutionPlan>)
        } else {
            None
        };
        Ok(FilterPushdownPropagation {
            filters,
            updated_node,
        })
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        self.description
            .project(projection)?
            .map(|description| {
                Ok(Arc::new(self.with_description(description)?) as Arc<dyn ExecutionPlan>)
            })
            .transpose()
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        self.ready
            .get()
            .ok_or_else(|| DataFusionError::Internal("executed an unbound query scan".into()))?
            .execute(partition, ctx)
    }
}

#[test]
fn m9_unbound_scan_refuses_execution() {
    let description = ScanDescription::new(
        Arc::new(arrow_schema::Schema::empty()),
        Vec::new(),
        None,
        0,
        None,
        None,
        None,
    );
    let leaf = PendingScan::new(description, 2).unwrap();
    assert!(matches!(
        leaf.execute(0, Arc::new(TaskContext::default())),
        Err(DataFusionError::Internal(_))
    ));
}

pub(in crate::query) mod description;
#[cfg(test)]
mod pushdown_tests;
