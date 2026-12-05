//! Scan partitions share one task queue. A partition takes its next range
//! as soon as it finishes. This keeps concurrency bounded by the query
//! worker limit even when the snapshot contains many files.
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use arrow_schema::SchemaRef;
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures_util::{StreamExt, TryStreamExt, stream};

use super::cpu_slots::QueryCpuSlots;
use super::executor::QueryExecutor;
use super::tail;
use super::tail_cache::TailCache;
use crate::domain::error::EngineError;
use crate::query::access::FileProjection;
use crate::query::error::{self, to_datafusion};
use crate::query::snapshot::{QuerySnapshot, TailPage, VisibleCount};
use crate::query::source::filter::ScanFilter;
use crate::query::source::{BaseScan, FileScan, Pushdown, ScanOptions, conform};

/// What every operator of one query shares.
pub(in crate::query) struct ScanContext {
    pub snapshot: Arc<QuerySnapshot>,
    /// The table schema of the query relation.
    pub schema: SchemaRef,
    pub base: BaseScan,
    pub tail_cache: Arc<TailCache>,
    pub cpu_slots: Arc<QueryCpuSlots>,
    /// Keeps the executor of `base.session` alive while a plan exists.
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
    /// `schema` is the projected table schema.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::query) fn new(
        context: Arc<ScanContext>,
        tasks: Vec<ScanTask>,
        projection: FileProjection,
        schema: SchemaRef,
        pushdown: Pushdown,
        tail_filter: Arc<ScanFilter>,
        limit: Option<usize>,
        rows: Option<VisibleCount>,
    ) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(context.partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            context,
            queue: Arc::new(TaskQueue::new(tasks.into())),
            projection,
            schema,
            properties: Arc::new(properties),
            pushdown: Arc::new(pushdown),
            tail_filter,
            limit,
            rows,
        }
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
            let stored = conform::file_schema(context.snapshot.view().schema(), &context.schema);
            let registration = context.base.reads.registration.clone();
            let stream = context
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
                .await?;
            Ok(context.cpu_slots.gate_stream(stream, registration))
        }
        ScanTask::Tail(pages) => Ok(tail::scan(
            context.snapshot.clone(),
            context.base.reads.registration.clone(),
            context.tail_cache.clone(),
            context.cpu_slots.clone(),
            pages,
            projection,
            output,
            tail_filter,
            task_context.session_config().batch_size(),
        )),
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
        _visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        leaf(self, children)
    }

    /// A recursive query executes its recursive term again after this reset.
    /// The new execution needs a new queue: the consumed queue would end the
    /// scan at once and return an empty relation instead of the rows.
    fn reset_state(self: Arc<Self>) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            context: self.context.clone(),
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
        let batches = stream::iter(std::iter::from_fn(move || {
            if reads.is_cancelled() {
                None
            } else {
                queue.next(limit)
            }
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
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            batches,
        ))))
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
