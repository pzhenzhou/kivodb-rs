//! The scan operator: T_q partitions over one shared task queue (HLD K1, K2,
//! K6, M4, T3).
//!
//! Each partition takes the next task when it finishes one, so a slow file
//! does not idle the other partitions and the number of concurrent files is
//! T_q, not the number of files.
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures_util::{StreamExt, TryStreamExt, stream};

use super::access::FileProjection;
use super::error::to_datafusion;
use super::executor::QueryExecutor;
use super::snapshot::{QuerySnapshot, TailPage};
use super::source::{BaseScan, FileScan};
use super::{conform, tail};
use crate::domain::error::EngineError;

/// What every operator of one query shares.
pub(super) struct ScanContext {
    pub snapshot: Arc<QuerySnapshot>,
    /// The table schema of the query relation.
    pub schema: SchemaRef,
    pub base: BaseScan,
    /// Keeps the executor of `base.session` alive while a plan exists.
    pub _executor: Arc<QueryExecutor>,
    /// T_q (K1).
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

/// One unit of scan work (K2). A resolved real-time increment becomes a task
/// of its own when resolution exists (V4).
#[derive(Clone)]
pub(super) enum ScanTask {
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
}

impl TaskQueue {
    fn new(tasks: Arc<[ScanTask]>) -> Self {
        Self {
            tasks,
            next: AtomicUsize::new(0),
        }
    }

    fn next(&self) -> Option<ScanTask> {
        self.tasks
            .get(self.next.fetch_add(1, Ordering::Relaxed))
            .cloned()
    }
}

pub(super) struct ScanExec {
    context: Arc<ScanContext>,
    queue: Arc<TaskQueue>,
    projection: FileProjection,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl ScanExec {
    /// `schema` is the projected table schema.
    pub(super) fn new(
        context: Arc<ScanContext>,
        tasks: Vec<ScanTask>,
        projection: FileProjection,
        schema: SchemaRef,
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
        }
    }
}

async fn run(
    context: Arc<ScanContext>,
    projection: FileProjection,
    output: SchemaRef,
    task: ScanTask,
    task_context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream, EngineError> {
    #[cfg(test)]
    context.probe.record("scan");
    match task {
        ScanTask::Base { file, rows } => {
            let stored = conform::file_schema(context.snapshot.view().schema(), &context.schema);
            context
                .base
                .range(&file, rows, &projection, &stored, &output, task_context)
                .await
        }
        ScanTask::Tail(pages) => Ok(tail::scan(
            context,
            pages,
            projection,
            output,
            task_context.session_config().batch_size(),
        )),
    }
}

impl fmt::Debug for ScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScanExec")
            .field("tasks", &self.queue.tasks.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "ScanExec: tasks={}, partitions={}",
            self.queue.tasks.len(),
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
            queue: Arc::new(TaskQueue::new(self.queue.tasks.clone())),
            projection: self.projection.clone(),
            schema: self.schema.clone(),
            properties: self.properties.clone(),
        }))
    }

    // `statistics_from_inputs` keeps the default: unknown. The physical row
    // count is not the visible row count, so `COUNT(*)` reads the rows (T3).

    fn execute(
        &self,
        _partition: usize,
        task_context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let queue = self.queue.clone();
        let context = self.context.clone();
        let projection = self.projection.clone();
        let output = self.schema.clone();
        let batches = stream::iter(std::iter::from_fn(move || queue.next()))
            .then(move |task| {
                run(
                    context.clone(),
                    projection.clone(),
                    output.clone(),
                    task,
                    task_context.clone(),
                )
            })
            .map_err(to_datafusion)
            .try_flatten();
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
