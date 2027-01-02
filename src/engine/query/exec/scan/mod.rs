//! Each physical leaf owns a lazy scan shared by its sibling partitions.
mod ranges;
use std::fmt;
use std::ops::Range;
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
use self::ranges::{Partition, ScanState};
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
    /// A physical row range of one Base file.
    Base {
        file: Arc<FileScan>,
        rows: Range<u64>,
        decoded_end: Option<u64>,
    },
    /// A bounded group of live Tail pages.
    Tail(Arc<[TailPage]>),
}

pub(in crate::query) struct ScanExec {
    context: Arc<ScanContext>,
    description: ScanDescription,
    state: OnceLock<Result<Arc<ScanState>, EngineError>>,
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
        description: ScanDescription,
        rows: Option<VisibleCount>,
    ) -> DataFusionResult<Self> {
        let properties = Arc::new(description.properties(context.partitions)?);
        let schema = description.output()?;
        let projection = description.projection();
        let pushdown = Arc::new(description.pushdown(context.snapshot.view().schema()));
        let tail_filter = description.filter();
        let limit = description.limit;
        let state = OnceLock::new();
        Ok(Self {
            context,
            description,
            state,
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
        Self::new(self.context.clone(), description, None)
    }
}

struct ScanStream {
    partition: Partition,
    context: Arc<ScanContext>,
    projection: FileProjection,
    output: SchemaRef,
    task_context: Arc<TaskContext>,
    pushdown: Arc<Pushdown>,
    tail_filter: Arc<ScanFilter>,
    state: Arc<ScanState>,
}

impl ScanStream {
    async fn next(&mut self) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        let Some(task) = self
            .partition
            .next(&self.projection, &self.tail_filter)
            .await?
        else {
            return Ok(None);
        };
        let context = &self.context;
        #[cfg(test)]
        context.probe.record("scan");
        let stream = match task {
            ScanTask::Base {
                file,
                rows,
                decoded_end,
            } => {
                if context.base.reads.registration.is_cancelled() {
                    return Err(context.base.reads.registration.stop_reason());
                }
                file.start(&context.base.reads);
                let stored =
                    conform::file_schema(context.snapshot.view().schema(), &context.schema);
                let opened = context
                    .base
                    .range(
                        &file,
                        rows,
                        decoded_end,
                        ScanOptions {
                            projection: &self.projection,
                            stored: &stored,
                            output: &self.output,
                            pushdown: &self.pushdown,
                            fetch: self.state.remaining(),
                        },
                        &self.tail_filter,
                        self.task_context.clone(),
                    )
                    .await?;
                if decoded_end.is_some() {
                    self.partition.resolve_candidate(opened.end);
                }
                opened.stream
            }
            ScanTask::Tail(pages) => {
                context.base.reads.registration.record_tail_task();
                tail::scan(
                    context.snapshot.clone(),
                    context.base.reads.registration.clone(),
                    context.tail_cache.clone(),
                    pages,
                    self.projection.clone(),
                    self.output.clone(),
                    self.tail_filter.clone(),
                    self.task_context.session_config().batch_size(),
                )
            }
        };
        Ok(Some(stream))
    }
}

impl fmt::Debug for ScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScanExec")
            .field("partitions", &self.context.partitions)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "ScanExec: lazy ranges, partitions={}",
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

    fn reset_state(self: Arc<Self>) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            self.context.clone(),
            self.description.clone(),
            self.rows,
        )?))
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
        let state = self
            .state
            .get_or_init(|| ScanState::new(self.context.clone(), &self.description, self.limit))
            .clone()
            .map_err(to_datafusion)?;
        let partition = state.attach().map_err(to_datafusion)?;
        let context = self.context.clone();
        let projection = self.projection.clone();
        let output = self.schema.clone();
        let pushdown = self.pushdown.clone();
        let tail_filter = self.tail_filter.clone();
        let limit = self.limit;
        let completed = state.clone();
        let reads = context.base.reads.registration.clone();
        let registration = reads.clone();
        let mut service = PartitionService {
            registration: reads.clone(),
            polls: 0,
            active: 0,
            longest: 0,
        };
        let scan = ScanStream {
            partition,
            context,
            projection,
            output,
            task_context,
            pushdown,
            tail_filter,
            state,
        };
        let batches = stream::try_unfold(scan, |mut scan| async move {
            let stream = scan.next().await?;
            Ok::<_, EngineError>(stream.map(|stream| (stream, scan)))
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
        if scan.properties().partitioning.partition_count() != self.partitions {
            return Err(DataFusionError::Internal(
                "bound scan partition mismatch".into(),
            ));
        }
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

    fn reset_state(self: Arc<Self>) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let fresh = Self::new(self.description.clone(), self.partitions)?;
        if let Some(ready) = self.ready.get() {
            fresh.bind(ready.clone().reset_state()?)?;
        }
        Ok(Arc::new(fresh))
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
    let leaf = Arc::new(PendingScan::new(description, 2).unwrap())
        .reset_state()
        .unwrap();
    assert!(matches!(
        leaf.execute(0, Arc::new(TaskContext::default())),
        Err(DataFusionError::Internal(_))
    ));
}

pub(in crate::query) mod description;
#[cfg(test)]
mod pushdown_tests;

#[cfg(test)]
pub(in crate::query) use ranges::{check_split_claims, scan_window};
