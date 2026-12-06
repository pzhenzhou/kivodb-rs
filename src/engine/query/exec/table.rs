//! The table provider: one table at one query snapshot.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use arrow_schema::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;

use super::pk::PkLookupExec;
use super::scan::{ScanContext, ScanExec, ScanTask};
use super::tail;
use crate::query::access::{BloomReader, Candidates, FileProjection, PkKeys};
use crate::query::dynamic::extract::{self as dynamic_extract, DynamicPlan};
#[cfg(test)]
use crate::query::dynamic::probe as path_probe;
use crate::query::dynamic::projection as path_projection;
use crate::query::error::to_datafusion;
use crate::query::source::filter::ScanFilter;
use crate::query::source::{FileScan, Pushdown};

/// The table at one snapshot. Every reference to the table in one query uses
/// this snapshot.
#[derive(Debug)]
pub(in crate::query) struct KivoTable {
    schema: SchemaRef,
    views: OnceLock<()>,
    context: OnceLock<Arc<ScanContext>>,
    paths: OnceLock<Arc<path_projection::Paths>>,
    dynamic_plan: OnceLock<Arc<DynamicPlan>>,
}

impl KivoTable {
    pub(in crate::query) fn unbound(schema: SchemaRef) -> Self {
        Self {
            schema,
            paths: OnceLock::new(),
            views: OnceLock::new(),
            context: OnceLock::new(),
            dynamic_plan: OnceLock::new(),
        }
    }

    pub(in crate::query) fn bind_dynamic_plan(
        &self,
        plan: LogicalPlan,
    ) -> DataFusionResult<LogicalPlan> {
        let (plan, dynamic_plan) = dynamic_extract::rewrite_plan(plan, &self.schema)?;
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
        Self {
            schema: context.schema.clone(),
            paths: OnceLock::new(),
            views: OnceLock::new(),
            context: OnceLock::from(context),
            dynamic_plan: OnceLock::new(),
        }
    }

    async fn plan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let effective = self.effective_schema();
        let Some(context) = self.context.get() else {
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
            .cloned()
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
        let predicate = conjunction(filters.iter().cloned())
            .map(|filter| {
                let input = DFSchema::try_from(effective.as_ref().clone())?;
                state.create_physical_expr(filter, &input)
            })
            .transpose()?;
        #[cfg(test)]
        let predicate = predicate.filter(|_| !path_probe::reference(table.identity()));
        let rows = context.snapshot.visible_rows();
        let count = if filters.is_empty() && limit.is_none() {
            Some(rows.count().map_err(to_datafusion)?)
        } else {
            None
        };
        // Residual predicates must run before a row can count toward LIMIT.
        let limit = limit.filter(|_| filters.is_empty());
        let pushdown = Pushdown::new(predicate.as_ref(), table, &effective, dynamic_plan.cloned());
        let tail_filter = Arc::new(ScanFilter::new(
            predicate.as_ref(),
            &effective,
            self.schema.fields().len(),
            dynamic_plan.map(Arc::as_ref),
        ));
        let blooms = BloomReader {
            cache: context.base.cache.clone(),
            reads: context.base.reads.clone(),
            partitions: context.partitions,
        };
        let selected = Candidates::select(
            &context.snapshot,
            predicate,
            &effective,
            &blooms,
            dynamic_plan.map(Arc::as_ref),
        )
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
            file_projection,
            projected,
            pushdown,
            tail_filter,
            limit,
            count,
        )))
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
        projection: Option<&'life2 Vec<usize>>,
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
