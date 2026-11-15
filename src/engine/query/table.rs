//! The table provider: one table at one query snapshot (HLD 1.5, L1, T3, D4).
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;

use super::access::{BloomReader, Candidates, FileProjection, PkKeys};
use super::error::to_datafusion;
use super::pk::PkLookupExec;
use super::scan::{ScanContext, ScanExec, ScanTask};
use super::source::{BASE_TASK_ROWS, FileScan, Pushdown};
use super::tail;

/// The table at one snapshot. Every reference to the table in one query uses
/// this snapshot (D2).
#[derive(Debug)]
pub(super) struct KivoTable {
    context: Arc<ScanContext>,
}

impl KivoTable {
    pub(super) fn new(context: Arc<ScanContext>) -> Self {
        Self { context }
    }

    async fn plan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = self.context.schema.clone();
        let projected = match projection {
            Some(columns) => Arc::new(schema.project(columns)?),
            None => schema.clone(),
        };
        let table = self.context.snapshot.view().schema();
        if let Some(keys) = PkKeys::recognize(filters, table, &schema) {
            return Ok(Arc::new(PkLookupExec::new(
                self.context.clone(),
                keys,
                projected,
                FileProjection::new(projection.cloned()),
            )));
        }
        let predicate = conjunction(filters.iter().cloned())
            .map(|filter| {
                let input = DFSchema::try_from(schema.as_ref().clone())?;
                state.create_physical_expr(filter, &input)
            })
            .transpose()?;
        let rows = self.context.snapshot.visible_rows();
        let count = if filters.is_empty() && limit.is_none() {
            Some(rows.count().map_err(to_datafusion)?)
        } else {
            None
        };
        // Residual predicates must run before a row can count toward LIMIT.
        let limit = limit.filter(|_| filters.is_empty());
        let pushdown = Pushdown::new(predicate.as_ref(), table, &schema);
        let blooms = BloomReader {
            cache: self.context.base.cache.clone(),
            reads: self.context.base.reads.clone(),
            partitions: self.context.partitions,
        };
        let selected = Candidates::select(&self.context.snapshot, predicate, &schema, &blooms)
            .await
            .map_err(to_datafusion)?;
        debug_assert_eq!(
            selected.files.len() as u64 + selected.pruned,
            self.context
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
            .flat_map(|file| {
                let count = file.data().row_count();
                let file = Arc::new(FileScan::new(rows.file(file)));
                (0..count)
                    .step_by(BASE_TASK_ROWS as usize)
                    .map(move |start| ScanTask::Base {
                        file: file.clone(),
                        rows: start..(start + BASE_TASK_ROWS).min(count),
                    })
            })
            .collect();
        let tail = tail::groups(rows.tail());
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
            self.context.clone(),
            tasks,
            FileProjection::new(Some(
                projection
                    .cloned()
                    .unwrap_or_else(|| (0..schema.fields().len()).collect()),
            )),
            projected,
            pushdown,
            limit,
            count,
        )))
    }
}

type Boxed<'a, T> = Pin<Box<dyn Future<Output = DataFusionResult<T>> + Send + 'a>>;

impl TableProvider for KivoTable {
    fn schema(&self) -> SchemaRef {
        self.context.schema.clone()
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
