//! The table provider: one table at one query snapshot (HLD 1.5, L1, T3, D4).
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;

use super::access::{Candidates, FileProjection, PkKeys};
use super::error::to_datafusion;
use super::pk::PkLookupExec;
use super::scan::{ScanContext, ScanExec, ScanTask};
use super::tail;
use crate::common::schema::{Field as DeclaredField, LogicalType, TableDef};

/// The Arrow schema of a table's query relation. It holds only declared
/// fields, never internal columns (D4).
pub(super) fn table_schema(table: &TableDef) -> SchemaRef {
    Arc::new(Schema::new(
        table.fields().iter().map(arrow_field).collect::<Fields>(),
    ))
}

fn arrow_field(field: &DeclaredField) -> Field {
    match &field.logical_type {
        LogicalType::Dynamic => crate::storage::variant_field(&field.name, field.nullable),
        logical => Field::new(&field.name, arrow_type(logical), field.nullable),
    }
}

/// The canonical Arrow type of a declared type. Put accepts these physical
/// types (`write::input::bind`); Json values are UTF-8 text.
fn arrow_type(logical: &LogicalType) -> DataType {
    match logical {
        LogicalType::Bool => DataType::Boolean,
        LogicalType::Int32 => DataType::Int32,
        LogicalType::Int64 => DataType::Int64,
        LogicalType::Uint64 => DataType::UInt64,
        LogicalType::Float64 => DataType::Float64,
        LogicalType::Utf8 | LogicalType::Json => DataType::Utf8,
        LogicalType::Binary => DataType::Binary,
        LogicalType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        LogicalType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        LogicalType::Struct { fields } => {
            DataType::Struct(fields.iter().map(arrow_field).collect())
        }
        LogicalType::List {
            element,
            element_nullable,
        } => DataType::List(Arc::new(Field::new(
            "item",
            arrow_type(element),
            *element_nullable,
        ))),
        // Only the root `value` field is Dynamic; `arrow_field` handles it.
        LogicalType::Dynamic => crate::storage::variant_field("value", true)
            .data_type()
            .clone(),
    }
}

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

    fn plan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = self.context.schema.clone();
        let projected = match projection {
            Some(columns) => Arc::new(schema.project(columns)?),
            None => schema.clone(),
        };
        let table = self.context.snapshot.view().schema();
        if let Some(keys) = PkKeys::recognize(filters, table) {
            return Ok(Arc::new(PkLookupExec::new(
                self.context.clone(),
                keys,
                projected,
            )));
        }
        let predicate = conjunction(filters.iter().cloned())
            .map(|filter| {
                let input = DFSchema::try_from(schema.as_ref().clone())?;
                state.create_physical_expr(filter, &input)
            })
            .transpose()?;
        let rows = self.context.snapshot.visible_rows();
        let mut tasks: Vec<ScanTask> =
            Candidates::select(&self.context.snapshot, predicate, &schema)
                .map_err(to_datafusion)?
                .into_iter()
                .map(|file| ScanTask::Base(Arc::new(rows.file(file))))
                .collect();
        tasks.extend(tail::groups(rows.tail()).into_iter().map(ScanTask::Tail));
        Ok(Arc::new(ScanExec::new(
            self.context.clone(),
            tasks,
            FileProjection::new(projection.cloned()),
            projected,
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
        _limit: Option<usize>,
    ) -> Boxed<'async_trait, Arc<dyn ExecutionPlan>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        let plan = self.plan(state, projection, filters);
        Box::pin(async move { plan })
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
