//! Conservative internal string-view schema propagation.
pub(super) mod retained;
#[cfg(test)]
mod retained_tests;

use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, TableScanBuilder,
};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::strings;
use crate::query::dynamic;
use crate::storage::Provenance;

pub(super) fn schema(input: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        input
            .fields()
            .iter()
            .map(|f| {
                if f.data_type() == &DataType::Utf8 {
                    Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View))
                } else {
                    f.clone()
                }
            })
            .collect::<Vec<_>>(),
        input.metadata().clone(),
    ))
}

pub(super) fn eligible(plan: &LogicalPlan) -> Result<bool> {
    let mut allowed = true;
    plan.apply_with_subqueries(|node| {
        allowed &= matches!(
            node,
            LogicalPlan::TableScan(_)
                | LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::SubqueryAlias(_)
        );
        // Direct scan-to-sort view propagation has no proven input headroom
        // under small query budgets. Keep that flow canonical. Aggregate
        // outputs have a separate compact projection before the sort.
        if let LogicalPlan::Sort(sort) = node {
            let mut aggregate = false;
            sort.input.apply(|input| {
                aggregate |= matches!(input, LogicalPlan::Aggregate(_));
                Ok(TreeNodeRecursion::Continue)
            })?;
            allowed &= aggregate;
        }
        for expr in node.expressions() {
            expr.apply(|e| {
                allowed &= match e {
                    Expr::Alias(_)
                    | Expr::Column(_)
                    | Expr::Literal(_, _)
                    | Expr::Like(_)
                    | Expr::InList(_)
                    | Expr::IsNull(_)
                    | Expr::IsNotNull(_)
                    | Expr::Not(_)
                    | Expr::Case(_) => true,
                    Expr::BinaryExpr(b) => matches!(
                        b.op,
                        Operator::Eq
                            | Operator::NotEq
                            | Operator::Lt
                            | Operator::LtEq
                            | Operator::Gt
                            | Operator::GtEq
                            | Operator::And
                            | Operator::Or
                            | Operator::Plus
                            | Operator::Minus
                            | Operator::Multiply
                            | Operator::Divide
                            | Operator::Modulo
                    ),
                    Expr::AggregateFunction(a) => {
                        let function = a.func.inner();
                        (function.downcast_ref::<Count>().is_some()
                            || function.downcast_ref::<Sum>().is_some()
                            || function.downcast_ref::<Avg>().is_some()
                            || function.downcast_ref::<Min>().is_some()
                            || function.downcast_ref::<Max>().is_some())
                            && a.params.filter.is_none()
                            && a.params.order_by.is_empty()
                    }
                    Expr::ScalarFunction(f) => dynamic::view_transparent(&f.func),
                    _ => false,
                };
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(allowed)
}
pub(super) fn rewrite(plan: LogicalPlan, table: Arc<dyn TableProvider>) -> Result<LogicalPlan> {
    plan.transform_up(|plan| {
        let plan = match plan {
            LogicalPlan::TableScan(scan) => LogicalPlan::TableScan(
                TableScanBuilder::new(
                    scan.table_name,
                    datafusion::datasource::provider_as_source(table.clone()),
                )
                .with_projection(scan.projection)
                .with_filters(scan.filters)
                .with_fetch(scan.fetch)
                .build()?,
            ),
            LogicalPlan::Sort(mut sort) => {
                // Sort reserves retained backing plus sliced payload. Flatten its
                // input so a small aggregate batch cannot pin a full view arena.
                sort.input = Arc::new(sort_input(sort.input.as_ref())?);
                LogicalPlan::Sort(sort)
            }
            other => other.recompute_schema()?,
        };
        Ok(Transformed::yes(plan))
    })
    .map(|p| p.data)
}

fn sort_input(input: &LogicalPlan) -> Result<LogicalPlan> {
    if !input
        .schema()
        .fields()
        .iter()
        .any(|f| f.data_type() == &DataType::Utf8View)
    {
        return Ok(input.clone());
    }
    let expressions = input
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            let column = Expr::Column(datafusion::common::Column::new(
                qualifier.cloned(),
                field.name(),
            ));
            if field.data_type() == &DataType::Utf8View {
                Ok(column
                    .cast_to(&DataType::Utf8, input.schema())?
                    .alias_qualified(qualifier.cloned(), field.name()))
            } else {
                Ok(column)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    LogicalPlanBuilder::from(input.clone())
        .project(expressions)?
        .build()
}

/// Restore only the representation substitutions approved at canonical binding.
/// The producer owns conversion memory before it sends the batch to the cursor.
pub(in crate::query) fn output(
    batch: RecordBatch,
    target: &SchemaRef,
    charge: &MemoryReservation,
    provenance: &Provenance,
) -> std::result::Result<RecordBatch, EngineError> {
    if batch.num_columns() != target.fields().len() {
        return Err(failure::corrupt("query output column count"));
    }
    let arrays = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(array, field)| {
            if array.data_type() == field.data_type() {
                return Ok(array.clone());
            }
            if field.data_type() == &DataType::Utf8 && array.data_type() == &DataType::Utf8View {
                strings::canonical(array.clone(), charge, None)
            } else {
                Err(failure::corrupt("unproved query output type substitution"))
            }
        })
        .collect::<std::result::Result<Vec<_>, EngineError>>()?;
    let batch = RecordBatch::try_new_with_options(
        target.clone(),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(failure::corrupt)?;
    retained::output(batch, provenance, charge)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::{Array, ArrayRef, StringArray, StringViewArray};
    use arrow_schema::Field;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::*;

    #[test]
    fn output_detaches_views_preserves_metadata_and_releases_memory() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let charge = MemoryConsumer::new("output test").register(&pool);
        let source = Arc::new(StringViewArray::from(vec![
            Some("large string backing".repeat(1024)),
            None,
        ]));
        let target = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("alias", DataType::Utf8, true)
                    .with_metadata(HashMap::from([("field".into(), "metadata".into())])),
            ],
            HashMap::from([("schema".into(), "metadata".into())]),
        ));
        let batch =
            RecordBatch::try_new(schema(&target), vec![Arc::new(source.slice(0, 1))]).unwrap();
        let result = output(
            batch,
            &target,
            &charge,
            &Provenance::new(Arc::downgrade(&pool)),
        )
        .unwrap();
        assert_eq!(result.schema(), target);
        assert_eq!(result.num_rows(), 1);
        assert_eq!(
            result
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            source.value(0)
        );
        assert!(pool.reserved() > 0);
        drop(charge);
        assert!(
            pool.reserved() > 0,
            "escaped result retains the producer charge"
        );
        drop(result);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn output_keeps_explicit_views_and_zero_column_row_counts() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let charge = MemoryConsumer::new("output test").register(&pool);
        let empty = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(
            empty.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(31)),
        )
        .unwrap();
        assert_eq!(
            output(
                batch,
                &empty,
                &charge,
                &Provenance::new(Arc::downgrade(&pool))
            )
            .unwrap()
            .num_rows(),
            31
        );
        let target = Arc::new(Schema::new(vec![Field::new(
            "explicit",
            DataType::Utf8View,
            true,
        )]));
        let array: ArrayRef = Arc::new(StringViewArray::from(vec![Some("value"), None]));
        let batch = RecordBatch::try_new(target.clone(), vec![array.clone()]).unwrap();
        let result = output(
            batch,
            &target,
            &charge,
            &Provenance::new(Arc::downgrade(&pool)),
        )
        .unwrap();
        assert!(Arc::ptr_eq(result.column(0), &array));
        assert_eq!(pool.reserved(), 0);
        let zero = RecordBatch::new_empty(target.clone());
        assert_eq!(
            output(
                zero,
                &target,
                &charge,
                &Provenance::new(Arc::downgrade(&pool))
            )
            .unwrap()
            .num_rows(),
            0
        );
    }
}
