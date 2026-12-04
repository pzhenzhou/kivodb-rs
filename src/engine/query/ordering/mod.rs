//! Total-order keys for SQL operators whose DataFusion scalar and array comparisons differ.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray};
use arrow_schema::DataType;
use datafusion::arrow::row::RowConverter;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::expr::WindowFunctionDefinition;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};

mod extrema;
mod sort;

pub(super) fn plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::Sort(mut sort) => {
                let mut changed = false;
                let mut keys = Vec::with_capacity(sort.expr.len());
                for key in sort.expr {
                    let ty = key.expr.get_type(sort.input.schema())?;
                    changed |= sort::expand(key, ty, &mut keys)?;
                }
                sort.expr = keys;
                Ok(Transformed::new_transformed(
                    LogicalPlan::Sort(sort),
                    changed,
                ))
            }
            LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => {
                let schema = node.inputs()[0].schema().clone();
                node.map_expressions(|expr| {
                    expr.transform_up(|mut expr| {
                        let (func, args) = match &mut expr {
                            Expr::AggregateFunction(agg) => (&mut agg.func, &agg.params.args),
                            Expr::WindowFunction(win) => match &mut win.fun {
                                WindowFunctionDefinition::AggregateUDF(func) => {
                                    (func, &win.params.args)
                                }
                                _ => return Ok(Transformed::no(expr)),
                            },
                            _ => return Ok(Transformed::no(expr)),
                        };
                        if matches!(func.name(), "min" | "max")
                            && let [arg] = args.as_slice()
                            && let ty @ DataType::Struct(_) = arg.get_type(&schema)?
                        {
                            *func = extrema::function(func.clone(), ty);
                            Ok(Transformed::yes(expr))
                        } else {
                            Ok(Transformed::no(expr))
                        }
                    })
                })
            }
            _ => Ok(Transformed::no(node)),
        })?
        .data)
}

/// A NULL parent contributes no aggregate value. NULL children remain in the key.
fn aggregate_keys(converter: &RowConverter, values: &[ArrayRef]) -> Result<ArrayRef> {
    let bytes = converter.convert_columns(values)?.try_into_binary()?;
    let (offsets, data, _) = bytes.into_parts();
    Ok(Arc::new(BinaryArray::new(
        offsets,
        data,
        values[0].nulls().cloned(),
    )))
}

#[cfg(test)]
mod tests;
