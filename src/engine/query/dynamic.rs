//! Dynamic in SQL: the plan check and the Variant functions (HLD 2.4–2.7, F1,
//! F3).
//!
//! A Variant value is a struct of two binary fields. Equal values can have
//! different bytes, so grouping, sorting, deduplication, comparisons, join
//! keys, window functions and untyped aggregates on a Variant give wrong
//! results (F1). Struct field access would
//! return the physical fields instead of a Variant path (F3). `DynamicCheck`
//! rejects both before the query runs.
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    ColumnarValue, Distinct, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, SortExpr, TypeSignature, Volatility,
};
use parquet_variant::VariantPath;

use super::error::to_datafusion;
use crate::domain::error::EngineError;
use crate::storage::{VARIANT_EXTENSION, variant_field};

/// Reject the uses of Dynamic that 2.5 does not support, anywhere in the
/// plan, including subqueries.
pub(super) fn check(plan: &LogicalPlan) -> Result<(), EngineError> {
    let mut outcome = Ok(());
    let walked = plan.apply_with_subqueries(|node| {
        outcome = check_node(node);
        Ok(if outcome.is_ok() {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    walked.map_err(super::error::from_datafusion)?;
    outcome
}

fn unsupported(operation: &'static str) -> Result<(), EngineError> {
    Err(EngineError::Unsupported { operation })
}

fn check_node(node: &LogicalPlan) -> Result<(), EngineError> {
    let inputs: Vec<&DFSchema> = node
        .inputs()
        .iter()
        .map(|input| input.schema().as_ref())
        .collect();
    let dynamic = |expr: &Expr| inputs.iter().any(|schema| is_variant_expr(expr, schema));
    let sorted = |sort: &[SortExpr]| sort.iter().any(|sort| dynamic(&sort.expr));
    match node {
        LogicalPlan::Aggregate(aggregate) => {
            if aggregate.group_expr.iter().any(dynamic) {
                return unsupported("GROUP BY a Dynamic value");
            }
            for expr in &aggregate.aggr_expr {
                let Expr::AggregateFunction(AggregateFunction { func, params }) = unaliased(expr)
                else {
                    continue;
                };
                if params.args.iter().any(dynamic) {
                    if params.distinct {
                        return unsupported("DISTINCT on a Dynamic value");
                    }
                    // Only `count` needs no type: it counts non-NULL values.
                    if func.name() != "count" {
                        return unsupported("an aggregate of an untyped Dynamic value");
                    }
                }
                if sorted(&params.order_by) {
                    return unsupported("ORDER BY a Dynamic value");
                }
            }
        }
        LogicalPlan::Sort(sort) => {
            if sorted(&sort.expr) {
                return unsupported("ORDER BY a Dynamic value");
            }
        }
        LogicalPlan::Distinct(Distinct::All(input)) => {
            if input.schema().fields().iter().any(is_variant) {
                return unsupported("DISTINCT on a Dynamic value");
            }
        }
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            if distinct.on_expr.iter().any(dynamic)
                || distinct.sort_expr.as_deref().is_some_and(sorted)
            {
                return unsupported("DISTINCT ON a Dynamic value");
            }
        }
        LogicalPlan::Window(window) => {
            for expr in &window.window_expr {
                if let Expr::WindowFunction(function) = unaliased(expr) {
                    let params = &function.params;
                    if params.args.iter().chain(&params.partition_by).any(dynamic)
                        || sorted(&params.order_by)
                    {
                        return unsupported("a window function over a Dynamic value");
                    }
                }
            }
        }
        // Join keys compare values; INTERSECT and EXCEPT are joins on every column.
        LogicalPlan::Join(join)
            if join
                .on
                .iter()
                .any(|(left, right)| dynamic(left) || dynamic(right)) =>
        {
            return unsupported("a join on a Dynamic value");
        }
        _ => {}
    }
    let mut outcome = Ok(());
    node.apply_expressions(|expr| {
        expr.apply(|inner| {
            if let Some(operation) = rejected_expr(inner, &dynamic) {
                outcome = unsupported(operation);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })
    .map_err(super::error::from_datafusion)?;
    outcome
}

/// Expressions that read the physical form of a Variant: struct field access
/// (F3) and comparisons, which compare bytes, not values (F1).
fn rejected_expr(expr: &Expr, dynamic: &impl Fn(&Expr) -> bool) -> Option<&'static str> {
    match expr {
        Expr::ScalarFunction(function)
            if function.name() == "get_field" && function.args.first().is_some_and(dynamic) =>
        {
            Some("field access on a Dynamic value; use variant_get")
        }
        Expr::BinaryExpr(binary) if dynamic(&binary.left) || dynamic(&binary.right) => {
            Some("a comparison of Dynamic values")
        }
        Expr::InList(list) if dynamic(&list.expr) || list.list.iter().any(dynamic) => {
            Some("a comparison of Dynamic values")
        }
        Expr::Between(between)
            if [&*between.expr, &between.low, &between.high]
                .into_iter()
                .any(dynamic) =>
        {
            Some("a comparison of Dynamic values")
        }
        Expr::Case(case) if case.expr.as_deref().is_some_and(dynamic) => {
            Some("a comparison of Dynamic values")
        }
        _ => None,
    }
}

fn unaliased(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => unaliased(&alias.expr),
        other => other,
    }
}

fn is_variant(field: &FieldRef) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|name| name == VARIANT_EXTENSION)
}

fn is_variant_expr(expr: &Expr, schema: &DFSchema) -> bool {
    expr.to_field(schema)
        .is_ok_and(|(_, field)| is_variant(&field))
}

/// The three Variant functions (2.4, 2.7).
pub(super) fn functions() -> [ScalarUDF; 3] {
    [Function::Get, Function::TryGet, Function::ToJson].map(|function| {
        ScalarUDF::new_from_impl(VariantFunction {
            signature: match function {
                Function::Get => Signature::one_of(
                    vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                    Volatility::Immutable,
                ),
                Function::TryGet => Signature::any(3, Volatility::Immutable),
                Function::ToJson => Signature::any(1, Volatility::Immutable),
            },
            function,
        })
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Function {
    /// `variant_get(value, path [, type])`: a type mismatch is an error.
    Get,
    /// `try_variant_get(value, path, type)`: a type mismatch is NULL.
    TryGet,
    /// `variant_to_json(value)`.
    ToJson,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct VariantFunction {
    function: Function,
    signature: Signature,
}

fn invalid(reason: impl Into<String>) -> DataFusionError {
    to_datafusion(EngineError::InvalidInput {
        reason: reason.into(),
    })
}

/// Validate a path at plan time (2.4). The path is a string constant that
/// selects one value: `$`, `.name`, `['name']` and `[n]`.
fn parse_path(path: &str) -> DataFusionResult<VariantPath<'_>> {
    let Some(rest) = path.strip_prefix('$') else {
        return Err(invalid(format!(
            "Dynamic path {path:?} must start with '$'"
        )));
    };
    // Wildcards, recursive descent, filters, slices and negative indexes can
    // select several values. The check is conservative: a quoted field name
    // with one of these characters is rejected too.
    if rest.contains(['*', '?', ':']) || rest.contains("..") || rest.contains("[-") {
        return Err(invalid(format!(
            "Dynamic path {path:?} can select more than one value"
        )));
    }
    VariantPath::try_from(rest.strip_prefix('.').unwrap_or(rest))
        .map_err(|error| invalid(format!("Dynamic path {path:?}: {error}")))
}

/// The SQL target types of a typed extraction.
fn target_type(name: &str) -> DataFusionResult<DataType> {
    Ok(match name.to_ascii_uppercase().as_str() {
        "BOOLEAN" => DataType::Boolean,
        "INT" | "INTEGER" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "DOUBLE" => DataType::Float64,
        "STRING" | "VARCHAR" => DataType::Utf8,
        "BINARY" => DataType::Binary,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        _ => {
            return Err(to_datafusion(EngineError::Unsupported {
                operation: "Dynamic target type",
            }));
        }
    })
}

fn constant<'a>(
    arguments: &ReturnFieldArgs<'a>,
    at: usize,
    what: &str,
) -> DataFusionResult<&'a str> {
    match arguments.scalar_arguments.get(at).copied().flatten() {
        Some(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
        ) => Ok(text),
        _ => Err(invalid(format!("the {what} must be a string constant"))),
    }
}

impl ScalarUDFImpl for VariantFunction {
    fn name(&self) -> &str {
        match self.function {
            Function::Get => "variant_get",
            Function::TryGet => "try_variant_get",
            Function::ToJson => "variant_to_json",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arguments: &[DataType]) -> DataFusionResult<DataType> {
        Err(DataFusionError::Internal(
            "Variant functions resolve their type from their arguments".into(),
        ))
    }

    fn return_field_from_args(&self, arguments: ReturnFieldArgs) -> DataFusionResult<FieldRef> {
        if !arguments.arg_fields.first().is_some_and(is_variant) {
            return Err(invalid(format!(
                "the first argument of {} must be a Dynamic value",
                self.name()
            )));
        }
        let name = self.name();
        if self.function == Function::ToJson {
            return Ok(Arc::new(Field::new(name, DataType::Utf8, true)));
        }
        parse_path(constant(&arguments, 1, "path")?)?;
        // A missing path is SQL NULL, so every result is nullable (2.6).
        Ok(Arc::new(match arguments.arg_fields.len() {
            2 => variant_field(name, true),
            _ => Field::new(name, target_type(constant(&arguments, 2, "type")?)?, true),
        }))
    }

    fn invoke_with_args(&self, _arguments: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        Err(to_datafusion(EngineError::Unsupported {
            operation: "Dynamic function evaluation",
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_select_one_value() {
        for path in ["$", "$.a", "$.a.b", "$['b.c'].d[2]", "$[0]"] {
            assert!(parse_path(path).is_ok(), "{path}");
        }
        for path in ["a.b", "$.a[*]", "$..a", "$.a[-1]", "$.a[0:2]", "$[?(@.a)]"] {
            assert!(parse_path(path).is_err(), "{path}");
        }
    }
}
