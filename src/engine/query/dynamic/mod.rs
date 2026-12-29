//! Dynamic in SQL: the plan check and the Variant functions.
//!
//! A Variant value is a struct of two binary fields. Equal values can have
//! different bytes, so grouping, sorting, deduplication, comparisons, join
//! keys, window functions and untyped aggregates on a Variant give wrong
//! results. Struct field access would expose the physical fields. The plan
//! check rejects both uses before the query runs.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, ArrayRef, BinaryArray, StructArray};
use arrow_cast::{self, CastOptions};
use arrow_schema::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    ColumnarValue, Distinct, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, SortExpr, TypeSignature, Volatility,
};
use parquet_variant::VariantPath;
use parquet_variant_compute::{self as variant_compute, GetOptions, VariantArray};

use super::error::to_datafusion;
use crate::domain::error::EngineError;
use crate::storage::{VARIANT_EXTENSION, variant_field};

pub(in crate::query) mod extract;
pub(in crate::query) mod filter;
mod json;
mod lineage;
#[cfg(test)]
pub(crate) mod probe;
pub(in crate::query) mod projection;
pub(in crate::query) mod statistics;

use lineage::{Scope, Value};

/// Reject expressions that apply physical struct or byte semantics to a Dynamic value,
/// including expressions inside subqueries.
pub(super) fn check(plan: &LogicalPlan) -> Result<(), EngineError> {
    lineage::analyze(plan, None)
        .map(|_| ())
        .map_err(super::error::from_datafusion)
}

fn unsupported(operation: &'static str) -> Result<(), EngineError> {
    Err(EngineError::Unsupported { operation })
}

fn check_node(node: &LogicalPlan, scope: &Scope<'_>) -> Result<(), EngineError> {
    let dynamic = |expr: &Expr| scope.value(expr).contains_dynamic();
    let sorted = |sort: &[SortExpr]| sort.iter().any(|sort| dynamic(&sort.expr));
    match node {
        LogicalPlan::Unnest(unnest)
            if unnest
                .struct_type_columns
                .iter()
                .any(|&index| matches!(scope.input(index), Value::Dynamic)) =>
        {
            return unsupported("field access on a Dynamic value; use variant_get");
        }
        LogicalPlan::Aggregate(aggregate) => {
            if aggregate.group_expr.iter().any(|expr| match expr {
                Expr::GroupingSet(group) => group.distinct_expr().into_iter().any(dynamic),
                expr => dynamic(expr),
            }) {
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
            if (0..input.schema().fields().len()).any(|i| scope.input(i).contains_dynamic()) {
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
            if let Some(operation) = rejected_expr(inner, scope) {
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
/// and comparisons, which compare bytes, not values.
fn rejected_expr(expr: &Expr, scope: &Scope<'_>) -> Option<&'static str> {
    let dynamic = |expr: &Expr| scope.value(expr).contains_dynamic();
    match expr {
        Expr::ScalarFunction(function)
            if function.name() == "get_field"
                && function
                    .args
                    .first()
                    .is_some_and(|arg| matches!(scope.value(arg), Value::Dynamic)) =>
        {
            Some("field access on a Dynamic value; use variant_get")
        }
        Expr::ScalarFunction(function)
            if function.name() == "nullif" && function.args.iter().any(dynamic) =>
        {
            Some("a comparison of Dynamic values")
        }
        Expr::BinaryExpr(binary) if dynamic(&binary.left) || dynamic(&binary.right) => {
            Some("a comparison of Dynamic values")
        }
        Expr::InSubquery(s)
            if dynamic(&s.expr) || scope.subquery(&s.subquery.subquery).contains_dynamic() =>
        {
            Some("a comparison of Dynamic values")
        }
        Expr::SetComparison(s)
            if dynamic(&s.expr) || scope.subquery(&s.subquery.subquery).contains_dynamic() =>
        {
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
        Expr::Case(case)
            if case.expr.as_deref().is_some_and(|operand| {
                dynamic(operand) || case.when_then_expr.iter().any(|(when, _)| dynamic(when))
            }) =>
        {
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
    matches!(field.data_type(), DataType::Struct(_))
        && field
            .metadata()
            .get("ARROW:extension:name")
            .is_some_and(|name| name == VARIANT_EXTENSION)
}

/// Only JSON rendering is independent of the internal string representation.
pub(super) fn view_transparent(function: &ScalarUDF) -> bool {
    function
        .inner()
        .downcast_ref::<VariantFunction>()
        .is_some_and(|f| f.function == Function::ToJson)
}

pub(super) fn is_variant_function(function: &ScalarUDF) -> bool {
    function.inner().downcast_ref::<VariantFunction>().is_some()
}

/// The three Variant functions.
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

/// Validate a path at plan time. The path is a string constant that
/// selects one value: `$`, `.name`, `['name']` and `[n]`.
pub(super) fn parse_path(path: &str) -> DataFusionResult<VariantPath<'_>> {
    let bad = || invalid(format!("invalid single-value Dynamic path {path:?}"));
    let mut rest = path.strip_prefix('$').ok_or_else(bad)?;
    let mut result = VariantPath::default();
    while !rest.is_empty() {
        if let Some(fields) = rest.strip_prefix('.') {
            let end = fields.find(['.', '[', ']']).unwrap_or(fields.len());
            let name = &fields[..end];
            if name.is_empty() || name.contains(['*', '?', ':']) {
                return Err(bad());
            }
            result.push(name);
            rest = &fields[end..];
        } else {
            let bracket = rest.strip_prefix('[').ok_or_else(bad)?;
            if let Some(quote @ ('\'' | '"')) = bracket.chars().next() {
                let mut chars = bracket[1..].chars();
                let mut field = String::new();
                loop {
                    match chars.next().ok_or_else(bad)? {
                        c if c == quote => break,
                        '\\' => field.push(chars.next().ok_or_else(bad)?),
                        c => field.push(c),
                    }
                }
                rest = chars.as_str().strip_prefix(']').ok_or_else(bad)?;
                result.push(parquet_variant::VariantPathElement::field(field));
            } else {
                let (index, tail) = bracket.split_once(']').ok_or_else(bad)?;
                if !index.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(bad());
                }
                result.push(index.parse::<usize>().map_err(|_| bad())?);
                rest = tail;
            }
        }
    }
    Ok(result)
}

/// The SQL target types of a typed extraction.
pub(super) fn target_type(name: &str) -> DataFusionResult<DataType> {
    let name = name.trim().to_ascii_uppercase();
    let (base, args) = name.split_once('(').unwrap_or((&name, ""));
    if base.trim_end() == "DECIMAL" {
        let bad = || {
            invalid(
                "DECIMAL requires (precision, scale) with precision 1..38 and scale 0..precision",
            )
        };
        let (precision, scale) = args
            .strip_suffix(')')
            .and_then(|args| args.split_once(','))
            .ok_or_else(bad)?;
        let number = |text: &str| {
            let text = text.trim();
            if !text.bytes().all(|b| b.is_ascii_digit()) {
                return Err(bad());
            }
            text.parse::<u8>().map_err(|_| bad())
        };
        let precision = number(precision)?;
        let scale = number(scale)?;
        if !(1..=38).contains(&precision) || scale > precision {
            return Err(bad());
        }
        return Ok(DataType::Decimal128(precision, scale as i8));
    }
    Ok(match name.as_str() {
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
        // A missing path is SQL NULL, so every result is nullable.
        Ok(Arc::new(match arguments.arg_fields.len() {
            2 => variant_field(name, true),
            _ => Field::new(name, target_type(constant(&arguments, 2, "type")?)?, true),
        }))
    }

    fn invoke_with_args(&self, arguments: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        let input = arguments
            .args
            .first()
            .ok_or_else(|| invalid("missing Dynamic value"))?
            .to_array(arguments.number_rows)?;
        validate(&input)?;
        let output: ArrayRef = if self.function == Function::ToJson {
            Arc::new(variant_compute::variant_to_json(&input).map_err(component)?)
        } else {
            let scalars: Vec<_> = arguments
                .args
                .iter()
                .map(|argument| match argument {
                    ColumnarValue::Scalar(value) => Some(value),
                    ColumnarValue::Array(_) => None,
                })
                .collect();
            let fields = ReturnFieldArgs {
                arg_fields: &arguments.arg_fields,
                scalar_arguments: &scalars,
            };
            let path = parse_path(constant(&fields, 1, "path")?)?;
            let target = if arguments.args.len() == 3 {
                Some(Arc::new(Field::new(
                    self.name(),
                    target_type(constant(&fields, 2, "type")?)?,
                    true,
                )))
            } else {
                None
            };
            let options = GetOptions::new_with_path(path)
                .with_as_type(target.clone())
                .with_cast_options(CastOptions {
                    safe: self.function == Function::TryGet,
                    ..Default::default()
                });
            let output = variant_compute::variant_get(&input, options)
                .map_err(|error| invalid(format!("Dynamic cast: {error}")))?;
            if target.is_none() {
                canonical(&output)?
            } else if let DataType::Decimal128(p, s) = output.data_type() {
                // String and float conversion in the Variant kernel checks the native
                // integer range. Enforce the narrower SQL precision on the result.
                let values = output.as_primitive::<Decimal128Type>();
                match values.validate_decimal_precision(*p) {
                    Ok(()) => output,
                    Err(_) if self.function == Function::TryGet => Arc::new(
                        values
                            .null_if_overflow_precision(*p)
                            .with_precision_and_scale(*p, *s)
                            .map_err(component)?,
                    ),
                    Err(error) => return Err(invalid(format!("Dynamic cast: {error}"))),
                }
            } else {
                output
            }
        };
        if output.data_type() != arguments.return_type() {
            return Err(component(format!(
                "Dynamic result type {:?}, expected {:?}",
                output.data_type(),
                arguments.return_type()
            )));
        }
        Ok(ColumnarValue::Array(output))
    }
}

fn component(reason: impl ToString) -> DataFusionError {
    to_datafusion(EngineError::ComponentFailed {
        component: "Dynamic evaluation",
        reason: reason.to_string(),
    })
}

/// Check only the unshredded physical structure. Put validates Variant bytes;
/// S3 reads verify segment checksums at the boundary. Values
/// already in memory must not be validated again for each function call.
fn validate(input: &ArrayRef) -> DataFusionResult<()> {
    let corrupt = |reason: String| to_datafusion(EngineError::Corruption { reason });
    let array = VariantArray::try_new(input.as_ref())
        .map_err(|error| corrupt(format!("Dynamic array: {error}")))?;
    let metadata = array
        .metadata_column()
        .as_any()
        .downcast_ref::<BinaryArray>();
    let values = array.value_column().as_any().downcast_ref::<BinaryArray>();
    let (Some(_), Some(_)) = (metadata, values) else {
        return Err(corrupt(
            "Dynamic requires unshredded Binary children".into(),
        ));
    };
    if array.typed_value_column().is_some() {
        return Err(corrupt("unexpected shredded Dynamic value".into()));
    }
    Ok(())
}

/// Hide upstream BinaryView and child nullability from SQL consumers. The
/// outer validity carries missing values; children are required by our schema.
fn canonical(input: &ArrayRef) -> DataFusionResult<ArrayRef> {
    let array = VariantArray::try_new(input.as_ref()).map_err(component)?;
    let columns = [array.metadata_column(), array.value_column()]
        .into_iter()
        .map(|column| {
            // Only the outer NULL rows may hide a NULL child. Check the bitmaps
            // before discarding child validity; do not inspect Variant bytes.
            if column.nulls().is_some_and(|child| {
                child.null_count() > 0 && array.nulls().is_none_or(|outer| !outer.contains(child))
            }) {
                return Err(component("Variant child NULL under a present value"));
            }
            let binary = arrow_cast::cast(column, &DataType::Binary).map_err(component)?;
            let binary = binary
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| component("Dynamic cast did not return Binary"))?;
            Ok(Arc::new(BinaryArray::new(
                binary.offsets().clone(),
                binary.values().clone(),
                None,
            )) as ArrayRef)
        })
        .collect::<DataFusionResult<Vec<_>>>()?;
    let field = variant_field("value", true);
    let DataType::Struct(fields) = field.data_type() else {
        return Err(component("Dynamic canonical field is not Struct"));
    };
    Ok(Arc::new(
        StructArray::try_new(fields.clone(), columns, array.nulls().cloned()).map_err(component)?,
    ))
}

#[cfg(test)]
mod tests {
    use arrow_array::Int32Array;
    use arrow_buffer::NullBuffer;

    use super::super::error;
    use super::*;

    #[test]
    fn dynamic_decimal_target_specification() {
        for (text, p, s) in [
            ("DECIMAL(1,0)", 1, 0),
            ("decimal ( 12, 2 )", 12, 2),
            ("Decimal(38,38)", 38, 38),
        ] {
            assert_eq!(target_type(text).unwrap(), DataType::Decimal128(p, s));
        }
        for text in [
            "DECIMAL",
            "DECIMAL()",
            "DECIMAL(9)",
            "DECIMAL(0,0)",
            "DECIMAL(39,0)",
            "DECIMAL(2,3)",
            "DECIMAL(3,-1)",
            "DECIMAL(1,0,0)",
            "DECIMAL(x,2)",
            "DECIMAL(8,2)junk",
            "DECIMAL(999,0)",
        ] {
            assert!(
                matches!(
                    target_type(text).map_err(error::from_datafusion),
                    Err(EngineError::InvalidInput { .. })
                ),
                "{text}"
            );
        }
        assert!(matches!(
            target_type("INTERVAL").map_err(error::from_datafusion),
            Err(EngineError::Unsupported { .. })
        ));
    }

    #[test]
    fn dynamic_decimal_scalar_argument() {
        let json: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["7"]));
        let value = canonical(&variant_compute::json_to_variant(&json).unwrap().into()).unwrap();
        let output = functions()[0]
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Scalar(ScalarValue::try_from_array(&value, 0).unwrap()),
                    ColumnarValue::Scalar(ScalarValue::from("$")),
                    ColumnarValue::Scalar(ScalarValue::from("DECIMAL(4,2)")),
                ],
                arg_fields: vec![
                    Arc::new(variant_field("v", true)),
                    Arc::new(Field::new("p", DataType::Utf8, false)),
                    Arc::new(Field::new("t", DataType::Utf8, false)),
                ],
                return_field: Arc::new(Field::new("v", DataType::Decimal128(4, 2), true)),
                number_rows: 3,
                config_options: Default::default(),
            })
            .unwrap()
            .to_array(3)
            .unwrap();
        assert_eq!(output.len(), 3);
        for i in 0..3 {
            assert_eq!(
                ScalarValue::try_from_array(&output, i).unwrap(),
                ScalarValue::Decimal128(Some(700), 4, 2)
            );
        }
    }

    #[test]
    fn paths_select_one_value() {
        for path in [
            "$",
            "$.a",
            "$.a.b",
            "$['b.c'].d[2]",
            "$[0]",
            "$['a..*?:[-']",
            "$['x]y'][0]",
        ] {
            assert!(parse_path(path).is_ok(), "{path}");
        }
        for path in [
            "a.b",
            "$abc",
            "$.",
            "$[1]foo",
            "$.a[*]",
            "$..a",
            "$.a[-1]",
            "$.a[0:2]",
            "$[?(@.a)]",
        ] {
            assert!(parse_path(path).is_err(), "{path}");
        }
    }

    #[test]
    fn validate_rejects_shredded_input() {
        let input: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("metadata", DataType::Binary, false)),
                Arc::new(BinaryArray::from_vec(vec![&[1, 0, 0]])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", DataType::Binary, true)),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("typed_value", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![7])) as ArrayRef,
            ),
        ]));
        VariantArray::try_new(input.as_ref()).unwrap();
        let result = validate(&input).map_err(error::from_datafusion);
        assert!(
            matches!(result, Err(EngineError::Corruption { ref reason })
            if reason == "unexpected shredded Dynamic value"),
            "{result:?}"
        );
    }

    #[test]
    fn canonical_rejects_child_null_under_present_value() {
        for child in 0..2 {
            let mut columns: Vec<ArrayRef> = vec![
                Arc::new(BinaryArray::from_vec(vec![&[1, 0, 0], &[1, 0, 0]])),
                Arc::new(BinaryArray::from_vec(vec![&[0], &[0]])),
            ];
            let present: &[u8] = if child == 0 { &[1, 0, 0] } else { &[0] };
            columns[child] = Arc::new(BinaryArray::from(vec![Some(present), None]));
            let fields = vec![
                Field::new("metadata", DataType::Binary, true),
                Field::new("value", DataType::Binary, true),
            ]
            .into();
            let input: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
            VariantArray::try_new(input.as_ref()).unwrap();
            let result = canonical(&input).map_err(error::from_datafusion);
            assert!(
                matches!(result, Err(EngineError::ComponentFailed { ref reason, .. })
                if reason == "Variant child NULL under a present value"),
                "canonical must reject a NULL child under a present value: child={child}, {result:?}"
            );
            // The same child NULL is valid when the enclosing value is NULL.
            let array = input.as_any().downcast_ref::<StructArray>().unwrap();
            let masked: ArrayRef = Arc::new(StructArray::new(
                array.fields().clone(),
                array.columns().to_vec(),
                Some(NullBuffer::from(vec![true, false])),
            ));
            let output = canonical(&masked).unwrap();
            assert!(!output.is_null(0));
            assert!(output.is_null(1));
        }
    }
}

#[cfg(test)]
mod insert_prototype {
    use datafusion::catalog::MemTable;
    use datafusion::logical_expr::create_udf;
    use datafusion::prelude::SessionContext;

    use super::*;

    #[tokio::test]
    async fn sql_insert_prototype_round_trips_dynamic_and_parameters() {
        let session = SessionContext::new();
        for function in functions() {
            session.register_udf(function);
        }
        let target = variant_field("value", true);
        session.register_udf(create_udf(
            "variant_from_json",
            vec![DataType::Utf8],
            target.data_type().clone(),
            Volatility::Immutable,
            Arc::new(|args| {
                let input = args[0].to_array(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    ColumnarValue::Scalar(_) => 1,
                })?;
                let value: ArrayRef = variant_compute::json_to_variant(&input)
                    .map_err(|e| invalid(e.to_string()))?
                    .into();
                let array = canonical(&value)?;
                match &args[0] {
                    ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(
                        ScalarValue::try_from_array(&array, 0)?,
                    )),
                    ColumnarValue::Array(_) => Ok(ColumnarValue::Array(array)),
                }
            }),
        ));
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            target,
        ]));
        session
            .register_table(
                "events",
                Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
            )
            .unwrap();
        let insert = "INSERT INTO events (id,value) VALUES (CAST($1 AS BIGINT),variant_from_json(CAST($2 AS VARCHAR)))";
        for (id, json) in [
            (1, Some(r#"{"region":"SG"}"#)),
            (2, Some("[3,4]")),
            (3, Some("7")),
            (4, None),
            (5, Some("null")),
        ] {
            session
                .sql(insert)
                .await
                .unwrap()
                .with_param_values(vec![
                    ScalarValue::Int64(Some(id)),
                    ScalarValue::Utf8(json.map(str::to_owned)),
                ])
                .unwrap()
                .collect()
                .await
                .unwrap();
        }
        let frame = session
            .sql("INSERT INTO events VALUES (6,variant_from_json('6')), (7,variant_from_json('{'))")
            .await;
        if let Ok(frame) = frame {
            assert!(frame.collect().await.is_err());
        }
        let rows = session
            .sql("SELECT variant_to_json(value),value IS NULL FROM events ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let actual = rows
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(|i| {
                    (
                        ScalarValue::try_from_array(b.column(0), i).unwrap(),
                        ScalarValue::try_from_array(b.column(1), i).unwrap(),
                    )
                })
            })
            .collect::<Vec<_>>();
        let expected = [
            (Some(r#"{"region":"SG"}"#), false),
            (Some("[3,4]"), false),
            (Some("7"), false),
            (None, true),
            (Some("null"), false),
        ];
        assert_eq!(
            actual,
            expected.map(|(v, n)| (
                ScalarValue::Utf8(v.map(str::to_owned)),
                ScalarValue::Boolean(Some(n))
            ))
        );
        let b = session
            .sql("SELECT variant_get(value,'$.region','STRING') FROM events WHERE id=1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(b[0].column(0), 0).unwrap(),
            ScalarValue::Utf8(Some("SG".into()))
        );
    }
}
