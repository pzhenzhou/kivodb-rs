//! Translate a complete typed path predicate on one file into a Vortex filter.
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::logical_expr_common::casts::try_cast_literal_to_type;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use parquet_variant::VariantPathElement;
use vortex::dtype::DType;
use vortex::expr::{self, Expression};
use vortex::scalar::Scalar;

use super::extract::{self, DynamicPlan};
use super::statistics::Path;
use crate::query::snapshot::FileVisibility;

pub(in crate::query) fn for_file(
    filter: &Arc<dyn PhysicalExpr>,
    visibility: &FileVisibility,
    dynamic_plan: Option<&DynamicPlan>,
) -> Option<Expression> {
    let allow_partial_and = !contains_strict_variant_get(filter);
    translate(filter, visibility, dynamic_plan, allow_partial_and)
}

fn contains_strict_variant_get(filter: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    let _ = datafusion::common::tree_node::TreeNode::apply(filter, |expr| {
        if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
            && function.name() == "variant_get"
            && function.args().len() == 3
        {
            found = true;
            return Ok(datafusion::common::tree_node::TreeNodeRecursion::Stop);
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    found
}

fn translate(
    filter: &Arc<dyn PhysicalExpr>,
    visibility: &FileVisibility,
    dynamic_plan: Option<&DynamicPlan>,
    allow_partial_and: bool,
) -> Option<Expression> {
    if let Some(binary) = filter.downcast_ref::<BinaryExpr>() {
        if *binary.op() == Operator::And && allow_partial_and {
            let left = translate(binary.left(), visibility, dynamic_plan, true);
            let right = translate(binary.right(), visibility, dynamic_plan, true);
            return match (left, right) {
                (Some(left), Some(right)) => Some(expr::and(left, right)),
                (Some(left), None) => Some(left),
                (None, Some(right)) => Some(right),
                (None, None) => None,
            };
        }
        let left = translate(binary.left(), visibility, dynamic_plan, false)?;
        let right = translate(binary.right(), visibility, dynamic_plan, false)?;
        let op = match binary.op() {
            Operator::Eq => expr::eq,
            Operator::NotEq => expr::not_eq,
            Operator::Lt => expr::lt,
            Operator::LtEq => expr::lt_eq,
            Operator::Gt => expr::gt,
            Operator::GtEq => expr::gt_eq,
            Operator::And => expr::and,
            Operator::Or => expr::or,
            _ => return None,
        };
        return Some(op(left, right));
    }
    if let Some(null) = filter.downcast_ref::<IsNullExpr>() {
        return Some(expr::is_null(translate(
            null.arg(),
            visibility,
            dynamic_plan,
            false,
        )?));
    }
    if let Some(null) = filter.downcast_ref::<IsNotNullExpr>() {
        return Some(expr::is_not_null(translate(
            null.arg(),
            visibility,
            dynamic_plan,
            false,
        )?));
    }
    if let Some(not) = filter.downcast_ref::<NotExpr>()
        && not.arg().is::<InListExpr>()
    {
        return Some(expr::not(translate(
            not.arg(),
            visibility,
            dynamic_plan,
            false,
        )?));
    }
    if let Some(literal) = filter.downcast_ref::<Literal>() {
        return scalar(literal.value()).map(expr::lit);
    }
    let list = filter.downcast_ref::<InListExpr>();
    let (path, needle) = typed_path(
        list.map_or(filter, InListExpr::expr),
        visibility,
        dynamic_plan,
    )?;
    if !path.supports_vortex_pushdown() {
        return None;
    }
    let directory = visibility.directories.as_ref()?.files.as_ref()?;
    let file = visibility.file().data().file_id();
    let complete = path.complete(directory, file);
    let Some(list) = list else {
        return complete.then_some(needle);
    };
    // Keep the zone expression on the physical leaf. For a widened integer
    // path, every literal must round-trip through the stored type.
    let narrow = if complete {
        None
    } else {
        Some(path.narrower_integer(directory, file)?)
    };
    let values = list
        .list()
        .iter()
        .map(|item| {
            let value = item.downcast_ref::<Literal>()?.value();
            if value.is_null() {
                Some(Scalar::null(DType::Null))
            } else if let Some(ty) = &narrow {
                scalar(&try_cast_literal_to_type(value, ty)?)
            } else {
                scalar(value)
            }
        })
        .collect::<Option<Vec<_>>>()?;
    // InListExpr validates the operand type. Empty and all-null lists stay
    // with DataFusion. Otherwise Vortex preserves SQL NULL under negation.
    let dtype = values.iter().find(|v| !v.is_null())?.dtype().clone();
    let membership = expr::in_list_of(needle, dtype, values).ok()?;
    Some(if list.negated() {
        expr::not(membership)
    } else {
        membership
    })
}

fn scalar(value: &ScalarValue) -> Option<Scalar> {
    Some(match value {
        ScalarValue::Boolean(Some(v)) => (*v).into(),
        ScalarValue::Int8(Some(v)) => (*v).into(),
        ScalarValue::Int16(Some(v)) => (*v).into(),
        ScalarValue::Int32(Some(v)) => (*v).into(),
        ScalarValue::Int64(Some(v)) => (*v).into(),
        ScalarValue::Float64(Some(v)) if v.is_finite() => (*v).into(),
        ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => v.as_str().into(),
        _ => return None,
    })
}

fn typed_path(
    filter: &Arc<dyn PhysicalExpr>,
    visibility: &FileVisibility,
    dynamic_plan: Option<&DynamicPlan>,
) -> Option<(Path, Expression)> {
    if let Some(column) = filter.downcast_ref::<Column>()
        && let Some(plan) = dynamic_plan
        && let Some(spec) = plan.find_by_name(column.name())
    {
        let path = spec.stats_path()?;
        let field = visibility.schema.fields().get(spec.source_index)?;
        if visibility.path_patched(field.id, &spec.field_names) {
            return None;
        }
        return Some((
            path,
            extract::vortex_typed_expr(&format!("f_{}", field.id), &spec.field_names),
        ));
    }
    let function = filter.downcast_ref::<ScalarFunctionExpr>()?;
    if !matches!(function.name(), "variant_get" | "try_variant_get") {
        return None;
    }
    let path = Path::bind(function, &visibility.schema)?;
    let root = function.args()[0].downcast_ref::<Column>()?;
    let field = visibility.schema.fields().get(root.index())?;
    let mut node = expr::col(format!("f_{}", field.id));
    let parts = super::parse_path(
        function.args()[1]
            .downcast_ref::<Literal>()?
            .value()
            .try_as_str()??,
    )
    .ok()?;
    let mut names = Vec::new();
    for part in parts.iter() {
        let VariantPathElement::Field { name } = part else {
            return None;
        };
        names.push(name.to_string());
        node = expr::get_item(name.as_ref(), expr::get_item("typed_value", node));
    }
    if visibility.path_patched(field.id, &names) {
        return None;
    }
    Some((path, expr::get_item("typed_value", node)))
}
