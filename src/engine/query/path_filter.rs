//! Translate a complete typed path predicate on one file into a Vortex filter.
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use parquet_variant::VariantPathElement;
use vortex::array::expr::{self, Expression};

use super::path_statistics::Path;
use super::snapshot::FileVisibility;

pub(super) fn for_file(
    filter: &Arc<dyn PhysicalExpr>,
    visibility: &FileVisibility,
) -> Option<Expression> {
    if let Some(binary) = filter.downcast_ref::<BinaryExpr>() {
        let left = for_file(binary.left(), visibility)?;
        let right = for_file(binary.right(), visibility)?;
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
        return Some(expr::is_null(for_file(null.arg(), visibility)?));
    }
    if let Some(null) = filter.downcast_ref::<IsNotNullExpr>() {
        return Some(expr::is_not_null(for_file(null.arg(), visibility)?));
    }
    if let Some(literal) = filter.downcast_ref::<Literal>() {
        return Some(match literal.value() {
            ScalarValue::Boolean(Some(v)) => expr::lit(*v),
            ScalarValue::Int32(Some(v)) => expr::lit(*v),
            ScalarValue::Int64(Some(v)) => expr::lit(*v),
            ScalarValue::Float64(Some(v)) if v.is_finite() => expr::lit(*v),
            ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => expr::lit(v.as_str()),
            _ => return None,
        });
    }
    let function = filter.downcast_ref::<ScalarFunctionExpr>()?;
    if !matches!(function.name(), "variant_get" | "try_variant_get") {
        return None;
    }
    let path = Path::bind(function, &visibility.schema)?;
    // Vortex's native DOUBLE comparison distinguishes signed zeros. Leave
    // predicates using this operand to the residual SQL filter.
    if path.target == arrow_schema::DataType::Float64 {
        return None;
    }
    let directory = visibility.directories.as_ref()?.files.as_ref()?;
    if !path.complete(directory, visibility.file().data().file_id()) {
        return None;
    }
    let root = function.args()[0].downcast_ref::<Column>()?;
    let field = visibility.schema.fields().get(root.index())?;
    let mut node = expr::col(format!("f_{}", field.id));
    let path = super::dynamic::parse_path(
        function.args()[1]
            .downcast_ref::<Literal>()?
            .value()
            .try_as_str()??,
    )
    .ok()?;
    for part in path.iter() {
        let VariantPathElement::Field { name } = part else {
            return None;
        };
        node = expr::get_item(name.as_ref(), expr::get_item("typed_value", node));
    }
    Some(expr::get_item("typed_value", node))
}
