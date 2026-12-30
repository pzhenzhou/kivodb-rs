//! Predicate capabilities share one traversal, but retain each backend's contract.
use std::sync::Arc;

use arrow_schema::{DataType, Schema, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Backend {
    Tail,
    Exact,
    Vortex,
}

pub(in crate::query) fn strict_variant(predicate: &Arc<dyn PhysicalExpr>) -> bool {
    let mut strict = false;
    let _ = predicate.apply(|node| {
        if let Some(function) = node.downcast_ref::<ScalarFunctionExpr>()
            && function.name() == "variant_get"
            && function.args().len() == 3
        {
            strict = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    strict
}

pub(in crate::query) fn exact(
    expression: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    column_limit: usize,
) -> bool {
    if expression.data_type(schema).ok() != Some(DataType::Boolean)
        || !eligible(expression, schema, schema, Backend::Exact)
    {
        return false;
    }
    let mut references = 0;
    let mut within_limit = true;
    let _ = expression.apply(|expr| {
        if let Some(column) = expr.downcast_ref::<Column>() {
            references += 1;
            within_limit &= column.index() < column_limit;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    references > 0 && within_limit
}

pub(super) fn eligible(
    expression: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    stored: &Schema,
    backend: Backend,
) -> bool {
    let Ok(data_type) = expression.data_type(schema) else {
        return false;
    };
    if backend != Backend::Tail && !scalar(&data_type, backend) {
        return false;
    }
    if let Some(column) = expression.downcast_ref::<Column>() {
        return schema.fields().get(column.index()).is_some_and(|field| {
            field.name() == column.name()
                && (backend == Backend::Tail
                    || stored
                        .fields()
                        .get(column.index())
                        .is_some_and(|stored| field.data_type() == stored.data_type()))
        });
    }
    if expression.downcast_ref::<Literal>().is_some() {
        return true;
    }
    let child = |expression| eligible(expression, schema, stored, backend);
    if let Some(binary) = expression.downcast_ref::<BinaryExpr>() {
        let left = binary.left().data_type(schema).ok();
        let right = binary.right().data_type(schema).ok();
        let supported = match binary.op() {
            Operator::And | Operator::Or => left == Some(DataType::Boolean) && left == right,
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq => left.is_some() && left == right,
            _ => false,
        };
        return supported && child(binary.left()) && child(binary.right());
    }
    if let Some(list) = expression.downcast_ref::<InListExpr>() {
        let expected = list.expr().data_type(schema).ok();
        return child(list.expr())
            && list.list().iter().all(|item| {
                (backend == Backend::Tail || item.downcast_ref::<Literal>().is_some())
                    && item.data_type(schema).ok() == expected
                    && child(item)
            });
    }
    if let Some(like) = expression.downcast_ref::<LikeExpr>() {
        return backend != Backend::Vortex
            && (backend == Backend::Tail || like.pattern().downcast_ref::<Literal>().is_some())
            && matches!(
                like.expr().data_type(schema).ok(),
                Some(DataType::Utf8 | DataType::Utf8View)
            )
            && child(like.expr())
            && child(like.pattern());
    }
    if let Some(not) = expression.downcast_ref::<NotExpr>() {
        return not.arg().data_type(schema).ok() == Some(DataType::Boolean) && child(not.arg());
    }
    if expression.downcast_ref::<IsNullExpr>().is_some()
        || expression.downcast_ref::<IsNotNullExpr>().is_some()
    {
        return expression
            .children()
            .iter()
            .all(|expression| child(expression));
    }
    false
}

fn scalar(data_type: &DataType, backend: Backend) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Utf8
            | DataType::Binary
            | DataType::Decimal128(_, _)
    ) || (backend != Backend::Tail && data_type == &DataType::Utf8View)
        || matches!(data_type, DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC")
}
