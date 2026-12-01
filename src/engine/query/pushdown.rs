//! Total scalar predicates that Vortex may evaluate even on invisible rows.
use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::source::DataSource;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, utils};

use crate::common::schema::TableDef;
use crate::query::conform;
use crate::query::dynamic_extract::DynamicPlan;
use crate::query::snapshot::FileVisibility;

/// Safe conjuncts over the file schema. DataFusion retains the full predicate.
#[derive(Default)]
pub(in crate::query) struct Pushdown {
    filters: Vec<Arc<dyn PhysicalExpr>>,
    dynamic_predicate: Option<Arc<dyn PhysicalExpr>>,
    dynamic_plan: Option<Arc<DynamicPlan>>,
}

impl Pushdown {
    pub(in crate::query) fn new(
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        table: &TableDef,
        relation: &SchemaRef,
        dynamic_plan: Option<Arc<DynamicPlan>>,
    ) -> Self {
        let Some(predicate) = predicate else {
            return Self::default();
        };
        let mut dynamic = false;
        let mut strict = false;
        let _ = predicate.apply(|e| {
            if let Some(fun) = e.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>() {
                dynamic |= matches!(fun.name(), "variant_get" | "try_variant_get");
                strict |= fun.name() == "variant_get" && fun.args().len() == 3;
            }
            if let Some(col) = e.downcast_ref::<Column>()
                && dynamic_plan
                    .as_ref()
                    .is_some_and(|plan| plan.find_by_name(col.name()).is_some())
            {
                dynamic = true;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if strict {
            return Self {
                filters: Vec::new(),
                dynamic_predicate: Some(predicate.clone()),
                dynamic_plan,
            };
        }
        let stored = conform::file_schema(table, relation);
        let filters = utils::split_conjunction(predicate)
            .into_iter()
            .filter(|expression| {
                expression.data_type(relation).ok() == Some(DataType::Boolean)
                    && eligible(expression, relation, &stored)
            })
            .filter_map(|expression| {
                expression
                    .clone()
                    .transform_up(|expression| {
                        let Some(column) = expression.downcast_ref::<Column>() else {
                            return Ok(Transformed::no(expression));
                        };
                        Ok(Transformed::yes(Arc::new(Column::new(
                            stored.field(column.index()).name(),
                            column.index(),
                        ))
                            as Arc<dyn PhysicalExpr>))
                    })
                    .ok()
                    .map(|rewritten| rewritten.data)
            })
            .collect();
        Self {
            filters,
            dynamic_predicate: dynamic.then(|| predicate.clone()),
            dynamic_plan,
        }
    }

    /// Translate dynamic path predicates for one file when all referenced paths are complete.
    pub(in crate::query) fn path_filter(
        &self,
        visibility: &FileVisibility,
    ) -> Option<vortex::array::expr::Expression> {
        let predicate = self.dynamic_predicate.as_ref()?;
        crate::query::path_filter::for_file(predicate, visibility, self.dynamic_plan.as_deref())
    }

    /// Keep the existing source if the adapter cannot convert a safe conjunct.
    pub(in crate::query) fn apply(
        &self,
        source: Arc<dyn DataSource>,
        config: &ConfigOptions,
    ) -> DataFusionResult<Arc<dyn DataSource>> {
        let pushed = source.try_pushdown_filters(self.filters.clone(), config)?;
        Ok(pushed.updated_node.unwrap_or(source))
    }
}

fn scalar(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Utf8
            | DataType::Binary
            | DataType::Decimal128(_, _)
    ) || matches!(data_type, DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC")
}

fn eligible(expression: &Arc<dyn PhysicalExpr>, relation: &SchemaRef, stored: &SchemaRef) -> bool {
    let Ok(data_type) = expression.data_type(relation) else {
        return false;
    };
    if !scalar(&data_type) {
        return false;
    }
    if let Some(column) = expression.downcast_ref::<Column>() {
        return relation.fields().get(column.index()).is_some_and(|field| {
            field.name() == column.name()
                && stored
                    .fields()
                    .get(column.index())
                    .is_some_and(|stored_field| stored_field.data_type() == field.data_type())
        });
    }
    if expression.downcast_ref::<Literal>().is_some() {
        return true;
    }
    if let Some(binary) = expression.downcast_ref::<BinaryExpr>() {
        let left = binary.left().data_type(relation).ok();
        let right = binary.right().data_type(relation).ok();
        let compatible = match binary.op() {
            Operator::And | Operator::Or => left == Some(DataType::Boolean) && left == right,
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq => left.is_some() && left == right,
            _ => false,
        };
        return compatible
            && eligible(binary.left(), relation, stored)
            && eligible(binary.right(), relation, stored);
    }
    if let Some(list) = expression.downcast_ref::<InListExpr>() {
        let expected = list.expr().data_type(relation).ok();
        return eligible(list.expr(), relation, stored)
            && list.list().iter().all(|value| {
                value.downcast_ref::<Literal>().is_some()
                    && value.data_type(relation).ok() == expected
                    && eligible(value, relation, stored)
            });
    }
    if let Some(not) = expression.downcast_ref::<NotExpr>() {
        return not.arg().data_type(relation).ok() == Some(DataType::Boolean)
            && eligible(not.arg(), relation, stored);
    }
    if expression.downcast_ref::<IsNullExpr>().is_some()
        || expression.downcast_ref::<IsNotNullExpr>().is_some()
    {
        return expression
            .children()
            .iter()
            .all(|child| eligible(child, relation, stored));
    }
    // Float64, casts, arithmetic, functions, nested fields and Dynamic stay residual.
    false
}

#[cfg(test)]
#[path = "pushdown_tests.rs"]
mod tests;
