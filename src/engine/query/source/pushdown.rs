//! Total scalar predicates that Vortex may evaluate even on invisible rows.
use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::source::DataSource;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, utils};
use datafusion::physical_plan::filter_pushdown::PushedDown;

use super::predicate::Backend;
use super::{conform, predicate};
use crate::common::schema::TableDef;
use crate::query::dynamic::extract::DynamicPlan;
use crate::query::snapshot::FileVisibility;

/// Safe conjuncts over the file schema. DataFusion retains the full predicate.
#[derive(Default)]
pub(in crate::query) struct Pushdown {
    filters: Vec<Arc<dyn PhysicalExpr>>,
    dynamic_predicate: Option<Arc<dyn PhysicalExpr>>,
    dynamic_plan: Option<Arc<DynamicPlan>>,
    exact: Vec<Arc<dyn PhysicalExpr>>,
    relation: Option<SchemaRef>,
    stored: Option<SchemaRef>,
}

impl Pushdown {
    pub(in crate::query) fn new(
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        table: &TableDef,
        relation: &SchemaRef,
        dynamic_plan: Option<Arc<DynamicPlan>>,
    ) -> Self {
        let stored = conform::file_schema(table, relation);
        let Some(predicate) = predicate else {
            return Self {
                stored: Some(stored),
                ..Self::default()
            };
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
                ..Self::default()
            };
        }
        let filters = utils::split_conjunction(predicate)
            .into_iter()
            .filter(|expression| {
                expression.data_type(relation).ok() == Some(DataType::Boolean)
                    && predicate::eligible(expression, relation, &stored, Backend::Vortex)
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
            stored: Some(stored),
            dynamic_predicate: dynamic.then(|| predicate.clone()),
            dynamic_plan,
            ..Self::default()
        }
    }

    /// Translate dynamic path predicates for one file when all referenced paths are complete.
    pub(in crate::query) fn path_filter(
        &self,
        visibility: &FileVisibility,
    ) -> Option<vortex::expr::Expression> {
        let predicate = self.dynamic_predicate.as_ref()?;
        crate::query::dynamic::filter::for_file(predicate, visibility, self.dynamic_plan.as_deref())
    }

    pub(in crate::query) fn with_exact(
        mut self,
        exact: Vec<Arc<dyn PhysicalExpr>>,
        relation: SchemaRef,
    ) -> Self {
        self.exact = exact;
        self.relation = Some(relation);
        self
    }

    pub(super) fn inputs(&self) -> Vec<super::ProjectionSlot> {
        let mut columns = self
            .exact
            .iter()
            .flat_map(utils::collect_columns)
            .map(|column| column.index())
            .collect::<Vec<_>>();
        columns.sort_unstable();
        columns.dedup();
        crate::query::access::FileProjection::from_indices(
            Some(&columns),
            self.dynamic_plan.as_deref(),
        )
        .slots_or_all(0)
    }

    pub(super) fn field(&self, index: usize) -> &Arc<arrow_schema::Field> {
        &self
            .relation
            .as_ref()
            .expect("exact inputs have a relation")
            .fields()[index]
    }

    /// Preserve each adapter decision. Only accepted exact predicates need a fallback.
    #[cfg(test)]
    pub(in crate::query) fn apply(
        &self,
        source: Arc<dyn DataSource>,
        config: &ConfigOptions,
    ) -> DataFusionResult<Applied> {
        self.apply_visible(source, config, None)
    }

    pub(super) fn apply_visible(
        &self,
        source: Arc<dyn DataSource>,
        config: &ConfigOptions,
        visibility: Option<&FileVisibility>,
    ) -> DataFusionResult<Applied> {
        let unchanged = |expr: &Arc<dyn PhysicalExpr>| {
            #[cfg(test)]
            if visibility
                .is_some_and(|v| crate::query::dynamic::probe::force_residual(v.schema.identity()))
            {
                return false;
            }
            !visibility.is_some_and(|v| {
                utils::collect_columns(expr).iter().any(|column| {
                    v.schema
                        .fields()
                        .get(column.index())
                        .is_some_and(|f| v.field_patched(f.id))
                })
            })
        };
        let source_schema = source.eq_properties().schema().clone();
        let mut offers = self
            .filters
            .iter()
            .filter(|filter| unchanged(filter))
            .filter_map(|filter| utils::reassign_expr_columns(filter.clone(), &source_schema).ok())
            .collect::<Vec<_>>();
        let mut positions = Vec::with_capacity(self.exact.len());
        for exact in &self.exact {
            let relation = self
                .relation
                .as_ref()
                .expect("exact predicates have a relation");
            let safe = self.stored.as_ref().is_some_and(|stored| {
                predicate::eligible(exact, relation, stored, Backend::Vortex)
            });
            let rewritten = if safe && unchanged(exact) {
                exact
                    .clone()
                    .transform_up(|expr| {
                        let Some(column) = expr.downcast_ref::<Column>() else {
                            return Ok(Transformed::no(expr));
                        };
                        let stored = self.stored.as_ref().ok_or_else(|| {
                            DataFusionError::Internal("exact scan has no stored schema".into())
                        })?;
                        let name = stored.field(column.index()).name();
                        let index = source_schema.index_of(name)?;
                        Ok(Transformed::yes(
                            Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>
                        ))
                    })
                    .ok()
                    .map(|result| result.data)
            } else {
                None
            };
            if let Some(filter) = rewritten {
                let position = match offers.iter().position(|offered| offered == &filter) {
                    Some(position) => position,
                    None => {
                        offers.push(filter);
                        offers.len() - 1
                    }
                };
                positions.push(Some(position));
            } else {
                positions.push(None);
            }
        }
        let pushed = source.try_pushdown_filters(offers.clone(), config)?;
        if pushed.filters.len() != offers.len() {
            return Err(DataFusionError::Internal(
                "Vortex filter result count mismatch".into(),
            ));
        }
        let residual = self
            .exact
            .iter()
            .zip(positions)
            .filter(|(_, position)| {
                position.is_none_or(|index| matches!(pushed.filters[index], PushedDown::No))
            })
            .map(|(filter, _)| filter.clone())
            .collect();
        Ok(Applied {
            pushed: pushed.filters.iter().any(|f| !matches!(f, PushedDown::No)),
            source: pushed.updated_node.unwrap_or(source),
            residual,
        })
    }
}

pub(in crate::query) struct Applied {
    pub(super) pushed: bool,
    pub source: Arc<dyn DataSource>,
    pub residual: Vec<Arc<dyn PhysicalExpr>>,
}

impl Applied {
    pub(super) fn residual_for(
        &self,
        schema: &SchemaRef,
    ) -> DataFusionResult<Option<Arc<dyn PhysicalExpr>>> {
        let predicates = self
            .residual
            .iter()
            .map(|predicate| utils::reassign_expr_columns(predicate.clone(), schema))
            .collect::<DataFusionResult<Vec<_>>>()?;
        Ok(utils::conjunction_opt(predicates))
    }
}

#[cfg(test)]
#[path = "pushdown_tests.rs"]
mod tests;
