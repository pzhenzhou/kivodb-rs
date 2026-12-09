//! Normalize a single known table scan. All parameter values and providers stay request-local.
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalTableSource, TableSource};

use crate::query::dynamic;

const MAX_NODES: usize = 256;

pub(in crate::query) struct Template {
    plan: LogicalPlan,
    pub names: HashSet<String>,
    pub(super) weight: usize,
}

fn replace(plan: LogicalPlan, source: Arc<dyn TableSource>) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up(|node| {
            Ok(match node {
                LogicalPlan::TableScan(mut scan) => {
                    scan.source = source.clone();
                    Transformed::yes(LogicalPlan::TableScan(scan))
                }
                other => Transformed::no(other),
            })
        })?
        .data)
}

impl Template {
    pub(in crate::query) fn direct_table(statement: &datafusion::sql::parser::Statement) -> bool {
        use datafusion::sql::parser::Statement;
        use datafusion::sql::sqlparser::ast::{SetExpr, Statement as SqlStatement, TableFactor};
        let Statement::Statement(statement) = statement else {
            return false;
        };
        let SqlStatement::Query(query) = statement.as_ref() else {
            return false;
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        matches!(select.from.as_slice(), [table] if table.joins.is_empty() && matches!(table.relation, TableFactor::Table {args: None, ..}))
            && query.with.is_none()
    }

    pub(in crate::query) fn new(
        plan: &LogicalPlan,
        provider: Arc<dyn TableProvider>,
        names: &HashSet<String>,
        sql_len: usize,
        capacity: usize,
    ) -> Result<Option<Self>> {
        if names.is_empty() {
            return Ok(None);
        }
        let mut nodes = 0;
        let mut scans = 0;
        let mut eligible = true;
        let mut weight = 1024usize;
        plan.apply(|node| {
            nodes += 1;
            eligible &= match node {
                LogicalPlan::TableScan(scan) => {
                    scans += 1;
                    source_as_provider(&scan.source)
                        .is_ok_and(|source| Arc::ptr_eq(&source, &provider))
                }
                LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::SubqueryAlias(_) => true,
                _ => false,
            };
            // Count shared fields on every occurrence. Include schema qualifiers,
            // generated field names, allocation headers and vector slack.
            let mut schema_bytes = 0usize;
            for (qualifier, field) in node.schema().iter() {
                schema_bytes = schema_bytes
                    .saturating_add(field.size())
                    .saturating_add(128)
                    .saturating_add(qualifier.map_or(0, |q| q.to_string().len()));
            }
            for (k, v) in node.schema().metadata() {
                schema_bytes = schema_bytes
                    .saturating_add(k.capacity())
                    .saturating_add(v.capacity())
                    .saturating_add(128);
            }
            for dependency in node.schema().functional_dependencies().iter() {
                let indices = dependency
                    .source_indices
                    .capacity()
                    .saturating_add(dependency.target_indices.capacity());
                schema_bytes = schema_bytes
                    .saturating_add(128)
                    .saturating_add(indices.saturating_mul(size_of::<usize>()));
            }
            weight = weight.saturating_add(schema_bytes.saturating_mul(2));
            node.apply_expressions(|expr| {
                expr.apply(|e| {
                    nodes += 1;
                    eligible &= match e {
                        Expr::Literal(value, None) => {
                            weight = weight.saturating_add(value.size());
                            true
                        }
                        Expr::Alias(alias) => alias.metadata.is_none(),
                        Expr::Cast(cast) => {
                            weight = weight.saturating_add(cast.field.size());
                            true
                        }
                        Expr::TryCast(cast) => {
                            weight = weight.saturating_add(cast.field.size());
                            true
                        }
                        Expr::Placeholder(param) => {
                            weight =
                                weight.saturating_add(param.field.as_ref().map_or(0, |f| f.size()));
                            true
                        }
                        Expr::Column(_)
                        | Expr::BinaryExpr(_)
                        | Expr::IsNull(_)
                        | Expr::IsNotNull(_)
                        | Expr::Not(_)
                        | Expr::InList(_)
                        | Expr::Like(_)
                        | Expr::Between(_)
                        | Expr::Case(_) => true,
                        Expr::ScalarFunction(f) => dynamic::is_variant_function(&f.func),
                        Expr::AggregateFunction(f) => {
                            let func = f.func.inner();
                            func.downcast_ref::<Count>().is_some()
                                || func.downcast_ref::<Sum>().is_some()
                                || func.downcast_ref::<Min>().is_some()
                                || func.downcast_ref::<Max>().is_some()
                                || func.downcast_ref::<Avg>().is_some()
                        }
                        _ => false,
                    };
                    Ok(if eligible && nodes <= MAX_NODES {
                        TreeNodeRecursion::Continue
                    } else {
                        TreeNodeRecursion::Stop
                    })
                })
            })?;
            Ok(if eligible && nodes <= MAX_NODES {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        if !eligible || scans != 1 || nodes > MAX_NODES {
            return Ok(None);
        }
        // Each expression may retain its own qualified name, type, function
        // reference and child allocation. SQL length bounds authored names.
        weight = weight.saturating_add(nodes.saturating_mul(1024 + sql_len));
        if weight > capacity {
            return Ok(None);
        }
        let source = Arc::new(LogicalTableSource::new(provider.schema()));
        Ok(Some(Self {
            plan: replace(plan.clone(), source)?,
            names: names.clone(),
            weight,
        }))
    }

    pub(in crate::query) fn instantiate(
        &self,
        provider: Arc<dyn TableProvider>,
    ) -> Result<LogicalPlan> {
        replace(self.plan.clone(), provider_as_source(provider))
    }
}
