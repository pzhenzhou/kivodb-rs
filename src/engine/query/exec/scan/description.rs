//! Immutable source coordinates survive physical filter and projection replacements.
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::equivalence::ProjectionMapping;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{ConstExpr, EquivalenceProperties, PhysicalExpr, utils};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::filter_pushdown::PushedDown;
use datafusion::physical_plan::projection::{self, ProjectionExec};
use datafusion::physical_plan::{Partitioning, PlanProperties, filter};

use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::query::access::{Candidates, FileProjection};
use crate::query::dynamic::extract::DynamicPlan;
use crate::query::dynamic::projection::Paths;
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::filter::ScanFilter;
use crate::query::source::{Pushdown, predicate};

#[derive(Clone, Debug)]
pub(in crate::query) struct ScanDescription {
    relation: SchemaRef,
    columns: Vec<usize>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    real_columns: usize,
    dynamic: Option<Arc<DynamicPlan>>,
    paths: Option<Arc<Paths>>,
    pub limit: Option<usize>,
    exact: Vec<Arc<dyn PhysicalExpr>>,
    compiled_filter: Arc<ScanFilter>,
}

impl ScanDescription {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::query) fn new(
        relation: SchemaRef,
        columns: Vec<usize>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        real_columns: usize,
        dynamic: Option<Arc<DynamicPlan>>,
        paths: Option<Arc<Paths>>,
        limit: Option<usize>,
    ) -> Self {
        let limit = limit.filter(|_| predicate.is_none());
        let compiled_filter = Arc::new(ScanFilter::new(
            predicate.as_ref(),
            &relation,
            real_columns,
            dynamic.as_deref(),
        ));
        Self {
            relation,
            columns,
            predicate,
            real_columns,
            dynamic,
            paths,
            limit,
            exact: Vec::new(),
            compiled_filter,
        }
    }

    pub(in crate::query::exec) fn filtered(&self) -> bool {
        self.predicate.is_some() || !self.exact.is_empty()
    }

    pub(super) fn candidates(
        &self,
        snapshot: &QuerySnapshot,
    ) -> std::result::Result<Candidates, EngineError> {
        let predicate = match (&self.predicate, self.exact.is_empty()) {
            (predicate, true) => predicate.clone(),
            (predicate, false) => Some(utils::conjunction(
                predicate
                    .iter()
                    .chain(&self.exact)
                    .cloned()
                    .collect::<Vec<_>>(),
            )),
        };
        let strict = predicate.as_ref().is_some_and(predicate::strict_variant);
        Candidates::new(
            snapshot,
            predicate,
            strict,
            &self.relation,
            self.dynamic.as_deref(),
        )
    }

    pub(super) fn output(&self) -> Result<SchemaRef> {
        Ok(Arc::new(self.relation.project(&self.columns)?))
    }

    pub(super) fn projection(&self) -> FileProjection {
        FileProjection::from_indices(Some(&self.columns), self.dynamic.as_deref())
            .with_paths(self.paths.as_ref())
    }

    pub(in crate::query::exec) fn filter(&self) -> Arc<ScanFilter> {
        self.compiled_filter.clone()
    }

    fn compile_filter(&self) -> Arc<ScanFilter> {
        let mut conjuncts = self.predicate.as_ref().map_or_else(Vec::new, |predicate| {
            utils::split_conjunction(predicate)
                .into_iter()
                .cloned()
                .collect()
        });
        for exact in &self.exact {
            if !conjuncts.contains(exact) {
                conjuncts.push(exact.clone());
            }
        }
        let predicate = (!conjuncts.is_empty()).then(|| utils::conjunction(conjuncts));
        Arc::new(ScanFilter::new(
            predicate.as_ref(),
            &self.relation,
            self.real_columns,
            self.dynamic.as_deref(),
        ))
    }

    pub(super) fn pushdown(&self, table: &TableDef) -> Pushdown {
        // The streaming adapter needs an explicit residual even when DataFusion
        // keeps its own filter above the scan.
        let mut exact = self.exact.clone();
        if self
            .dynamic
            .as_ref()
            .is_some_and(|plan| plan.columns().iter().any(|c| c.json_root()))
            && let Some(filter) = &self.predicate
        {
            for part in utils::split_conjunction(filter) {
                if predicate::exact(part, &self.relation, self.relation.fields().len())
                    && !exact.contains(part)
                {
                    exact.push(part.clone());
                }
            }
        }
        Pushdown::new(
            self.predicate.as_ref(),
            table,
            &self.relation,
            self.dynamic.clone(),
        )
        .with_exact(exact, self.relation.clone())
    }

    pub(super) fn absorb(
        &self,
        filters: &[Arc<dyn PhysicalExpr>],
    ) -> Result<(Self, Vec<PushedDown>)> {
        let mut updated = self.clone();
        let mut results = Vec::with_capacity(filters.len());
        let evaluated = self
            .predicate
            .as_ref()
            .map(utils::split_conjunction)
            .unwrap_or_default();
        let mut added_evaluation = false;
        let strict = self
            .predicate
            .as_ref()
            .is_some_and(predicate::strict_variant);
        for filter in filters {
            let source = filter
                .clone()
                .transform_up(|expr| {
                    let Some(column) = expr.downcast_ref::<Column>() else {
                        return Ok(Transformed::no(expr));
                    };
                    let index = self.columns.get(column.index()).copied().ok_or_else(|| {
                        DataFusionError::Internal("scan filter column outside projection".into())
                    })?;
                    if self.relation.field(index).name() != column.name() {
                        return Err(DataFusionError::Internal(
                            "scan filter column name mismatch".into(),
                        ));
                    }
                    Ok(Transformed::yes(
                        Arc::new(Column::new(column.name(), index)) as Arc<dyn PhysicalExpr>,
                    ))
                })?
                .data;
            if !strict && predicate::exact(&source, &self.relation, self.real_columns) {
                if !updated.exact.contains(&source) {
                    added_evaluation |= !evaluated.contains(&&source);
                    updated.exact.push(source);
                }
                updated.limit = None;
                results.push(PushedDown::Yes);
            } else {
                results.push(PushedDown::No);
            }
        }
        if added_evaluation {
            updated.compiled_filter = updated.compile_filter();
        }
        Ok((updated, results))
    }

    pub(super) fn project(&self, projection: &ProjectionExec) -> Result<Option<Self>> {
        if !projection::all_alias_free_columns(projection.expr()) {
            return Ok(None);
        }
        let mut updated = self.clone();
        updated.columns = projection
            .expr()
            .iter()
            .map(|expr| {
                let column = expr
                    .expr
                    .downcast_ref::<Column>()
                    .expect("alias-free column");
                self.columns.get(column.index()).copied().ok_or_else(|| {
                    DataFusionError::Internal("scan output column outside projection".into())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(updated))
    }

    // DataFusion 56 exposes this extraction through its deprecated public wrapper.
    #[allow(deprecated)]
    pub(super) fn properties(&self, partitions: usize) -> Result<PlanProperties> {
        if self.exact.is_empty() {
            return Ok(PlanProperties::new(
                EquivalenceProperties::new(self.output()?),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative));
        }
        let mut equivalence = EquivalenceProperties::new(self.relation.clone());
        for filter in &self.exact {
            let (pairs, _) = filter::collect_columns_from_predicate(filter);
            for (left, right) in pairs {
                equivalence.add_equal_conditions(left.clone(), right.clone())?;
            }
            let constants = ConstExpr::collect_predicate_constants(&equivalence, filter);
            equivalence.add_constants(constants)?;
        }
        let output = self.output()?;
        let mapping = ProjectionMapping::from_indices(&self.columns, &self.relation)?;
        let equivalence = equivalence.project(&mapping, output);
        Ok(PlanProperties::new(
            equivalence,
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative))
    }

    pub(super) fn visit(
        &self,
        visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for predicate in self.predicate.iter().chain(&self.exact) {
            if visit(predicate)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
}
