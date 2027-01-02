//! Request-local DataFusion planning and execution.
//!
//! DataFusion parses, plans, optimizes and executes SQL. KivoDB gives it one
//! table at one snapshot, the query's memory view and its partition limit. The
//! session registers nothing that reads files or URLs.
mod defaults;
pub(in crate::query) mod plan_cache;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::SchemaRef;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::dataframe::DataFrame;
use datafusion::execution::disk_manager::DiskManager;
#[cfg(test)]
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::{SQLOptions, SessionConfig};
use futures_util::StreamExt;

pub(in crate::query) use self::defaults::PlanningDefaults;
use self::plan_cache::{Borrow, Lookup, PlanCache, Template};
#[cfg(test)]
use super::scan::ScanContext;
use super::table::KivoTable;
use super::views;
#[cfg(test)]
use crate::common::config::QueryConfig;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::query::error::{from_datafusion, from_sql};
use crate::query::{BatchStream, Registration, dynamic, memory, ordering};

pub(in crate::query) struct BoundFrame {
    // A hit can share immutable expression storage through admission and
    // optimization. Keep its cache weight until executable planning finishes.
    _template: Option<Arc<Borrow>>,
    state: SessionState,
    runtime: Arc<RuntimeEnv>,
    plan: LogicalPlan,
    provider: Arc<KivoTable>,
    physical: Option<Arc<dyn ExecutionPlan>>,
    stateful: bool,
    single_scan: bool,
    output: SchemaRef,
}

/// Plan `sql` over the table of `context` and start its execution stream.
/// Errors before execution (SQL, plan, Dynamic use) return here.
#[cfg(test)]
pub(in crate::query) async fn plan(
    context: Arc<ScanContext>,
    sql: &str,
) -> Result<BatchStream, EngineError> {
    let disk = Arc::new(
        DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Disabled)
            .build()
            .map_err(from_datafusion)?,
    );
    let work = Arc::<plan_cache::PlanningWork>::default();
    let minimum = QueryConfig::default().operator_min_bytes as usize;
    let defaults = PlanningDefaults::new(1, minimum, &work)?;
    let table = Arc::new(KivoTable::observed(context.clone(), work));
    let mut frame = bind(
        &defaults,
        table,
        context.snapshot.view().schema(),
        sql,
        &[],
        context.base.reads.registration.memory().clone(),
        config(context.partitions, minimum),
        disk,
        None,
    )
    .await?;
    if frame.stateful {
        frame.optimize()?;
    }
    execute(frame, &context.base.reads.registration).await
}

/// Keep the merge reservation within the admitted per-operator minimum.
fn config(partitions: usize, operator_minimum: usize) -> SessionConfig {
    let mut config = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    let merge = &mut config.options_mut().execution.sort_spill_reservation_bytes;
    *merge = (*merge).min(operator_minimum);
    config
}

/// A miss may publish only while the originating query remains live.
pub(in crate::query) struct CacheAccess<'a> {
    pub cache: &'a PlanCache,
    pub live: &'a (dyn Fn() -> Result<(), EngineError> + Sync),
}

/// Bind SQL against the request-local table and function registry.
#[allow(clippy::too_many_arguments)]
pub(in crate::query) async fn bind(
    defaults: &PlanningDefaults,
    provider: Arc<KivoTable>,
    table_def: &TableDef,
    sql: &str,
    params: &[ArrayRef],
    memory: Arc<dyn MemoryPool>,
    config: SessionConfig,
    disk: Arc<DiskManager>,
    access: Option<CacheAccess<'_>>,
) -> Result<BoundFrame, EngineError> {
    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(memory);
    builder.disk_manager = Some(disk);
    let runtime = builder.build_arc().map_err(from_datafusion)?;
    // DDL, DML (`INSERT`, `COPY`) and statements (`SET`) are plan errors.
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    #[cfg(test)]
    let access = access.filter(|_| !provider.reference());
    let lookup = match &access {
        Some(access) if !params.is_empty() => access.cache.lookup(table_def, sql)?,
        _ => Lookup::Bypass,
    };
    let mut state = defaults.request(config);
    let (frame, names, direct_table, template) = match lookup {
        Lookup::Hit(borrow) => {
            let plan = borrow
                .template
                .instantiate(provider.clone())
                .map_err(from_datafusion)?;
            (
                DataFrame::new(state, plan),
                borrow.template.names.clone(),
                true,
                Some(borrow),
            )
        }
        other => {
            #[cfg(test)]
            provider.parsed();
            // Use the public sql_with_options stages so the parsed FROM clause
            // can exclude derived tables before binding erases their boundary.
            defaults::install_table(&mut state, table_def.name(), &provider)?;
            let statement = state
                .sql_to_statement(sql, &state.config_options().sql_parser.dialect)
                .map_err(from_sql)?;
            let direct_table = Template::direct_table(&statement);
            let plan = state.statement_to_plan(statement).await.map_err(from_sql)?;
            options.verify_plan(&plan).map_err(from_sql)?;
            // Permission checks exclude DataFusion's statement handlers.
            let frame = DataFrame::new(state, plan);
            let names = frame
                .logical_plan()
                .get_parameter_names()
                .map_err(from_datafusion)?;
            if direct_table
                && let (Lookup::Miss(miss), Some(access)) = (other, access)
                && let Some(template) = Template::new(
                    frame.logical_plan(),
                    provider.clone(),
                    &names,
                    sql.len(),
                    miss.capacity,
                )
                .map_err(from_datafusion)?
            {
                access.cache.insert(miss, template, access.live)?;
            }
            (frame, names, direct_table, None)
        }
    };
    if names.len() != params.len()
        || (1..=params.len()).any(|index| !names.contains(&format!("${index}")))
    {
        return Err(EngineError::InvalidInput {
            reason: "SQL parameter count differs from supplied values".into(),
        });
    }
    let values = params
        .iter()
        .map(|array| {
            if array.len() != 1 {
                return Err(EngineError::InvalidInput {
                    reason: "each SQL parameter must contain one row".into(),
                });
            }
            ScalarValue::try_from_array(array, 0).map_err(|error| EngineError::InvalidInput {
                reason: error.to_string(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let frame = frame
        .with_param_values(values)
        .map_err(|error| EngineError::InvalidInput {
            reason: error.to_string(),
        })?;
    dynamic::check(frame.logical_plan())?;
    let (state, plan) = frame.into_parts();
    #[cfg(test)]
    let rewrite_dynamic = !crate::query::dynamic::probe::reference(table_def.identity());
    #[cfg(not(test))]
    let rewrite_dynamic = true;
    let plan = if rewrite_dynamic {
        provider
            .bind_dynamic_plan(plan, &runtime.memory_pool, &state, table_def)
            .map_err(from_datafusion)?
    } else {
        plan
    };
    provider.collect_paths(&plan).map_err(from_datafusion)?;
    let output = Arc::new(plan.schema().as_arrow().clone());
    let use_views = rewrite_dynamic && views::eligible(&plan).map_err(from_sql)?;
    let plan = if use_views {
        provider.use_views();
        views::rewrite(plan, provider.clone()).map_err(from_sql)?
    } else {
        plan
    };
    #[cfg(test)]
    crate::query::dynamic::probe::record_views(table_def.identity(), use_views);
    let plan = ordering::plan(plan).map_err(from_sql)?;
    let stateful = stateful(&plan)?;
    #[cfg(test)]
    let direct_table = direct_table && !provider.reference();
    let single_scan = stateful && direct_table && single_scan(&plan, &provider)?;
    Ok(BoundFrame {
        _template: template,
        runtime,
        state,
        plan,
        physical: None,
        output,
        provider,
        stateful,
        single_scan,
    })
}

fn single_scan(plan: &LogicalPlan, provider: &Arc<KivoTable>) -> Result<bool, EngineError> {
    let mut scans = 0;
    let mut allowed = true;
    plan.apply_with_subqueries(|node| {
        allowed &= match node {
            LogicalPlan::TableScan(scan) => {
                scans += 1;
                datafusion::datasource::source_as_provider(&scan.source).is_ok_and(|p| {
                    p.downcast_ref::<KivoTable>()
                        .is_some_and(|t| std::ptr::eq(t, provider.as_ref()))
                })
            }
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::SubqueryAlias(_) => true,
            _ => false,
        };
        Ok(if allowed {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })
    .map_err(from_datafusion)?;
    Ok(allowed && scans == 1)
}

fn stateful(plan: &LogicalPlan) -> Result<bool, EngineError> {
    let mut stateful = false;
    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::Explain(_) => return Ok(TreeNodeRecursion::Jump),
            LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Join(_) => {
                stateful = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(from_datafusion)?;
    Ok(stateful)
}

impl BoundFrame {
    fn task_context(&self) -> Arc<TaskContext> {
        // Preserve DataFusion's full function registry. Every execution task
        // uses the requesting query's pool and spill tracker.
        Arc::new(TaskContext::from(&self.state).with_runtime(self.runtime.clone()))
    }

    fn optimize(&mut self) -> Result<(), EngineError> {
        #[cfg(test)]
        {
            if self.provider.reference() {
                return Ok(());
            }
            self.provider.optimized();
        }
        self.plan = self.state.optimize(&self.plan).map_err(from_sql)?;
        Ok(())
    }

    async fn build(&self) -> Result<Arc<dyn ExecutionPlan>, EngineError> {
        #[cfg(test)]
        {
            self.provider.built();
            if self.provider.reference() {
                self.provider.optimized();
                return self
                    .state
                    .create_physical_plan(&self.plan)
                    .await
                    .map_err(from_sql);
            }
        }
        self.state
            .query_planner()
            .create_physical_plan(&self.plan, &self.state)
            .await
            .map_err(from_sql)
    }
}

/// Count independent stateful operators before admission opens objects.
pub(in crate::query) async fn operator_instances(
    bound: &mut BoundFrame,
    table: &Arc<TableDef>,
) -> Result<u64, EngineError> {
    if !bound.stateful {
        return Ok(1);
    }
    bound.optimize()?;
    if bound.single_scan && single_scan(&bound.plan, &bound.provider)? {
        bound.provider.defer_filtered(table.clone());
    }
    let plan = bound.build().await?;
    fn count(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> u64 {
        use datafusion::physical_plan::ExecutionPlanProperties;
        let mut total = match plan.name() {
            "AggregateExec"
            | "SortExec"
            | "PartialSortExec"
            | "SortPreservingMergeExec"
            | "WindowAggExec"
            | "BoundedWindowAggExec"
            | "HashJoinExec"
            | "SortMergeJoinExec"
            | "SymmetricHashJoinExec"
            | "NestedLoopJoinExec"
            | "CrossJoinExec"
            | "PiecewiseMergeJoinExec" => plan.output_partitioning().partition_count() as u64,
            _ => 0,
        };
        for child in plan.children() {
            total = total.saturating_add(count(child.as_ref()));
        }
        total
    }
    let instances = count(plan.as_ref()).max(1);
    if bound.provider.has_pending()
        || (bound.single_scan && matches!(bound.plan, LogicalPlan::EmptyRelation(_)))
    {
        bound.physical = Some(plan);
    }
    Ok(instances)
}

pub(in crate::query) async fn execute(
    mut bound: BoundFrame,
    registration: &Registration,
) -> Result<BatchStream, EngineError> {
    let plan = match bound.physical.take() {
        Some(plan) => {
            bound.provider.finish_scan(&plan).await.map_err(from_sql)?;
            plan
        }
        None => {
            if !bound.stateful {
                bound.optimize()?;
            }
            bound.build().await?
        }
    };
    if registration.is_cancelled() {
        return Err(registration.stop_reason());
    }
    #[cfg(test)]
    bound.provider.record_tree(plan.as_ref());
    // Inspect the final tree after all physical replacements and binding.
    use datafusion::common::tree_node::TreeNode;
    let mut scans = 0;
    let mut repeated = false;
    plan.apply(|node| {
        if node.downcast_ref::<super::scan::ScanExec>().is_some()
            || node.downcast_ref::<super::scan::PendingScan>().is_some()
        {
            scans += 1;
        }
        repeated |= node.downcast_ref::<super::pk::PkLookupExec>().is_some()
            || node
                .downcast_ref::<datafusion::physical_plan::recursive_query::RecursiveQueryExec>()
                .is_some();
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(from_sql)?;
    registration.classify_scans(scans, repeated);
    let stream = execute_stream(plan, bound.task_context()).map_err(from_sql)?;
    let charge = MemoryConsumer::new("canonical query output").register(registration.memory());
    let provenance = memory::provenance(registration.memory()).expect("query memory view");
    Ok(stream
        .map(move |batch| {
            views::output(
                batch.map_err(from_sql)?,
                &bound.output,
                &charge,
                &provenance,
            )
        })
        .boxed())
}
