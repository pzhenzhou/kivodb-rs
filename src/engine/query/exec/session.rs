//! One DataFusion session per query.
//!
//! DataFusion parses, plans, optimizes and executes SQL. KivoDB gives it one
//! table at one snapshot, the query's memory view and its partition limit. The
//! session registers nothing that reads files or URLs.
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::DiskManager;
#[cfg(test)]
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use futures_util::StreamExt;

#[cfg(test)]
use super::scan::ScanContext;
use super::table::KivoTable;
use super::views;
#[cfg(test)]
use crate::common::config::QueryConfig;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::query::error::{from_datafusion, from_sql};
use crate::query::{BatchStream, Registration, dynamic, ordering};

pub(in crate::query) struct BoundFrame {
    frame: DataFrame,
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
    let table = Arc::new(KivoTable::new(context.clone()));
    let frame = bind(
        table,
        context.snapshot.view().schema(),
        sql,
        &[],
        context.base.reads.registration.memory().clone(),
        config(
            context.partitions,
            QueryConfig::default().operator_min_bytes as usize,
        ),
        disk,
    )
    .await?;
    execute(frame, &context.base.reads.registration).await
}

/// Keep the merge reservation within the admitted per-operator minimum.
pub(in crate::query) fn config(partitions: usize, operator_minimum: usize) -> SessionConfig {
    let mut config = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_information_schema(false);
    let merge = &mut config.options_mut().execution.sort_spill_reservation_bytes;
    *merge = (*merge).min(operator_minimum);
    config
}

/// Bind SQL once using the table definition. Physical scan preparation starts
/// after the table has a snapshot and execution has an operator pool.
pub(in crate::query) async fn bind(
    provider: Arc<KivoTable>,
    table_def: &TableDef,
    sql: &str,
    params: &[ArrayRef],
    memory: Arc<dyn MemoryPool>,
    config: SessionConfig,
    disk: Arc<DiskManager>,
) -> Result<BoundFrame, EngineError> {
    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(memory);
    builder.disk_manager = Some(disk);
    let runtime = builder.build_arc().map_err(from_datafusion)?;
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .build();
    let session = SessionContext::new_with_state(state);
    for function in dynamic::functions() {
        session.register_udf(function);
    }
    let table = TableReference::bare(table_def.name());
    session
        .register_table(table, provider.clone())
        .map_err(from_datafusion)?;
    // DDL, DML (`INSERT`, `COPY`) and statements (`SET`) are plan errors.
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let frame = session
        .sql_with_options(sql, options)
        .await
        .map_err(from_sql)?;
    let names = frame
        .logical_plan()
        .get_parameter_names()
        .map_err(from_datafusion)?;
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
        provider.bind_dynamic_plan(plan).map_err(from_datafusion)?
    } else {
        plan
    };
    provider.collect_paths(&plan).map_err(from_datafusion)?;
    let output = Arc::new(plan.schema().as_arrow().clone());
    let use_views = rewrite_dynamic && views::eligible(&plan).map_err(from_sql)?;
    let plan = if use_views {
        provider.use_views();
        views::rewrite(plan, provider).map_err(from_sql)?
    } else {
        plan
    };
    #[cfg(test)]
    crate::query::dynamic::probe::record_views(table_def.identity(), use_views);
    Ok(BoundFrame {
        frame: DataFrame::new(state, ordering::plan(plan).map_err(from_sql)?),
        output,
    })
}

/// Count independent stateful operator instances before a scan can open any
/// objects. A stateless pipeline keeps a single admission minimum.
pub(in crate::query) async fn operator_instances(bound: &BoundFrame) -> Result<u64, EngineError> {
    let frame = &bound.frame;
    let mut stateful = false;
    frame
        .logical_plan()
        .apply_with_subqueries(|node| {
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
    if !stateful {
        return Ok(1);
    }
    let plan = frame.create_physical_plan().await.map_err(from_sql)?;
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
    Ok(count(plan.as_ref()).max(1))
}

pub(in crate::query) async fn execute(
    bound: BoundFrame,
    registration: &Registration,
) -> Result<BatchStream, EngineError> {
    let frame = bound.frame;
    let plan = frame.create_physical_plan().await.map_err(from_sql)?;
    if registration.is_cancelled() {
        return Err(registration.stop_reason());
    }
    let stream = execute_stream(plan, Arc::new(frame.task_ctx())).map_err(from_sql)?;
    let charge = MemoryConsumer::new("canonical query output").register(registration.memory());
    Ok(stream
        .map(move |batch| views::output(batch.map_err(from_sql)?, &bound.output, &charge))
        .boxed())
}
