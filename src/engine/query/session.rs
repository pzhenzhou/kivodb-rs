//! One DataFusion session per query (HLD 1.1, D1, D2, K1, K4, K7).
//!
//! DataFusion parses, plans, optimizes and executes SQL. KivoDB gives it one
//! table at one snapshot, the query's memory view and T_q partitions. The
//! session registers nothing that reads files or URLs.
use std::sync::Arc;

use arrow_array::ArrayRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::DiskManager;
#[cfg(test)]
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use futures_util::StreamExt;

use super::error::{from_datafusion, from_sql};
#[cfg(test)]
use super::scan::ScanContext;
use super::table::KivoTable;
use super::{BatchStream, dynamic};
use crate::domain::error::EngineError;

/// Plan `sql` over the table of `context` and start its execution stream.
/// Errors before execution (SQL, plan, Dynamic use) return here.
#[cfg(test)]
pub(super) async fn plan(context: Arc<ScanContext>, sql: &str) -> Result<BatchStream, EngineError> {
    let disk = Arc::new(
        DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Disabled)
            .build()
            .map_err(from_datafusion)?,
    );
    let table = Arc::new(KivoTable::new(context.clone()));
    let frame = bind(
        table,
        context.snapshot.view().schema().name(),
        sql,
        &[],
        context.base.reads.registration.memory().clone(),
        context.partitions,
        disk,
    )
    .await?;
    execute(frame, &context.base.reads.registration).await
}

/// Bind SQL once using the table definition. Physical scan preparation starts
/// after the table has a snapshot and execution has an operator pool.
pub(super) async fn bind(
    provider: Arc<KivoTable>,
    name: &str,
    sql: &str,
    params: &[ArrayRef],
    memory: Arc<dyn MemoryPool>,
    partitions: usize,
    disk: Arc<DiskManager>,
) -> Result<DataFrame, EngineError> {
    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(memory);
    builder.disk_manager = Some(disk);
    let runtime = builder.build_arc().map_err(from_datafusion)?;
    let config = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_information_schema(false);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .build();
    let session = SessionContext::new_with_state(state);
    for function in dynamic::functions() {
        session.register_udf(function);
    }
    let table = TableReference::bare(name);
    session
        .register_table(table, provider.clone())
        .map_err(from_datafusion)?;
    // DDL, DML (`INSERT`, `COPY`) and statements (`SET`) are plan errors (D1).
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
    provider
        .collect_paths(frame.logical_plan())
        .map_err(from_datafusion)?;
    let (state, plan) = frame.into_parts();
    Ok(DataFrame::new(
        state,
        super::ordering::plan(plan).map_err(from_sql)?,
    ))
}

/// Count independent stateful operator instances before a scan can open any
/// objects. A stateless pipeline keeps a single admission minimum.
pub(super) async fn operator_instances(frame: &DataFrame) -> Result<u64, EngineError> {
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

pub(super) async fn execute(
    frame: DataFrame,
    registration: &super::Registration,
) -> Result<BatchStream, EngineError> {
    let plan = frame.create_physical_plan().await.map_err(from_sql)?;
    if registration.is_cancelled() {
        return Err(registration.stop_reason());
    }
    let stream = execute_stream(plan, Arc::new(frame.task_ctx())).map_err(from_sql)?;
    Ok(stream.map(|batch| batch.map_err(from_sql)).boxed())
}
