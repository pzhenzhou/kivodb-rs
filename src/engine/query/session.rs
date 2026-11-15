//! One DataFusion session per query (HLD 1.1, D1, D2, K1, K4, K7).
//!
//! DataFusion parses, plans, optimizes and executes SQL. KivoDB gives it one
//! table at one snapshot, the query's memory view and T_q partitions. The
//! session registers nothing that reads files or URLs.
use std::sync::Arc;

use arrow_array::ArrayRef;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::DiskManager;
#[cfg(test)]
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use futures_util::StreamExt;

use super::error::from_datafusion;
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
    plan_params(context, sql, &[], disk).await
}

/// Bind Arrow parameters before optimization and access-path selection.
pub(super) async fn plan_params(
    context: Arc<ScanContext>,
    sql: &str,
    params: &[ArrayRef],
    disk: Arc<DiskManager>,
) -> Result<BatchStream, EngineError> {
    let memory: Arc<dyn MemoryPool> = context.base.reads.registration.memory().clone();
    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(memory);
    builder.disk_manager = Some(disk);
    let runtime = builder.build_arc().map_err(from_datafusion)?;
    let config = SessionConfig::new()
        .with_target_partitions(context.partitions)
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
    let table = TableReference::bare(context.snapshot.view().schema().name());
    session
        .register_table(table, Arc::new(KivoTable::new(context.clone())))
        .map_err(from_datafusion)?;
    // DDL, DML (`INSERT`, `COPY`) and statements (`SET`) are plan errors (D1).
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let frame = session
        .sql_with_options(sql, options)
        .await
        .map_err(from_datafusion)?;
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
    let plan = frame
        .create_physical_plan()
        .await
        .map_err(from_datafusion)?;
    let stream = execute_stream(plan, Arc::new(frame.task_ctx())).map_err(from_datafusion)?;
    Ok(stream.map(|batch| batch.map_err(from_datafusion)).boxed())
}
