//! Planning defaults are shared only before a request binds its table.
//! Execution replaces the inert planning runtime with the admitted runtime.
use std::num::NonZeroUsize;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;

use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider,
};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::registry::FunctionRegistry;
use datafusion::prelude::SessionConfig;

use super::KivoTable;
#[cfg(test)]
use super::plan_cache::PlanningWork;
use crate::domain::error::EngineError;
use crate::query::exec::session;
use crate::query::{dynamic, error};

pub(in crate::query) struct PlanningDefaults {
    state: SessionState,
    configs: Vec<SessionConfig>,
}

impl PlanningDefaults {
    pub(in crate::query) fn new(
        read_workers: usize,
        operator_minimum: usize,
        #[cfg(test)] work: &PlanningWork,
    ) -> Result<Self, EngineError> {
        // KivoTable plans from metadata. It never needs a spill directory
        // or execution budget on the shared state.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(0)))
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(error::from_datafusion)?;
        // ThreadConfig guarantees at least one read worker. Only the target
        // partition count varies within a service. Format options are identical.
        let configs: Vec<_> = (1..=read_workers)
            .map(|parts| session::config(parts, operator_minimum))
            .collect();
        let mut state = SessionStateBuilder::new()
            .with_config(configs[0].clone())
            .with_runtime_env(runtime)
            .with_default_features()
            .build();
        #[cfg(test)]
        work.state_builds.fetch_add(1, Ordering::Relaxed);
        for function in dynamic::functions() {
            state
                .register_udf(Arc::new(function))
                .map_err(error::from_datafusion)?;
        }
        Ok(Self { state, configs })
    }

    /// QueryLimits validates this count against the same read worker budget.
    pub(in crate::query) fn config(&self, partitions: NonZeroUsize) -> SessionConfig {
        self.configs[partitions.get() - 1].clone()
    }

    pub(super) fn request(&self, config: SessionConfig) -> SessionState {
        let mut state = self.state.clone();
        *state.config_mut() = config;
        // Reset both the timestamp for stable functions and the alias generator.
        state.mark_start_execution();
        state
    }
}

/// A cached scan already holds the current provider after instantiation.
/// Only SQL binding needs a catalog. Never mutate the shared empty list.
pub(super) fn install_table(
    state: &mut SessionState,
    name: &str,
    provider: &Arc<KivoTable>,
) -> Result<(), EngineError> {
    let names = &state.config_options().catalog;
    let schema = Arc::new(MemorySchemaProvider::new());
    schema
        .register_table(name.to_owned(), provider.clone())
        .map_err(error::from_datafusion)?;
    #[cfg(test)]
    provider
        .work
        .table_registrations
        .fetch_add(1, Ordering::Relaxed);
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog
        .register_schema(&names.default_schema, schema)
        .map_err(error::from_datafusion)?;
    let catalogs = Arc::new(MemoryCatalogProviderList::new());
    catalogs.register_catalog(names.default_catalog.clone(), catalog);
    state.register_catalog_list(catalogs);
    Ok(())
}
