//! Service composition, completion-capacity setup, and 3-lane scheduler wiring.
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Mutex};

use tokio::sync::{Semaphore, watch};
use tokio::task;

use super::compaction_state::Queue as CompactionQueue;
use super::lanes::{CheckpointLane, IndexLane, MaintenanceLane, ServiceHealth};
use super::registry::TableRegistry;
use super::table_core::{ServiceCore, WriteClock, mark_service_failed, wal_rejected};
use super::{checkpointing, indexing, input, maintenance, operation_id};
use crate::admission::PutAdmission;
use crate::checkpoint;
use crate::common::config::KivoConfig;
use crate::common::identity::TableHistory;
use crate::directory::bbtree::{ExactResources, local};
use crate::domain::error::EngineError;
use crate::protection::Registry;
use crate::query::{QueryObjects, QueryService};
use crate::resources::volume::Volumes;
use crate::resources::{Claim, Ledger, ReservedPool};
use crate::runtime::Executors;
use crate::wal::{WalExecutor, WalStore};

/// Service facade wired at composition time. Wraps `ServiceCore` so lower layers
/// never depend on orchestration handlers.
pub(crate) struct WriteService {
    core: Arc<ServiceCore>,
    tables: Arc<TableRegistry>,
    credit: super::credit::Coordinator,
}

impl Deref for WriteService {
    type Target = ServiceCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl WriteService {
    pub(in crate::write) fn core(&self) -> Arc<ServiceCore> {
        self.core.clone()
    }

    pub(in crate::write) fn tables(&self) -> Arc<TableRegistry> {
        self.tables.clone()
    }

    pub(crate) fn mark_failed(&self) {
        mark_service_failed(&self.core);
    }

    pub(crate) async fn open_query_storage(&self) -> Result<(), EngineError> {
        self.core.queries.open_spill().await?;
        self.core.queries.open_cache().await?;
        Ok(())
    }

    pub(crate) fn query_cache_sample(&self) -> crate::query::CacheSample {
        self.core.queries.cache_sample()
    }

    pub(crate) fn list_queries(&self) -> Result<Vec<crate::query::QueryInfo>, EngineError> {
        self.core.queries.list()
    }

    pub(crate) fn cancel_query(&self, id: crate::query::QueryId) -> Result<(), EngineError> {
        self.core.queries.cancel(id)
    }

    pub(crate) async fn close_cache(&self) {
        self.core.queries.close_cache().await;
    }

    pub(crate) fn seal_queries(&self) {
        self.core.queries.seal();
    }

    pub(crate) async fn queries_drained(&self) {
        self.core.queries.drained().await;
    }

    pub(crate) fn spawn_maintenance<F>(&self, task: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.core.executors.maintenance.spawn(task);
    }

    pub(crate) fn protection_registry(&self) -> Arc<Registry> {
        self.core.protection.clone()
    }

    pub(crate) fn mark_protection_recovered(&self) {
        self.core.protection.recovered();
    }

    pub(crate) fn mark_protection_retired(&self, identity: &TableHistory) {
        self.core.protection.retired(identity);
    }

    pub(crate) fn install_retired_authority(
        &self,
        identity: &TableHistory,
        authority: &crate::authority::BootstrapRoot,
    ) -> Result<(), EngineError> {
        let root = self.core.protection.bootstrap(authority)?;
        self.core.protection.authority(identity, &root)
    }

    pub(crate) fn wal_maintenance_changes(&self) -> watch::Receiver<u64> {
        self.core.wal.maintenance_changes()
    }

    pub(crate) async fn try_retire_wal(
        &self,
        identity: TableHistory,
    ) -> Result<(), crate::wal::MaintenanceAdmission> {
        let observer = self.core.wal.try_retire(identity)?;
        observer
            .wait()
            .await
            .map(|_| ())
            .map_err(crate::wal::MaintenanceAdmission::Rejected)
    }

    pub(crate) async fn create_wal_history(
        &self,
        identity: TableHistory,
        initial: crate::wal::SchemaDefinition,
    ) -> Result<crate::wal::NewHistory, crate::wal::WalError> {
        self.core.wal.create_history(identity, initial).await
    }

    pub(crate) async fn abandon_wal_history(
        &self,
        history: &crate::wal::NewHistory,
    ) -> Result<(), crate::wal::WalError> {
        self.core.wal.abandon(history).await
    }

    pub(crate) async fn close_wal(&self) -> Result<(), Arc<crate::wal::WalError>> {
        let joined = self.credit.stop().await;
        self.core.wal.close().await?;
        if !joined {
            return Err(Arc::new(crate::wal::WalError::Failed));
        }
        Ok(())
    }

    pub(crate) async fn retire_exact(&self, identity: &TableHistory) -> Result<(), EngineError> {
        let directory =
            local::directory(Path::new(&self.core.config.checkpoint.directory), identity);
        let resources = self.core.exact_resources.clone();
        let permit = self
            .core
            .exact_work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        task::spawn_blocking(move || {
            let _permit = permit;
            resources.retire_directory(&directory)
        })
        .await
        .map_err(checkpoint::worker_error)?
    }

    #[cfg(test)]
    pub(crate) fn new(store: Arc<WalStore>, config: &KivoConfig) -> Result<Arc<Self>, EngineError> {
        Self::new_with_ids(
            store,
            config,
            Arc::new(operation_id::TimeOrderedIds::new()?),
        )
    }

    #[cfg(test)]
    pub(crate) fn new_with_ids(
        store: Arc<WalStore>,
        config: &KivoConfig,
        operation_ids: Arc<dyn operation_id::OperationIds>,
    ) -> Result<Arc<Self>, EngineError> {
        Self::with_executors(
            store,
            config,
            operation_ids,
            Executors::current(),
            QueryObjects::unavailable(),
        )
    }

    pub(crate) fn with_executors(
        store: Arc<WalStore>,
        config: &KivoConfig,
        operation_ids: Arc<dyn operation_id::OperationIds>,
        executors: Executors,
        queries: QueryObjects,
    ) -> Result<Arc<Self>, EngineError> {
        let maintenance_limits = config.maintenance_limits().map_err(input::invalid)?;
        if config.write.max_group_records > config.wal.max_group_records
            || config.write.max_group_encoded_bytes > config.wal.max_group_bytes
        {
            return Err(input::invalid("write group exceeds WAL limits"));
        }
        let clock = WriteClock::default();
        let handoff_floor = config
            .write
            .index_retained_global_bytes
            .checked_add(config.write.index_handoff_bytes)
            .and_then(|v| v.checked_add((config.wal.max_open_logs as u64).checked_mul(64 << 10)?))
            .ok_or_else(|| input::invalid("handoff capacity overflow"))?;
        if config.write.index_handoff_pool_bytes < handoff_floor {
            return Err(input::invalid(
                "handoff pool must cover retained generations, roots and one install",
            ));
        }
        let total_write_limit = config
            .write
            .retained_bytes
            .saturating_add(config.write.index_retained_global_bytes);
        let credit_config = crate::resources::write_credit::WriteCreditConfig::from_limits(
            total_write_limit,
            config.wal.max_open_logs,
            config.write.wait_bytes_limit,
        );
        let upload_slots = config
            .checkpoint
            .workers
            .saturating_mul(config.checkpoint.upload_concurrency)
            .saturating_add(
                config
                    .compaction
                    .workers
                    .saturating_mul(crate::common::config::COMPACTION_UPLOADS),
            )
            .max(crate::common::config::COMPACTION_UPLOADS);
        let upload_metadata_bytes = (upload_slots as u64) << 20;
        let upload_wait_limit = upload_slots
            .saturating_add(crate::common::config::COMPACTION_UPLOADS)
            .max(16);
        let resources = Arc::new(
            Ledger::with_write_credit(
                config.checkpoint.workers + config.compaction.workers,
                credit_config,
            )
            .with_upload_limits(upload_metadata_bytes, upload_wait_limit),
        );
        let q_workspace = config
            .write
            .index_workspace_bytes
            .checked_mul(config.write.index_workers as u64)
            .ok_or_else(|| input::invalid("Q workspace overflow"))?;
        let handoff_workspace = config
            .write
            .index_workspace_bytes
            .checked_mul(config.checkpoint.workers as u64)
            .ok_or_else(|| input::invalid("handoff workspace overflow"))?;
        let directory_workspace = config.analytics_tree.global_workspace_bytes;
        let mut completion = resources.reserve(
            &mut resources.lock(),
            vec![
                Claim::global("Q workspace", q_workspace, q_workspace),
                Claim::global(
                    "checkpoint workspace",
                    maintenance_limits.checkpoint_workspace_bytes
                        * config.checkpoint.workers as u64,
                    maintenance_limits.checkpoint_workspace_bytes
                        * config.checkpoint.workers as u64,
                ),
                Claim::global(
                    "compaction workspace",
                    maintenance_limits.compaction_workspace_bytes,
                    maintenance_limits.compaction_workspace_bytes,
                ),
                Claim::global(
                    "checkpoint temporary files",
                    maintenance_limits.total_temp_bytes - maintenance_limits.compaction_temp_bytes,
                    maintenance_limits.total_temp_bytes - maintenance_limits.compaction_temp_bytes,
                ),
                Claim::global(
                    "compaction temporary files",
                    maintenance_limits.compaction_temp_bytes,
                    maintenance_limits.compaction_temp_bytes,
                ),
                Claim::global("handoff workspace", handoff_workspace, handoff_workspace),
                Claim::global(
                    "directory workspace",
                    directory_workspace,
                    directory_workspace,
                ),
            ],
            "service completion capacity",
        )?;
        let index_lane = IndexLane::new(Arc::new(|table| {
            Box::pin(async move { indexing::turn(&table, indexing::Mode::Foreground).await })
        }));
        let checkpoint_lane = CheckpointLane::new(Arc::new(|table, input, permit| {
            Box::pin(async move { checkpointing::turn(&table, input, permit).await })
        }));
        let maintenance_lane = MaintenanceLane::new(Arc::new(|table| {
            Box::pin(async move { maintenance::turn(&table).await })
        }));
        let volumes = Volumes::new(config)?;
        let queries = Arc::new(QueryService::new(config, &executors, queries, &volumes)?);
        let core = Arc::new(ServiceCore {
            pressure: crate::resources::pressure::Pressure::for_host(
                queries.demand(),
                config.threads.groups().map_err(input::invalid)?,
            ),
            exact_maintenance: Default::default(),
            exact_resources: ExactResources::for_volume(config, volumes.exact.clone())?,
            maintenance_volume: volumes.exact,
            exact_work: Arc::new(Semaphore::new(1)),
            exact_lookups: Arc::new(Semaphore::new(
                config.write.index_workers + config.checkpoint.workers,
            )),
            compaction_workspace: ReservedPool::new(
                completion.take("compaction workspace"),
                "compaction workspace",
            ),
            q_workspace: ReservedPool::new(completion.take("Q workspace"), "Q workspace"),
            handoff_workspace: ReservedPool::new(
                completion.take("handoff workspace"),
                "handoff workspace",
            ),
            checkpoint_workspace: ReservedPool::new(
                completion.take("checkpoint workspace"),
                "checkpoint workspace",
            ),
            directory_workspace: ReservedPool::new(
                completion.take("directory workspace"),
                "directory workspace",
            ),
            _completion: completion,
            operation_ids,
            config: config.clone(),
            admission: PutAdmission::with_clock(&config.write, clock.clone())
                .map_err(input::invalid)?,
            #[cfg(test)]
            clock,
            checkpoint_space: Arc::new(Semaphore::new(config.checkpoint.workers)),
            checkpoint_cpu: Arc::new(Semaphore::new(config.checkpoint.workers)),
            compaction_space: Arc::new(Semaphore::new(config.compaction.workers)),
            compaction_queue: Mutex::new(CompactionQueue::default()),
            gc_client: Arc::new(crate::gc::Client::default()),
            protection: Arc::new(Registry::with_ledger(resources.clone(), config.gc.clone())),
            maintenance_cpu: Arc::new(Semaphore::new(config.checkpoint.workers)),
            observation_slots: Arc::new(Semaphore::new(config.checkpoint.workers)),
            resources: resources.clone(),
            cpu: Arc::new(Semaphore::new(config.write.prepare_workers)),
            finalizers: Arc::new(Semaphore::new(config.write.commit_workers)),
            health: Arc::new(ServiceHealth::default()),
            index_lane,
            checkpoint_lane,
            maintenance_lane,
            store: store.clone(),
            wal: WalExecutor::with_resources(
                store,
                &config.write,
                resources,
                executors.write.clone(),
            )
            .map_err(wal_rejected)?,
            queries,
            executors,
        });
        let tables = Arc::new(TableRegistry::new(&core));
        let credit = super::credit::Coordinator::start(&core, tables.clone());
        Ok(Arc::new(Self {
            core,
            tables,
            credit,
        }))
    }
}
