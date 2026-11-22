//! Service composition and completion-capacity setup.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

use super::{WriteClock, WriteService, wal_rejected};
use crate::admission::PutAdmission;
use crate::common::config::{KivoConfig, MaintenanceLimits};
use crate::directory::bbtree::ExactResources;
use crate::domain::error::EngineError;
use crate::protection::Registry;
use crate::query::{QueryObjects, QueryService};
use crate::resources::{Claim, Ledger, ReservedPool};
use crate::runtime::Executors;
use crate::wal::{WalExecutor, WalStore};
use crate::write::{compaction, indexing, input, operation_id};

impl WriteService {
    pub(crate) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.health_changed.send_modify(|n| *n = n.wrapping_add(1));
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
        let maintenance = MaintenanceLimits::for_config(config).map_err(input::invalid)?;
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
        let resources = Arc::new(Ledger::with_encoding_wait_limit(
            config.checkpoint.workers + config.compaction.workers,
        ));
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
        let mut completion = resources.reserve(
            &mut resources.lock(),
            vec![
                Claim::global("Q workspace", q_workspace, q_workspace),
                Claim::global(
                    "checkpoint workspace",
                    maintenance.checkpoint_workspace_bytes * config.checkpoint.workers as u64,
                    maintenance.checkpoint_workspace_bytes * config.checkpoint.workers as u64,
                ),
                Claim::global(
                    "compaction workspace",
                    maintenance.compaction_workspace_bytes,
                    maintenance.compaction_workspace_bytes,
                ),
                Claim::global(
                    "checkpoint temporary files",
                    maintenance.total_temp_bytes - maintenance.compaction_temp_bytes,
                    maintenance.total_temp_bytes - maintenance.compaction_temp_bytes,
                ),
                Claim::global(
                    "compaction temporary files",
                    maintenance.compaction_temp_bytes,
                    maintenance.compaction_temp_bytes,
                ),
                Claim::global("handoff workspace", handoff_workspace, handoff_workspace),
            ],
            "service completion capacity",
        )?;
        Ok(Arc::new(Self {
            exact_maintenance: Default::default(),
            exact_resources: ExactResources::new(config.exact.clone())?,
            exact_work: Arc::new(Semaphore::new(1)),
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
            compaction_queue: Mutex::new(compaction::Queue::default()),
            gc_client: Arc::new(crate::gc::Client::default()),
            protection: Arc::new(Registry::with_ledger(resources.clone(), config.gc.clone())),
            maintenance_cpu: Arc::new(Semaphore::new(config.checkpoint.workers)),
            observation_slots: Arc::new(Semaphore::new(config.checkpoint.workers)),
            resources: resources.clone(),
            cpu: Arc::new(Semaphore::new(config.write.prepare_workers)),
            finalizers: Arc::new(Semaphore::new(config.write.commit_workers)),
            failed: AtomicBool::new(false),
            scheduler: Arc::new(indexing::Scheduler::default()),
            health_changed: indexing::channel(),
            store: store.clone(),
            wal: WalExecutor::with_resources(
                store,
                &config.write,
                resources,
                executors.write.clone(),
            )
            .map_err(wal_rejected)?,
            queries: Arc::new(QueryService::new(config, &executors, queries)?),
            executors,
        }))
    }
}
