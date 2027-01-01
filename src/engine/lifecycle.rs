//! Private table resources and activation barriers for Catalog authority.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::api::ServiceLifecycle;
use crate::catalog::persistence::Limits;
use crate::catalog::{ActivationProof, CatalogError, MetadataObjects, RejectedDdl, TableLifecycle};
use crate::common::config::KivoConfig;
use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::query::QueryObjects;
use crate::runtime::{Executors, RuntimeObjects};
use crate::storage::analytics::read::ObjectRangeSource;
use crate::wal::{
    CommitPoint, RecoveryBaseline, RecoveryReader, SchemaDefinition, WalStorage, WalStore,
};
use crate::write::recovery::RecoverySource;
use crate::write::{RemoteBounds, WriteService, WriteTable};

type InstallReaders<O> =
    fn(&WriteTable, &RuntimeObjects<O>) -> Result<Arc<dyn RecoverySource>, EngineError>;

pub(crate) enum Readers<O: MetadataObjects> {
    Explicit(Arc<dyn RecoverySource>),
    Automatic(InstallReaders<O>),
}
impl<O: MetadataObjects> Readers<O> {
    fn prepare(
        &self,
        table: &WriteTable,
        objects: &RuntimeObjects<O>,
    ) -> Result<Arc<dyn RecoverySource>, CatalogError> {
        match self {
            Self::Explicit(source) => Ok(source.clone()),
            Self::Automatic(install) => install(table, objects).map_err(recovery_error),
        }
    }
}

const PREPARED: u8 = 0;
const ACTIVE: u8 = 1;
const ABORTED: u8 = 2;
const CLOSED: u8 = 3;
const DROPPED: u8 = 4;
const ABORTING: u8 = 5;
#[path = "retirement.rs"]
mod retirement;
/// Prepared table ownership is opaque and tied to one lifecycle instance and DDL.
pub struct PreparedTable {
    runtime: Arc<TableRuntime>,
    origin: PreparedOrigin,
}
enum PreparedOrigin {
    Create(crate::wal::NewHistory),
    Restore,
}
struct TableRuntime {
    definition: Arc<TableDef>,
    operation: String,
    state: AtomicU8,
    history_slot: Mutex<Option<OwnedSemaphorePermit>>,
    writer: WriteTable,
}
/// Fenced authority and private base/tail replay. Admission opens only at activation.
pub struct EngineLifecycle<O: MetadataObjects> {
    objects: RuntimeObjects<O>,
    wal: Arc<WalStore>,
    limits: Limits,
    #[cfg(test)]
    pub(crate) probe: Arc<crate::runtime::probe::Probe>,
    writers: Arc<WriteService>,
    slots: Arc<Semaphore>,
    tables: Arc<Mutex<HashMap<TableHistory, Arc<TableRuntime>>>>,
    retirement: Arc<retirement::Owner>,
    closed: AtomicBool,
    recovery: Readers<O>,
}
/// Checkpoint publication reuses the Catalog control-object bounds. This is
/// the only place that derives them.
pub(crate) fn remote_bounds(limits: &Limits) -> RemoteBounds {
    RemoteBounds {
        control: limits.control(),
        operation_timeout: limits.catalog.operation_timeout,
    }
}

impl<O: MetadataObjects> EngineLifecycle<O> {
    pub(crate) fn new(
        objects: RuntimeObjects<O>,
        wal: Arc<WalStore>,
        config: &KivoConfig,
        limits: Limits,
        executors: Executors,
    ) -> Result<Self, CatalogError> {
        let operation_ids = Arc::new(
            crate::write::operation_id::TimeOrderedIds::new()
                .map_err(|e| CatalogError::Lifecycle(e.to_string()))?,
        );
        let queries = QueryObjects {
            source: Arc::new(ObjectRangeSource::new(objects.read.clone())),
            retry_quota: objects.retry_quota.clone(),
        };
        #[cfg(test)]
        let probe = executors.probe.clone();
        let writers =
            WriteService::with_executors(wal.clone(), config, operation_ids, executors, queries)
                .map_err(|e| CatalogError::Lifecycle(e.to_string()))?;
        let tables = Arc::new(Mutex::new(HashMap::new()));
        let retirement = retirement::Owner::start(wal.clone(), tables.clone(), writers.clone());
        Ok(Self {
            #[cfg(test)]
            probe,
            retirement,
            objects,
            wal,
            limits,
            writers,
            slots: Arc::new(Semaphore::new(config.wal.max_open_logs)),
            tables,
            closed: AtomicBool::new(false),
            recovery: Readers::Explicit(Arc::new(
                crate::write::recovery::UnavailableRecoverySource,
            )),
        })
    }

    pub(crate) fn with_recovery(mut self, source: Readers<O>) -> Self {
        self.recovery = source;
        self
    }

    #[cfg(test)]
    pub(crate) fn test_history_slots(&self) -> usize {
        self.slots.available_permits()
    }

    pub(crate) fn recovery_complete(&self) {
        self.writers.mark_protection_recovered();
    }

    pub(crate) fn gc_client(&self) -> Arc<crate::gc::Client> {
        self.writers.gc_client.clone()
    }

    pub(crate) fn protection(&self) -> Arc<crate::protection::Registry> {
        self.writers.protection_registry()
    }

    pub(crate) fn resources(&self) -> Arc<crate::resources::Ledger> {
        self.writers.resources.clone()
    }

    pub(crate) async fn open_query_storage(&self) -> Result<(), CatalogError> {
        self.writers
            .open_query_storage()
            .await
            .map_err(|error| CatalogError::LocalStorage(Arc::new(error)))
    }

    pub(crate) fn query_cache_sample(&self) -> crate::query::CacheSample {
        self.writers.query_cache_sample()
    }

    pub(crate) fn list_queries(
        &self,
    ) -> Result<Vec<crate::query::QueryInfo>, crate::domain::error::EngineError> {
        self.writers.list_queries()
    }

    pub(crate) fn cancel_query(
        &self,
        id: crate::query::QueryId,
    ) -> Result<(), crate::domain::error::EngineError> {
        self.writers.cancel_query(id)
    }

    pub(crate) fn seal_queries(&self) {
        self.writers.seal_queries();
    }

    pub(crate) async fn queries_drained(&self) {
        self.writers.queries_drained().await;
    }

    #[cfg(test)]
    pub(crate) fn retirement_turn(&self) -> &crate::runtime::probe::Pause {
        self.retirement.pause_turn()
    }

    #[cfg(test)]
    pub(crate) fn poison_tables(&self) {
        std::thread::scope(|scope| {
            let failure = scope.spawn(|| {
                let _guard = self.tables.lock().unwrap();
                panic!("poison lifecycle tables");
            });
            assert!(failure.join().is_err());
        });
    }

    pub(crate) fn seal_writes(&self) {
        let active = self.tables.lock().ok().map(|tables| {
            tables
                .values()
                .filter(|runtime| runtime.state.load(Ordering::Acquire) == ACTIVE)
                .map(|runtime| runtime.writer.clone())
                .collect::<Vec<_>>()
        });
        for writer in active.unwrap_or_else(|| WriteTable::registered(&self.writers)) {
            writer.seal();
        }
    }

    pub fn writer(
        &self,
        identity: &TableHistory,
    ) -> Result<WriteTable, crate::domain::error::EngineError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(crate::domain::error::EngineError::Closed);
        }
        let tables = self.tables.lock().map_err(|_| self.registry_failure())?;
        let runtime = tables
            .get(identity)
            .ok_or(crate::domain::error::EngineError::NotFound)?;
        if runtime.state.load(Ordering::Acquire) != ACTIVE {
            return Err(crate::domain::error::EngineError::NotFound);
        }
        Ok(runtime.writer.clone())
    }

    /// Observe the activation barrier.
    pub fn is_active(&self, identity: &TableHistory) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self
                .tables
                .lock()
                .map_err(|_| self.registry_failure())
                .is_ok_and(|tables| {
                    tables
                        .get(identity)
                        .is_some_and(|r| r.state.load(Ordering::Acquire) == ACTIVE)
                })
    }

    fn reserve(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> Result<Arc<TableRuntime>, CatalogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(CatalogError::Closed);
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| CatalogError::ResourceExhausted)?;
        let mut tables = self.tables.lock().map_err(|_| self.tables_failed())?;
        if self.closed.load(Ordering::Acquire) {
            return Err(CatalogError::Closed);
        }
        if tables.contains_key(definition.identity()) {
            return Err(CatalogError::Conflict("history already prepared".into()));
        }
        let writer = WriteTable::prepared(definition.clone(), self.writers.clone());
        let runtime = Arc::new(TableRuntime {
            definition,
            operation,
            state: AtomicU8::new(PREPARED),
            history_slot: Mutex::new(Some(slot)),
            writer,
        });
        tables.insert(runtime.definition.identity().clone(), runtime.clone());
        Ok(runtime)
    }

    fn bind(
        &self,
        writer: &WriteTable,
        base: crate::authority::Head,
    ) -> Result<Arc<dyn RecoverySource>, CatalogError> {
        writer
            .bind_base(&base)
            .map_err(|error| CatalogError::Lifecycle(error.to_string()))?;
        writer.bind_remote(
            self.objects.checkpoint.clone(),
            remote_bounds(&self.limits),
            base,
        );
        self.recovery.prepare(writer, &self.objects)
    }

    // PREPARED has one exit owner. A failed drain retains the slot and the
    // runtime for shutdown. In particular, restore never owns WAL deletion.
    async fn discard_runtime(&self, runtime: &TableRuntime) -> Result<(), CatalogError> {
        runtime
            .state
            .compare_exchange(PREPARED, ABORTING, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| CatalogError::Conflict("table is no longer prepared".into()))?;
        runtime.writer.seal();
        let report = runtime
            .writer
            .close()
            .await
            .map_err(|e| CatalogError::RecoveryRequired(e.to_string()))?;
        if let Some(error) = report.failures.first() {
            return Err(CatalogError::RecoveryRequired(error.to_string()));
        }
        Ok(())
    }

    fn release_runtime(&self, runtime: &Arc<TableRuntime>) -> Result<(), CatalogError> {
        let mut tables = self.tables.lock().map_err(|_| self.tables_failed())?;
        let id = runtime.definition.identity();
        // The abort owner is exclusive and reserve rejects duplicate identities.
        let removed = tables.remove(id).ok_or(CatalogError::Closed)?;
        drop(tables);
        drop(removed);
        runtime
            .history_slot
            .lock()
            .map_err(|_| CatalogError::Closed)?
            .take();
        runtime.state.store(ABORTED, Ordering::Release);
        Ok(())
    }

    // Call only before Catalog dispatch or with its definitive rejection proof.
    async fn abandon_create(&self, token: &PreparedTable) -> Result<(), CatalogError> {
        let PreparedOrigin::Create(history) = &token.origin else {
            return Err(CatalogError::Conflict(
                "cannot abandon a restored history".into(),
            ));
        };
        self.require_owner(token)?;
        self.discard_runtime(&token.runtime).await?;
        #[cfg(test)]
        self.probe.drained_history.wait().await;
        // Drain crosses an await. Require intact ownership before deleting WAL.
        self.require_owner(token)?;
        #[cfg(test)]
        self.probe.abandons.fetch_add(1, Ordering::Relaxed);
        self.writers
            .abandon_wal_history(history)
            .await
            .map_err(wal_error)?;
        token
            .runtime
            .writer
            .withdraw_bootstrap()
            .map_err(recovery_error)?;
        self.release_runtime(&token.runtime)
    }

    fn registry_failure(&self) -> EngineError {
        self.writers.mark_failed();
        EngineError::ComponentFailed {
            component: "table lifecycle",
            reason: "tables mutex poisoned".into(),
        }
    }

    fn tables_failed(&self) -> CatalogError {
        CatalogError::RecoveryRequired(self.registry_failure().to_string())
    }

    fn require_owner(&self, token: &PreparedTable) -> Result<(), CatalogError> {
        let tables = self.tables.lock().map_err(|_| self.tables_failed())?;
        if !tables
            .get(token.runtime.definition.identity())
            .is_some_and(|r| Arc::ptr_eq(r, &token.runtime))
        {
            return Err(CatalogError::Conflict(
                "prepared table ownership mismatch".into(),
            ));
        }
        Ok(())
    }
}
fn schema(definition: &TableDef) -> Result<SchemaDefinition, CatalogError> {
    Ok(SchemaDefinition {
        format_version: 1,
        definition: serde_json::to_value(definition)
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?,
    })
}
fn wal_error(error: crate::wal::WalError) -> CatalogError {
    CatalogError::LocalStorage(Arc::new(error))
}
impl<O: MetadataObjects> TableLifecycle for EngineLifecycle<O> {
    type Prepared = PreparedTable;

    async fn prepare(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> Result<PreparedTable, CatalogError> {
        if definition.history_format_control().is_none() {
            return Err(CatalogError::Unsupported(
                "legacy table in analytics composition".into(),
            ));
        }
        let initial = schema(&definition)?;
        let runtime = self.reserve(definition.clone(), operation)?;
        let id = definition.identity().clone();
        let history = match self.writers.create_wal_history(id, initial).await {
            Ok(history) => history,
            Err(error) => {
                self.discard_runtime(&runtime).await?;
                self.release_runtime(&runtime)?;
                return Err(wal_error(error));
            }
        };
        let token = PreparedTable {
            runtime,
            origin: PreparedOrigin::Create(history),
        };
        #[cfg(test)]
        self.probe.prepare_history.wait().await;
        let result = async {
            let base = super::authority::initialize(
                self.objects.write.as_ref(),
                &definition,
                &self.limits,
            )
            .await?;
            self.bind(&token.runtime.writer, base)?;
            Ok::<(), CatalogError>(())
        }
        .await;
        if let Err(error) = result {
            self.abandon_create(&token).await?;
            return Err(error);
        }
        Ok(token)
    }

    async fn restore(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> Result<PreparedTable, CatalogError> {
        if crate::storage::analytics::HistoryFormat::from_definition(&definition)
            .map_err(|e| CatalogError::Unsupported(e.to_string()))?
            .is_none()
        {
            return Err(CatalogError::Unsupported(
                "legacy table in analytics startup".into(),
            ));
        }
        let token = PreparedTable {
            runtime: self.reserve(definition.clone(), operation)?,
            origin: PreparedOrigin::Restore,
        };
        let result = async {
            let base =
                super::authority::restore(self.objects.write.as_ref(), &definition, &self.limits)
                    .await?;
            let source = self.bind(&token.runtime.writer, base)?;
            let recovered_position = token
                .runtime
                .writer
                .recover_analytics(source.as_ref(), self.objects.write.as_ref())
                .await
                .map_err(recovery_error)?;
            let wal = self.wal.clone();
            let id = definition.identity().clone();
            let initial = schema(&definition)?;
            let writer = token.runtime.writer.clone();
            #[cfg(test)]
            crate::write::recovery_tests::classification::inject(&writer);
            tokio::task::spawn_blocking(move || {
                // Recover existing history only. Never call create_history here.
                let known = wal
                    .histories()
                    .map_err(wal_error)?
                    .into_iter()
                    .find(|h| h.identity == id)
                    .ok_or_else(|| {
                        wal_error(crate::wal::WalError::HistoryNotFound {
                            identity: id.clone(),
                        })
                    })?;
                if known.initial_schema != initial {
                    return Err(CatalogError::Corruption(
                        "active WAL schema identity".into(),
                    ));
                }
                let (checkpoint, generation) = recovered_position;
                let mut reader = wal
                    .recover(RecoveryBaseline {
                        checkpoint: CommitPoint {
                            history: id,
                            csn: checkpoint,
                        },
                        manifest_generation: generation,
                        schemas: vec![crate::wal::SchemaSnapshot {
                            version: definition.schema_version(),
                            definition: initial,
                        }],
                    })
                    .map_err(wal_error)?;
                while let Some(record) = reader.next().map_err(wal_error)? {
                    writer.replay_private(record).map_err(|error| match error {
                        crate::domain::error::EngineError::InvalidInput { reason } => {
                            CatalogError::Corruption(reason)
                        }
                        error => recovery_error(error),
                    })?;
                    #[cfg(test)]
                    crate::write::recovery_crashpoint("during_replay");
                }
                writer.index_recovery().map_err(recovery_error)?;
                #[cfg(test)]
                crate::write::recovery_crashpoint("before_finish");
                wal.finish_recovery(reader).map_err(wal_error)?;
                #[cfg(test)]
                crate::write::recovery_crashpoint("after_finish");
                writer.recovered_reclaim(known.reclaimed_through);
                Ok(())
            })
            .await
            .map_err(|e| CatalogError::Lifecycle(e.to_string()))?
        }
        .await;
        if let Err(error) = result {
            #[cfg(test)]
            crate::write::recovery_tests::classification::observe(
                token.runtime.writer.identity(),
                &error,
            );
            self.discard_runtime(&token.runtime).await?;
            self.release_runtime(&token.runtime)?;
            return Err(error);
        }
        Ok(token)
    }

    async fn activate(
        &self,
        token: &PreparedTable,
        proof: ActivationProof,
    ) -> Result<(), CatalogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(CatalogError::Closed);
        }
        self.require_owner(token)?;
        if token.runtime.operation != proof.operation()
            || token.runtime.definition.identity() != proof.identity()
            || proof.generation() == 0
            || proof.publication().is_empty()
        {
            return Err(CatalogError::Conflict("activation proof mismatch".into()));
        }
        match token.runtime.state.compare_exchange(
            PREPARED,
            ACTIVE,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(ACTIVE) => token
                .runtime
                .writer
                .activate()
                .map_err(|e| CatalogError::Lifecycle(e.to_string())),
            _ => Err(CatalogError::Closed),
        }
    }

    async fn abort(&self, token: &PreparedTable, proof: RejectedDdl) -> Result<(), CatalogError> {
        if token.runtime.operation != proof.operation()
            || token.runtime.definition.identity() != proof.identity()
        {
            return Err(CatalogError::Conflict("rejection proof mismatch".into()));
        }
        if token.runtime.state.load(Ordering::Acquire) == ABORTED {
            return Ok(());
        }
        if token.runtime.state.load(Ordering::Acquire) != PREPARED {
            return Err(CatalogError::Conflict(
                "cannot abort committed table".into(),
            ));
        }
        self.abandon_create(token).await
    }

    async fn begin_drop(
        &self,
        identity: TableHistory,
        operation: String,
    ) -> Result<(), CatalogError> {
        let tables = self.tables.lock().map_err(|_| self.tables_failed())?;
        let runtime = tables.get(&identity).ok_or(CatalogError::NotFound)?;
        runtime
            .writer
            .begin_drop(operation)
            .map_err(|e| CatalogError::Lifecycle(e.to_string()))
    }

    async fn abort_drop(
        &self,
        identity: TableHistory,
        operation: String,
    ) -> Result<(), CatalogError> {
        if let Some(runtime) = self
            .tables
            .lock()
            .map_err(|_| self.tables_failed())?
            .get(&identity)
        {
            runtime
                .writer
                .abort_drop(&operation)
                .map_err(|e| CatalogError::Lifecycle(e.to_string()))?;
        }
        Ok(())
    }

    async fn commit_drop(
        &self,
        retired: crate::catalog::RetiredHistory,
    ) -> Result<(), CatalogError> {
        let def = crate::format::HistoryFormat::restore_table(
            retired.definition.clone(),
            &self.limits.schema,
        )
        .map_err(|e| CatalogError::Corruption(e.to_string()))?;
        let runtime = self
            .tables
            .lock()
            .map_err(|_| self.tables_failed())?
            .get(def.identity())
            .cloned()
            .ok_or(CatalogError::NotFound)?;
        runtime.state.store(DROPPED, Ordering::Release);
        runtime.writer.commit_drop();
        self.retirement.enqueue(
            def.identity().clone(),
            retired.retire_after_ms,
            retirement::RetirementOwner::Runtime(runtime),
        );
        Ok(())
    }

    async fn restore_retired(
        &self,
        retired: Vec<crate::catalog::RetiredHistory>,
    ) -> Result<(), CatalogError> {
        let wal = self.wal.clone();
        let histories = tokio::task::spawn_blocking(move || wal.histories())
            .await
            .map_err(|e| CatalogError::Lifecycle(e.to_string()))?
            .map_err(wal_error)?;
        for record in retired {
            let definition =
                crate::format::HistoryFormat::restore_table(record.definition, &self.limits.schema)
                    .map_err(|e| CatalogError::Corruption(e.to_string()))?;
            let history = histories
                .iter()
                .find(|h| &h.identity == definition.identity())
                .ok_or_else(|| CatalogError::Corruption("missing tombstoned WAL history".into()))?;
            if history.initial_schema != schema(&definition)? {
                return Err(CatalogError::Corruption(
                    "tombstoned WAL schema mismatch".into(),
                ));
            }
            if history.retired {
                self.retirement.remember(history.identity.clone());
                continue;
            }
            let slot = self
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| CatalogError::ResourceExhausted)?;
            // Fence any old checkpoint writer even though DROP no longer needs its data.
            let head =
                super::authority::restore(self.objects.write.as_ref(), &definition, &self.limits)
                    .await?;
            let authority = head.bootstrap.as_ref().ok_or_else(|| {
                CatalogError::Corruption("missing retired bootstrap authority".into())
            })?;
            self.writers
                .install_retired_authority(definition.identity(), authority)
                .map_err(recovery_error)?;
            self.retirement.enqueue(
                definition.identity().clone(),
                record.retire_after_ms,
                retirement::RetirementOwner::Restored(slot),
            );
        }
        Ok(())
    }

    async fn check_histories(&self, active: Vec<TableHistory>) -> Result<(), CatalogError> {
        let wal = self.wal.clone();
        let schema_limits = self.limits.schema.clone();
        let self_retired = self.retirement.identities();
        // Catalog fenced its snapshot and registered every tombstone before
        // this call. Validate the entire inventory before changing any log.
        let orphans = tokio::task::spawn_blocking(move || {
            let histories = wal.histories().map_err(wal_error)?;
            let mut orphans = Vec::new();
            for identity in &active {
                if self_retired.contains(identity) {
                    return Err(CatalogError::Corruption("active tombstoned history".into()));
                }
                if !histories.iter().any(|h| &h.identity == identity) {
                    return Err(wal_error(crate::wal::WalError::HistoryNotFound {
                        identity: identity.clone(),
                    }));
                }
            }
            for history in histories {
                if active.contains(&history.identity) && history.retired {
                    return Err(CatalogError::Corruption(
                        "retired active WAL history".into(),
                    ));
                }
                if !active.contains(&history.identity) && !self_retired.contains(&history.identity)
                {
                    if history.retired || history.last_csn != 0 || history.reclaimed_through != 0 {
                        return Err(CatalogError::Corruption(
                            "nonempty orphan WAL history".into(),
                        ));
                    }
                    let bytes = serde_json::to_vec(&history.initial_schema.definition)
                        .map_err(|e| CatalogError::Corruption(e.to_string()))?;
                    let def = crate::format::HistoryFormat::decode_table(&bytes, &schema_limits)
                        .map_err(|e| CatalogError::Corruption(e.to_string()))?;
                    if def.identity() != &history.identity
                        || def.history_format_control().is_none()
                        || schema(&def)? != history.initial_schema
                    {
                        return Err(CatalogError::Corruption(
                            "orphan WAL schema identity".into(),
                        ));
                    }
                    orphans.push(
                        wal.unpublished(history.identity, history.initial_schema)
                            .map_err(wal_error)?,
                    );
                }
            }
            Ok(orphans)
        })
        .await
        .map_err(|e| CatalogError::Lifecycle(e.to_string()))??;
        for history in orphans {
            self.writers
                .abandon_wal_history(&history)
                .await
                .map_err(wal_error)?;
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), CatalogError> {
        self.closed.store(true, Ordering::Release);
        self.retirement.stop();
        let mut failures = Vec::new();
        let tables = self
            .tables
            .lock()
            .ok()
            .map(|mut tables| std::mem::take(&mut *tables));
        let writers = if let Some(tables) = &tables {
            tables
                .values()
                .map(|runtime| {
                    runtime.state.store(CLOSED, Ordering::Release);
                    runtime.writer.clone()
                })
                .collect()
        } else {
            failures.push("lifecycle tables poisoned".into());
            WriteTable::registered(&self.writers)
        };
        for writer in &writers {
            writer.seal();
        }
        #[cfg(test)]
        self.probe.writers_sealed.notify_one();
        for writer in writers {
            let report = writer.close().await;
            #[cfg(test)]
            let report = {
                self.probe.shutdown.lock().unwrap().push("writer");
                if self.probe.fail_writer.swap(false, Ordering::Relaxed) {
                    Err(crate::domain::error::EngineError::Closed)
                } else {
                    report
                }
            };
            match report {
                Ok(report) => failures.extend(report.failures.into_iter().map(|e| e.to_string())),
                Err(error) => failures.push(error.to_string()),
            }
        }
        drop(tables);
        failures.extend(self.retirement.join().await);
        #[cfg(test)]
        self.probe.shutdown.lock().unwrap().push("retirement");
        let wal = self.writers.close_wal().await;

        #[cfg(test)]
        self.probe.shutdown.lock().unwrap().push("wal");
        self.writers.close_cache().await;
        wal.map_err(|e| CatalogError::LocalStorage(e))?;
        if !failures.is_empty() {
            return Err(CatalogError::RecoveryRequired(failures.join("; ")));
        }
        Ok(())
    }
}

fn recovery_error(error: crate::domain::error::EngineError) -> CatalogError {
    match error {
        crate::domain::error::EngineError::Unsupported { operation } => {
            CatalogError::Unsupported(operation.into())
        }
        crate::domain::error::EngineError::Object(
            crate::object_store::ObjectError::ResourceExhausted,
        )
        | crate::domain::error::EngineError::ResourceExhausted { .. }
        | crate::domain::error::EngineError::ReservationRejected(_)
        | crate::domain::error::EngineError::CheckpointCapacity { .. } => {
            CatalogError::ResourceExhausted
        }
        crate::domain::error::EngineError::Corruption { reason } => {
            CatalogError::Corruption(reason)
        }
        crate::domain::error::EngineError::Object(
            source @ (crate::object_store::ObjectError::NotFound
            | crate::object_store::ObjectError::PreconditionFailed
            | crate::object_store::ObjectError::Corruption(_)),
        ) => CatalogError::Corruption(source.to_string()),
        error => CatalogError::RecoveryRequired(error.to_string()),
    }
}
