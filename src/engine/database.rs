//! Composition owns exclusive WAL startup, Catalog recovery, and ordered close.
use std::sync::{Arc, Mutex};

use tokio::sync::{oneshot, watch};

use crate::catalog::persistence::{self, Limits};
use crate::catalog::{
    Catalog, CatalogCloseReport, CatalogError, CreateOptions, DdlReceipt, MetadataObjects,
    TableLifecycle,
};
use crate::common::config::{CapacityProfile, KivoConfig, SchemaLimits};
use crate::common::identity::TableHistory;
use crate::lifecycle::{EngineLifecycle, Readers};
pub use crate::query::CacheSample;
use crate::query::{QueryId, QueryInfo};
use crate::runtime::{Executors, RuntimeObjects, RuntimeSet};
use crate::storage::analytics::file_write::DataObjects;
use crate::wal::{WalStorage, WalStore};
use crate::write::WriteTable;

#[path = "database/gc_startup.rs"]
mod gc_startup;

#[cfg(test)]
#[path = "database/gc_tests.rs"]
mod gc_tests;

/// Whether startup creates new local and remote authority or fences existing authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Startup {
    Initialize,
    Open,
}

pub struct Database<O: MetadataObjects> {
    inner: Arc<Inner<O>>,
}
struct Inner<O: MetadataObjects> {
    catalog: Catalog,
    lifecycle: Arc<EngineLifecycle<O>>,
    objects: RuntimeObjects<O>,
    capacity_profile: CapacityProfile,
    gc: Option<gc_startup::Owner>,
    // Taking the runtime owner seals Close exactly once.
    runtimes: Mutex<Option<RuntimeSet>>,
    executors: Executors,
    drained: watch::Sender<Option<Result<CatalogCloseReport, CatalogError>>>,
    internal_closes: watch::Sender<usize>,
    complete: watch::Sender<Option<Result<CatalogCloseReport, CatalogError>>>,
}
// An internal Close must observe drain before shutdown can cancel its task.
// Cancellation releases the observation; it never cancels the drain owner.
#[must_use]
struct InternalClose(watch::Sender<usize>);
impl Drop for InternalClose {
    fn drop(&mut self) {
        self.0.send_modify(|active| *active -= 1);
    }
}

impl<O: MetadataObjects> Clone for Database<O> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
impl<O: MetadataObjects> Database<O> {
    #[cfg(test)]
    pub(crate) fn test_lifecycle(&self) -> &EngineLifecycle<O> {
        &self.inner.lifecycle
    }

    #[cfg(test)]
    pub(crate) fn test_history_slots(&self) -> usize {
        self.inner.lifecycle.test_history_slots()
    }

    #[cfg(test)]
    pub(crate) fn test_protection(&self) -> Arc<crate::protection::Registry> {
        self.inner.lifecycle.protection()
    }

    /// Return cumulative memory and disk cache byte counters for this database.
    /// These counters include all tables and do not reset when a query ends.
    pub fn cache_sample(&self) -> CacheSample {
        self.inner.lifecycle.query_cache_sample()
    }

    /// Return the effective 5-partition memory and disk capacity profile resolved at startup.
    pub fn capacity_profile(&self) -> CapacityProfile {
        self.inner.capacity_profile
    }

    /// Clients for injected analytics readers and writers. Reuse these across tables.
    pub fn object_clients(&self) -> &RuntimeObjects<O> {
        &self.inner.objects
    }

    /// Explicit analytics composition for a new store. This does not install
    /// data readers or checkpoint writers. Bind those before accepting work.
    /// Build recovery readers with `objects.write`; retained index readers use
    /// `objects.index`. The database keeps this same client group.
    /// Existing local or remote authority is never replaced.
    /// With GC enabled, initialize its metadata after Catalog recovery. This
    /// metadata bootstrap does not grant object deletion authority.
    pub async fn initialize_with_analytics_recovery(
        objects: RuntimeObjects<O>,
        config: KivoConfig,
        database_id: String,
        source: Arc<dyn crate::write::recovery::RecoverySource>,
    ) -> Result<Self, CatalogError>
    where
        O: DataObjects,
    {
        Self::start(
            objects,
            config,
            database_id,
            Startup::Initialize,
            Readers::Explicit(source),
            Some(gc_startup::start::<O>),
        )
        .await
    }

    /// Create a new database with checkpoint, recovery and maintenance readers.
    pub async fn initialize(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError>
    where
        O: DataObjects,
    {
        Self::start_complete(objects, config, database_id, Startup::Initialize).await
    }

    /// Fence the store, restore the authenticated checkpoint and replay its WAL tail.
    pub async fn open(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError>
    where
        O: DataObjects,
    {
        Self::start_complete(objects, config, database_id, Startup::Open).await
    }

    async fn start_complete(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
        startup: Startup,
    ) -> Result<Self, CatalogError>
    where
        O: DataObjects,
    {
        if !objects.supports_pinned_range() {
            return Err(CatalogError::Unsupported(
                "default database requires pinned Range reads".into(),
            ));
        }
        let objects = RuntimeObjects::new(objects).map_err(CatalogError::Object)?;
        Self::start(
            objects,
            config,
            database_id,
            startup,
            Readers::Automatic(WriteTable::install_readers),
            Some(gc_startup::start::<O>),
        )
        .await
    }

    /// Explicit creation of a new local store and remote Catalog. Existing
    /// authority is never replaced. A partial failure requires operator recovery.
    /// This restricted entry point does not install analytics readers.
    pub async fn initialize_metadata_only(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError> {
        Self::start(
            RuntimeObjects::new(objects).map_err(CatalogError::Object)?,
            config,
            database_id,
            Startup::Initialize,
            Readers::Explicit(Arc::new(crate::write::recovery::UnavailableRecoverySource)),
            None,
        )
        .await
    }

    /// Fence existing local and remote authority before activation. Checkpoint
    /// recovery loads the verified base and replays the retained WAL tail.
    /// This restricted entry point cannot recover a nonempty analytics checkpoint.
    pub async fn open_metadata_only(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError> {
        Self::start(
            RuntimeObjects::new(objects).map_err(CatalogError::Object)?,
            config,
            database_id,
            Startup::Open,
            Readers::Explicit(Arc::new(crate::write::recovery::UnavailableRecoverySource)),
            None,
        )
        .await
    }

    /// Open with explicit fixed-root readers for analytics histories. Production
    /// composition must supply real readers; fixtures are not installed by default.
    /// Legacy table histories are rejected before their data decoder runs.
    /// With GC enabled, existing GC metadata must be present and valid. Missing
    /// metadata requires explicit repair; this method never initializes it.
    pub async fn open_with_analytics_recovery(
        objects: RuntimeObjects<O>,
        config: KivoConfig,
        database_id: String,
        source: Arc<dyn crate::write::recovery::RecoverySource>,
    ) -> Result<Self, CatalogError>
    where
        O: DataObjects,
    {
        Self::start(
            objects,
            config,
            database_id,
            Startup::Open,
            Readers::Explicit(source),
            Some(gc_startup::start::<O>),
        )
        .await
    }

    async fn start(
        objects: RuntimeObjects<O>,
        mut config: KivoConfig,
        database_id: String,
        startup: Startup,
        recovery: Readers<O>,
        gc_start: Option<gc_startup::Start<O>>,
    ) -> Result<Self, CatalogError> {
        config
            .resolve_resources()
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?;
        config
            .validate()
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?;
        if config.gc.enabled && gc_start.is_none() {
            return Err(CatalogError::Unsupported(
                "GC startup requires analytics recovery and DataObjects".into(),
            ));
        }
        if database_id.is_empty() || database_id.len() > 256 {
            return Err(CatalogError::InvalidInput(
                "database identity length".into(),
            ));
        }
        let runtimes =
            RuntimeSet::new(&config).map_err(|error| CatalogError::Lifecycle(error.to_string()))?;
        let (reply, wait) = oneshot::channel();
        runtimes.spawn_startup(move |runtimes| async move {
            let result = Self::boot(
                objects,
                config,
                database_id,
                startup,
                recovery,
                gc_start,
                runtimes,
            )
            .await;
            // Startup is service-owned. If its observer disappeared, join an
            // orderly close rather than dropping the newly opened resources.
            if let Err(Ok(database)) = reply.send(result) {
                let _ = database.close().await;
            }
        });
        wait.await.map_err(|_| {
            CatalogError::RecoveryRequired("startup owner ended unexpectedly".into())
        })?
    }

    async fn boot(
        objects: RuntimeObjects<O>,
        config: KivoConfig,
        database_id: String,
        startup: Startup,
        recovery: Readers<O>,
        gc_start: Option<gc_startup::Start<O>>,
        runtimes: RuntimeSet,
    ) -> Result<Self, CatalogError> {
        let limits = Limits {
            catalog: config.catalog.clone(),
            objects: config.objects.clone(),
            schema: SchemaLimits::default(),
        };
        if startup == Startup::Open {
            crate::startup_format::check(
                objects.write.as_ref(),
                config.wal.dir.clone(),
                database_id.clone(),
                &limits,
            )
            .await?;
        }
        let wal_config = config.wal.clone();
        let id = database_id.clone();
        let wal = Arc::new(
            tokio::task::spawn_blocking(move || match startup {
                Startup::Initialize => WalStore::initialize(wal_config, id),
                Startup::Open => WalStore::open(wal_config, id),
            })
            .await
            .map_err(|e| CatalogError::Lifecycle(e.to_string()))?
            .map_err(|e| CatalogError::LocalStorage(Arc::new(e)))?,
        );
        let lifecycle = match EngineLifecycle::new(
            objects.clone(),
            wal.clone(),
            &config,
            limits.clone(),
            runtimes.clone_executors(),
        ) {
            Ok(lifecycle) => Arc::new(lifecycle.with_recovery(recovery)),
            Err(error) => {
                let _ = tokio::task::spawn_blocking(move || wal.close()).await;
                objects.write.close().await;
                return Err(error);
            }
        };
        let mut gc = None;
        let result = async {
            if startup == Startup::Open {
                let directory = config.checkpoint.directory.clone();
                let id = database_id.clone();
                tokio::task::spawn_blocking(move || {
                    crate::checkpoint::scratch::sweep(std::path::Path::new(&directory), &id)
                })
                .await
                .map_err(|e| CatalogError::Lifecycle(e.to_string()))?
                .map_err(|e| CatalogError::LocalStorage(Arc::new(e)))?;
            }
            // A managed disk cache may use only capacity left after recovery
            // has reclaimed the installed exact directory.
            let managed_restore =
                startup == Startup::Open && config.resources.local_disk_space.is_some();
            if !managed_restore {
                lifecycle.open_query_storage().await?;
            }
            if startup == Startup::Initialize {
                crate::startup_format::initialize(
                    objects.write.as_ref(),
                    config.wal.dir.clone(),
                    database_id.clone(),
                    &limits,
                )
                .await?;
                persistence::initialize(objects.write.as_ref(), &database_id, &limits).await?;
            }
            let catalog = Catalog::start(
                objects.write.clone(),
                lifecycle.clone(),
                &database_id,
                limits,
            )
            .await?;
            if managed_restore && let Err(error) = lifecycle.open_query_storage().await {
                catalog.close().await?;
                return Err(error);
            }
            if config.gc.enabled {
                let request = gc_startup::Request {
                    objects: objects.maintenance.clone(),
                    database: database_id.clone(),
                    startup,
                    config: config.clone(),
                    ledger: lifecycle.resources(),
                    protection: lifecycle.protection(),
                    client: lifecycle.gc_client(),
                };
                let start = gc_start.expect("validated GC startup capability");
                let started = runtimes.spawn_maintenance(start(request)).await;
                let started = started.unwrap_or_else(|error| {
                    Err(crate::domain::error::EngineError::ComponentFailed {
                        component: "GC startup",
                        reason: error.to_string(),
                    })
                });
                match started {
                    Ok(owner) => gc = Some(owner),
                    Err(error) => {
                        catalog.close().await?;
                        return Err(gc_startup::error(error));
                    }
                }
            }
            Ok(catalog)
        }
        .await;
        match result {
            Ok(catalog) => {
                // Metadata recovery alone does not establish graph coverage.
                // Only complete protection bootstrap may enable collection.
                if gc.is_none() {
                    lifecycle.recovery_complete();
                }
                Ok(Self {
                    inner: Arc::new(Inner {
                        catalog,
                        lifecycle,
                        objects,
                        capacity_profile: config.capacity_profile(),
                        gc,
                        executors: runtimes.clone_executors(),
                        runtimes: Mutex::new(Some(runtimes)),
                        drained: watch::channel(None).0,
                        internal_closes: watch::channel(0).0,
                        complete: watch::channel(None).0,
                    }),
                })
            }
            Err(error) => {
                // Join cache recovery before the runtimes can close.
                lifecycle.queries_drained().await;
                let close = lifecycle.close().await;
                objects.write.close().await;
                close?;
                Err(error)
            }
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.inner.catalog
    }

    /// Parse a KivoDB `CREATE TABLE` SQL statement and publish it through Catalog
    /// under the caller-supplied operation ID.
    pub async fn create_table_sql(
        &self,
        sql: &str,
        operation_id: impl Into<String>,
    ) -> Result<DdlReceipt, CatalogError> {
        let plan = crate::ddl::parse_create_table(sql)?;
        self.catalog()
            .create_table(
                plan.spec,
                CreateOptions {
                    operation_id: operation_id.into(),
                    if_not_exists: plan.if_not_exists,
                },
            )
            .await
    }

    /// Get a writer for an activated immutable table history.
    pub fn writer(
        &self,
        identity: &TableHistory,
    ) -> Result<crate::write::WriteTable, crate::domain::error::EngineError> {
        if self
            .inner
            .runtimes
            .lock()
            .map_err(|_| crate::domain::error::EngineError::Closed)?
            .is_none()
        {
            return Err(crate::domain::error::EngineError::Closed);
        }
        self.inner.lifecycle.writer(identity)
    }

    pub fn is_table_active(&self, identity: &TableHistory) -> bool {
        self.inner.lifecycle.is_active(identity)
    }

    /// Registered queries of all tables, including queued and finishing ones.
    pub fn queries(&self) -> Result<Vec<QueryInfo>, crate::domain::error::EngineError> {
        self.inner.lifecycle.list_queries()
    }

    /// Cancel one query with the same mark as its cursor. Returns
    /// `NotFound` when the query has already ended.
    pub fn cancel_query(&self, id: QueryId) -> Result<(), crate::domain::error::EngineError> {
        self.inner.lifecycle.cancel_query(id)
    }

    /// Run once in a service-owned task. Drain DDL, join lifecycle/WAL calls,
    /// then seal/join object I/O. Dropped close observers cannot stop this work.
    pub async fn close(&self) -> Result<CatalogCloseReport, CatalogError> {
        let internal = self.inner.executors.contains_current();
        let _observation = if internal {
            self.inner
                .internal_closes
                .send_modify(|active| *active += 1);
            Some(InternalClose(self.inner.internal_closes.clone()))
        } else {
            None
        };
        let runtimes = {
            let mut owner = self
                .inner
                .runtimes
                .lock()
                .map_err(|_| CatalogError::Closed)?;
            if owner.is_some() {
                self.inner.lifecycle.seal_queries();
            }
            owner.take()
        };
        if let Some(runtimes) = runtimes {
            let inner = self.inner.clone();
            let complete = inner.complete.clone();
            let drained = inner.drained.clone();
            let mut internal_closes = inner.internal_closes.subscribe();
            self.inner.executors.write.spawn(async move {
                let owner = tokio::spawn(async move {
                    inner.lifecycle.seal_writes();
                    let catalog = inner.catalog.close().await;
                    let gc = match &inner.gc {
                        Some(owner) => owner.close().await.map_err(gc_startup::error),
                        None => Ok(()),
                    };
                    // Readers keep table state; they end before the tables close.
                    inner.lifecycle.queries_drained().await;
                    let lifecycle = inner.lifecycle.close().await;
                    inner.objects.write.close().await;
                    match (catalog, gc, lifecycle) {
                        (Ok(report), Ok(()), Ok(())) => Ok(report),
                        (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
                    }
                });
                let result = owner.await.unwrap_or_else(|error| {
                    Err(CatalogError::RecoveryRequired(format!(
                        "close owner ended unexpectedly: {error}"
                    )))
                });
                drained.send_replace(Some(result.clone()));
                while *internal_closes.borrow_and_update() != 0 {
                    if internal_closes.changed().await.is_err() {
                        break;
                    }
                }
                let completed = complete.clone();
                if let Err(error) = runtimes.shutdown(move || {
                    completed.send_replace(Some(result));
                }) {
                    complete
                        .send_replace(Some(Err(CatalogError::RecoveryRequired(error.to_string()))));
                }
            });
        }
        // An owned worker cannot wait for its own runtime to join. External
        // observers always wait for both drain and runtime shutdown.
        let mut complete = if internal {
            self.inner.drained.subscribe()
        } else {
            self.inner.complete.subscribe()
        };
        loop {
            if let Some(result) = complete.borrow_and_update().clone() {
                return result;
            }
            complete.changed().await.map_err(|_| CatalogError::Closed)?;
        }
    }
}

#[cfg(test)]
#[path = "database/teardown_tests.rs"]
mod teardown_tests;
