//! Composition owns exclusive WAL startup, Catalog recovery, and ordered close.
use std::sync::{Arc, Mutex};

use tokio::sync::{oneshot, watch};

use crate::catalog::persistence::{self, Limits};
use crate::catalog::{Catalog, CatalogCloseReport, CatalogError, MetadataObjects, TableLifecycle};
use crate::common::config::{KivoConfig, SchemaLimits};
use crate::common::identity::LogIdentity;
use crate::lifecycle::EngineLifecycle;
use crate::wal::{WalStorage, WalStore};

pub struct Database<O: MetadataObjects> {
    inner: Arc<Inner<O>>,
}
struct Inner<O: MetadataObjects> {
    catalog: Catalog,
    lifecycle: Arc<EngineLifecycle<O>>,
    objects: Arc<O>,
    closing: Mutex<bool>,
    complete: watch::Sender<Option<Result<CatalogCloseReport, CatalogError>>>,
}
impl<O: MetadataObjects> Clone for Database<O> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
impl<O: MetadataObjects> Database<O> {
    /// Explicit analytics composition for a new store. This does not install
    /// data readers or checkpoint writers. Bind those before accepting work.
    /// Existing local or remote authority is never replaced.
    pub async fn initialize_with_analytics_recovery(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
        source: Arc<dyn crate::write::recovery::RecoverySource>,
    ) -> Result<Self, CatalogError> {
        Self::start(objects, config, database_id, true, source, true).await
    }

    /// Explicit creation of a new local store and remote Catalog. Existing
    /// authority is never replaced. A partial failure requires operator recovery.
    pub async fn initialize(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError> {
        Self::start(
            objects,
            config,
            database_id,
            true,
            Arc::new(crate::write::recovery::UnavailableRecoverySource),
            false,
        )
        .await
    }

    /// Fence existing local and remote authority before activation. Checkpoint
    /// recovery loads the verified base and replays the retained WAL tail.
    pub async fn open(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
    ) -> Result<Self, CatalogError> {
        Self::start(
            objects,
            config,
            database_id,
            false,
            Arc::new(crate::write::recovery::UnavailableRecoverySource),
            false,
        )
        .await
    }

    /// Open with explicit fixed-root readers for analytics histories. Production
    /// composition must supply real readers; fixtures are not installed by default.
    /// Legacy table histories are rejected before their data decoder runs.
    pub async fn open_with_analytics_recovery(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
        source: Arc<dyn crate::write::recovery::RecoverySource>,
    ) -> Result<Self, CatalogError> {
        Self::start(objects, config, database_id, false, source, true).await
    }

    async fn start(
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
        initialize: bool,
        recovery: Arc<dyn crate::write::recovery::RecoverySource>,
        require_analytics: bool,
    ) -> Result<Self, CatalogError> {
        config
            .validate()
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?;
        if database_id.is_empty() || database_id.len() > 256 {
            return Err(CatalogError::InvalidInput(
                "database identity length".into(),
            ));
        }
        let (reply, wait) = oneshot::channel();
        tokio::spawn(async move {
            let result = Self::boot(
                objects,
                config,
                database_id,
                initialize,
                recovery,
                require_analytics,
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
        objects: Arc<O>,
        config: KivoConfig,
        database_id: String,
        initialize: bool,
        recovery: Arc<dyn crate::write::recovery::RecoverySource>,
        require_analytics: bool,
    ) -> Result<Self, CatalogError> {
        let limits = Limits {
            catalog: config.catalog.clone(),
            objects: config.objects.clone(),
            schema: SchemaLimits::default(),
        };
        let require_analytics = if initialize {
            require_analytics
        } else {
            crate::startup_format::check(
                objects.as_ref(),
                config.wal.dir.clone(),
                database_id.clone(),
                require_analytics,
                &limits,
            )
            .await?
        };
        let wal_config = config.wal.clone();
        let id = database_id.clone();
        let wal = Arc::new(
            tokio::task::spawn_blocking(move || {
                if initialize {
                    WalStore::initialize(wal_config, id)
                } else {
                    WalStore::open(wal_config, id)
                }
            })
            .await
            .map_err(|e| CatalogError::Lifecycle(e.to_string()))?
            .map_err(|e| CatalogError::LocalStorage(Arc::new(e)))?,
        );
        let lifecycle = Arc::new(
            EngineLifecycle::new(objects.clone(), wal, &config, limits.clone())?
                .with_recovery(recovery, require_analytics),
        );
        let result = async {
            if initialize {
                if require_analytics {
                    crate::startup_format::initialize(
                        objects.as_ref(),
                        config.wal.dir.clone(),
                        database_id.clone(),
                        &limits,
                    )
                    .await?;
                }
                persistence::initialize(objects.as_ref(), &database_id, &limits).await?;
            }
            Catalog::start(objects.clone(), lifecycle.clone(), &database_id, limits).await
        }
        .await;
        match result {
            Ok(catalog) => {
                lifecycle.recovery_complete();
                Ok(Self {
                    inner: Arc::new(Inner {
                        catalog,
                        lifecycle,
                        objects,
                        closing: Mutex::new(false),
                        complete: watch::channel(None).0,
                    }),
                })
            }
            Err(error) => {
                let close = lifecycle.close().await;
                objects.close().await;
                close?;
                Err(error)
            }
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.inner.catalog
    }

    /// Get a writer for an activated immutable table history.
    pub fn writer(
        &self,
        identity: &LogIdentity,
    ) -> Result<crate::write::WriteTable, crate::api::EngineError> {
        if *self.inner.closing.lock().unwrap_or_else(|e| e.into_inner()) {
            return Err(crate::api::EngineError::Closed);
        }
        self.inner.lifecycle.writer(identity)
    }

    pub fn is_table_active(&self, identity: &LogIdentity) -> bool {
        self.inner.lifecycle.is_active(identity)
    }

    /// Run once in a service-owned task. Drain DDL, join lifecycle/WAL calls,
    /// then seal/join object I/O. Dropped close observers cannot stop this work.
    pub async fn close(&self) -> Result<CatalogCloseReport, CatalogError> {
        let start = {
            let mut closing = self
                .inner
                .closing
                .lock()
                .map_err(|_| CatalogError::Closed)?;
            if *closing {
                false
            } else {
                *closing = true;
                true
            }
        };
        if start {
            self.inner.lifecycle.seal_writes();
            let inner = self.inner.clone();
            let complete = inner.complete.clone();
            tokio::spawn(async move {
                let owner = tokio::spawn(async move {
                    let catalog = inner.catalog.close().await;
                    let lifecycle = inner.lifecycle.close().await;
                    inner.objects.close().await;
                    match (catalog, lifecycle) {
                        (Ok(report), Ok(())) => Ok(report),
                        (Err(e), _) | (_, Err(e)) => Err(e),
                    }
                });
                let result = owner.await.unwrap_or_else(|error| {
                    Err(CatalogError::RecoveryRequired(format!(
                        "close owner ended unexpectedly: {error}"
                    )))
                });
                complete.send_replace(Some(result));
            });
        }
        let mut complete = self.inner.complete.subscribe();
        loop {
            if let Some(result) = complete.borrow_and_update().clone() {
                return result;
            }
            complete.changed().await.map_err(|_| CatalogError::Closed)?;
        }
    }
}
