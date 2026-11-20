use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

use super::Database;
use crate::catalog::{CatalogError, MetadataObjects};
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::gc::{GraphRequest, GraphSource, control};
use crate::object_store::{
    self, ListedObject, MaintenanceObjects, Object, ObjectBytes, ObjectError, ObjectIdentity,
    ObjectKey, ObjectPage, ObjectVersion, ReadTarget, VerifiedBytes, WriteCondition,
};
use crate::storage::analytics::file_write::DataObjects;
use crate::write::recovery::UnavailableRecoverySource;

const CURRENT: &str = "rust-analytics-1/gc/CURRENT.json";

struct Store {
    objects: Mutex<HashMap<ObjectKey, Object>>,
    version: AtomicUsize,
    gc_writes: AtomicUsize,
    gc_threads: Mutex<Vec<String>>,
    block: AtomicBool,
    close_block: AtomicBool,
    close_thread: Mutex<Option<String>>,
    lose_reply: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
    closed: watch::Sender<usize>,
}
impl Default for Store {
    fn default() -> Self {
        Self {
            objects: Mutex::new(HashMap::new()),
            version: AtomicUsize::new(0),
            gc_writes: AtomicUsize::new(0),
            gc_threads: Mutex::new(Vec::new()),
            block: AtomicBool::new(false),
            close_block: AtomicBool::new(false),
            close_thread: Mutex::new(None),
            lose_reply: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            closed: watch::channel(0).0,
        }
    }
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if object.bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        if let ReadTarget::Pinned(identity) = target
            && identity != object.identity
        {
            return Err(ObjectError::PreconditionFailed);
        }
        Ok(object)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let is_gc = key.as_str() == CURRENT;
        if is_gc {
            self.gc_threads
                .lock()
                .unwrap()
                .push(std::thread::current().name().unwrap_or("unnamed").into());
            self.gc_writes.fetch_add(1, Ordering::SeqCst);
            if self.block.swap(false, Ordering::SeqCst) {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
        }
        let mut objects = self.objects.lock().unwrap();
        let matches = match condition {
            WriteCondition::IfAbsent => !objects.contains_key(&key),
            WriteCondition::IfVersion(version) => objects
                .get(&key)
                .is_some_and(|object| object.identity.version == version),
        };
        if !matches {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(self.version.fetch_add(1, Ordering::SeqCst).to_string()),
            length: bytes.len() as u64,
            sha256: object_store::digest(bytes.as_slice()),
        };
        objects.insert(
            key,
            Object {
                identity: identity.clone(),
                bytes: ObjectBytes::new(bytes.as_slice().to_vec(), bytes.len())?,
            },
        );
        if is_gc && self.lose_reply.swap(false, Ordering::SeqCst) {
            return Err(ObjectError::OutcomeUnknown("GC reply lost".into()));
        }
        Ok(identity)
    }

    async fn close(&self) {
        *self.close_thread.lock().unwrap() = std::thread::current().name().map(str::to_owned);
        if self.close_block.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        self.closed.send_modify(|count| *count += 1);
    }
}
impl DataObjects for Store {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(key, bytes.bytes().clone(), WriteCondition::IfAbsent)
            .await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        let object = self.read(ReadTarget::Latest(key), length as usize).await?;
        if object.identity.length != length || object.identity.sha256 != sha256 {
            return Err(ObjectError::Corruption("GC snapshot identity".into()));
        }
        Ok(object.identity)
    }

    fn version_bytes(&self) -> usize {
        32
    }
}

fn config(directory: &tempfile::TempDir) -> KivoConfig {
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().join("wal").to_string_lossy().into_owned();
    config.checkpoint.directory = directory
        .path()
        .join("checkpoint")
        .to_string_lossy()
        .into_owned();
    config.s3.bucket = "bootstrap-test".into();
    config.gc.enabled = true;
    config.write.maintenance_bytes += 2 * config.gc.scan_bytes;
    config.validate().unwrap();
    config
}

#[tokio::test]
async fn gc_database_bootstrap_creates_and_fences_metadata_without_tables() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = Arc::new(Store::default());
    let database = Database::initialize_with_analytics_recovery(
        crate::RuntimeObjects::new(store.clone()).unwrap(),
        config.clone(),
        "database".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
    .unwrap();
    assert!(!store.gc_threads.lock().unwrap().is_empty());
    assert!(
        store
            .gc_threads
            .lock()
            .unwrap()
            .iter()
            .all(|name| name == "kivodb-maintenance")
    );
    let root = control::load(
        store.as_ref(),
        "database",
        config.gc.persistence.snapshot_bytes,
        Instant::now() + Duration::from_secs(10),
    )
    .await;
    assert!(
        root.is_ok(),
        "enabled analytics startup must own durable GC metadata"
    );
    let root = root.unwrap();
    let ledger = database.inner.lifecycle.resources();
    assert!(ledger.used("file metadata") > 0);
    assert!(
        database
            .inner
            .gc
            .as_ref()
            .unwrap()
            .current
            .lock()
            .unwrap()
            .is_some()
    );
    let duplicate = Database::open_with_analytics_recovery(
        crate::RuntimeObjects::new(store.clone()).unwrap(),
        config.clone(),
        "database".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await;
    assert!(
        matches!(duplicate, Err(CatalogError::LocalStorage(_))),
        "local ownership must precede a GC fence"
    );
    assert_eq!(store.gc_writes.load(Ordering::SeqCst), 1);
    database.close().await.unwrap();
    assert!(
        database
            .inner
            .gc
            .as_ref()
            .unwrap()
            .current
            .lock()
            .unwrap()
            .is_none()
    );
    assert_eq!(ledger.used("file metadata"), 0);
    assert_eq!(ledger.used("file temporary"), 0);
    let reopened = Database::open_with_analytics_recovery(
        crate::RuntimeObjects::new(store.clone()).unwrap(),
        config.clone(),
        "database".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
    .unwrap();
    let latest = reopened
        .inner
        .gc
        .as_ref()
        .unwrap()
        .current
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(
        latest.current().revision().value(),
        root.revision().value() + 1
    );
    assert_ne!(latest.current().fence(), root.fence());
    for tree in [
        latest.work(),
        latest.source(),
        latest.graph(),
        latest.graph_job(),
        latest.sweep(),
    ] {
        assert!(tree.root().is_none());
    }
    drop(latest);
    reopened.close().await.unwrap();
}

async fn initialize(
    store: Arc<Store>,
    config: KivoConfig,
) -> Result<Database<Store>, CatalogError> {
    Database::initialize_with_analytics_recovery(
        crate::RuntimeObjects::new(store).unwrap(),
        config,
        "database".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
}

async fn open(store: Arc<Store>, config: KivoConfig) -> Result<Database<Store>, CatalogError> {
    Database::open_with_analytics_recovery(
        crate::RuntimeObjects::new(store).unwrap(),
        config,
        "database".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
}

#[tokio::test]
async fn gc_database_bootstrap_missing_or_corrupt_state_never_resets() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = Arc::new(Store::default());
    initialize(store.clone(), config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let current_key = ObjectKey::new(CURRENT).unwrap();
    let current = store.objects.lock().unwrap().remove(&current_key).unwrap();
    assert!(matches!(
        open(store.clone(), config.clone()).await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    assert!(!store.objects.lock().unwrap().contains_key(&current_key));
    assert_eq!(store.gc_writes.load(Ordering::SeqCst), 1);
    store
        .objects
        .lock()
        .unwrap()
        .insert(current_key.clone(), current.clone());
    let root = control::load(
        store.as_ref(),
        "database",
        config.gc.persistence.snapshot_bytes,
        Instant::now() + Duration::from_secs(10),
    )
    .await
    .unwrap();
    let snapshot_key = root.snapshot().key.clone();
    let snapshot = store.objects.lock().unwrap().remove(&snapshot_key).unwrap();
    assert!(open(store.clone(), config.clone()).await.is_err());
    let mut damaged = snapshot.clone();
    damaged.bytes = ObjectBytes::new(vec![b'x'; damaged.bytes.len()], damaged.bytes.len()).unwrap();
    store
        .objects
        .lock()
        .unwrap()
        .insert(snapshot_key.clone(), damaged);
    assert!(open(store.clone(), config.clone()).await.is_err());
    assert_eq!(store.gc_writes.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .objects
            .lock()
            .unwrap()
            .get(&current_key)
            .unwrap()
            .identity,
        current.identity
    );
    store.objects.lock().unwrap().insert(snapshot_key, snapshot);
    open(store, config).await.unwrap().close().await.unwrap();
}

#[tokio::test]
async fn gc_database_bootstrap_lost_reply_resolves_and_exhaustion_requires_open() {
    for attempts in [1, 3] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(&directory);
        config.objects.resolution_attempts = attempts;
        let store = Arc::new(Store::default());
        store.lose_reply.store(true, Ordering::SeqCst);
        let result = initialize(store.clone(), config.clone()).await;
        if attempts == 1 {
            assert!(matches!(result, Err(CatalogError::RecoveryRequired(_))));
            assert_eq!(
                *store.closed.borrow(),
                1,
                "failed bootstrap drains and closes its objects"
            );
        } else {
            result.unwrap().close().await.unwrap();
        }
        assert_eq!(
            store.gc_writes.load(Ordering::SeqCst),
            1,
            "resolution cannot send a replacement initialization"
        );
        let reopened = open(store.clone(), config.clone()).await.unwrap();
        assert_eq!(
            reopened
                .inner
                .gc
                .as_ref()
                .unwrap()
                .current
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .current()
                .revision()
                .value(),
            2
        );
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn gc_database_bootstrap_cancelled_observer_retains_cas_and_closes() {
    for reopening in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = Arc::new(Store::default());
        if reopening {
            initialize(store.clone(), config.clone())
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
        }
        let mut closed = store.closed.subscribe();
        let closed_before = *closed.borrow_and_update();
        store.block.store(true, Ordering::SeqCst);
        {
            let startup = async {
                if reopening {
                    open(store.clone(), config.clone()).await
                } else {
                    initialize(store.clone(), config.clone()).await
                }
            };
            tokio::pin!(startup);
            tokio::select! {
                result = &mut startup => panic!("blocked GC CAS returned: {:?}", result.err()),
                permit = store.entered.acquire() => permit.unwrap().forget(),
            }
        }
        assert_eq!(
            *closed.borrow(),
            closed_before,
            "observer cancellation cannot close an active CAS"
        );
        store.release.add_permits(1);
        loop {
            if *closed.borrow_and_update() > closed_before {
                break;
            }
            closed.changed().await.unwrap();
        }
        // Close completed before the same local directory can be opened again.
        let reopened = open(store.clone(), config.clone()).await.unwrap();
        assert_eq!(
            reopened
                .inner
                .gc
                .as_ref()
                .unwrap()
                .current
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .current()
                .revision()
                .value(),
            if reopening { 3 } else { 2 }
        );
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn gc_database_disabled_path_has_no_gc_io_and_later_enable_requires_state() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = config(&directory);
    config.gc.enabled = false;
    let store = Arc::new(Store::default());
    let database = initialize(store.clone(), config.clone()).await.unwrap();
    assert!(database.inner.gc.is_none());
    database.close().await.unwrap();
    open(store.clone(), config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    assert!(
        !store
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.as_str().contains("/gc/"))
    );
    config.gc.enabled = true;
    assert!(matches!(
        open(store.clone(), config.clone()).await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    assert_eq!(store.gc_writes.load(Ordering::SeqCst), 0);
    assert!(matches!(
        Database::open(store.clone(), config, "database".into()).await,
        Err(CatalogError::Unsupported(_))
    ));
}

struct NoGraphReads;
impl GraphSource for NoGraphReads {
    fn children(&self, _: GraphRequest) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
        panic!("metadata bootstrap cannot authorize graph traversal or deletion")
    }
}
impl MaintenanceObjects for Store {
    fn list(
        &self,
        _: ObjectKey,
        _: Option<ObjectKey>,
        _: usize,
    ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        panic!("incomplete protection cannot authorize LIST")
    }

    fn delete(
        self: Arc<Self>,
        _: ListedObject,
        _: Instant,
    ) -> BoxFuture<'static, Result<(), ObjectError>> {
        panic!("incomplete protection cannot authorize DELETE")
    }
}

#[tokio::test]
async fn gc_database_complete_graph_still_requires_backend_delete_capability() {
    use crate::catalog::{AnalyticsSpec, CreateOptions, TableSpec};
    use crate::common::config::AnalyticsFormatLimits;

    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = Arc::new(Store::default());
    let database = initialize(store.clone(), config).await.unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events", "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}})).unwrap();
    spec.analytics = Some(AnalyticsSpec {
        layout: Default::default(),
        limits: AnalyticsFormatLimits::correctness_profile(),
    });
    let created = database
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = database.writer(&created.identity).unwrap();
    assert!(matches!(
        table.collect_garbage(store, Arc::new(NoGraphReads)).await,
        Err(EngineError::Object(ObjectError::Unsupported(_)))
    ));
    database.close().await.unwrap();
}

#[tokio::test]
async fn database_close_cancellation_and_concurrent_observers_join_owned_runtimes() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = config(&directory);
    config.gc.enabled = false;
    config.threads.total = 5;
    let store = Arc::new(Store::default());
    let database = initialize(store.clone(), config).await.unwrap();
    let executors = database.inner.executors.clone();
    store.close_block.store(true, Ordering::SeqCst);
    let observer = database.clone();
    let closing = tokio::spawn(async move { observer.close().await });
    store.entered.acquire().await.unwrap().forget();
    assert_eq!(
        store.close_thread.lock().unwrap().as_deref(),
        Some("kivodb-write")
    );
    closing.abort();
    assert!(closing.await.unwrap_err().is_cancelled());
    assert!(database.inner.complete.borrow().is_none());
    // A second Close observes the accepted work; cancellation did not revoke it.
    let second = database.clone();
    let waiting = tokio::spawn(async move { second.close().await });
    store.release.add_permits(1);
    database.close().await.unwrap();
    waiting.await.unwrap().unwrap();
    assert_eq!(*store.closed.borrow(), 1);
    for handle in [
        executors.write,
        executors.index,
        executors.checkpoint,
        executors.maintenance,
    ] {
        assert!(handle.spawn(async {}).await.unwrap_err().is_cancelled());
    }
    database.close().await.unwrap();
}

#[tokio::test]
async fn database_close_from_owned_runtime_drains_without_self_join() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = config(&directory);
    config.gc.enabled = false;
    let store = Arc::new(Store::default());
    let database = initialize(store, config).await.unwrap();
    let owner = database.clone();
    let (send, receive) = tokio::sync::oneshot::channel();
    database.inner.executors.write.spawn(async move {
        let result = owner.close().await;
        let _ = send.send(result);
    });
    receive.await.unwrap().unwrap();
    database.close().await.unwrap();
}

#[tokio::test]
async fn database_drop_without_close_is_safe_inside_async_context() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = config(&directory);
    config.gc.enabled = false;
    let database = initialize(Arc::new(Store::default()), config)
        .await
        .unwrap();
    let owner = Arc::downgrade(&database.inner);
    let (retained, released) = tokio::sync::oneshot::channel::<()>();
    let (started, start) = tokio::sync::oneshot::channel();
    database.inner.executors.index.spawn(async move {
        let _retained = retained;
        started.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    start.await.unwrap();
    drop(database);
    assert!(owner.upgrade().is_none());
    assert!(released.await.is_err());
}

#[tokio::test]
async fn default_startup_checks_range_capability_before_side_effects() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&dir);
    config.gc.enabled = false;
    let store = Arc::new(Store::default());
    for initialize in [true, false] {
        let result = if initialize {
            Database::initialize(store.clone(), config.clone(), "database".into()).await
        } else {
            Database::open(store.clone(), config.clone(), "database".into()).await
        };
        assert!(matches!(result, Err(CatalogError::Unsupported(_))));
        assert!(store.objects.lock().unwrap().is_empty());
        assert!(
            !std::path::Path::new(&config.wal.dir)
                .join("STORE.json")
                .exists()
        );
    }
    Database::initialize_metadata_only(store.clone(), config.clone(), "database".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    Database::open_metadata_only(store, config, "database".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}
