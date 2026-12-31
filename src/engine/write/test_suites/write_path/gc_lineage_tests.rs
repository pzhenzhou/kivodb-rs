//! Checkpoint publication during a remote garbage collection sweep.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{Database, Delete, Memory, Put, Writer, checkpoint, cols, configured, events, rows};
use crate::object_store::{
    ListedObject, MaintenanceObjects, ObjectError, ObjectKey, ObjectPage, Presence,
};
use crate::write::analytics_checkpoint_tests::gc_tests::CachedGraph;

struct PausedListMaint {
    inner: Arc<Memory>,
    arm_checkpoint_list: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}

impl PausedListMaint {
    fn new(inner: Arc<Memory>) -> Self {
        Self {
            inner,
            arm_checkpoint_list: AtomicBool::new(true),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

impl MaintenanceObjects for PausedListMaint {
    fn check_delete_capability(&self) -> BoxFuture<'_, Result<(), ObjectError>> {
        self.inner.check_delete_capability()
    }

    fn probe(
        &self,
        item: ListedObject,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Presence, ObjectError>> {
        self.inner.probe(item, deadline)
    }

    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            if prefix.as_str().starts_with("rust-analytics-1/checkpoint")
                && self.arm_checkpoint_list.swap(false, Ordering::AcqRel)
            {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            self.inner.list(prefix, after, limit).await
        })
    }

    fn delete(
        self: Arc<Self>,
        item: ListedObject,
        deadline: Instant,
    ) -> BoxFuture<'static, Result<(), ObjectError>> {
        self.inner.clone().delete(item, deadline)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_concurrent_checkpoint_list_preserves_unimported_lineage_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.gc.enabled = true;
    cfg.gc.interval = Duration::from_secs(3600);
    cfg.gc.list_page = 16;
    cfg.gc.durable_objects = 16;
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;

    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();

    // Seed rows 1000..1030 in M1, then delete row 1000 in M2 so M2 has SelectionMode::Flat.
    // Every subsequent Delete(999 + step) in M3..M16 replaces an existing selection-* object
    // (Flat -> Flat), guaranteeing non-empty `manifest.retired` on EVERY checkpoint!
    let seed_ids: Vec<i64> = (1000..1030).collect();
    w.put(Put::new(cols(
        &seed_ids,
        Some(&seed_ids),
        Some(&[Some("seed"); 30]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    w.delete(Delete::new(cols(&[1000], None, None)))
        .await
        .unwrap();
    checkpoint(&w).await;

    let maint = Arc::new(PausedListMaint::new(store.clone()));
    // Start GC Turn 1: reconciles M2 (sets sources_ready = true), then pauses inside LIST.
    let w_gc = w.clone();
    let maint_gc = maint.clone();
    let turn1 =
        tokio::spawn(async move { w_gc.collect_garbage(maint_gc, Arc::new(CachedGraph)).await });
    maint.entered.acquire().await.unwrap().forget();

    // While Turn 1 is paused in LIST, publish 14 checkpoints (M3..M16), each deleting one more row
    // from the Base file so every manifest retires the previous selection-* object (retired.len() >= 1).
    let mut intermediate_manifests = Vec::new();
    for step in 2..=15 {
        w.delete(Delete::new(cols(&[999 + step], None, None)))
            .await
            .unwrap();
        checkpoint(&w).await;
        if step < 15 {
            let key = w.read_view().unwrap().base_manifest().unwrap().key.clone();
            intermediate_manifests.push(key);
        }
    }
    let head_key = w.read_view().unwrap().base_manifest().unwrap().key.clone();
    let head_retired_len = {
        let objs = store.objects.lock().unwrap();
        let bytes = &objs[&head_key].bytes;
        let v: serde_json::Value = serde_json::from_slice(bytes.as_slice()).unwrap();
        v["retired"].as_array().map_or(0, |a| a.len())
    };
    eprintln!(
        "head {head_key:?} retired.len()={head_retired_len}, total_store_objects={}",
        store.objects.lock().unwrap().len()
    );
    assert!(head_retired_len > 0, "expected non-empty head.retired");
    maint.release.add_permits(1);
    let report = turn1.await.unwrap().unwrap();
    let outcome = w
        .collect_garbage(maint.clone(), Arc::new(CachedGraph))
        .await;
    let missing = intermediate_manifests
        .iter()
        .filter(|key| !store.objects.lock().unwrap().contains_key(*key))
        .count();
    let closed = db.close().await;
    let reopened = Database::open(store, cfg, "db".into()).await;
    eprintln!(
        "first={report:?} next={outcome:?} missing={missing} close={closed:?} reopen={:?}",
        reopened.as_ref().err()
    );
    outcome.unwrap();
    closed.unwrap();
    let db = reopened.unwrap();
    assert!(report.epoch_changed);
    assert_eq!(report.scanned, 0);
    let writer = db.writer(&id).unwrap();
    writer
        .collect_garbage(maint, Arc::new(CachedGraph))
        .await
        .unwrap();
    let expected: Vec<_> = (1015..1030)
        .map(|id| (id, id, Some("seed".to_owned())))
        .collect();
    assert_eq!(rows(&writer, "").await, expected);
    db.close().await.unwrap();
}
