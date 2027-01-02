//! GC reachability follows the published attachment set across cuts.
use std::time::Duration;

use super::*;
use crate::format::page::FileKey;
use crate::object_store::ObjectIdentity;
use crate::write::lanes::MaintenanceHost;

struct Inspect(ObjectIdentity);
impl crate::gc::GraphSource for Inspect {
    fn inspect(&self) -> Option<ObjectIdentity> {
        Some(self.0.clone())
    }

    fn children(
        &self,
        r: crate::gc::GraphRequest,
    ) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, crate::domain::error::EngineError>> {
        Graph.children(r)
    }
}

fn numbers(ids: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(ids))
}
async fn patch(w: &WriteTable, name: &str, ids: std::ops::Range<i64>, value: i64) {
    let n = ids.clone().count();
    w.update(Update::new(
        RecordBatch::try_from_iter([("id", numbers(ids)), (name, numbers(vec![value; n]))])
            .unwrap(),
    ))
    .await
    .unwrap();
}
fn current(w: &WriteTable) -> crate::format::zonemap::Entry {
    let pin = w.read_view().unwrap();
    let files = pin.directories().unwrap().files.as_ref().unwrap();
    let row = files.rows().unwrap()[0];
    let entry = files.directory.shards[row.position.shard]
        .shard
        .entry(&files.layout, row.position.row, usize::MAX)
        .unwrap();
    let state = files
        .file(&FileKey::from_file(&entry.file))
        .unwrap()
        .unwrap();
    assert_eq!(state.data(), &entry.file);
    entry
}
async fn collect(w: &WriteTable, store: &Arc<Memory>, id: &ObjectIdentity) -> (bool, bool, bool) {
    let mut state = None;
    for _ in 0..8 {
        state = w
            .collect_garbage(store.clone(), Arc::new(Inspect(id.clone())))
            .await
            .unwrap()
            .graph_and_work;
    }
    let (graph, work) = state.unwrap();
    (
        graph,
        work,
        store.objects.lock().unwrap().contains_key(&id.key),
    )
}
fn retired(w: &WriteTable, store: &Memory, id: &ObjectIdentity) -> usize {
    let pin = w.read_view().unwrap();
    let key = ObjectKey::new(pin.directories().unwrap().manifest.as_ref().unwrap().key()).unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(store.objects.lock().unwrap()[&key].bytes.as_slice()).unwrap();
    let retired: Vec<ObjectIdentity> = serde_json::from_value(manifest["retired"].clone()).unwrap();
    retired.iter().filter(|r| *r == id).count()
}
async fn fixture(
    dir: &tempfile::TempDir,
    bloom: bool,
) -> (
    Database<Memory>,
    WriteTable,
    Arc<Memory>,
    crate::common::config::KivoConfig,
) {
    let mut cfg = configured(dir);
    cfg.gc.enabled = true;
    cfg.gc.interval = Duration::from_secs(3600);
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes + cfg.compaction.memory_bytes;
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    cfg.compaction.deleted_percent = if bloom { 1 } else { 25 };
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"pairs","columns":{"id":{"type":"int64"},"a":{"type":"int64"},"b":{"type":"int64"}},
        "keys":{"pk":["id"],"x":["a"],"y":["b"]},"primary_key":"pk"
    }))
    .unwrap();
    if bloom {
        spec.analytics = Some(crate::catalog::AnalyticsSpec {
            layout: crate::catalog::PhysicalLayoutSpec {
                bloom_keys: vec![2, 3],
                cluster_by: None,
            },
            limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        });
    }
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "pairs".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(
        RecordBatch::try_from_iter([
            ("id", numbers(0..64)),
            ("a", numbers(0..64)),
            ("b", numbers(0..64)),
            (
                "value",
                Arc::new(StringArray::from(vec!["v"; 64])) as ArrayRef,
            ),
        ])
        .unwrap(),
    ))
    .await
    .unwrap();
    checkpoint(&w).await;
    (db, w, store, cfg)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn physical_descriptor_excludes_remapped_bloom() {
    let dir = tempfile::tempdir().unwrap();
    let (db, w, store, _) = fixture(&dir, true).await;
    w.delete(Delete::new(
        RecordBatch::try_from_iter([("id", numbers(32..64))]).unwrap(),
    ))
    .await
    .unwrap();
    checkpoint(&w).await;
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    w.set_compaction_enabled(true).unwrap();
    let pause = &w.inner.service.executors.probe.physical;
    pause
        .armed
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let job = w.request_compaction().unwrap();
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .unwrap();
    patch(&w, "a", 0..1, 99).await;
    let point = w.watermarks().unwrap().committed();
    w.await_indexed(point.clone()).await.unwrap();
    w.request_maintenance().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            crate::write::maintenance::turn(&w.inner).await;
            if w.read_view().unwrap().checkpoint_csn() == point.csn
                && w.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    pause.release.notify_one();
    job.wait().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while w.maintenance_sample().compaction_active {
            w.request_maintenance().unwrap();
            crate::write::maintenance::turn(&w.inner).await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    w.inner.release_maintenance();
    let live = current(&w);
    assert_eq!(live.blooms.keys().copied().collect::<Vec<_>>(), [3]);
    assert_eq!(descriptor_keys(&store, &live), [None, Some(3)]);
    db.close().await.unwrap();
}

fn descriptor_keys(store: &Memory, live: &crate::format::zonemap::Entry) -> Vec<Option<u64>> {
    let key = ObjectKey::new(live.file.metadata().key()).unwrap();
    let refs: Vec<(Option<u64>, serde_json::Value)> =
        serde_json::from_slice(store.objects.lock().unwrap()[&key].bytes.as_slice()).unwrap();
    refs.into_iter().map(|r| r.0).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_bloom_invalidation() {
    use crate::format::references::identity;
    let dir = tempfile::tempdir().unwrap();
    let (db, w, store, cfg) = fixture(&dir, true).await;
    let initial = current(&w);
    let id = w.identity().clone();
    let key = FileKey::from_file(&initial.file);
    patch(&w, "a", 0..1, 99).await;
    checkpoint(&w).await;
    let first = current(&w);
    check_bloom(&w, &store, &initial, &first);
    let descriptor = identity(first.file.metadata()).unwrap();
    let bloom = identity(&first.blooms[&3]).unwrap();
    patch(&w, "a", 0..1, 100).await;
    checkpoint(&w).await;
    let unchanged = current(&w);
    assert_eq!(unchanged.file, first.file);
    assert_eq!(retired(&w, &store, &descriptor), 0);
    assert_eq!(retired(&w, &store, &bloom), 0);
    patch(&w, "b", 1..2, 101).await;
    checkpoint(&w).await;
    let last = current(&w);
    assert_eq!(FileKey::from_file(&last.file), key);
    let new = identity(last.file.metadata()).unwrap();
    assert_ne!(new.key, descriptor.key);
    assert!(last.blooms.is_empty());
    assert_eq!(descriptor_keys(&store, &last), [None]);
    for object in [&descriptor, &bloom] {
        assert_eq!(retired(&w, &store, object), 1);
    }
    db.close().await.unwrap();
    let db = Database::open(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(current(&w).file, last.file);
    for object in [&descriptor, &bloom] {
        assert_eq!(collect(&w, &store, object).await, (false, false, false));
    }
    assert_eq!(collect(&w, &store, &new).await, (true, false, true));
    db.close().await.unwrap();
}

enum Change {
    Bloom,
    SameCut,
    CrossCut,
    Dense,
    Visible,
}

async fn case(change: Change) {
    let bloom = matches!(change, Change::Bloom);
    let dense = matches!(change, Change::Dense);
    let control = matches!(change, Change::Visible);
    let dir = tempfile::tempdir().unwrap();
    let (db, w, store, cfg) = fixture(&dir, bloom).await;
    let id = w.identity().clone();
    let range = 0..if dense { 64 } else { 1 };
    if !bloom {
        patch(&w, "a", range.clone(), 10).await;
        patch(&w, "b", 1..2, 20).await;
        checkpoint(&w).await;
    }
    let pin = w.read_view().unwrap();
    let initial = current(&w);
    let target = if bloom {
        assert_eq!(initial.blooms.len(), 2);
        initial.blooms[&2].clone()
    } else {
        assert_eq!(initial.patches.objects().count(), 1);
        assert_eq!(initial.patches.packs().count(), 2);
        assert_eq!(initial.patches.packs().any(|p| p.dense()), dense);
        initial.patches.objects().next().unwrap().clone()
    };
    let object = crate::format::references::identity(&target).unwrap();
    if !bloom && !control {
        w.delete(Delete::new(
            RecordBatch::try_from_iter([("id", numbers([1]))]).unwrap(),
        ))
        .await
        .unwrap();
        if matches!(change, Change::CrossCut) {
            checkpoint(&w).await;
        }
    }
    patch(&w, "a", range, 99).await;
    checkpoint(&w).await;
    let live = current(&w);
    assert_eq!(
        FileKey::from_file(&initial.file),
        FileKey::from_file(&live.file)
    );
    let count = retired(&w, &store, &object);
    let (protected, _, present) = collect(&w, &store, &object).await;
    assert!(protected && present);
    assert_eq!(
        pin.directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()[0]
            .data(),
        &initial.file
    );
    drop(pin);
    let gc = collect(&w, &store, &object).await;
    assert_eq!(
        (live.patches.objects().count(), count, gc),
        (
            1 + usize::from(control),
            usize::from(!control),
            (control, false, control)
        )
    );
    if bloom {
        check_bloom(&w, &store, &initial, &live);
        let old = crate::format::references::identity(initial.file.metadata()).unwrap();
        assert!(!store.objects.lock().unwrap().contains_key(&old.key));
    }
    db.close().await.unwrap();
    let db = Database::open(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(current(&w).file, live.file);
    let mut cursor = w
        .query(QueryRequest::new("SELECT id FROM pairs WHERE b=0 AND a=99"))
        .await
        .unwrap();
    let mut rows = 0;
    while let Some(b) = cursor.next().await.unwrap() {
        rows += b.num_rows();
    }
    assert_eq!(rows, 1);
    if bloom {
        retire_whole(&w, &store, &live).await;
    }
    db.close().await.unwrap();
}

fn check_bloom(
    w: &WriteTable,
    store: &Memory,
    initial: &crate::format::zonemap::Entry,
    live: &crate::format::zonemap::Entry,
) {
    for target in [initial.file.metadata(), &initial.blooms[&2]] {
        assert_eq!(
            retired(
                w,
                store,
                &crate::format::references::identity(target).unwrap()
            ),
            1
        );
    }
    assert!(
        live.file
            .metadata()
            .key()
            .contains(&format!("metadata-live-{}", live.file.file_id()))
    );
    assert_eq!(live.blooms.len(), 1);
    assert_eq!(live.blooms[&3], initial.blooms[&3]);
}
async fn retire_whole(w: &WriteTable, store: &Arc<Memory>, live: &crate::format::zonemap::Entry) {
    w.delete(Delete::new(
        RecordBatch::try_from_iter([("id", numbers(32..64))]).unwrap(),
    ))
    .await
    .unwrap();
    checkpoint(w).await;
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    w.set_compaction_enabled(true).unwrap();
    w.request_compaction().unwrap().wait().await.unwrap();
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    w.set_compaction_enabled(false).unwrap();
    w.discard_local_checkpoint().await.unwrap();
    w.inner.release_maintenance();
    assert_ne!(current(w).file.file_id(), live.file.file_id());
    assert_eq!(
        collect(
            w,
            store,
            &crate::format::references::identity(live.file.metadata()).unwrap()
        )
        .await,
        (false, false, false)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidated_bloom_leaves_graph() {
    case(Change::Bloom).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_patch_same_cut() {
    case(Change::SameCut).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_patch_cross_cut() {
    case(Change::CrossCut).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_patch_dense() {
    case(Change::Dense).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_patch_visible() {
    case(Change::Visible).await
}

async fn close_with_user(warming: bool) {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let w = db.writer(&events(&db).await).unwrap();
    crate::query::cache_tests::ready(&w.inner.service.queries).await;
    let probe = w.inner.service.queries.probe.clone();
    w.put(Put::new(cols(&[1], Some(&[1]), Some(&[Some("v")]))))
        .await
        .unwrap();
    w.await_indexed(w.watermarks().unwrap().committed())
        .await
        .unwrap();
    let cache = w.inner.service.queries.read_cache();
    let pause = if warming {
        &cache.warmer
    } else {
        &probe.mutation
    };
    if !warming {
        checkpoint(&w).await;
    }
    pause.armed.store(true, Ordering::Relaxed);
    let owner = tokio::spawn(async move {
        if warming {
            w.request_checkpoint().unwrap().wait().await.unwrap();
            w.publish_checkpoint().unwrap().wait().await.map(|_| ())
        } else {
            w.update(Update::new(cols(&[1], Some(&[2]), None)))
                .await
                .map(|_| ())
        }
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .unwrap();
    let mut close = Box::pin(db.close());
    assert!(futures_util::poll!(&mut close).is_pending());
    drop(close);
    probe.drained.notified().await;
    let before = probe.shutdown.lock().unwrap().clone();
    pause.release.notify_one();
    let result = owner.await.unwrap();
    let closed = db.close().await;
    assert_eq!(before, ["queries"], "{result:?} {closed:?}");
    result.unwrap();
    closed.unwrap();
    assert_eq!(
        *probe.shutdown.lock().unwrap(),
        ["queries", "writer", "retirement", "wal", "cache"]
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_waits_for_mutation() {
    close_with_user(false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_waits_for_warmer() {
    close_with_user(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poisoned_close_drains_dropped_writer() {
    use std::sync::atomic::Ordering;

    use crate::catalog::{CatalogError, DropOptions};

    for already_closing in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, w, store, cfg) = fixture(&dir, false).await;
        let other = db.writer(&events(&db).await).unwrap();
        let lifecycle = db.test_lifecycle();
        let turn = lifecycle.retirement_turn();
        tokio::time::timeout(Duration::from_secs(10), turn.entered.notified())
            .await
            .unwrap();
        let probe = w.inner.service.queries.probe.clone();
        crate::query::cache_tests::ready(&w.inner.service.queries).await;
        let cache = w.inner.service.queries.read_cache();
        w.put(Put::new(
            RecordBatch::try_from_iter([
                ("id", numbers([64])),
                ("a", numbers([64])),
                ("b", numbers([64])),
                ("value", Arc::new(StringArray::from(vec!["v"])) as ArrayRef),
            ])
            .unwrap(),
        ))
        .await
        .unwrap();
        w.await_indexed(w.watermarks().unwrap().committed())
            .await
            .unwrap();
        cache.warmer.armed.store(true, Ordering::Relaxed);
        let checkpoint = w.request_checkpoint().unwrap();
        let owner = w.clone();
        let publication = tokio::spawn(async move {
            checkpoint.wait().await.unwrap();
            owner.publish_checkpoint().unwrap().wait().await
        });
        tokio::time::timeout(Duration::from_secs(10), cache.warmer.entered.notified())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            db.catalog().drop_table(
                "pairs",
                DropOptions {
                    operation_id: "drop".into(),
                    if_exists: false,
                },
            ),
        )
        .await
        .expect("waiting for drop")
        .unwrap();
        if already_closing {
            turn.release.notify_one();
            crate::write::tests::until(|| w.inner.closing.load(Ordering::Acquire)).await;
        }
        lifecycle.poison_tables();
        let mut close = Box::pin(db.close());
        assert!(futures_util::poll!(&mut close).is_pending());
        tokio::time::timeout(Duration::from_secs(10), probe.writers_sealed.notified())
            .await
            .expect("waiting for writer discovery after retirement stop");
        if !already_closing {
            turn.release.notify_one();
        }
        crate::write::tests::until(|| {
            w.inner.closing.load(Ordering::Acquire)
                || probe.shutdown.lock().unwrap().contains(&"retirement")
        })
        .await;
        assert!(w.inner.close_done.borrow().is_none());
        let before = probe.shutdown.lock().unwrap().clone();
        let pending = futures_util::poll!(&mut close).is_pending();
        cache.warmer.release.notify_one();
        assert!(pending && !before.contains(&"retirement"), "{before:?}");
        // DROP committed before the first CURRENT attempt.
        let result = tokio::time::timeout(Duration::from_secs(10), publication)
            .await
            .expect("publication still blocked")
            .unwrap();
        assert!(
            matches!(result, Err(crate::api::EngineError::Dropped)),
            "{result:?}"
        );
        let closed = tokio::time::timeout(Duration::from_secs(10), close)
            .await
            .expect("close still blocked");
        assert!(w.inner.close_done.borrow().is_some());
        assert!(other.inner.close_done.borrow().is_some());
        assert!(matches!(closed, Err(CatalogError::RecoveryRequired(_))));
        assert_eq!(
            *probe.shutdown.lock().unwrap(),
            ["queries", "writer", "writer", "retirement", "wal", "cache"]
        );
        Database::open(store, cfg, "db".into())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinal_promotion_reads_flat_selection_once() {
    use crate::storage::analytics::SelectionMode;
    let dir = tempfile::tempdir().unwrap();
    let (db, w, store, _) = fixture(&dir, false).await;
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    w.set_compaction_enabled(true).unwrap();
    patch(&w, "a", 0..55, 99).await;
    // A complete sibling retains more than half the shared object's rows.
    patch(&w, "b", 0..64, 101).await;
    checkpoint(&w).await;
    w.delete(Delete::new(
        RecordBatch::try_from_iter([("id", numbers([63]))]).unwrap(),
    ))
    .await
    .unwrap();
    checkpoint(&w).await;
    let initial = current(&w);
    assert_eq!(initial.patches.objects().count(), 1);
    assert_eq!(initial.patches.packs().filter(|p| !p.dense()).count(), 1);
    let pin = w.read_view().unwrap();
    let files = pin
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    let SelectionMode::Flat(selection) = files[0].deleted().mode() else {
        panic!("expected flat selection")
    };
    let key = ObjectKey::new(selection.key()).unwrap();
    assert_eq!(
        store.objects.lock().unwrap()[&key].bytes.len() as u64,
        selection.length()
    );
    store.reads.lock().unwrap().clear();
    w.request_compaction().unwrap().wait().await.unwrap();
    assert!(!store.reads.lock().unwrap().contains(&key));
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    let gets = store
        .reads
        .lock()
        .unwrap()
        .iter()
        .filter(|k| **k == key)
        .count();
    w.set_compaction_enabled(false).unwrap();
    w.discard_local_checkpoint().await.unwrap();
    w.inner.release_maintenance();
    let live = current(&w);
    assert_eq!(
        FileKey::from_file(&live.file),
        FileKey::from_file(&initial.file)
    );
    assert_eq!(live.patches.packs().count(), 2);
    assert_eq!(live.patches.packs().filter(|p| p.dense()).count(), 2);
    assert!(
        live.patches
            .objects()
            .any(|o| o == initial.patches.objects().next().unwrap())
    );
    assert_eq!(gets, 1, "flat selection length {}", selection.length());
    drop(pin);
    db.close().await.unwrap();
}
