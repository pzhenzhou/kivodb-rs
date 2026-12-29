//! Physical patch uploads, independent block spans and last-reference collection.
use arrow_array::{Array, BooleanArray};

use super::*;
use crate::format::{FileState, MAX_PATCH_OBJECTS};

fn ids(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

fn flags(keys: Vec<i64>) -> Update {
    let n = keys.len();
    Update::new(
        RecordBatch::try_from_iter([
            ("id", ids(keys)),
            ("flag", Arc::new(BooleanArray::from(vec![true; n]))),
        ])
        .unwrap(),
    )
}

async fn seed(w: &WriteTable, blocks: i64) {
    for i in (0..blocks * 8192).step_by(1024) {
        let batch = RecordBatch::try_from_iter([
            ("id", ids(i..i + 1024)),
            ("flag", Arc::new(BooleanArray::from(vec![false; 1024]))),
            ("rank", ids(vec![0; 1024])),
            ("label", Arc::new(StringArray::from(vec!["base"; 1024]))),
            ("value", Arc::new(StringArray::from(vec!["old"; 1024]))),
        ])
        .unwrap();
        w.put(Put::new(batch)).await.unwrap();
    }
    checkpoint(w).await;
}

fn file(w: &WriteTable) -> FileState {
    let mut files = w
        .read_view()
        .unwrap()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert_eq!(files.len(), 1);
    files.pop().unwrap()
}

async fn create(db: &Database<Memory>) -> WriteTable {
    let spec:TableSpec=serde_json::from_value(serde_json::json!({
        "name":"mixed","columns":{"id":{"type":"int64"},"flag":{"type":"bool"},"label":{"type":"utf8"},"rank":{"type":"int64"}},
        "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
    })).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "mixed".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    db.writer(&id).unwrap()
}

fn config(dir: &tempfile::TempDir) -> crate::common::config::KivoConfig {
    let mut cfg = configured(dir);
    cfg.compaction.enabled = false;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.checkpoint.rows_per_file = 65536;
    cfg.checkpoint.max_rows = 131072;
    cfg.checkpoint.memory_bytes = 256 << 20;
    cfg.checkpoint.temp_bytes = 256 << 20;
    cfg.write.maintenance_bytes = 1 << 30;
    cfg.dynamic.max_input_bytes = 8 << 20;
    cfg.dynamic.max_output_bytes = 8 << 20;
    cfg
}

async fn mixed_cut(w: &WriteTable, n: i64) {
    let start = if n == 481 { 0 } else { n - 1 };
    w.update(flags((start..n).chain([8193]).collect()))
        .await
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("id", ids([8193])),
        ("rank", ids([n])),
        ("label", Arc::new(StringArray::from(vec!["m"]))),
    ])
    .unwrap();
    w.update(Update::new(batch)).await.unwrap();
    checkpoint(w).await;
}

async fn read_flags(w: &WriteTable) {
    let mut query = w
        .query(QueryRequest::new(
            "SELECT id FROM mixed WHERE flag ORDER BY id",
        ))
        .await
        .unwrap();
    let mut keys = vec![];
    while let Some(batch) = query.next().await.unwrap() {
        keys.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(keys, (0..483).chain([8193]).collect::<Vec<_>>());
}

async fn compact_read(w: &WriteTable, objects: Arc<Memory>) {
    use crate::checkpoint::compaction::{CompactionItem, CompactionRequest, CompactionSource};
    let view = w.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let reader = crate::write::readers::Reader {
        objects,
        schema: view.schema().clone(),
        format: snapshot.format.clone(),
        selection_cache: None,
    };
    let mut stream = reader
        .open(CompactionRequest {
            snapshot,
            file: file(w),
            schema: view.schema().clone(),
            output_bytes: 4 << 20,
            workspace_bytes: 32 << 20,
            deadline: Instant::now() + std::time::Duration::from_secs(30),
            lease: crate::resources::Retained::new(()),
        })
        .await
        .unwrap();
    let mut count = 0;
    while let CompactionItem::Batch(b) = stream.next().await.unwrap() {
        let values = b
            .rows
            .column_by_name("flag")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for (i, &ord) in b.ordinals.iter().enumerate() {
            assert_eq!(values.value(i), ord < 483 || ord == 8193);
            count += 1;
        }
    }
    assert_eq!(count, 16384);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_mixed_crossover_sticky_and_readers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let w = create(&db).await;
    let id = w.identity().clone();
    seed(&w, 2).await;
    let initial = file(&w);
    let mut counts = vec![];
    for n in [481, 482, 483] {
        store.patch_uploads.lock().unwrap().clear();
        mixed_cut(&w, n).await;
        let current = file(&w);
        assert_eq!(current.data(), initial.data());
        let p = current.patches();
        assert_eq!(
            p.packs().filter(|v| v.dense()).count(),
            usize::from(n >= 482)
        );
        let uploads = store.patch_uploads.lock().unwrap();
        eprintln!(
            "M9 Fixed changed={n} objects={} uploads={} bytes={}",
            p.objects().count(),
            uploads.len(),
            uploads.iter().map(|v| v.1).sum::<usize>()
        );
        counts.push((uploads.len(), p.objects().count()));
    }
    assert_eq!(counts, [(1, 1); 3]);
    let current = file(&w);
    let dense = current.patches().packs().find(|p| p.dense()).unwrap();
    let (sparse, _) = current.patches().block(dense.field(), 1).unwrap();
    assert!(!sparse.dense());
    assert_eq!(dense.source(), sparse.source());
    crate::query::cache_tests::clear(&w.inner.service.queries).await;
    read_flags(&w).await;
    let before = w.read_sample();
    read_flags(&w).await;
    assert_eq!(w.read_sample().scan_opens, before.scan_opens);
    let trace = crate::query::path_probe::Trace::new(&id);
    trace.reference(true);
    read_flags(&w).await;
    drop(trace);
    compact_read(&w, store.clone()).await;
    db.close().await.unwrap();
    let db = Database::open(store, cfg, "db".into()).await.unwrap();
    read_flags(&db.writer(&id).unwrap()).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_mixed_last_live_binding_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.gc.enabled = true;
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let w = create(&db).await;
    seed(&w, 2).await;
    mixed_cut(&w, 481).await;
    mixed_cut(&w, 482).await;
    let old = w.read_view().unwrap();
    let dirs = old.directories().unwrap();
    let f = file(&w);
    assert_eq!(f.patches().objects().count(), 1);
    let key = ObjectKey::new(f.patches().objects().next().unwrap().key()).unwrap();
    let shard = ObjectKey::new(
        dirs.files.as_ref().unwrap().directory.shards[0]
            .object
            .key(),
    )
    .unwrap();
    let bytes = store.objects.lock().unwrap()[&shard].bytes.clone();
    let children = crate::format::zonemap::graph::children(
        &crate::object_store::VerifiedBytes::hash(bytes),
        dirs.format.limits().zonemap,
    )
    .unwrap();
    assert_eq!(children.iter().filter(|i| i.key == key).count(), 1);
    for range in [8193..8194, 0..4096, 4096..8192] {
        let end = range.end;
        for start in range.step_by(1024) {
            w.delete(Delete {
                keys: RecordBatch::try_from_iter([("id", ids(start..(start + 1024).min(end)))])
                    .unwrap(),
                timeout: None,
            })
            .await
            .unwrap();
        }
        checkpoint(&w).await;
        assert_eq!(
            file(&w).patches().objects().count(),
            usize::from(end != 8192)
        );
    }
    w.collect_garbage(store.clone(), Arc::new(Graph))
        .await
        .unwrap();
    assert!(store.objects.lock().unwrap().contains_key(&key));
    drop(old);
    for _ in 0..8 {
        w.collect_garbage(store.clone(), Arc::new(Graph))
            .await
            .unwrap();
        if !store.objects.lock().unwrap().contains_key(&key) {
            break;
        }
    }
    assert!(!store.objects.lock().unwrap().contains_key(&key));
    db.close().await.unwrap();
}

async fn document(w: &WriteTable, key: i64, text: &str) {
    w.update(Update::new(
        RecordBatch::try_from_iter([
            ("id", ids([key])),
            ("value", Arc::new(StringArray::from(vec![text]))),
        ])
        .unwrap(),
    ))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_mixed_large_document_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config(&dir), "db".into())
        .await
        .unwrap();
    let w = create(&db).await;
    seed(&w, 2).await;
    let mut seed = 83u64;
    for k in 0..5 {
        let text: String = (0..900000)
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                char::from(b'A' + ((seed >> 32) % 26) as u8)
            })
            .collect();
        document(&w, k, &text).await;
    }
    w.update(flags(vec![7, 8194])).await.unwrap();
    checkpoint(&w).await;
    let old = file(&w);
    let wide = old.patches().objects().max_by_key(|o| o.length()).unwrap();
    let first = store.patch_uploads.lock().unwrap().len();
    assert!(wide.length() > 2 << 20);
    store.patch_uploads.lock().unwrap().clear();
    crate::query::cache_tests::clear(&w.inner.service.queries).await;
    store.ranges.lock().unwrap().requests.clear();
    w.update(flags(vec![8, 8195])).await.unwrap();
    checkpoint(&w).await;
    let reads = store
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.key.as_str() == wide.key())
        .count();
    let current = file(&w);
    let same = current.patches().objects().any(|o| o == wide);
    let uploads = store.patch_uploads.lock().unwrap().clone();
    eprintln!(
        "M9 isolation first={first} bytes={} same={same} range_reads={reads} second_puts={:?}",
        wide.length(),
        uploads.iter().map(|u| u.1).collect::<Vec<_>>()
    );
    assert_eq!((first, same, reads, uploads.len()), (2, true, 0, 1));
    assert_eq!(old.patches().groups().count(), 2);
    assert_eq!(current.data(), old.data());
    assert_eq!(current.patches().objects().count(), 2);
    let fixed = current
        .patches()
        .groups()
        .find(|g| g[0].source().0 != wide)
        .unwrap();
    assert_eq!(fixed.len(), 1);
    assert_eq!(fixed[0].spans().count(), 2);
    assert_eq!(uploads[0].0.as_str(), fixed[0].source().0.key());
    assert!(
        current
            .patches()
            .groups()
            .any(|g| g.len() == 1 && g[0].source().0 == wide)
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_mixed_slot_pressure_reserves_fixed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config(&dir), "db".into())
        .await
        .unwrap();
    let w = create(&db).await;
    seed(&w, 8).await;
    for block in 0..8 {
        document(&w, block * 8192, "document").await;
        checkpoint(&w).await;
    }
    let prior = file(&w);
    let dynamic = prior
        .patches()
        .objects()
        .map(|o| o.key().to_string())
        .collect::<Vec<_>>();
    eprintln!("M9 dynamic history slots={}", dynamic.len());
    assert_eq!(dynamic.len(), MAX_PATCH_OBJECTS - 1);
    for i in 0..2 {
        crate::query::cache_tests::clear(&w.inner.service.queries).await;
        store.ranges.lock().unwrap().requests.clear();
        store.patch_uploads.lock().unwrap().clear();
        w.update(flags(vec![i * 8192 + 1])).await.unwrap();
        checkpoint(&w).await;
        let now = file(&w);
        assert_eq!(now.data(), prior.data());
        assert_eq!(now.patches().objects().count(), MAX_PATCH_OBJECTS);
        assert!(
            prior
                .patches()
                .objects()
                .all(|old| now.patches().objects().any(|o| o == old))
        );
        assert_eq!(store.patch_uploads.lock().unwrap().len(), 1);
        assert!(
            store
                .ranges
                .lock()
                .unwrap()
                .requests
                .iter()
                .all(|r| dynamic.iter().all(|key| key != r.key.as_str()))
        );
    }
    db.close().await.unwrap();
}

async fn publish_deletes(w: &WriteTable, store: &Memory, keys: &[i64]) -> usize {
    use crate::format::SelectionMode;
    let before = file(w);
    w.delete(Delete {
        keys: RecordBatch::try_from_iter([("id", ids(keys.iter().copied()))]).unwrap(),
        timeout: None,
    })
    .await
    .unwrap();
    w.await_indexed(w.watermarks().unwrap().committed())
        .await
        .unwrap();
    w.request_checkpoint().unwrap().wait().await.unwrap();
    store.reads.lock().unwrap().clear();
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    let reads = store
        .reads
        .lock()
        .unwrap()
        .iter()
        .filter(|key| match before.deleted().mode() {
            SelectionMode::Flat(object) => key.as_str() == object.key(),
            SelectionMode::None => key.as_str().contains("/selection-"),
            SelectionMode::All => panic!("no live rows"),
        })
        .count();
    w.discard_local_checkpoint().await.unwrap();
    eprintln!(
        "M9 selection GETs={reads} prior cardinality={}",
        before.deleted().cardinality()
    );
    reads
}

async fn check_selection_pin(w: &WriteTable, store: &Arc<Memory>) {
    use crate::api::EngineError;
    use crate::object_store::ObjectBytes;
    let current = file(w);
    let crate::format::SelectionMode::Flat(object) = current.deleted().mode() else {
        panic!("expected Flat selection");
    };
    let view = w.read_view().unwrap();
    let reader = crate::write::readers::Reader {
        objects: store.clone(),
        schema: view.schema().clone(),
        format: view.directories().unwrap().format.clone(),
        selection_cache: None,
    }
    .object_reader();
    let key = ObjectKey::new(object.key()).unwrap();
    let (_, bounds) = w
        .inner
        .checkpoint
        .lock()
        .unwrap()
        .recovery_head_and_bounds()
        .unwrap();
    let deadline = bounds.deadline();
    assert!(matches!(
        reader.object(object, object.length() - 1, deadline).await,
        Err(EngineError::CheckpointCapacity { resource: "analytics object", required, limit }) if required == object.length() && limit == required - 1
    ));
    let original = store.objects.lock().unwrap().remove(&key).unwrap();
    assert!(matches!(
        reader.object(object, object.length(), deadline).await,
        Err(EngineError::Corruption { .. })
    ));
    let mut damaged = original.clone();
    let mut bytes = original.bytes.as_slice().to_vec();
    bytes[0] ^= 1;
    damaged.bytes = ObjectBytes::new(bytes, original.bytes.len()).unwrap();
    store.objects.lock().unwrap().insert(key.clone(), damaged);
    assert!(matches!(
        reader.object(object, object.length(), deadline).await,
        Err(EngineError::Corruption { .. })
    ));
    store.objects.lock().unwrap().insert(key, original);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_flat_selection_single_load() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.checkpoint.rows_per_file = 9 * 8192;
    cfg.gc.enabled = true;
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let w = create(&db).await;
    seed(&w, 9).await;
    w.update(flags(vec![1, 65537])).await.unwrap();
    checkpoint(&w).await;
    let base = file(&w);
    assert_eq!(base.data().row_count(), 9 * 8192);
    assert_eq!(base.patches().objects().count(), 1);
    let patch = ObjectKey::new(base.patches().objects().next().unwrap().key()).unwrap();
    assert_eq!(publish_deletes(&w, &store, &[1, 65539]).await, 0);
    assert_eq!(file(&w).deleted().cardinality(), 2);
    check_selection_pin(&w, &store).await;
    // Both pages change. Trim must see that the first Patch row was already hidden.
    assert_eq!(publish_deletes(&w, &store, &[3, 65540]).await, 1);
    assert_eq!(file(&w).deleted().cardinality(), 4);
    assert_eq!(file(&w).patches(), base.patches());
    let pinned = w.read_view().unwrap();
    let mut query = w
        .query(QueryRequest::new(
            "SELECT id FROM mixed WHERE flag OR id IN (1,3,65539,65540) ORDER BY id",
        ))
        .await
        .unwrap();
    let mut found = Vec::new();
    while let Some(batch) = query.next().await.unwrap() {
        found.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(found, [65537]);
    drop(query);
    assert_eq!(publish_deletes(&w, &store, &[65537]).await, 1);
    assert_eq!(file(&w).deleted().cardinality(), 5);
    assert_eq!(file(&w).patches().objects().count(), 0);
    w.collect_garbage(store.clone(), Arc::new(Graph))
        .await
        .unwrap();
    assert!(store.objects.lock().unwrap().contains_key(&patch));
    drop(pinned);
    for _ in 0..8 {
        w.collect_garbage(store.clone(), Arc::new(Graph))
            .await
            .unwrap();
        if !store.objects.lock().unwrap().contains_key(&patch) {
            break;
        }
    }
    assert!(!store.objects.lock().unwrap().contains_key(&patch));
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_freeze_manifest_equivalence() {
    let mut expected = None;
    for width in [1, 2, 4] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(&dir);
        cfg.checkpoint.upload_concurrency = width;
        cfg.checkpoint.rows_per_file = 2048;
        let store = Arc::new(Memory::default());
        let db = Database::initialize(store, cfg, "db".into()).await.unwrap();
        let w = create(&db).await;
        seed(&w, 1).await;
        w.update(flags(vec![2, 2049, 4097, 6145])).await.unwrap();
        checkpoint(&w).await;
        let view = w.read_view().unwrap();
        let dirs = view.directories().unwrap();
        let mut shape = dirs
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .into_iter()
            .map(|f| {
                (
                    f.data().row_count(),
                    f.deleted().cardinality(),
                    f.patches().objects().count(),
                )
            })
            .collect::<Vec<_>>();
        shape.sort();
        assert_eq!(shape.iter().map(|v| v.0).sum::<u64>(), 8192);
        assert!(dirs.operations.is_some() && dirs.revisions.is_some());
        let result = (shape, view.checkpoint_csn());
        assert_eq!(&result, expected.get_or_insert(result.clone()));
        drop(view);
        db.close().await.unwrap();
    }
}
