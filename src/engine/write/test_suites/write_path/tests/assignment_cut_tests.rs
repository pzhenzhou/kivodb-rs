//! Bounded consolidation and persistent column placement.
use super::*;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assignment_cut_spills_bounded_groups_within_one_revision() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = configured(&dir);
    let chunk = cfg.checkpoint.analytics_materialize_bytes() / 2;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(serde_json::json!({
        "name":"wide_rows","columns":{"id":{"type":"int64"},"score":{"type":"int64"},"body":{"type":"utf8"}},
        "keys":{"pk":["id"]},"primary_key":"pk"
    })).unwrap();
    let table = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "wide".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let w = db.writer(&table.identity).unwrap();
    let body = "x".repeat(320 * 1024);
    assert!(body.len() as u64 * 16 > chunk);
    for i in 0..16 {
        w.put(Put::new(
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![i])) as ArrayRef),
                ("score", Arc::new(Int64Array::from(vec![0]))),
                ("body", Arc::new(StringArray::from(vec![body.as_str()]))),
                ("value", Arc::new(StringArray::from(vec!["untouched"]))),
            ])
            .unwrap(),
        ))
        .await
        .unwrap();
    }
    checkpoint(&w).await;
    // A dense document update selects row consolidation even with column storage.
    let patch = RecordBatch::try_from_iter([
        (
            "value",
            Arc::new(StringArray::from(vec!["new"; 17])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values((0..16).chain([2]))) as ArrayRef,
        ),
        (
            "score",
            Arc::new(Int64Array::from_iter_values((1..17).chain([3]))),
        ),
    ])
    .unwrap();
    let done = w.update(Update::new(patch)).await.unwrap();
    w.await_indexed(done.commit_point()).await.unwrap();
    let built = w.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(built.utilization.winners, 16);
    fn spilled(dir: &std::path::Path) -> bool {
        std::fs::read_dir(dir).unwrap().any(|item| {
            let path = item.unwrap().path();
            if path.is_dir() {
                spilled(&path)
            } else {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("assign-")
            }
        })
    }
    assert!(spilled(dir.path()));
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    w.discard_local_checkpoint().await.unwrap();
    let mut cursor = w
        .query(QueryRequest::new(
            "SELECT id FROM wide_rows WHERE score=id+1 AND length(body)=327680",
        ))
        .await
        .unwrap();
    let mut count = 0;
    while let Some(batch) = cursor.next().await.unwrap() {
        count += batch.num_rows();
    }
    assert_eq!(count, 16);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_override_keeps_addresses_merges_nulls_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..64).collect::<Vec<_>>();
    w.put(Put::new(cols(&keys, Some(&keys), Some(&[Some("old"); 64]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    let base = || {
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()[0]
            .data()
            .clone()
    };
    let before = base();
    for (key, value) in [(0, Some("one")), (1, None), (0, Some("two"))] {
        w.update(Update::new(cols(&[key], None, Some(&[value]))))
            .await
            .unwrap();
        checkpoint(&w).await;
        assert_eq!(before, base());
        let view = w.read_view().unwrap();
        let files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert!(files.iter().any(|f| f.patches().dynamic().is_some()));
        assert_eq!(
            rows(&w, &format!("WHERE tenant=1 AND id={key}")).await,
            [(key, key, value.map(str::to_owned))]
        );
    }
    db.close().await.unwrap();
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(
        rows(&w, "WHERE id<3").await,
        [
            (0, 0, Some("two".into())),
            (1, 1, None),
            (2, 2, Some("old".into()))
        ]
    );
    w.set_compaction_enabled(true).unwrap();
    let built = w.request_compaction().unwrap().wait().await.unwrap();
    assert!(built.compaction.is_some());
    let next = w
        .update(Update::new(cols(&[3], None, Some(&[Some("suffix")]))))
        .await
        .unwrap();
    w.await_indexed(next.commit_point()).await.unwrap();
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    w.discard_local_checkpoint().await.unwrap();
    assert!(
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .iter()
            .all(|f| f.patches().objects().next().is_none())
    );
    assert_eq!(
        rows(&w, "WHERE id IN (0,1,3)").await,
        [
            (0, 0, Some("two".into())),
            (1, 1, None),
            (3, 3, Some("suffix".into()))
        ]
    );
    w.update(Update::new(cols(&keys, None, Some(&[Some("dense"); 64]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    assert!(
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .iter()
            .any(|f| f.data() != &before)
    );
    assert_eq!(rows(&w, "WHERE id=1").await, [(1, 1, Some("dense".into()))]);
    db.close().await.unwrap();
}

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use crate::object_store::{
    ListedObject, MaintenanceObjects, ObjectError, ObjectKey, ObjectPage, Presence,
};

struct Graph;
impl crate::gc::GraphSource for Graph {
    fn children(
        &self,
        _: crate::gc::GraphRequest,
    ) -> BoxFuture<
        '_,
        Result<Vec<crate::object_store::ObjectIdentity>, crate::domain::error::EngineError>,
    > {
        panic!("collection must use the registered graph")
    }
}

impl MaintenanceObjects for Memory {
    fn check_delete_capability(&self) -> BoxFuture<'_, Result<(), ObjectError>> {
        Box::pin(async { Ok(()) })
    }

    fn probe(
        &self,
        item: ListedObject,
        _: Instant,
    ) -> BoxFuture<'_, Result<Presence, ObjectError>> {
        Box::pin(async move {
            match self.objects.lock().unwrap().get(&item.key) {
                None => Ok(Presence::Absent),
                Some(o) if o.identity.version == item.version => Ok(Presence::Present),
                _ => Err(ObjectError::PreconditionFailed),
            }
        })
    }

    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            let mut objects = self
                .objects
                .lock()
                .unwrap()
                .values()
                .map(|o| &o.identity)
                .filter(|i| {
                    i.key.as_str().starts_with(prefix.as_str())
                        && after.as_ref().is_none_or(|k| i.key.as_str() > k.as_str())
                })
                .map(|i| ListedObject {
                    key: i.key.clone(),
                    version: i.version.clone(),
                    length: i.length,
                })
                .collect::<Vec<_>>();
            objects.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
            let after = (objects.len() > limit).then(|| objects[limit - 1].key.clone());
            objects.truncate(limit);
            Ok(ObjectPage { objects, after })
        })
    }

    fn delete(
        self: Arc<Self>,
        item: ListedObject,
        _: Instant,
    ) -> BoxFuture<'static, Result<(), ObjectError>> {
        Box::pin(async move {
            let mut objects = self.objects.lock().unwrap();
            if objects
                .get(&item.key)
                .is_some_and(|o| o.identity.version != item.version)
            {
                return Err(ObjectError::PreconditionFailed);
            }
            objects.remove(&item.key);
            Ok(())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_override_gc_keeps_pins_and_sweeps_last_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.gc.enabled = true;
    c.write.maintenance_bytes += 2 * c.gc.scan_bytes;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let ids = (0..32).collect::<Vec<_>>();
    w.put(Put::new(cols(&ids, Some(&ids), Some(&[Some("old"); 32]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    w.update(Update::new(cols(&[1], None, Some(&[Some("new")]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    let old = w.read_view().unwrap();
    let dirs = old.directories().unwrap();
    let snapshot = dirs.files.as_ref().unwrap();
    let object = snapshot.files().unwrap()[0]
        .patches()
        .dynamic()
        .unwrap()
        .clone();
    let key = ObjectKey::new(object.key()).unwrap();
    let shard = ObjectKey::new(snapshot.directory.shards[0].object.key()).unwrap();
    let bytes = objects.objects.lock().unwrap()[&shard].bytes.clone();
    let children = crate::format::zonemap::graph::children(
        &crate::object_store::VerifiedBytes::hash(bytes),
        dirs.format.limits().zonemap,
    )
    .unwrap();
    assert!(children.iter().any(|i| i.key == key));
    w.delete(Delete {
        keys: cols(&[1], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    checkpoint(&w).await;
    assert!(
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()[0]
            .patches()
            .dynamic()
            .is_none()
    );
    w.collect_garbage(objects.clone(), Arc::new(Graph))
        .await
        .unwrap();
    assert!(objects.objects.lock().unwrap().contains_key(&key));
    drop(old);
    for _ in 0..8 {
        w.collect_garbage(objects.clone(), Arc::new(Graph))
            .await
            .unwrap();
        if !objects.objects.lock().unwrap().contains_key(&key) {
            break;
        }
    }
    assert!(!objects.objects.lock().unwrap().contains_key(&key));
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assignment_only_checkpoint_cuts_complete_mutation_prefixes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.batch_rows = 2;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(cols(&[1], Some(&[9]), Some(&[Some("zero")]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    for value in ["a", "b", "c", "d", "e"] {
        let done = w
            .update(Update::new(cols(&[1], None, Some(&[Some(value)]))))
            .await
            .unwrap();
        w.await_indexed(done.commit_point()).await.unwrap();
    }
    assert!(w.read_view().unwrap().roots().has_no_winners());
    for target in [3, 5, 6] {
        checkpoint(&w).await;
        assert_eq!(w.watermarks().unwrap().checkpointed().csn, target);
        assert_eq!(rows(&w, "").await, [(1, 9, Some("e".into()))]);
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_split_reversed_assignment_reads_only_the_missing_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.rows_per_file = 16384;
    cfg.checkpoint.memory_bytes = 64 << 20;
    cfg.write.maintenance_bytes = 1 << 30;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"siblings","columns":{"id":{"type":"int64"},"a":{"type":"utf8"},"b":{"type":"utf8"}},
        "keys":{"pk":["id"],"pair":["a","b"]},"primary_key":"pk"
    }))
    .unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "siblings".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    for n in 0..12 {
        let keys = n * 1024..(n + 1) * 1024;
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(keys.clone())) as ArrayRef,
            ),
            ("a", Arc::new(StringArray::from(vec!["a"; 1024]))),
            (
                "b",
                Arc::new(StringArray::from_iter_values(
                    keys.map(|k| format!("{k:0160}")),
                )),
            ),
            ("value", Arc::new(StringArray::from(vec!["doc"; 1024]))),
        ])
        .unwrap();
        w.put(Put::new(batch)).await.unwrap();
    }
    checkpoint(&w).await;
    let long = "x".repeat(w.read_view().unwrap().schema().limits().max_key_bytes * 3 / 5);
    let update = |field, values: Vec<&str>| {
        Update::new(
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![12287, 0])) as ArrayRef),
                (field, Arc::new(StringArray::from(values))),
            ])
            .unwrap(),
        )
    };
    w.update(update("b", vec![&long, "b"])).await.unwrap();
    checkpoint(&w).await;
    let files = w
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
    assert!(files[0].patches().fixed().is_some());
    let hooks = &w.inner.service.queries.hooks.mutation;
    hooks.lock().unwrap().projections = Some(Vec::new());
    // The two long components fit only on different keys. Swapping the
    // fetched sibling slots reverses both decisions.
    w.update(update("a", vec!["a", &long])).await.unwrap();
    let before = w.watermarks().unwrap().committed();
    assert!(w.update(update("a", vec![&long, "a"])).await.is_err());
    assert_eq!(w.watermarks().unwrap().committed(), before);
    let seen = hooks.lock().unwrap().projections.take().unwrap();
    assert_eq!(seen, [["b"], ["b"]]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_streams_and_remaps_multi_column_assignments() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.rows_per_file = 16384;
    c.checkpoint.memory_bytes = 64 << 20;
    c.write.maintenance_bytes = 1 << 30;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c, "db".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"metrics","columns":{"id":{"type":"int64"},"x":{"type":"int64"},
        "y":{"type":"int64"},"z":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"
    }))
    .unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "metrics".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let keys = (0..8192i64).collect::<Vec<_>>();
    let batch = |ids: &[i64], delta: i64| {
        let ints =
            |n| Arc::new(Int64Array::from_iter_values(ids.iter().map(|i| i + n))) as ArrayRef;
        let mut cols = vec![
            ("id", ints(0)),
            ("x", ints(delta)),
            ("y", ints(delta + 1)),
            ("z", ints(delta + 2)),
        ];
        if delta == 0 {
            cols.push(("value", Arc::new(StringArray::from(vec!["old"; ids.len()]))));
        }
        RecordBatch::try_from_iter(cols).unwrap()
    };
    w.put(Put::new(batch(&keys, 0))).await.unwrap();
    checkpoint(&w).await;
    w.update(Update::new(batch(&keys[..1], 1))).await.unwrap();
    checkpoint(&w).await;
    let view = w.read_view().unwrap();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].patches().fixed().is_some());
    use crate::write::lanes::MaintenanceHost;
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    objects.ranges.lock().unwrap().requests.clear();
    w.set_compaction_enabled(true).unwrap();
    w.request_compaction().unwrap().wait().await.unwrap();
    let mut ranges = objects
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.key.as_str() == files[0].data().data().key())
        .map(|r| (r.range.start, r.range.end))
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    assert!(!ranges.is_empty());
    let repeats = ranges
        .windows(2)
        .filter(|pair| pair[0].1 > pair[1].0)
        .count();
    for part in keys.chunks(1024) {
        w.update(Update::new(batch(part, 3))).await.unwrap();
    }
    w.await_indexed(w.watermarks().unwrap().committed())
        .await
        .unwrap();
    crate::write::compaction::test_commit_limits(&w.inner, [u64::MAX, 16384, u64::MAX]);
    let result = w.publish_checkpoint().unwrap().wait().await;
    w.inner.release_maintenance();
    let orphans = w.maintenance_sample().orphan_rounds;
    assert!(
        result.is_ok(),
        "{result:?}, orphans={orphans}, overlapping reads={repeats}"
    );
    assert_eq!(orphans, 0);
    assert_eq!(repeats, 0, "overlapping compaction reads");
    assert_eq!(
        w.read_view().unwrap().checkpoint_csn(),
        view.checkpoint_csn()
    );
    w.discard_local_checkpoint().await.unwrap();
    let mut cursor = w
        .query(QueryRequest::new(
            "SELECT id FROM metrics WHERE x=id+3 AND y=id+4 AND z=id+5",
        ))
        .await
        .unwrap();
    let mut count = 0;
    while let Some(b) = cursor.next().await.unwrap() {
        count += b.num_rows();
    }
    assert_eq!(count, keys.len());
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_sparse_override_discards_hidden_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.batch_rows = 2;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..64).collect::<Vec<_>>();
    w.put(Put::new(cols(&keys, Some(&keys), Some(&[Some("old"); 64]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    let patch = |k, v| Update::new(cols(&[k], None, Some(&[Some(v)])));
    w.update(patch(10, "prior")).await.unwrap();
    checkpoint(&w).await;
    w.delete(Delete {
        keys: cols(&[10], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    let target = w.update(patch(20, "at-cut")).await.unwrap().commit_point();
    w.await_indexed(target.clone()).await.unwrap();
    w.update(patch(20, "suffix")).await.unwrap();
    checkpoint(&w).await;
    assert_eq!(w.watermarks().unwrap().checkpointed(), target);
    assert_eq!(
        rows(&w, "WHERE id IN (10,20)").await,
        [(20, 20, Some("suffix".into()))]
    );
    assert_eq!(
        w.checkpoint_sample().overlay_rebase,
        std::time::Duration::ZERO
    );
    // If the saved ordinal survived the merge it would keep the sparse
    // object alive after deleting the only remaining replacement.
    w.delete(Delete {
        keys: cols(&[20], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    checkpoint(&w).await;
    assert!(
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()[0]
            .patches()
            .dynamic()
            .is_none()
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assignment_charge_and_suffix_share_complete_window() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.batch_rows = 100;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..1024).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 1024]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    for value in ["at-cut", "first", "last"] {
        let rev = w
            .update(Update::new(cols(
                &keys[..100],
                None,
                Some(&[Some(value); 100]),
            )))
            .await
            .unwrap()
            .commit_point();
        w.await_indexed(rev).await.unwrap();
    }
    let prior = w.read_view().unwrap();
    let before = prior.roots().updates();
    let lease = prior
        .tail()
        .records
        .last()
        .unwrap()
        .q_lease
        .as_ref()
        .unwrap();
    crate::write::tests::until(|| lease.amount("Q retained") < 64 * 1024).await;
    assert!(lease.amount("Q retained") >= 100 * 96);
    let (_, container) = before.base_files().next().unwrap();
    let field = prior
        .schema()
        .fields()
        .iter()
        .find(|f| f.name == "value")
        .unwrap()
        .id;
    let (_, old, _) = before.patched_rows(field, container).next().unwrap();
    checkpoint(&w).await;
    let view = w.read_view().unwrap();
    assert_eq!(view.indexed_csn() - view.checkpoint_csn(), 2);
    let after = view.roots().updates();
    let (_, new, _) = after.patched_rows(field, container).next().unwrap();
    assert!(Arc::ptr_eq(old, new));
    assert_eq!(
        rows(&w, "WHERE id=10").await,
        [(10, 10, Some("last".into()))]
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_build_yields_when_a_second_batch_arrives() {
    use crate::write::lanes::MaintenanceHost;
    use crate::write::tests::until;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.batch_rows = 2;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..64).collect::<Vec<_>>();
    w.put(Put::new(cols(&keys, Some(&keys), Some(&[Some("old"); 64]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    w.update(Update::new(cols(&[0], None, Some(&[Some("new")]))))
        .await
        .unwrap();
    checkpoint(&w).await;

    // Hold only the maintenance turn and build slot. Check selection,
    // foreground indexing and dispatch run through their normal lanes.
    until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    let service = &w.inner.service;
    let held = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    w.set_compaction_enabled(true).unwrap();
    let observer = w.request_compaction().unwrap();
    until(|| !service.compaction_queue.lock().unwrap().ready.is_empty()).await;
    let rev = w
        .update(Update::new(cols(
            &[1, 2, 3],
            None,
            Some(&[Some("later"); 3]),
        )))
        .await
        .unwrap()
        .commit_point();
    w.await_indexed(rev).await.unwrap();
    drop(held);
    let result = observer.wait().await.unwrap();
    w.inner.release_maintenance();
    assert!(result.compaction.is_none());
    db.close().await.unwrap();
}
