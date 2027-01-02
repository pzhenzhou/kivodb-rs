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
    c.compaction.deleted_percent = 1;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..128).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 128]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    // Retire half the input to fund relocation of the 64 live keys.
    w.delete(Delete {
        keys: cols(&keys[64..], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    let keys = keys[..64].to_vec();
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
        assert!(
            files
                .iter()
                .any(|f| f.patches().packs().any(|p| !p.dense()))
        );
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
    use crate::write::lanes::MaintenanceHost;
    // Indexing the suffix can otherwise trigger automatic publication and cleanup.
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    let result = async {
        w.set_compaction_enabled(true)?;
        let built = w.request_compaction()?.wait().await?;
        let next = w
            .update(Update::new(cols(&[3], None, Some(&[Some("suffix")]))))
            .await?;
        w.await_indexed(next.commit_point()).await?;
        w.publish_checkpoint()?.wait().await?;
        w.discard_local_checkpoint().await.map(|()| built)
    }
    .await;
    w.inner.release_maintenance();
    assert!(result.unwrap().compaction.is_some());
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
    // Rank and value use separate positional objects.
    // The usual events fixture clusters by rank and relocates rank changes.
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name": "events",
        "columns": {"tenant": {"type":"int64"}, "id": {"type":"int64"}, "rank": {"type":"int64"}},
        "keys": {"pk":["tenant","id"]}, "primary_key":"pk",
        "value":{"mode":"dynamic","nullable":true}
    }))
    .unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "co-packed-gc".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let ids = (0..32).collect::<Vec<_>>();
    w.put(Put::new(cols(&ids, Some(&ids), Some(&[Some("old"); 32]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    w.update(Update::new(cols(&[1], None, Some(&[Some("new")]))))
        .await
        .unwrap();
    w.update(Update::new(cols(&[2, 3], Some(&[77, 78]), None)))
        .await
        .unwrap();
    checkpoint(&w).await;
    let old = w.read_view().unwrap();
    let dirs = old.directories().unwrap();
    let snapshot = dirs.files.as_ref().unwrap();
    let files = snapshot.files().unwrap();
    let patches = files[0].patches();
    assert_eq!(patches.objects().count(), 2);
    let by_rows = |n| {
        patches
            .packs()
            .find(|p| p.rows() == n)
            .unwrap()
            .source()
            .0
            .clone()
    };
    let object = by_rows(2);
    let document = by_rows(1);
    let key = ObjectKey::new(object.key()).unwrap();
    let shard = ObjectKey::new(snapshot.directory.shards[0].object.key()).unwrap();
    let bytes = objects.objects.lock().unwrap()[&shard].bytes.clone();
    let children = crate::format::zonemap::graph::children(
        &crate::object_store::VerifiedBytes::hash(bytes),
        dirs.format.limits().zonemap,
    )
    .unwrap();
    assert_eq!(children.iter().filter(|i| i.key == key).count(), 1);
    assert_eq!(snapshot.files().unwrap()[0].patches().packs().count(), 2);
    w.delete(Delete {
        keys: cols(&[1], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    checkpoint(&w).await;
    // The last Dynamic position is gone. The independent Fixed object is live.
    let after = w
        .read_view()
        .unwrap()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert!(!after[0].patches().objects().any(|o| o == &document));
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
            .objects()
            .any(|o| o == &object)
    );
    assert_eq!(rows(&w, "WHERE id=2").await, [(2, 77, Some("old".into()))]);
    w.delete(Delete {
        keys: cols(&[2, 3], None, None),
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
            .objects()
            .next()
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
    // Only the explicit publisher chooses cuts in this test. The automatic
    // row trigger would start another build between publication and cleanup.
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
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
    assert!(files[0].patches().packs().next().is_some());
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
    // Exercise streaming a large live set for a small dead fraction.
    c.compaction.reference_ranges = 4096;
    c.compaction.deleted_percent = 1;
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
    let sentinels = (8192..8320).collect::<Vec<_>>();
    let initial = (0..8320).collect::<Vec<_>>();
    w.put(Put::new(batch(&initial, 0))).await.unwrap();
    checkpoint(&w).await;
    w.delete(Delete {
        keys: batch(&sentinels, 0).project(&[0]).unwrap(),
        timeout: None,
    })
    .await
    .unwrap();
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
    assert_eq!(files[0].patches().packs().filter(|p| !p.dense()).count(), 3);
    assert_eq!(files[0].patches().objects().count(), 1);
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
            .objects()
            .next()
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
    cfg.compaction.deleted_percent = 1;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..128).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 128]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    // Retire half the input to fund relocation of the 64 live keys.
    w.delete(Delete {
        keys: cols(&keys[64..], None, None),
        timeout: None,
    })
    .await
    .unwrap();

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_block_persistence_crossover_and_independent_payloads() {
    use arrow_array::BooleanArray;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    cfg.checkpoint.memory_bytes = 256 << 20;
    cfg.checkpoint.temp_bytes = 256 << 20;
    cfg.checkpoint.rows_per_file = 65536;
    cfg.checkpoint.max_rows = 131072;
    cfg.write.maintenance_bytes = 1 << 30;
    cfg.dynamic.max_input_bytes = 8 << 20;
    cfg.dynamic.max_output_bytes = 8 << 20;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(serde_json::json!({
        "name":"blocks","columns":{"id":{"type":"int64"},"flag":{"type":"bool"},"label":{"type":"utf8"}},
        "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
    })).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "blocks".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let ints = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    for i in (0..65536).step_by(1024) {
        let input = RecordBatch::try_from_iter([
            ("id", ints((i..i + 1024).collect())),
            ("flag", Arc::new(BooleanArray::from(vec![false; 1024]))),
            ("label", Arc::new(StringArray::from(vec!["base"; 1024]))),
            ("value", Arc::new(StringArray::from(vec!["old"; 1024]))),
        ])
        .unwrap();
        w.put(Put::new(input)).await.unwrap();
    }
    checkpoint(&w).await;
    let file = || {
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
    };
    let original = file();
    let flags = |ids: Vec<i64>, value: bool| {
        let values = Arc::new(BooleanArray::from(vec![value; ids.len()])) as ArrayRef;
        Update::new(RecordBatch::try_from_iter([("id", ints(ids)), ("flag", values)]).unwrap())
    };
    for (a, b) in [(0, 1), (1, 2), (2, 481), (481, 482), (482, 483)] {
        w.update(flags((a..b).collect(), true)).await.unwrap();
        checkpoint(&w).await;
        let f = file();
        assert_eq!(f.data(), original.data());
        let pack = f.patches().packs().next().unwrap();
        assert_eq!(pack.spans().count(), 1);
        assert_eq!(
            pack.span(0).unwrap().end,
            if b >= 482 { 8192 } else { b as u64 }
        );
        assert_eq!(pack.dense(), b >= 482);
        assert!((1..8).all(|n| pack.span(n).is_none()));
        eprintln!(
            "M9 Boolean changed={b} dense={} encoded={} untouched=7",
            pack.dense(),
            pack.source().0.length()
        );
    }
    let query = "SELECT id FROM blocks WHERE flag ORDER BY id";
    async fn ids(w: &WriteTable, sql: &str) -> Vec<i64> {
        let mut cur = w.query(QueryRequest::new(sql)).await.unwrap();
        let mut out = Vec::new();
        while let Some(batch) = cur.next().await.unwrap() {
            out.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        out
    }
    let mut expected: Vec<_> = (0..483).collect();
    assert_eq!(ids(&w, query).await, expected);
    crate::query::cache_tests::ready(&w.inner.service.queries).await;
    let scattered = vec![8193, 24577, 57345];
    w.update(flags(scattered.clone(), true)).await.unwrap();
    checkpoint(&w).await;
    expected.extend(scattered);
    let f = file();
    let sparse = f.patches().packs().find(|p| !p.dense()).unwrap();
    assert_eq!(sparse.spans().count(), 3);
    assert!(sparse.span(2).is_none());
    objects.ranges.lock().unwrap().requests.clear();
    assert_eq!(ids(&w, query).await, expected);
    let reads = objects
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.key.as_str() == original.data().data().key())
        .count();
    eprintln!(
        "M9 scattered blocks=3 object_bytes={} base_range_reads={reads}",
        sparse.source().0.length()
    );
    assert_eq!(reads, 0);
    let text = |key, name: &'static str, value: &str| {
        Update::new(
            RecordBatch::try_from_iter([
                ("id", ints(vec![key])),
                (name, Arc::new(StringArray::from(vec![value]))),
            ])
            .unwrap(),
        )
    };
    let wide = "w".repeat(65536);
    for k in [3, 4] {
        w.update(text(k, "label", &wide)).await.unwrap();
        checkpoint(&w).await;
    }
    assert_eq!(
        ids(
            &w,
            "SELECT id FROM blocks WHERE length(label)=65536 ORDER BY id"
        )
        .await,
        [3, 4]
    );
    // One update per checkpoint and different payloads keep the patch multi-MiB.
    for i in 0..5 {
        let mut seed = 83u64 + i;
        let value: String = (0..900000)
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                char::from(b'A' + ((seed >> 32) % 26) as u8)
            })
            .collect();
        w.update(text(8 + i as i64, "value", &value)).await.unwrap();
        checkpoint(&w).await;
    }
    let before = file();
    let dynamic = before
        .patches()
        .packs()
        .max_by_key(|p| p.source().0.length())
        .unwrap();
    let reference = dynamic.source().0;
    eprintln!(
        "M9 Variant encoded={} packed_rows={}",
        reference.length(),
        dynamic.rows()
    );
    assert_eq!(dynamic.rows(), 5);
    assert!(reference.length() > 2 << 20);
    assert!(!dynamic.dense());
    objects.ranges.lock().unwrap().requests.clear();
    w.update(flags(vec![1], false)).await.unwrap();
    checkpoint(&w).await;
    assert!(file().patches().objects().any(|o| o == reference));
    let requests = objects
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.key.as_str() == reference.key())
        .count();
    assert_eq!(requests, 0);
    eprintln!(
        "M9 wide label=65536 dynamic_bytes={} dynamic_range_reads={requests} dynamic_rewrites=0",
        reference.length()
    );
    let mut peak = 0;
    let mut consolidated = 0;
    for block in 1..8 {
        let prior = file();
        // Both representations can now join this pending Fixed output.
        let smallest = prior
            .patches()
            .objects()
            .filter(|o| *o != reference)
            .map(|o| o.length())
            .min()
            .unwrap();
        w.update(text(block * 8192, "label", "packed"))
            .await
            .unwrap();
        checkpoint(&w).await;
        let f = file();
        assert_eq!(f.data(), original.data());
        assert!(f.patches().objects().any(|o| o == reference));
        let count = f.patches().objects().count();
        assert!(count <= crate::format::MAX_PATCH_OBJECTS);
        if prior.patches().objects().count() == crate::format::MAX_PATCH_OBJECTS {
            let retired = prior
                .patches()
                .objects()
                .filter(|o| !f.patches().objects().any(|v| v == *o))
                .map(|o| o.length())
                .collect::<Vec<_>>();
            assert_eq!(retired, [smallest]);
            consolidated += 1;
        }
        peak = peak.max(count);
    }
    assert_eq!(peak, crate::format::MAX_PATCH_OBJECTS);
    assert!(consolidated > 0);
    eprintln!(
        "M9 packing peak={peak} final={} smallest_repacked={consolidated} retained Dynamic",
        file().patches().objects().count()
    );
    assert_eq!(
        ids(&w, "SELECT id FROM blocks WHERE label='packed' ORDER BY id").await,
        (1..8).map(|b| b * 8192).collect::<Vec<_>>()
    );
    expected.remove(1);
    assert_eq!(ids(&w, query).await, expected);
    db.close().await.unwrap();
    let db = Database::open(objects, cfg, "db".into()).await.unwrap();
    assert_eq!(ids(&db.writer(&id).unwrap(), query).await, expected);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_shared_patch_objects_preserve_field_slots_across_checkpoints() {
    use arrow_array::BooleanArray;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.rows_per_file = 32768;
    cfg.checkpoint.memory_bytes = 128 << 20;
    cfg.checkpoint.temp_bytes = 256 << 20;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.write.maintenance_bytes = 1 << 30;
    cfg.compaction.enabled = false;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let mut columns = serde_json::json!({"id":{"type":"int64"}});
    for i in 0..12 {
        columns[format!("c{i}")] = serde_json::json!({"type":"bool"});
    }
    let spec = serde_json::from_value(serde_json::json!({
        "name":"co_packed","columns":columns,"keys":{"pk":["id"]},"primary_key":"pk"
    }))
    .unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "co_packed".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let batch =
        |range: std::ops::Range<i64>, fields: std::ops::Range<usize>, value: bool, put: bool| {
            let n = range.clone().count();
            let mut arrays = vec![(
                "id".to_string(),
                Arc::new(Int64Array::from_iter_values(range)) as ArrayRef,
            )];
            for i in fields {
                arrays.push((
                    format!("c{i}"),
                    Arc::new(BooleanArray::from(vec![value; n])),
                ));
            }
            if put {
                arrays.push(("value".into(), Arc::new(StringArray::from(vec!["old"; n]))));
            }
            RecordBatch::try_from_iter(arrays).unwrap()
        };
    for i in (0..16400).step_by(1024) {
        w.put(Put::new(batch(
            i..(i + 1024).min(16400),
            0..12,
            false,
            true,
        )))
        .await
        .unwrap();
    }
    checkpoint(&w).await;
    let files = || {
        w.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
    };
    let puts = || store.patch_uploads.lock().unwrap().len();
    let base = files().pop().unwrap();
    assert_eq!(base.data().row_count(), 16400);
    w.update(Update::new(batch(0..1, 0..12, true, false)))
        .await
        .unwrap();
    checkpoint(&w).await;
    let snapshot = files();
    eprintln!(
        "M9 co-packed columns=12 patch_puts={} files={}",
        puts(),
        snapshot.len()
    );
    assert_eq!(puts(), 1);
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].data(), base.data());
    assert_eq!(snapshot[0].patches().packs().count(), 12);
    assert_eq!(snapshot[0].patches().objects().count(), 1);
    // c0 spans two full blocks. c1 starts at Base block one and c2 covers only EOF.
    w.update(Update::new(batch(0..600, 0..1, true, false)))
        .await
        .unwrap();
    w.update(Update::new(batch(8192..8792, 0..1, false, false)))
        .await
        .unwrap();
    w.update(Update::new(batch(8192..8792, 1..2, true, false)))
        .await
        .unwrap();
    w.update(Update::new(batch(16384..16400, 2..3, true, false)))
        .await
        .unwrap();
    w.update(Update::new(batch(8140..8143, 3..4, true, false)))
        .await
        .unwrap();
    checkpoint(&w).await;
    let now = files();
    eprintln!("M9 mixed 12-column cut uploads={}", puts() - 1);
    assert_eq!(puts(), 2);
    assert!(
        now[0]
            .patches()
            .groups()
            .any(|g| g.iter().any(|p| p.dense()) && g.iter().any(|p| !p.dense()))
    );
    let mut offsets = now[0]
        .patches()
        .packs()
        .filter(|p| p.dense())
        .filter_map(|p| p.span(1))
        .map(|s| s.start)
        .collect::<Vec<_>>();
    offsets.sort();
    assert_eq!(offsets, [0, 8192]);
    async fn check(w: &WriteTable) {
        let mut cur=w.query(QueryRequest::new("SELECT id, c0, c1, c2, c3 FROM co_packed WHERE id IN (8192,16399,8141) ORDER BY id")).await.unwrap();
        let mut rows = Vec::new();
        while let Some(b) = cur.next().await.unwrap() {
            for i in 0..b.num_rows() {
                rows.push(std::array::from_fn::<_, 4, _>(|j| {
                    b.column(j + 1)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap()
                        .value(i)
                }));
            }
        }
        assert_eq!(
            rows,
            [
                [false, false, false, true],
                [false, true, false, false],
                [false, false, true, false]
            ]
        );
    }
    check(&w).await;
    let mut peak = 0;
    for i in 4..12 {
        w.update(Update::new(batch(8200..8201, i..i + 1, true, false)))
            .await
            .unwrap();
        checkpoint(&w).await;
        let current = files();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].data(), base.data());
        let count = current[0].patches().objects().count();
        assert!(count <= crate::format::MAX_PATCH_OBJECTS);
        peak = peak.max(count);
    }
    assert_eq!(peak, 8);
    assert_eq!(puts(), 10);
    let mut cur = w.query(QueryRequest::new("SELECT id FROM co_packed WHERE c4 AND c5 AND c6 AND c7 AND c8 AND c9 AND c10 AND c11 ORDER BY id")).await.unwrap();
    let mut ids = Vec::new();
    while let Some(b) = cur.next().await.unwrap() {
        ids.extend_from_slice(
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(ids, [0, 8200]);
    drop(cur);
    eprintln!(
        "M9 co-packed mixed sparse+dense=1 dense_offsets={offsets:?} subsequent_cuts=8 peak={peak} patch_puts={}",
        puts()
    );
    check(&w).await;
    db.close().await.unwrap();
    let db = Database::open(store, cfg, "db".into()).await.unwrap();
    check(&db.writer(&id).unwrap()).await;
    db.close().await.unwrap();
}

#[path = "mixed_pack_tests.rs"]
mod mixed;
#[path = "protocol_closure.rs"]
mod protocol_closure;

fn path_update(keys: &[i64], path: &[&str], values: Option<&[&str]>) -> crate::api::UpdatePaths {
    use crate::api::PathEdit;
    let path = path.iter().map(|s| s.to_string()).collect();
    let edit = match values {
        Some(v) => PathEdit::SetPath {
            path,
            values: Arc::new(StringArray::from(v.to_vec())),
        },
        None => PathEdit::UnsetPath { path },
    };
    crate::api::UpdatePaths {
        keys: cols(keys, None, None),
        field: "value".into(),
        edits: vec![edit],
        timeout: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_path_no_base_io_at_i() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..64).collect::<Vec<_>>();
    w.put(Put::new(cols(&keys, Some(&keys), Some(&[Some("old"); 64]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    crate::query::cache_tests::clear(&w.inner.service.queries).await;
    objects.ranges.lock().unwrap().requests.clear();
    let set = path_update(
        &[2, 99, 2],
        &["a", "b"],
        Some(&["first", "absent", "second"]),
    );
    let ticket = w.try_submit_update_paths(set).unwrap();
    assert_eq!(ticket.wait().await.unwrap().original.affected_rows, 2);
    let unset = w
        .update_paths(path_update(&[2], &["a", "b"], None))
        .await
        .unwrap();
    assert_eq!(unset.original.affected_rows, 1);
    let missed = w
        .submit_update_paths(path_update(&[99], &["a"], None))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(missed.original.affected_rows, 0);
    assert_eq!(objects.ranges.lock().unwrap().requests.len(), 0);
    w.await_indexed(missed.commit_point()).await.unwrap();
    db.close().await.unwrap();
    let db = Database::open(objects, cfg, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    w.await_indexed(missed.commit_point()).await.unwrap();
    let view = w.read_view().unwrap();
    let updates = view.roots().updates();
    let (_, c) = updates.base_files().next().unwrap();
    let field = view
        .schema()
        .fields()
        .iter()
        .find(|f| f.name == "value")
        .unwrap();
    let (_, _, cell, _) = updates.member_rows(c, field.id).next().unwrap();
    assert!(cell.value.is_none());
    assert_eq!(cell.last_set.1, 1);
    assert_eq!(cell.stamp.0, unset.original.csn);
    db.close().await.unwrap();
}

async fn path_fixture(n: usize) -> (tempfile::TempDir, Arc<Memory>, Database<Memory>, WriteTable) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..n as i64).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&vec![Some("old"); n]),
    )))
    .await
    .unwrap();
    (dir, objects, db, w)
}
async fn doc(w: &WriteTable) -> String {
    path_query(
        w,
        "SELECT variant_to_json(value) FROM events WHERE tenant=1 AND id=2",
    )
    .await
}

async fn path_query(w: &WriteTable, sql: &str) -> String {
    let mut cursor = w.query(QueryRequest::new(sql)).await.unwrap();
    while let Some(b) = cursor.next().await.unwrap() {
        if b.num_rows() > 0 {
            let a = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
            return a
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .to_owned();
        }
    }
    panic!("missing edited row")
}
fn path_file(w: &WriteTable) -> crate::format::FileState {
    w.read_view()
        .unwrap()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap()[0]
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_single_member_isolation() {
    let (_dir, objects, db, w) = path_fixture(128).await;
    checkpoint(&w).await;
    let base = path_file(&w);
    for (path, v) in [("a", "1"), ("b", "2")] {
        w.update_paths(path_update(&[2], &[path], Some(&[v])))
            .await
            .unwrap();
        checkpoint(&w).await;
    }
    let prior = path_file(&w);
    assert_eq!(prior.patches().objects().count(), 2);
    let sibling=prior.patches().packs().find(|p|matches!(&p.stream().selector,crate::format::Selector::Member(path) if path.segments().next()==Some("b"))).unwrap();
    assert_eq!((sibling.stream().codec, sibling.stream().flags), (2, 1));
    crate::query::cache_tests::clear(&w.inner.service.queries).await;
    objects.ranges.lock().unwrap().requests.clear();
    w.update_paths(path_update(&[2], &["a"], Some(&["3"])))
        .await
        .unwrap();
    checkpoint(&w).await;
    let after = path_file(&w);
    assert_eq!(after.data(), base.data());
    assert!(after.patches().packs().any(|p| p == sibling));
    assert!(
        objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .all(|r| r.key.as_str() != sibling.source().0.key()
                && r.key.as_str() != base.data().data().key())
    );
    assert_eq!(doc(&w).await, r#"{"a":"3","b":"2"}"#);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_path_visibility_and_rebase() {
    let (_dir, _objects, db, w) = path_fixture(128).await;
    w.update_paths(path_update(&[2], &["a", "b"], Some(&["first"])))
        .await
        .unwrap();
    let result = w
        .update_paths(path_update(&[2], &["a", "b"], None))
        .await
        .unwrap();
    w.await_indexed(result.commit_point()).await.unwrap();
    assert_eq!(doc(&w).await, r#"{"a":{}}"#);
    checkpoint(&w).await;
    assert_eq!(doc(&w).await, r#"{"a":{}}"#);
    w.update_paths(path_update(&[2], &["z"], Some(&["xyz"])))
        .await
        .unwrap();
    checkpoint(&w).await;
    w.update(Update::new(cols(&[2], None, Some(&[Some("reset")]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    assert_eq!(doc(&w).await, r#""reset""#);
    let result = w
        .update_paths(path_update(&[2], &["z"], None))
        .await
        .unwrap();
    w.await_indexed(result.commit_point()).await.unwrap();
    assert_eq!(doc(&w).await, r#""reset""#);
    checkpoint(&w).await;
    assert_eq!(doc(&w).await, r#""reset""#);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_member_pack_bounds() {
    let (_dir, _objects, db, w) = path_fixture(256).await;
    checkpoint(&w).await;
    let mut request = path_update(&[2], &["a"], Some(&["a"]));
    for i in 0..16 {
        request.edits.push(crate::api::PathEdit::SetPath {
            path: vec![format!("k{i:02}")],
            values: Arc::new(Int64Array::from(vec![i])),
        });
    }
    w.update_paths(request).await.unwrap();
    checkpoint(&w).await;
    let file = path_file(&w);
    let refs = file.patches();
    assert_eq!(refs.proof().members.len(), 16);
    assert!(refs.proof().filter.is_some());
    assert_eq!(refs.objects().count(), 1);
    assert_eq!(refs.packs().count(), 17);
    let json: serde_json::Value = serde_json::from_str(&doc(&w).await).unwrap();
    assert_eq!(json["k15"], 15);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_path_trim_gc() {
    let (_dir, _objects, db, w) = path_fixture(128).await;
    checkpoint(&w).await;
    w.update_paths(path_update(&[2], &["a"], Some(&["x"])))
        .await
        .unwrap();
    checkpoint(&w).await;
    let pin = w.read_view().unwrap();
    let prior = path_file(&w);
    assert_eq!(prior.patches().objects().count(), 1);
    w.delete(Delete {
        keys: cols(&[2], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    checkpoint(&w).await;
    assert_eq!(path_file(&w).patches().objects().count(), 0);
    assert_eq!(
        pin.directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()[0]
            .patches(),
        prior.patches()
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_compaction_with_live_suffix() {
    use crate::write::lanes::MaintenanceHost;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.compaction.deleted_percent = 1;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..128).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 128]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    w.delete(Delete {
        keys: cols(&keys[64..], None, None),
        timeout: None,
    })
    .await
    .unwrap();
    let raw = "SELECT variant_to_json(value),value FROM events WHERE id=2";
    for (path, v, expected) in [
        ("a", "1", r#"{"a":"1"}"#),
        ("b", "2", r#"{"a":"1","b":"2"}"#),
    ] {
        w.update_paths(path_update(&[2], &[path], Some(&[v])))
            .await
            .unwrap();
        checkpoint(&w).await;
        assert_eq!(path_query(&w, raw).await, expected);
        assert_eq!(doc(&w).await, expected);
    }
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    let result = async {
        w.set_compaction_enabled(true)?;
        let built = w.request_compaction()?.wait().await?;
        let next = w
            .update_paths(path_update(&[2], &["a"], Some(&["suffix"])))
            .await?;
        w.await_indexed(next.commit_point()).await?;
        w.publish_checkpoint()?.wait().await?;
        w.discard_local_checkpoint().await.map(|()| built)
    }
    .await;
    w.inner.release_maintenance();
    assert!(result.unwrap().compaction.is_some());
    let expected = r#"{"a":"suffix","b":"2"}"#;
    assert_eq!(doc(&w).await, expected);
    db.close().await.unwrap();
    let db = Database::open(objects, cfg, "db".into()).await.unwrap();
    let w = db.writer(&id).unwrap();
    assert_eq!(path_query(&w, raw).await, expected);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_realtime_while_index_lags() {
    let (_dir, objects, db, w) = path_fixture(128).await;
    checkpoint(&w).await;
    w.inner.index_hooks.hold();
    objects.ranges.lock().unwrap().requests.clear();
    let set = w
        .update_paths(path_update(&[2], &["a", "child"], Some(&["one"])))
        .await
        .unwrap();
    let next = w
        .update_paths(path_update(&[2], &["a", "child"], None))
        .await
        .unwrap();
    assert!(w.read_view().unwrap().indexed_csn() < set.original.csn);
    assert!(objects.ranges.lock().unwrap().requests.is_empty());
    let view = doc(&w).await;
    w.inner.index_hooks.release();
    assert_eq!(view, r#"{"a":{}}"#);
    w.await_indexed(next.commit_point()).await.unwrap();
    checkpoint(&w).await;
    let patch = path_file(&w);
    let object = patch
        .patches()
        .packs()
        .next()
        .unwrap()
        .source()
        .0
        .key()
        .to_owned();
    crate::query::cache_tests::clear(&w.inner.service.queries).await;
    objects.ranges.lock().unwrap().requests.clear();
    let clean =
        "SELECT coalesce(try_variant_get(value,'$.b','STRING'),'absent') FROM events WHERE id=2";
    assert_eq!(path_query(&w, clean).await, "absent");
    assert!(
        objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .all(|r| r.key.as_str() != object)
    );
    assert_eq!(doc(&w).await, view);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_stream_action_and_stamp_transitions() {
    let (_dir, _store, db, w) = path_fixture(128).await;
    checkpoint(&w).await;
    for (id, set, flags, expected) in [
        (2, Some("a"), 1, r#"{"k":"a"}"#),
        (3, None, 0, r#"{"k":"a"}"#),
        (2, None, 2, "{}"),
        (2, Some("b"), 0, r#"{"k":"b"}"#),
        (3, Some("c"), 1, r#"{"k":"b"}"#),
    ] {
        let values = set.map(|v| [v]);
        w.update_paths(path_update(
            &[id],
            &["k"],
            values.as_ref().map(|v| v.as_slice()),
        ))
        .await
        .unwrap();
        checkpoint(&w).await;
        let file = path_file(&w);
        let pack = file.patches().packs().next().unwrap();
        assert_eq!(pack.stream().flags, flags);
        let schema = crate::storage::analytics::member_stream::schema(pack.stream());
        let fixed = schema
            .fields()
            .iter()
            .filter_map(|f| f.data_type().primitive_width())
            .sum::<usize>();
        assert_eq!(fixed, [15, 14, 27][flags as usize]);
        assert_eq!(doc(&w).await, expected);
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_input_binding_and_typed_projection() {
    use crate::api::PathEdit;
    let (_dir, _store, db, w) = path_fixture(128).await;
    checkpoint(&w).await;
    for path in [vec!["a".into()], vec!["a".into(), "b".into()]] {
        let mut invalid = path_update(&[2], &["a"], Some(&["bad"]));
        invalid.edits.push(PathEdit::UnsetPath { path });
        assert!(w.try_submit_update_paths(invalid).is_err());
    }
    let mut valid = path_update(&[2], &["z"], Some(&["text"]));
    valid.edits.push(PathEdit::SetPath {
        path: vec!["a".into()],
        values: Arc::new(arrow_array::BooleanArray::from(vec![true])),
    });
    w.update_paths(valid).await.unwrap();
    checkpoint(&w).await;
    let file = path_file(&w);
    let codecs = file
        .patches()
        .packs()
        .map(|p| p.stream().codec)
        .collect::<Vec<_>>();
    assert_eq!(codecs, [3, 2]);
    assert_eq!(doc(&w).await, r#"{"a":true,"z":"text"}"#);
    assert_eq!(
        path_query(
            &w,
            "SELECT try_variant_get(value,'$.z','STRING') FROM events WHERE id=2"
        )
        .await,
        "text"
    );
    db.close().await.unwrap();
}

async fn shredded_members() -> (tempfile::TempDir, Arc<Memory>, Database<Memory>, WriteTable) {
    use arrow_schema::{DataType, Field};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.analytics_write.shred_max_fields = 8;
    cfg.checkpoint.rows_per_file = 16384;
    cfg.checkpoint.max_rows = 32768;
    cfg.checkpoint.memory_bytes = 64 << 20;
    cfg.write.maintenance_bytes += 64 << 20;
    cfg.query.cache.disk_bytes = 0;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.compaction.enabled = false;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    for start in (0..8448).step_by(256) {
        let keys = (start..start + 256).collect::<Vec<i64>>();
        let parts = ["a", "b", "p0", "p1", "p2", "p3", "p4"]
            .into_iter()
            .map(|name| {
                let values = StringArray::from_iter_values(keys.iter().map(|i| {
                    format!("{name}{i:03}").repeat(if start == 0 && name.starts_with('p') {
                        32
                    } else {
                        1
                    })
                }));
                (
                    Arc::new(Field::new(name, DataType::Utf8, false)),
                    Arc::new(values) as ArrayRef,
                )
            })
            .collect::<Vec<_>>();
        let input = cols(&keys, Some(&keys), None);
        let value = Arc::new(arrow_array::StructArray::from(parts));
        let input = RecordBatch::try_from_iter([
            ("tenant", input.column(0).clone()),
            ("id", input.column(1).clone()),
            ("rank", input.column(2).clone()),
            ("value", value as ArrayRef),
        ])
        .unwrap();
        w.put(Put::new(input)).await.unwrap();
    }
    checkpoint(&w).await;
    assert_eq!(w.checkpoint_sample().shredded_data_files, 1);
    for (key, v) in [("b", "sibling"), ("a", "new")] {
        w.update_paths(path_update(&[2], &[key], Some(&[v])))
            .await
            .unwrap();
        checkpoint(&w).await;
    }
    (dir, store, db, w)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_dirty_member_read_isolation() {
    use crate::query::path_probe::Trace;
    let (_dir, store, db, w) = shredded_members().await;
    let id = w.identity().clone();
    let file = path_file(&w);
    assert_eq!(file.patches().objects().count(), 2);
    let sibling = file
        .patches()
        .packs()
        .find(|p| {
            matches!(&p.stream().selector, crate::format::Selector::Member(path)
            if path.segments().next() == Some("b"))
        })
        .unwrap()
        .source()
        .0
        .key()
        .to_owned();
    let trace = Trace::new(&id);
    let sql =
        "SELECT coalesce(try_variant_get(value,'$.a','VARCHAR'),'absent') FROM events WHERE id=2";
    for (phase, expected) in ["new", "absent", "runtime", "absent"]
        .into_iter()
        .enumerate()
    {
        if phase != 0 {
            let v = if phase == 2 {
                Some(&["runtime"][..])
            } else {
                None
            };
            let commit = w.update_paths(path_update(&[2], &["a"], v)).await.unwrap();
            w.await_indexed(commit.commit_point()).await.unwrap();
            if phase == 1 {
                checkpoint(&w).await;
            }
        }
        for streaming in [true, false] {
            trace.force_residual(streaming);
            crate::query::cache_tests::clear(&w.inner.service.queries).await;
            store.ranges.lock().unwrap().requests.clear();
            trace.physical_projections();
            trace.unshred_calls();
            assert_eq!(path_query(&w, sql).await, expected);
            let projections = trace.physical_projections();
            let opens = store
                .ranges
                .lock()
                .unwrap()
                .requests
                .iter()
                .filter(|r| r.key.as_str() == sibling)
                .count();
            let roots = trace.unshred_calls();
            assert_eq!(
                (opens, roots),
                (0, 0),
                "phase={phase} stream={streaming} {projections:?}"
            );
            assert!(
                projections
                    .iter()
                    .any(|p| p.contains("typed_value") && p.contains(".a")),
                "{projections:?}"
            );
            assert!(
                projections
                    .iter()
                    .all(|p| !(0..5).any(|i| p.contains(&format!("p{i}")))),
                "{projections:?}"
            );
        }
        trace.force_residual(false);
        // Reuse immutable leaf data even when the live edit changes.
        trace.physical_projections();
        assert_eq!(path_query(&w, sql).await, expected);
        assert!(trace.physical_projections().is_empty());
        assert_eq!(trace.unshred_calls(), 0);
    }
    // A different block needs a complete replacement. The first must
    // still project a single leaf for both ranges and exact primary keys.
    w.update(Update::new(cols(&[8200], None, Some(&[Some("replaced")]))))
        .await
        .unwrap();
    checkpoint(&w).await;
    assert_eq!(path_file(&w).data(), file.data());
    for predicate in ["id>=0", "tenant=1 AND id IN (2,8200)"] {
        crate::query::cache_tests::clear(&w.inner.service.queries).await;
        trace.physical_projections();
        let sql = format!(
            "SELECT sum(CASE WHEN try_variant_get(value,'$.a','VARCHAR') IS NULL THEN 1 ELSE 0 END) FROM events WHERE {predicate}"
        );
        assert_eq!(path_query(&w, &sql).await, "2");
        let projections = trace.physical_projections();
        assert!(
            projections
                .iter()
                .any(|p| p.contains("typed_value") && p.contains(".a")),
            "{projections:?}"
        );
    }
    db.close().await.unwrap();
}

#[path = "path_budget_tests.rs"]
mod path_budget;

#[path = "attachment_tests.rs"]
mod attachments;
