//! Exercise Dynamic patches across the durable roots, reader leases and WAL.
use std::any::Any;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::*;
use crate::common::config::KivoConfig;
use crate::directory::bbtree::BbtreeDirectory;
use crate::domain::error::EngineError;
use crate::object_store::ObjectIdentity;
use crate::visibility::ReadView;
use crate::write::lanes::MaintenanceHost;
use crate::write::recovery_tests::Disk;

fn config(dir: &tempfile::TempDir) -> KivoConfig {
    let mut cfg = configured(dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.deleted_percent = 1;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    cfg
}

async fn seed(w: &WriteTable) {
    let ids = (0..128).collect::<Vec<_>>();
    w.put(Put::new(cols(&ids, Some(&ids), Some(&[Some("old"); 128]))))
        .await
        .unwrap();
    checkpoint(w).await;
}

async fn delete_half(w: &WriteTable) {
    w.delete(Delete::new(cols(
        &(64..128).collect::<Vec<_>>(),
        None,
        None,
    )))
    .await
    .unwrap();
}

async fn build_relocation(w: &WriteTable) {
    crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    w.set_compaction_enabled(true).unwrap();
    let built = w.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(built.compaction.unwrap().removed_dead_rows, 64);
}

async fn finish_relocation(w: &WriteTable) {
    w.set_compaction_enabled(false).unwrap();
    w.discard_local_checkpoint().await.unwrap();
    w.inner.release_maintenance();
}

async fn rollover(w: &WriteTable) {
    *w.inner.publication_hooks.exact_fault.lock().unwrap() =
        Some(crate::directory::checkpoint::Rollover::Recovery);
    checkpoint(w).await;
}

// Enumerate the pinned relation independently of GC's graph and retirement hints.
fn live(view: &ReadView, store: &Memory, covered: bool) -> Vec<ObjectIdentity> {
    let dirs = view.directories().unwrap();
    let exact = dirs.exact.as_deref().unwrap() as &dyn Any;
    let remote = exact
        .downcast_ref::<BbtreeDirectory>()
        .unwrap()
        .remote_for_test();
    assert!(remote.snapshot.is_some() && !remote.shards.is_empty());
    assert_eq!(remote.covered_delta.is_some(), covered);
    assert_eq!(remote.deltas.is_empty(), covered);
    let snapshot = dirs.files.as_ref().unwrap();
    let files = snapshot.files().unwrap();
    assert!(
        files
            .iter()
            .any(|file| file.patches().packs().next().is_some())
    );
    let objects = store.objects.lock().unwrap();
    assert!(snapshot.directory.test_shards().iter().any(|shard| {
        let key = ObjectKey::new(shard.object.key()).unwrap();
        objects[&key]
            .bytes
            .as_slice()
            .windows(4)
            .any(|tag| tag == b"KPB5")
    }));
    remote
        .references()
        .chain(files.iter().flat_map(|file| {
            std::iter::once(file.data().data())
                .chain(file.patches().objects())
                .cloned()
        }))
        .map(|r| crate::format::references::identity(&r).unwrap())
        .collect()
}

fn verify_backend(store: &Memory, expected: &[ObjectIdentity]) {
    let objects = store.objects.lock().unwrap();
    for id in expected {
        let actual = &objects[&id.key];
        assert_eq!(&actual.identity, id);
        assert_eq!(actual.bytes.len() as u64, id.length);
        assert_eq!(
            crate::object_store::digest(actual.bytes.as_slice()),
            id.sha256
        );
    }
}

fn inventory(store: &Memory) -> HashSet<ObjectKey> {
    store
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|key| {
            let name = key.as_str().rsplit('/').next().unwrap();
            name.starts_with("pk-") || name.starts_with("data-")
        })
        .cloned()
        .collect()
}

async fn collect(w: &WriteTable, store: &Arc<Memory>) {
    w.collect_garbage(store.clone(), Arc::new(Graph))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_reclaims_superseded_pk_and_path_objects_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.gc.enabled = true;
    cfg.gc.interval = Duration::from_secs(3600);
    cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    seed(&w).await;
    w.update_paths(path_update(&[70], &["gone"], Some(&["dead"])))
        .await
        .unwrap();
    rollover(&w).await;
    let old = w.read_view().unwrap();
    let pinned = live(&old, &store, true);
    let original = path_file(&w);
    let dead = original.patches().objects().next().unwrap().clone();

    w.update_paths(path_update(&[2], &["p"], Some(&["first"])))
        .await
        .unwrap();
    checkpoint(&w).await;
    assert_eq!(path_file(&w).patches().objects().count(), 2);
    delete_half(&w).await;
    checkpoint(&w).await;
    let trimmed = path_file(&w);
    assert_eq!(trimmed.patches().objects().count(), 1);
    assert_ne!(trimmed.patches().objects().next().unwrap(), &dead);
    let before = live(&w.read_view().unwrap(), &store, false);
    build_relocation(&w).await;
    store.hide_publication.store(true, Ordering::Release);
    let observer = w.publish_checkpoint().unwrap();
    let publication = observer.publication_id.clone();
    assert!(matches!(
        observer.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    verify_backend(&store, &before);
    store.hide_publication.store(false, Ordering::Release);
    w.resume_publication(&publication)
        .unwrap()
        .wait()
        .await
        .unwrap();
    finish_relocation(&w).await;
    assert_ne!(original.data().data(), path_file(&w).data().data());

    w.update_paths(path_update(&[2], &["p"], Some(&["second"])))
        .await
        .unwrap();
    rollover(&w).await;
    let current = live(&w.read_view().unwrap(), &store, true);
    assert!(pinned.iter().all(|id| !current.contains(id)));
    collect(&w, &store).await;
    verify_backend(&store, &pinned);
    verify_backend(&store, &current);
    drop(old);
    db.close().await.unwrap();

    // A process-local reader lease ends at shutdown. Pin the recovered generation
    // before the next cut replaces its patch and retires its covered delta.
    let db = Database::open(store.clone(), cfg, "db".into())
        .await
        .unwrap();
    let w = db.writer(&id).unwrap();
    let recovered = w.read_view().unwrap();
    assert_eq!(live(&recovered, &store, true), current);
    assert_eq!(doc(&w).await, r#"{"p":"second"}"#);
    w.update_paths(path_update(&[2], &["p"], Some(&["last"])))
        .await
        .unwrap();
    checkpoint(&w).await;
    let final_refs = live(&w.read_view().unwrap(), &store, false);
    assert!(
        current
            .iter()
            .any(|id| id.key.as_str().contains("/data-") && !final_refs.contains(id))
    );
    collect(&w, &store).await;
    verify_backend(&store, &current);
    verify_backend(&store, &final_refs);
    drop(recovered);

    let expected = final_refs
        .iter()
        .map(|id| id.key.clone())
        .collect::<HashSet<_>>();
    for _ in 0..16 {
        collect(&w, &store).await;
        if inventory(&store) == expected {
            break;
        }
    }
    assert_eq!(inventory(&store), expected);
    verify_backend(&store, &final_refs);
    assert_eq!(doc(&w).await, r#"{"p":"last"}"#);
    db.close().await.unwrap();
}

async fn crash_after_paths(root: &std::path::Path) -> ! {
    let cfg = serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    let db = Database::initialize(Disk::new(root), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    std::fs::write(root.join("identity.json"), serde_json::to_vec(&id).unwrap()).unwrap();
    let w = db.writer(&id).unwrap();
    seed(&w).await;
    let set = path_update(
        &[2, 3, 999, 4, 2, 3],
        &["a", "b"],
        Some(&["old", "early", "missing", "discard", "gone", "winner"]),
    );
    assert_eq!(w.update_paths(set).await.unwrap().original.affected_rows, 5);
    let unset = path_update(&[2, 999, 2], &["a", "b"], None);
    assert_eq!(
        w.update_paths(unset).await.unwrap().original.affected_rows,
        2
    );
    w.update(Update::new(cols(&[4], None, Some(&[Some("reset")]))))
        .await
        .unwrap();
    let marks = w.watermarks().unwrap();
    assert_eq!((marks.checkpointed().csn, marks.committed().csn), (1, 4));
    std::process::exit(86);
}

async fn check_indexed(w: &WriteTable, value: &str) {
    use arrow_array::Array;
    let mut request = QueryRequest::new(
        "SELECT id,variant_to_json(value) FROM events WHERE id IN (2,3,4,999) ORDER BY id",
    );
    request.visibility = crate::api::Visibility::Indexed;
    let mut cursor = w.query(request).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = arrow_cast::cast(batch.column(1), &arrow_schema::DataType::Utf8).unwrap();
        assert_eq!(values.null_count(), 0);
        let json = values.as_any().downcast_ref::<StringArray>().unwrap();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), json.value(i).to_owned())));
    }
    assert_eq!(
        rows,
        [
            (2, r#"{"a":{}}"#.to_owned()),
            (3, format!(r#"{{"a":{{"b":"{value}"}}}}"#)),
            (4, r#""reset""#.to_owned()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_path_wal_crash_replay_and_compaction_rebase() {
    const CHILD: &str = "KIVO_PATH_WAL_CHILD";
    if let Some(root) = std::env::var_os(CHILD) {
        crash_after_paths(std::path::Path::new(&root)).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let root = dir.path().to_owned();
    std::fs::write(root.join("config.json"), serde_json::to_vec(&cfg).unwrap()).unwrap();
    let name = std::thread::current().name().unwrap().to_owned();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, root)
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(status.code(), Some(86));

    let id =
        serde_json::from_slice(&std::fs::read(dir.path().join("identity.json")).unwrap()).unwrap();
    let db = Database::open(Disk::new(dir.path()), cfg.clone(), "db".into())
        .await
        .unwrap();
    let w = db.writer(&id).unwrap();
    w.await_indexed(w.watermarks().unwrap().committed())
        .await
        .unwrap();
    let view = w.read_view().unwrap();
    assert_eq!((view.checkpoint_csn(), view.indexed_csn()), (1, 4));
    // KPE1 keeps original batch positions across misses and repeated keys.
    for (csn, set, ordinals) in [(2, true, &[0, 1, 3, 4, 5][..]), (3, false, &[0, 2][..])] {
        let crate::wal::CommitBody::Data {
            path_effect: Some(effect),
            ..
        } = &view.tail().record(csn).unwrap().record.body
        else {
            panic!("missing WAL path effect at {csn}");
        };
        assert_eq!(effect.ordinals, ordinals);
        assert_eq!(effect.edits.len(), 1);
        assert_eq!(effect.edits[0].1, set);
    }
    drop(view);
    check_indexed(&w, "winner").await;
    checkpoint(&w).await;
    assert_eq!(w.watermarks().unwrap().checkpointed().csn, 4);
    check_indexed(&w, "winner").await;

    delete_half(&w).await;
    checkpoint(&w).await;
    build_relocation(&w).await;
    let suffix = path_update(&[3, 3], &["a", "b"], Some(&["late", "suffix"]));
    let point = w.update_paths(suffix).await.unwrap().commit_point();
    w.await_indexed(point.clone()).await.unwrap();
    assert_eq!(w.publish_checkpoint().unwrap().wait().await.unwrap().csn, 5);
    finish_relocation(&w).await;
    check_indexed(&w, "suffix").await;
    checkpoint(&w).await;
    assert_eq!(w.watermarks().unwrap().checkpointed(), point);
    db.close().await.unwrap();
    let db = Database::open(Disk::new(dir.path()), cfg, "db".into())
        .await
        .unwrap();
    check_indexed(&db.writer(&id).unwrap(), "suffix").await;
    db.close().await.unwrap();
}
