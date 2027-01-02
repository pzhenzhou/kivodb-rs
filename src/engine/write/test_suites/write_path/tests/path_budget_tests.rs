//! Admission and compaction publication under bounded path-update budgets.
use super::*;

fn path_budget_config(dir: &tempfile::TempDir) -> crate::common::config::KivoConfig {
    let mut cfg = crate::common::config::KivoConfig::default();
    cfg.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
    cfg.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
    cfg.s3.bucket = "checkpoint-test".into();
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_path_batch_admission() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        path_budget_config(&dir),
        "db".into(),
    )
    .await
    .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    let keys = (0..1000).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 1000]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    for n in [560, 1000] {
        let point = w
            .update_paths(path_update(&keys[..n], &["dense"], Some(&vec!["ok"; n])))
            .await
            .unwrap();
        w.await_indexed(point.commit_point()).await.unwrap();
        assert!(w.index_sample().member_map_bytes > 0);
        assert_eq!(
            path_query(
                &w,
                "SELECT count(*) FROM events WHERE try_variant_get(value,'$.dense','VARCHAR')='ok'"
            )
            .await,
            n.to_string()
        );
    }
    checkpoint(&w).await;
    assert_eq!(w.golden_retained_bytes(), 0);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_path_compaction_publication() {
    use crate::write::lanes::MaintenanceHost;
    for n in [1000, 5000] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = path_budget_config(&dir);
        cfg.compaction.deleted_percent = 1;
        cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
        if n == 1000 {
            // Locked cloud baseline, report.json write budgets.
            cfg.write.index_retained_bytes = 503316480;
            cfg.write.index_retained_global_bytes = 503316480;
            cfg.write.index_handoff_bytes = 503382016;
            cfg.write.index_handoff_pool_bytes = 1008795648;
        }
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
            .await
            .unwrap();
        let id = events(&db).await;
        let w = db.writer(&id).unwrap();
        let keys = (0..n as i64 + 256).collect::<Vec<_>>();
        w.put(Put::new(cols(
            &keys,
            Some(&keys),
            Some(&vec![Some("old"); keys.len()]),
        )))
        .await
        .unwrap();
        checkpoint(&w).await;
        w.delete(Delete {
            keys: cols(&keys[n..], None, None),
            timeout: None,
        })
        .await
        .unwrap();
        checkpoint(&w).await;
        crate::write::tests::until(|| w.inner.try_claim_maintenance()).await;
        w.inner.begin_maintenance_turn();
        w.set_compaction_enabled(true).unwrap();
        let built = w.request_compaction().unwrap().wait().await.unwrap();
        assert!(built.compaction.is_some());
        for chunk in keys[..n].chunks(100) {
            let next = w
                .update_paths(path_update(chunk, &["dense"], Some(&["suffix"; 100])))
                .await
                .unwrap();
            w.await_indexed(next.commit_point()).await.unwrap();
        }
        let view = w.read_view().unwrap();
        let files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        let bytes = view
            .roots()
            .physical_plan(&files, &files, 0)
            .unwrap()
            .required;
        drop(view);
        assert!(bytes < if n == 1000 { 240 << 20 } else { 1536 << 20 });
        eprintln!(
            "M9 suffix rows={n} source-key scatter budget={bytes} Q={}",
            w.golden_retained_bytes()
        );
        w.publish_checkpoint().unwrap().wait().await.unwrap();
        w.discard_local_checkpoint().await.unwrap();
        w.inner.release_maintenance();
        assert_eq!(w.maintenance_sample().orphan_rounds, 0);
        assert_eq!(w.maintenance_sample().possible_orphan_bytes, 0);
        let sql =
            "SELECT count(*) FROM events WHERE try_variant_get(value,'$.dense','VARCHAR')='suffix'";
        assert_eq!(path_query(&w, sql).await, n.to_string());
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_selected_member_root() {
    let (_dir, _store, db, w) = shredded_members().await;
    let trace = crate::query::path_probe::Trace::new(w.identity());
    let sparse = "SELECT variant_to_json(value),value FROM events WHERE rank=2";
    let dense =
        "SELECT variant_to_json(value),value FROM events WHERE rank<2048 ORDER BY rank DESC";
    let read = |s: String| serde_json::from_str::<serde_json::Value>(&s).unwrap();
    let persisted = read(path_query(&w, sparse).await);
    assert_eq!(persisted["a"], "new");
    assert_eq!(persisted["b"], "sibling");
    assert_eq!(trace.root_work(), (1, vec![]));
    let change = w
        .update_paths(path_update(&[2], &["a"], None))
        .await
        .unwrap();
    w.await_indexed(change.commit_point()).await.unwrap();
    let mut expected = persisted;
    expected.as_object_mut().unwrap().remove("a");
    assert_eq!(read(path_query(&w, sparse).await), expected);
    assert_eq!(trace.root_work(), (1, vec![]));

    // Stall the dense owner between pieces. Sparse consumers must not
    // subscribe to that flight. Cancellation must allow a fresh election.
    let gate = trace.hold_piece();
    let mut cursor = w.query(QueryRequest::new(dense)).await.unwrap();
    tokio::select! {
        permit=gate.entered.acquire()=>permit.unwrap().forget(),
        result=cursor.next()=>panic!("dense owner did not yield: {result:?}"),
    }
    assert_eq!(read(path_query(&w, sparse).await), expected);
    cursor.cancel();
    gate.release.add_permits(1);
    assert!(matches!(
        cursor.next().await,
        Err(crate::domain::error::EngineError::Cancelled)
    ));
    drop(cursor);
    let (selected, pieces) = trace.root_work();
    assert_eq!(selected, 1);
    assert_eq!(pieces.len(), 1);
    // One below the boundary stays sparse even for >256 survivors.
    let below =
        "SELECT variant_to_json(value),value FROM events WHERE rank<2047 ORDER BY rank DESC";
    assert_eq!(read(path_query(&w, below).await)["b"], "b2046");
    assert_eq!(trace.root_work(), (2047, vec![]));
    let result = path_query(&w, dense).await;
    assert_eq!(read(result.clone())["b"], "b2047");
    let (selected, pieces) = trace.root_work();
    assert_eq!(selected, 0);
    assert_eq!(pieces.iter().sum::<usize>(), 8192);
    assert!(pieces.iter().all(|&n| n <= 256));
    assert_eq!(path_query(&w, dense).await, result);
    assert_eq!(read(path_query(&w, sparse).await), expected);
    assert_eq!(trace.root_work(), (0, vec![]));
    db.close().await.unwrap();
}

async fn clustered_edits(cloud: bool) {
    use crate::api::{PathEdit, UpdatePaths};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = path_budget_config(&dir);
    if cloud {
        cfg.write.index_retained_bytes = 503_316_480;
        cfg.write.index_retained_global_bytes = 503_316_480;
        cfg.write.index_handoff_bytes = 503_382_016;
        cfg.write.index_handoff_pool_bytes = 1_008_795_648;
    }
    assert_eq!(cfg.write.index_workspace_bytes, 64 << 20);
    let store = Arc::new(Memory::default());
    let mut db = Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let identity = events(&db).await;
    let mut w = db.writer(&identity).unwrap();
    let keys = (0..1000).collect::<Vec<_>>();
    w.put(Put::new(cols(
        &keys,
        Some(&keys),
        Some(&[Some("old"); 1000]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    for edits in [2, 4, 64] {
        // Each SetPath normalizes its own logical slice of a shared allocation.
        let label = format!("v{edits}");
        let source = StringArray::from(vec![label.as_str(); 1002]);
        let request = UpdatePaths {
            keys: cols(&keys, None, None),
            field: "value".into(),
            edits: (0..edits)
                .map(|i| PathEdit::SetPath {
                    path: vec![format!("m{i}")],
                    values: Arc::new(source.slice(1, 1000)),
                })
                .collect(),
            timeout: None,
        };
        let cpu = w
            .inner
            .service
            .cpu
            .clone()
            .acquire_many_owned(w.inner.service.config.write.prepare_workers as u32)
            .await
            .unwrap();
        let pending = w.submit_update_paths(request).await.unwrap();
        let admitted = w.inner.gate.lock().unwrap().pending_remap;
        assert_eq!(admitted.member_cells, 1000 * edits as u128);
        drop(cpu);
        let commit = pending.wait().await.unwrap();
        assert_eq!(commit.original.affected_rows, 1000);
        w.await_indexed(commit.commit_point()).await.unwrap();
        {
            let csn = commit.original.csn;
            let pin = w.pin_committed(csn - 1, csn).unwrap();
            let decided = crate::domain::record::RemapDemand::committed(
                &pin.records().next().unwrap().record,
            )
            .unwrap();
            assert_eq!(decided.member_cells, admitted.member_cells);
            assert_eq!(decided.member_path_bytes, admitted.member_path_bytes);
            assert!(decided.fixed <= admitted.fixed);
        }
        let sql = format!(
            "SELECT count(*) FROM events WHERE try_variant_get(value,'$.m0','VARCHAR')='{label}' AND try_variant_get(value,'$.m{}','VARCHAR')='{label}'",
            edits - 1
        );
        assert_eq!(path_query(&w, &sql).await, "1000");
        if edits == 64 {
            // Replay the normalized WAL suffix against the previous checkpoint.
            close_clustered(db, w).await;
            db = Database::open(store.clone(), cfg.clone(), "db".into())
                .await
                .unwrap();
            w = db.writer(&identity).unwrap();
            w.await_indexed(commit.commit_point()).await.unwrap();
            assert_eq!(path_query(&w, &sql).await, "1000");
        }
        checkpoint(&w).await;
        assert_eq!(w.golden_retained_bytes(), 0);
        let json = path_query(&w, "SELECT variant_to_json(value) FROM events WHERE id=1").await;
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        for i in 0..edits {
            assert_eq!(value[format!("m{i}")], label);
        }
    }
    close_clustered(db, w).await;
}

async fn close_clustered(db: Database<Memory>, w: WriteTable) {
    let ledger = w.inner.service.resources.clone();
    let identity = w.identity().clone();
    db.close().await.unwrap();
    assert_eq!(w.inner.gate.lock().unwrap().pending_bytes, 0);
    drop((w, db));
    assert_eq!(ledger.write_credit_snapshot(&identity).waiters, 0);
    assert_eq!(ledger.used("Q retained"), 0);
    assert!(
        ledger
            .lock()
            .get(&crate::resources::Key {
                dimension: "raw retained",
                history: Some(identity)
            })
            .is_none()
    );
}

#[tokio::test]
async fn m9_path_clustered_edits_default() {
    clustered_edits(false).await;
}

#[tokio::test]
async fn m9_path_clustered_edits_cloud() {
    clustered_edits(true).await;
}
