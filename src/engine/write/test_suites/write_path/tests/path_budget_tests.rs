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
        let bytes = view.roots().physical_bytes(&files, Some(&files));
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
