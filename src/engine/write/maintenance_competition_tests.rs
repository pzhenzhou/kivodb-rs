use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::handoff_tests::check_rows;
use super::publication_tests::{Memory, configured, create_table};
use super::query_tests::indexed;
use super::tests::{batch, until};
use crate::api::{CheckpointPhase, QueryableTracker, Reader, Writer};
use crate::database::Database;

async fn compete(explicit: bool) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.compaction.enabled = true;
    config.checkpoint.trigger_bytes = 1;
    config.checkpoint.interval = Duration::from_millis(10);
    config.compaction.interval = Duration::from_secs(60);
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "events").await;
    let hooks = &table.inner.publication_hooks;
    let query = indexed("SELECT id, variant_to_json(value) FROM events ORDER BY id");
    let mut keys = vec![1, 101];
    hooks.arm(CheckpointPhase::Upload);
    table.put(batch(keys.clone())).await.unwrap();
    table.start_install_window();
    let mut rewrite = None;
    let mut observed = false;
    for turn in 1..=8 {
        until(|| hooks.entered.load(Ordering::Acquire)).await;
        let p = table.progress().unwrap();
        let sample = table.maintenance_sample();
        let generation = table.read_view().unwrap().directories().unwrap().generation;
        let target = table.checkpoint_sample().target.unwrap().revision;
        eprintln!(
            "upload {turn} C={} target={target} generation={generation} files={} checks={}",
            p.checkpoint().revision,
            sample.base_files,
            sample.compaction.checks
        );
        if let Some((old_c, old_gen)) = rewrite {
            assert_eq!((p.checkpoint().revision, generation), (old_c, old_gen + 1));
            assert!(target > old_c);
            let next = p.queryable();
            hooks.release.notify_one();
            crate::api::CheckpointTracker::await_checkpoint(&table, next)
                .await
                .unwrap();
            observed = true;
            break;
        }
        if turn == 2 && explicit {
            assert!(target > p.checkpoint().revision && sample.compaction.checks == 0);
            hooks.release.notify_one();
            observed = true;
            break;
        }
        if target == p.checkpoint().revision {
            assert!(sample.compaction.checks > 0);
            check_rows(table.query(query.clone()).await.unwrap(), &keys).await;
            let (selection, end) = table.finish_install_window();
            assert_eq!(
                selection.rewrites, 0,
                "ordinary checkpoints and selection only"
            );
            assert!(end.generation > selection.start.generation);
            table.start_install_window();
            rewrite = Some((target, generation));
        } else {
            let n = i64::from(turn + 1);
            let r = table.put(batch(vec![n, 100 + n])).await.unwrap().revision();
            table.await_queryable(r).await.unwrap();
            keys.extend([n, 100 + n]);
            keys.sort();
            if explicit {
                table.request_maintenance().unwrap();
            }
        }
        if turn < 8 {
            hooks.arm(CheckpointPhase::Upload);
        }
        hooks.release.notify_one();
    }
    assert!(
        observed,
        "no bounded selection and installation before eight ordinary checkpoints"
    );
    let (window, end) = table.finish_install_window();
    if explicit {
        assert_eq!(window.rewrites, 0);
    } else {
        assert_eq!(window.merges, 1, "merge installation required");
        let (before, after) = &window.witnesses[0];
        assert_eq!(before.publication, window.start.publication);
        assert_eq!(after.generation, before.generation + 1);
        assert!(after.files < before.files && end.generation >= after.generation);
        eprintln!("merge {window:?} end={end:?}");
    }
    check_rows(table.query(query).await.unwrap(), &keys).await;
    assert!(db.close().await.unwrap().unresolved_operation.is_none());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_checkpoints_share_turns_with_due_selection() {
    compete(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_watermark_keeps_checkpoint_priority() {
    compete(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_file_rewrite_counts_only_inside_install_window() {
    use crate::api::Delete;
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.checkpoint.trigger_bytes = 1;
    config.checkpoint.interval = Duration::from_millis(10);
    config.compaction.interval = Duration::from_millis(20);
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "events").await;
    table.start_install_window();
    let put = table.put(batch(vec![1, 2, 3])).await.unwrap();
    crate::api::CheckpointTracker::await_checkpoint(&table, put.revision())
        .await
        .unwrap();
    let keys = batch(vec![2]).records.project(&[0]).unwrap();
    let deleted = table
        .submit_delete(Delete { keys })
        .unwrap()
        .wait()
        .await
        .unwrap();
    crate::api::CheckpointTracker::await_checkpoint(&table, deleted.revision())
        .await
        .unwrap();
    let hooks = &table.inner.publication_hooks;
    hooks.arm(CheckpointPhase::Install);
    table.set_compaction_enabled(true).unwrap();
    until(|| hooks.entered.load(Ordering::Acquire)).await;
    let (before, end) = table.finish_install_window();
    assert_eq!(before.rewrites, 0);
    assert_eq!(end.files, 1);
    table.start_install_window();
    let query = indexed("SELECT id, variant_to_json(value) FROM events ORDER BY id");
    check_rows(table.query(query.clone()).await.unwrap(), &[1, 3]).await;
    hooks.release.notify_one();
    until(|| table.read_view().unwrap().directories().unwrap().generation > end.generation).await;
    let (window, installed) = table.finish_install_window();
    assert_eq!((window.rewrites, window.merges, installed.files), (1, 0, 1));
    assert_eq!(window.witnesses[0].1.publication, installed.publication);
    assert_eq!(before.rewrites, 0);
    check_rows(table.query(query).await.unwrap(), &[1, 3]).await;
    eprintln!("single {window:?} end={installed:?}");
    db.close().await.unwrap();
}
