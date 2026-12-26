use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::handoff_tests::check_rows;
use super::publication_tests::{Memory, configured, create_table};
use super::query_tests::indexed;
use super::tests::{batch, until};
use crate::api::{CheckpointPhase, IndexTracker, Reader, Writer};
use crate::database::Database;

async fn compete(explicit: bool) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.compaction.enabled = true;
    config.checkpoint.trigger_bytes = 1;
    config.checkpoint.interval = Duration::from_millis(10);
    let advancing = config.compaction.fan_in + 1;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "events").await;
    let hooks = &table.inner.publication_hooks;
    let query = indexed("SELECT id, variant_to_json(value) FROM events ORDER BY id");
    // Adjacent files become eligible for packing without the overlap age gate.
    let mut keys = vec![1, 2];
    hooks.arm(CheckpointPhase::Upload);
    table.put(batch(keys.clone())).await.unwrap();
    table.start_install_window();
    let mut rewrite = None;
    let mut observed = false;
    for turn in 1..=8 {
        until(|| hooks.entered.load(Ordering::Acquire)).await;
        let p = table.watermarks().unwrap();
        let sample = table.maintenance_sample();
        let generation = table.read_view().unwrap().directories().unwrap().generation;
        let target = table.checkpoint_sample().target.unwrap().csn;
        eprintln!(
            "upload {turn} C={} target={target} generation={generation} files={} checks={}",
            p.checkpointed().csn,
            sample.base_files,
            sample.compaction.checks
        );
        if let Some((old_c, old_gen)) = rewrite {
            assert_eq!((p.checkpointed().csn, generation), (old_c, old_gen + 1));
            assert!(target > old_c);
            let next = p.indexed();
            hooks.release.notify_one();
            crate::api::CheckpointTracker::await_checkpointed(&table, next)
                .await
                .unwrap();
            observed = true;
            break;
        }
        if turn == 2 && explicit {
            assert!(target > p.checkpointed().csn && sample.compaction.checks == 0);
            hooks.release.notify_one();
            observed = true;
            break;
        }
        // Keep a checkpoint due past the packing threshold. Only a drained
        // checkpoint may yield to automatic selection.
        if turn <= advancing {
            assert!(target > p.checkpointed().csn);
            assert_eq!(sample.compaction.checks, 0);
        } else {
            assert_eq!(target, p.checkpointed().csn);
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
        }
        if turn != advancing {
            let next = keys.last().unwrap() + 1;
            let pair = [next, next + 1];
            let r = table
                .put(batch(pair.to_vec()))
                .await
                .unwrap()
                .commit_point();
            table.await_indexed(r).await.unwrap();
            keys.extend(pair);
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
        "no automatic merge and subsequent checkpoint within eight uploads"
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
async fn ordinary_checkpoints_preempt_selection_until_drained() {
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
    crate::api::CheckpointTracker::await_checkpointed(&table, put.commit_point())
        .await
        .unwrap();
    let keys = batch(vec![2]).records.project(&[0]).unwrap();
    let deleted = table
        .try_submit_delete(Delete {
            keys,
            timeout: None,
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    crate::api::CheckpointTracker::await_checkpointed(&table, deleted.commit_point())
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_window_excludes_outside_checkpoints_and_checks() {
    use crate::api::CheckpointTracker;
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.checkpoint.interval = Duration::ZERO;
    config.checkpoint.trigger_bytes = u64::MAX;
    config.compaction.enabled = true;
    config.compaction.interval = Duration::from_secs(60);
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "events").await;

    let first = table.put(batch(vec![1])).await.unwrap().commit_point();
    table.await_indexed(first.clone()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let pre = table.request_compaction().unwrap().wait().await.unwrap();
    assert!(pre.publication.is_none());
    assert!(table.maintenance_sample().compaction.checks >= 1);
    assert!(table.watermarks().unwrap().checkpointed().csn >= first.csn);
    assert!(table.maintenance_sample().base_files >= 1);

    let (idle_start, idle_start_checks) = table.start_install_window();
    let (idle, idle_end) = table.finish_install_window();
    assert!(idle_start.checkpoint >= 1);
    assert!(idle_start.files >= 1);
    assert!(idle_start_checks >= 1);
    assert_eq!(idle_end.checkpoint, idle_start.checkpoint);
    assert_eq!((idle.checks(), idle.rewrites, idle.merges), (0, 0, 0));

    let (start, start_checks) = table.start_install_window();
    let second = table
        .put(batch(vec![2, 3, 4]))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(second.clone()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let during = table.request_compaction().unwrap().wait().await.unwrap();
    assert!(during.publication.is_none());
    assert!(table.maintenance_sample().compaction.checks > start_checks);
    assert!(
        CheckpointTracker::await_checkpointed(&table, second)
            .await
            .is_ok()
    );

    let (in_window, end) = table.finish_install_window();
    let recorded_checks = in_window.checks();
    assert!(end.checkpoint > start.checkpoint);
    assert!(recorded_checks >= 1);
    assert_eq!(
        in_window.end_checks,
        in_window.start_checks + recorded_checks
    );

    let third = table
        .put(batch(vec![5, 6, 7, 8, 9, 10]))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(third.clone()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let post = table.request_compaction().unwrap().wait().await.unwrap();
    assert!(post.publication.is_none());
    assert!(table.maintenance_sample().compaction.checks > in_window.end_checks);
    assert!(table.watermarks().unwrap().checkpointed().csn >= third.csn);
    assert_eq!(in_window.checks(), recorded_checks);

    assert!(db.close().await.unwrap().unresolved_operation.is_none());
}
