use std::sync::Arc;
use std::time::Duration;

use super::tests::{config, definition, result_only};
use super::*;
use crate::common::config::WriteConfig;

fn id(name: &str) -> LogIdentity {
    LogIdentity {
        table_id: name.into(),
        history_epoch: "epoch".into(),
    }
}
fn group(name: &str, revision: u64) -> AppendGroup {
    AppendGroup {
        identity: id(name),
        records: vec![result_only(revision, 1)],
    }
}
async fn entered(fault: Arc<super::filesystem::SyncFault>) {
    tokio::task::spawn_blocking(move || fault.wait())
        .await
        .unwrap();
}
async fn finalized(executor: &WalExecutor, count: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while executor.completed_phases().1 < count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn setup() -> (
    tempfile::TempDir,
    Arc<WalStore>,
    crate::common::config::WalConfig,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.max_buffer_bytes = 1 << 30;
    let store = Arc::new(WalStore::initialize(cfg.clone(), "db".into()).unwrap());
    for name in ["a", "b", "c"] {
        store.create_history(id(name), definition(1)).unwrap();
    }
    (dir, store, cfg)
}
fn replay(store: &WalStore, name: &str) -> Vec<DecidedRecord> {
    let mut reader = store
        .recover(RecoveryBaseline {
            checkpoint: RevisionToken {
                identity: id(name),
                revision: 0,
            },
            manifest_generation: 0,
            schemas: vec![],
        })
        .unwrap();
    let mut result = Vec::new();
    while let Some(record) = reader.next().unwrap() {
        result.push(record);
    }
    store.finish_recovery(reader).unwrap();
    result
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_sync_does_not_block_another_history_and_close_owns_canceled_work() {
    let (_dir, store, cfg) = setup();
    let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
    let a_fault = store.sync_fault(&id("a"));
    a_fault.arm(false);
    let a = executor.submit(group("a", 1)).unwrap();
    entered(a_fault.clone()).await;
    assert!(matches!(
        executor.submit(group("a", 2)),
        Err(WalError::Conflict { .. })
    ));
    let observer = {
        let store = store.clone();
        tokio::task::spawn_blocking(move || store.observed_bytes(&id("a")))
    };
    let observed = tokio::time::timeout(Duration::from_secs(5), observer).await;
    if observed.is_err() {
        a_fault.release();
    }
    assert!(observed.unwrap().unwrap().unwrap() > 0);
    let b = executor.submit(group("b", 1)).unwrap();
    let b = tokio::time::timeout(Duration::from_secs(5), b.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.receipt.last_revision, 1);
    assert!(b.timings.sync_calls > 0);
    drop(a);
    let closing = {
        let e = executor.clone();
        tokio::spawn(async move { e.close().await })
    };
    tokio::task::yield_now().await;
    assert!(!closing.is_finished());
    closing.abort();
    let _ = closing.await;
    a_fault.release();
    executor.close().await.unwrap();
    let store = WalStore::open(cfg, "db".into()).unwrap();
    assert_eq!(replay(&store, "a"), vec![result_only(1, 1)]);
    assert_eq!(replay(&store, "b"), vec![result_only(1, 1)]);
    store.close().unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn physical_limit_and_reserved_maintenance_skip_a_busy_history() {
    let (_dir, store, _cfg) = setup();
    let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
    let fa = store.sync_fault(&id("a"));
    fa.arm(false);
    let fb = store.sync_fault(&id("b"));
    fb.arm(false);
    let fc = store.sync_fault(&id("c"));
    fc.arm(false);
    let a = executor.submit(group("a", 1)).unwrap();
    entered(fa.clone()).await;
    let b = executor.submit(group("b", 1)).unwrap();
    entered(fb.clone()).await;
    let c = executor.submit(group("c", 1)).unwrap();
    finalized(&executor, 3).await;
    assert!(!fc.entered(), "third sync exceeded two foreground slots");
    let pending = {
        let e = executor.clone();
        tokio::spawn(async move {
            e.reclaim_and_purge(ReclaimBoundary {
                safe_through: RevisionToken {
                    identity: id("a"),
                    revision: 0,
                },
            })
            .await
        })
    };
    // CREATE uses the maintenance lane, which must not wait for busy A.
    tokio::time::timeout(
        Duration::from_secs(5),
        executor.create_history(id("d"), definition(1)),
    )
    .await
    .unwrap()
    .unwrap();
    fa.release();
    a.wait().await.unwrap();
    entered(fc.clone()).await;
    fc.release();
    fb.release();
    b.wait().await.unwrap();
    c.wait().await.unwrap();
    pending.await.unwrap().unwrap();
    executor.close().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_mutations_cannot_bypass_executor_and_fatal_failure_drains_inflight_history() {
    let (_dir, store, cfg) = setup();
    let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
    assert!(matches!(
        store.create_history(id("z"), definition(1)),
        Err(WalError::Conflict { .. })
    ));
    assert!(matches!(
        store.purge(&id("a")),
        Err(WalError::Conflict { .. })
    ));
    assert!(
        matches!(store.append_group(group("a", 1)), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Conflict { .. }))
    );
    let fa = store.sync_fault(&id("a"));
    fa.arm(true);
    let fb = store.sync_fault(&id("b"));
    fb.arm(false);
    let a = executor.submit(group("a", 1)).unwrap();
    entered(fa.clone()).await;
    let b = executor.submit(group("b", 1)).unwrap();
    entered(fb.clone()).await;
    let c = executor.submit(group("c", 1)).unwrap();
    finalized(&executor, 3).await;
    fa.release();
    assert!(a.wait().await.is_err());
    fb.release();
    assert_eq!(b.wait().await.unwrap().receipt.last_revision, 1);
    assert!(c.wait().await.is_err());
    assert!(executor.close().await.is_err());
    let store = WalStore::open(cfg, "db".into()).unwrap();
    assert_eq!(replay(&store, "b"), vec![result_only(1, 1)]);
    assert!(replay(&store, "c").is_empty());
    store.close().unwrap();
}
#[test]
fn retired_backends_release_capacity_and_old_shared_layout_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.max_open_logs = 1;
    let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(id("a"), definition(1)).unwrap();
    assert!(matches!(
        store.create_history(id("b"), definition(1)),
        Err(WalError::ResourceExhausted { .. })
    ));
    store.retire_history(id("a")).unwrap();
    store.purge(&id("a")).unwrap();
    store.create_history(id("b"), definition(1)).unwrap();
    store.close().unwrap();
    let store = WalStore::open(cfg, "db".into()).unwrap();
    assert!(matches!(
        store.create_history(id("a"), definition(1)),
        Err(WalError::Conflict { .. })
    ));
    store.close().unwrap();
    let old = tempfile::tempdir().unwrap();
    let cfg = config(&old);
    let legacy = super::history::HistoryLog::initialize(cfg.clone(), "db".into()).unwrap();
    legacy.close().unwrap();
    assert!(matches!(
        WalStore::open(cfg, "db".into()),
        Err(WalError::UnsupportedVersion {
            format: "database layout",
            version: 1
        })
    ));
}

#[test]
fn database_failure_blocks_existing_recovery_cursors_for_other_histories() {
    let (_dir, store, cfg) = setup();
    store.append_group(group("a", 1)).unwrap();
    store.close().unwrap();
    let store = WalStore::open(cfg, "db".into()).unwrap();
    let baseline = |name| RecoveryBaseline {
        checkpoint: RevisionToken {
            identity: id(name),
            revision: 0,
        },
        manifest_generation: 0,
        schemas: vec![],
    };
    let mut a = store.recover(baseline("a")).unwrap();
    let mut b = store.recover(baseline("b")).unwrap();
    assert!(b.next().unwrap().is_none());
    store.fail_executor();
    assert!(matches!(a.next(), Err(WalError::Failed)));
    assert!(matches!(store.finish_recovery(b), Err(WalError::Failed)));
    store.close().unwrap();
    assert!(matches!(a.next(), Err(WalError::Closed)));
}

#[test]
fn history_publication_crash_child() {
    let Ok(root) = std::env::var("KIVO_HISTORY_CHILD") else {
        return;
    };
    let cfg = crate::common::config::WalConfig {
        dir: root,
        ..Default::default()
    };
    let store = WalStore::open(cfg, "db".into()).unwrap();
    store.create_history(id("new"), definition(1)).unwrap();
    panic!("publication crashpoint not reached");
}

#[test]
fn directory_publication_restarts_before_and_after_atomic_rename() {
    for point in ["before_history_publish", "after_history_publish"] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(&dir);
        let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
        store.close().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "wal::concurrency_tests::history_publication_crash_child",
            ])
            .env("KIVO_HISTORY_CHILD", &cfg.dir)
            .env("KIVO_RECOVERY_CRASH", point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86));
        let store = WalStore::open(cfg, "db".into()).unwrap();
        assert_eq!(
            store.histories().unwrap().len(),
            usize::from(point == "after_history_publish")
        );
        if point == "after_history_publish" {
            assert!(replay(&store, "new").is_empty());
        }
        store.create_history(id("new"), definition(1)).unwrap();
        store.append_group(group("new", 1)).unwrap();
        store.close().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_drains_an_accepted_group_waiting_for_physical_capacity() {
    let (_dir, store, _cfg) = setup();
    let executor = WalExecutor::new(
        store.clone(),
        &WriteConfig {
            wal_workers: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let fault = store.sync_fault(&id("a"));
    fault.arm(false);
    let a = executor.submit(group("a", 1)).unwrap();
    entered(fault.clone()).await;
    let b = executor.submit(group("b", 1)).unwrap();
    finalized(&executor, 2).await;
    let retirement = {
        let e = executor.clone();
        tokio::spawn(async move { e.retire_and_purge(id("b")).await })
    };
    // B's accepted guard keeps its backend alive. Retirement must not close it
    // while holding the maintenance lane and waiting for that guard to release.
    tokio::task::yield_now().await;
    assert!(!retirement.is_finished());
    tokio::time::timeout(
        Duration::from_secs(5),
        executor.create_history(id("d"), definition(1)),
    )
    .await
    .unwrap()
    .unwrap();
    fault.release();
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), retirement)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        store
            .histories()
            .unwrap()
            .iter()
            .any(|h| h.identity == id("b") && h.retired)
    );
    executor.close().await.unwrap();
}

#[test]
fn equal_file_positions_keep_reads_and_purge_rewrites_isolated_by_history() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.segment_bytes = 1 << 20;
    cfg.max_record_bytes = 512 << 10;
    cfg.max_group_bytes = 512 << 10;
    let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
    let mut expected = Vec::new();
    // Equal identity lengths, schema, and payload lengths produce matching
    // physical positions in independent backends, but different record bytes.
    for name in ["a", "b"] {
        store.create_history(id(name), definition(1)).unwrap();
        let mut records = Vec::new();
        for revision in 1..=16 {
            let mut record = super::tests::fixtures().remove(0);
            record.revision = revision;
            if let RecordBody::Data {
                operation_id,
                result,
                payload,
                ..
            } = &mut record.body
            {
                *operation_id = format!("{name}-{revision}");
                result.revision = revision;
                *payload = Some(
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)])),
                        vec![Arc::new(StringArray::from(vec![
                            name.repeat(128 << 10),
                            name.repeat(128 << 10),
                        ]))],
                    )
                    .unwrap(),
                );
            }
            store
                .append_group(AppendGroup {
                    identity: id(name),
                    records: vec![record.clone()],
                })
                .unwrap();
            records.push(record);
        }
        expected.push(records);
    }
    store.close().unwrap();
    let store = WalStore::open(cfg.clone(), "db".into()).unwrap();
    for (index, name) in ["a", "b"].into_iter().enumerate() {
        assert_eq!(replay(&store, name), expected[index]);
    }
    // These calls share their caller thread, never the dependency's cache lane.
    for name in ["a", "b", "a", "b"] {
        store.purge(&id(name)).unwrap();
    }
    store.close().unwrap();
    let store = WalStore::open(cfg, "db".into()).unwrap();
    for (index, name) in ["a", "b"].into_iter().enumerate() {
        assert_eq!(replay(&store, name), expected[index]);
    }
    store.close().unwrap();
}
