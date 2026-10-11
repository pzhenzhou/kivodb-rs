use std::time::Duration;

use super::*;
use crate::wal::tests::{config, definition, fixtures, result_only};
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
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
async fn ready(executor: &WalExecutor, count: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while executor.completed_phases().1 < count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn setup(dir: &tempfile::TempDir) -> (Arc<WalStore>, WalConfig) {
    let mut config = config(dir);
    config.max_buffer_bytes = 512 << 20;
    let store = Arc::new(WalStore::initialize(config.clone(), "db".into()).unwrap());
    for name in ["a", "b", "c"] {
        store.create_history(id(name), definition(1)).unwrap();
    }
    (store, config)
}
fn recover(store: &WalStore, name: &str) -> Vec<DecidedRecord> {
    let mut reader = store
        .recover(RecoveryBaseline {
            checkpoint: RevisionToken {
                identity: id(name),
                revision: 0,
            },
            manifest_generation: 1,
            schemas: vec![],
        })
        .unwrap();
    let mut records = Vec::new();
    while let Some(record) = reader.next().unwrap() {
        records.push(record);
    }
    store.finish_recovery(reader).unwrap();
    records
}
#[test]
fn actual_backend_sync_blocks_while_cpu_progresses_and_close_joins_canceled_observers() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap(); let (store, config) = setup(&dir);
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        let fault = store.sync_fault(); fault.arm(false);
        let a = executor.submit(group("a",1)).unwrap();
        let entered = fault.clone(); tokio::task::spawn_blocking(move || entered.wait()).await.unwrap();
        // This is in raft-engine's real Handle::sync, after a real file write.
        // No test operation lease is held and no fake backend supplies receipts.
        let b = executor.submit(AppendGroup { identity: id("b"), records: fixtures() }).unwrap();
        ready(&executor,2).await;
        assert!(matches!(executor.submit(group("a",2)), Err(WalError::Conflict { .. })));
        let c = executor.submit(group("c",1)).unwrap(); ready(&executor,3).await;
        assert!(executor.control.gate.lock().unwrap().bytes > 0);
        drop(b); // Accepted bytes and completion survive loss of their observer.
        let closer = executor.clone(); let close = tokio::spawn(async move { closer.close().await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while executor.control.gate.lock().unwrap().sender.is_some() { tokio::task::yield_now().await; }
        }).await.unwrap();
        assert!(!close.is_finished()); close.abort(); let _ = close.await;
        assert!(matches!(executor.submit(group("c",2)), Err(WalError::Closed)));
        fault.release();
        let a = a.wait().await.unwrap(); let c = c.wait().await.unwrap();
        assert_eq!(a.timings.physical_turn,1); assert_eq!(c.timings.physical_turn,3);
        assert!(a.timings.sync_calls > 0 && a.timings.written_bytes > 0);
        executor.close().await.unwrap();
        assert_eq!(executor.control.gate.lock().unwrap().bytes,0);
        let store = WalStore::open(config,"db".into()).unwrap();
        assert_eq!(recover(&store,"a"), vec![result_only(1,1)]);
        assert_eq!(recover(&store,"b"), fixtures());
        assert_eq!(recover(&store,"c"), vec![result_only(1,1)]); store.close().unwrap();
        println!("real_sync_overlap: A sync entered, B IPC/finalization complete, C ready; physical turns A=1 B=2 C=3; canceled observers drained; all original records recovered");
    });
}
#[test]
fn sync_failure_fails_executor_and_never_resumes_queued_writes() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap(); let (store, config) = setup(&dir);
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        let fault = store.sync_fault(); fault.arm(true);
        let a = executor.submit(group("a",1)).unwrap();
        let entered = fault.clone(); tokio::task::spawn_blocking(move || entered.wait()).await.unwrap();
        let b = executor.submit(group("b",1)).unwrap(); ready(&executor,2).await;
        fault.release();
        assert!(matches!(a.wait().await, Err(ExecutionError::WorkerFailed { .. })));
        assert!(matches!(b.wait().await, Err(ExecutionError::Append(AppendError::Rejected { source })) if matches!(*source, WalError::Failed)));
        assert!(executor.close().await.is_err());
        let store = WalStore::open(config,"db".into()).unwrap();
        assert!(recover(&store,"b").is_empty()); store.close().unwrap();
    });
}
#[test]
fn final_state_checks_and_budgets_reject_without_writing() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap(); let (store, config) = setup(&dir);
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        assert!(matches!(executor.submit(group("a",2)).unwrap().wait().await, Err(ExecutionError::Append(AppendError::Rejected { source })) if matches!(*source, WalError::RevisionMismatch { .. })));
        let mut bad = group("a",1); bad.records[0].schema_version = 2;
        assert!(matches!(executor.submit(bad).unwrap().wait().await, Err(ExecutionError::Append(AppendError::Rejected { .. }))));
        executor.submit(group("a",1)).unwrap().wait().await.unwrap();
        executor.close().await.unwrap();
        let store = Arc::new(WalStore::open(config,"db".into()).unwrap());
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        assert!(matches!(executor.submit(group("a",2)).unwrap().wait().await, Err(ExecutionError::Append(AppendError::Rejected { source })) if matches!(*source, WalError::RecoveryRequired { .. })));
        executor.close().await.unwrap();
        let mut limits = store.execution_config(); limits.max_buffer_bytes = limits.max_group_bytes * 6;
        assert!(WalExecutionLimits::derive(&limits,&WriteConfig::default()).is_err());
        limits.max_buffer_bytes += 1;
        assert!(matches!(charge(&group("a",1),&limits), Err(WalError::ResourceExhausted { .. })));
    });
}

#[test]
fn returned_unknown_write_keeps_original_result_for_recovery() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let (store, config) = setup(&dir);
        store.fail_next_write();
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        let record = crate::wal::ordered_tests::ordered_record(1, true);
        let error = executor
            .submit(AppendGroup {
                identity: id("a"),
                records: vec![record.clone()],
            })
            .unwrap()
            .wait()
            .await;
        assert!(matches!(
            error,
            Err(ExecutionError::Append(AppendError::OutcomeUnknown {
                first_revision: 1,
                last_revision: 1,
                ..
            }))
        ));
        assert!(matches!(
            executor.submit(group("a", 2)),
            Err(WalError::Failed)
        ));
        executor.close().await.unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        assert_eq!(recover(&store, "a"), vec![record]);
        store.close().unwrap();
    });
}
