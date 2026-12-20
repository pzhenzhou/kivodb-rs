use std::sync::mpsc;
use std::time::Duration;

use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::task;

use super::*;
use crate::common::identity::CommitSeq;
use crate::wal::tests::{config, definition, result_only};
fn id(name: &str) -> TableHistory {
    TableHistory {
        table_id: name.into(),
        history_id: "epoch".into(),
    }
}
fn group(name: &str, csn: CommitSeq) -> AppendGroup {
    AppendGroup {
        identity: id(name),
        records: vec![result_only(csn, 1)],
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
fn recover(store: &WalStore, name: &str) -> Vec<CommitRecord> {
    let mut reader = store
        .recover(RecoveryBaseline {
            checkpoint: CommitPoint {
                history: id(name),
                csn: 0,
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
fn sync_failure_fails_executor_and_never_resumes_queued_writes() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap(); let (store, config) = setup(&dir);
        let executor = WalExecutor::new(store.clone(), &WriteConfig { wal_workers: 1, ..WriteConfig::default() }).unwrap();
        let fault = store.sync_fault(&id("a")); fault.arm(true);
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
        limits.sync_concurrency = 2;
        assert_eq!(WalExecutionLimits::derive(&limits, &WriteConfig { wal_workers: 4, ..Default::default() }).unwrap().physical_workers, 1);
        limits.sync_concurrency = 5;
        assert_eq!(WalExecutionLimits::derive(&limits, &WriteConfig { wal_workers: 2, ..Default::default() }).unwrap().physical_workers, 2);
        limits.sync_concurrency = 1;
        assert!(WalExecutionLimits::derive(&limits, &WriteConfig::default()).is_err());

        assert!(matches!(charge(&group("a",1),&limits), Err(WalError::ResourceExhausted { .. })));
    });
}

#[test]
fn returned_unknown_write_keeps_original_result_for_recovery() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let (store, config) = setup(&dir);
        store.fail_next_write(&id("a"));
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
                first_csn: 1,
                last_csn: 1,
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

fn encoded(name: &str, payload_bytes: usize, config: &WalConfig) -> EncodedPut {
    let value = vec![7_u8; payload_bytes];
    let batch = arrow_array::RecordBatch::try_from_iter([(
        "value",
        Arc::new(arrow_array::BinaryArray::from(vec![value.as_slice()])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    PutPayload::new(
        id(name),
        1,
        "operation".into(),
        [9; 32],
        vec![Mutation {
            primary_key: vec![1],
            kind: MutationKind::Put,
            payload_row: Some(0),
        }],
        batch,
        config,
    )
    .unwrap()
    .finalize(OperationResult {
        status: OperationStatus::Succeeded,
        csn: 1,
        observed_checkpoint: 0,
        affected_rows: 1,
    })
    .unwrap()
}

#[test]
fn encoded_fifo_does_not_let_small_groups_pass_waiting_large_group() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let (store, config) = setup(&dir);
        for number in 0..8 {
            store
                .create_history(id(&format!("small-{number}")), definition(1))
                .unwrap();
        }
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        let pressure = executor
            .resources
            .reserve(
                &mut executor.resources.lock(),
                vec![crate::resources::Claim::global(
                    "WAL bytes",
                    config.max_buffer_bytes - 32_768,
                    config.max_buffer_bytes,
                )],
                "test pressure",
            )
            .unwrap();
        let big_started = Arc::new(AtomicBool::new(false));
        let big = {
            let e = executor.clone();
            let started = big_started.clone();
            let record = encoded("a", 65_536, &config);
            tokio::spawn(async move {
                e.submit_encoded(vec![record], &[started])
                    .await
                    .unwrap()
                    .wait()
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while executor.control.encoded_waiters.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut small = Vec::new();
        let mut flags = Vec::new();
        for number in 0..8 {
            let name = format!("small-{number}");
            let e = executor.clone();
            let before = big_started.clone();
            let flag = Arc::new(AtomicBool::new(false));
            flags.push(flag.clone());
            let record = encoded(&name, 8, &config);
            small.push(tokio::spawn(async move {
                let observer = e.submit_encoded(vec![record], &[flag]).await.unwrap();
                assert!(before.load(Ordering::Acquire));
                observer.wait().await.unwrap();
            }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!big_started.load(Ordering::Acquire));
        assert!(flags.iter().all(|f| !f.load(Ordering::Acquire)));
        drop(pressure);
        executor
            .control
            .capacity_changed
            .send_modify(|n| *n = n.wrapping_add(1));
        big.await.unwrap().unwrap();
        for task in small {
            task.await.unwrap();
        }
        executor.close().await.unwrap();
        assert_eq!(executor.resources.used("WAL bytes"), 0);
    });
}

// A single blocking slot is held until both CPU phases have completed. This
// distinguishes worker execution from the blocking lane without timing claims.
#[test]
fn encoding_completes_while_blocking_pool_is_occupied() {
    let runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = setup(&directory);
        let executor = WalExecutor::new(store, &WriteConfig::default()).unwrap();
        let (release, blocked) = mpsc::channel::<()>();
        let (entered, entry) = oneshot::channel();
        let blocking = task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = blocked.recv();
        });
        entry.await.unwrap();
        let observer = executor.submit(group("a", 1)).unwrap();
        ready(&executor, 1).await;
        assert_eq!(executor.completed_phases(), (1, 1));
        drop(release);
        blocking.await.unwrap();
        observer.wait().await.unwrap();
        executor.close().await.unwrap();
    });
}
