//! Admission ordering, ownership, and release interleavings.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use arrow_array::Int64Array;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::physical_plan;
use futures_util::poll;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::api::{IndexTracker, QueryState, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::DropOptions;
use crate::common::config::QueryConfig;
use crate::domain::error::EngineError;
use crate::query::tests::{Hold, QueryMemory, Registering, Registration, Registry};
use crate::write::analytics_checkpoint_tests::availability;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::{self, Memory};
use crate::write::{WriteTable, maintenance_tests, query_tests, tests};

fn register(
    memory: &QueryMemory,
    registry: &Arc<Registry>,
    table: &WriteTable,
    limit: u64,
) -> Arc<Registration> {
    let id = registry.next_id();
    registry
        .register(
            id,
            Registering {
                table: table.identity().clone(),
                visibility: Visibility::Indexed,
                memory: memory.view(id.to_string(), limit),
                metrics: Arc::default(),
            },
        )
        .unwrap()
}

fn hold(memory: &QueryMemory) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, entry) = oneshot::channel();
    let (release, released) = oneshot::channel();
    memory.hold(Hold {
        entered,
        release: released,
    });
    (entry, release)
}

// A barrier fixes the operation order. This bounded cooperative drain only
// observes the already scheduled blocking destructor; it does not order work.
pub(super) async fn released_readers(table: &WriteTable, expected: usize) {
    for _ in 0..100_000 {
        if query_tests::readers(table) == expected {
            return;
        }
        tokio::task::yield_now().await;
    }
}

async fn drained(memory: &QueryMemory, registry: &Registry, table: &WriteTable) {
    released_readers(table, 0).await;
    assert!(registry.list().unwrap().is_empty());
    assert_eq!(memory.reserved(), 0);
    assert_eq!(
        table
            .inner
            .service
            .queries
            .spill_progress()
            .active_files_count,
        0
    );
    assert_eq!(query_tests::readers(table), 0);
}

// Current-thread polling fixes the order of each admission attempt. Snapshot
// destruction still runs on Tokio's blocking pool, so wait for its reader count.
#[tokio::test]
async fn t9_fifo_and_release_between_check_and_wait() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "fifo").await;
    table.inner.publication.lock().unwrap().index.pause = Some("admission".into());
    table.put(tests::batch(vec![1, 2])).await.unwrap();
    let snapshot = table.capture(Visibility::RealTime).unwrap();
    let minimum = QueryConfig::default().operator_min_bytes;
    let large = snapshot.increment().unwrap().grant_bytes().unwrap() + minimum;
    drop(snapshot);
    let config = QueryConfig {
        memory_bytes: large + minimum,
        max_query_memory_bytes: large + minimum,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    let first = register(&memory, &registry, &table, config.memory_bytes);
    let first_grant = memory
        .admit(first.memory(), &first, 1, || {
            table.capture(Visibility::Indexed)
        })
        .await
        .unwrap();
    let pool: Arc<dyn MemoryPool> = first.memory().clone();
    let extra = MemoryConsumer::new("running work").register(&pool);
    extra.try_grow((large - minimum) as usize).unwrap();
    let second = register(&memory, &registry, &table, config.memory_bytes);
    let third = register(&memory, &registry, &table, minimum);
    let (entered, release) = hold(&memory);
    let mut second_wait = Box::pin(memory.admit(second.memory(), &second, 1, || {
        table.capture(Visibility::RealTime)
    }));
    let mut third_wait = Box::pin(memory.admit(third.memory(), &third, 1, || {
        table.capture(Visibility::Indexed)
    }));
    assert!(poll!(&mut second_wait).is_pending());
    entered.await.unwrap();
    assert!(
        poll!(&mut third_wait).is_pending(),
        "FIFO: smaller third query cannot overtake the head"
    );
    assert_eq!(
        registry
            .list()
            .unwrap()
            .into_iter()
            .find(|entry| entry.id == third.id())
            .unwrap()
            .state,
        QueryState::Queued
    );
    released_readers(&table, 1).await;
    assert_eq!(query_tests::readers(&table), 1);
    drop((extra, first_grant, first));
    // The release occurs after try_grow failed, but before notified is awaited.
    release.send(()).unwrap();
    let Poll::Ready(Ok(second_grant)) = poll!(&mut second_wait) else {
        panic!("enabled notification must admit the second query")
    };
    drop(second_grant);
    let Poll::Ready(Ok(third_grant)) = poll!(&mut third_wait) else {
        panic!("third follows second")
    };
    drop(third_grant);
    drop((second_wait, third_wait));
    drop((second, third));
    drained(&memory, &registry, &table).await;
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}

#[tokio::test]
async fn t10_queue_bounds_and_no_snapshot_for_token_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "bounds").await;
    let minimum = QueryConfig::default().operator_min_bytes;
    let config = QueryConfig {
        memory_bytes: minimum,
        max_query_memory_bytes: minimum,
        queue_limit: 1,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    let first = register(&memory, &registry, &table, minimum);
    let grant = memory
        .admit(first.memory(), &first, 1, || {
            table.capture(Visibility::Indexed)
        })
        .await
        .unwrap();
    let second = register(&memory, &registry, &table, minimum);
    let third = register(&memory, &registry, &table, minimum);
    let small = register(&memory, &registry, &table, minimum - 1);
    {
        let second_wait = memory.admit(second.memory(), &second, 1, || {
            table.capture(Visibility::Indexed)
        });
        let third_wait = memory.admit(third.memory(), &third, 1, || {
            table.capture(Visibility::Indexed)
        });
        tokio::pin!(second_wait, third_wait);
        assert!(poll!(&mut second_wait).is_pending());
        assert!(poll!(&mut third_wait).is_pending());
        released_readers(&table, 1).await;
        assert_eq!(
            query_tests::readers(&table),
            1,
            "token waiters do not capture snapshots"
        );
        assert_eq!(second.memory().reserved() + third.memory().reserved(), 0);
        let error = memory
            .admit(small.memory(), &small, 1, || {
                panic!("impossible minimum cannot capture")
            })
            .await
            .err()
            .unwrap();
        assert!(matches!(
            error,
            EngineError::ResourceExhausted {
                resource: "query memory grant"
            }
        ));
    }
    drop((grant, first, second, third, small));
    drained(&memory, &registry, &table).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn t11_cancel_seal_capture_error_and_unwind_release_queue() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "cancel_queue").await;
    let minimum = QueryConfig::default().operator_min_bytes;
    let config = QueryConfig {
        memory_bytes: minimum,
        max_query_memory_bytes: minimum,
        queue_limit: 1,
        ..Default::default()
    };
    for seal in [false, true] {
        let memory = QueryMemory::new(&config).unwrap();
        let registry = Arc::new(Registry::default());
        let first = register(&memory, &registry, &table, minimum);
        let grant = memory
            .admit(first.memory(), &first, 1, || {
                table.capture(Visibility::Indexed)
            })
            .await
            .unwrap();
        let second = register(&memory, &registry, &table, minimum);
        let third = register(&memory, &registry, &table, minimum);
        {
            let second_wait = memory.admit(second.memory(), &second, 1, || {
                table.capture(Visibility::Indexed)
            });
            let third_wait = memory.admit(third.memory(), &third, 1, || {
                table.capture(Visibility::Indexed)
            });
            tokio::pin!(second_wait, third_wait);
            assert!(poll!(&mut second_wait).is_pending());
            assert!(poll!(&mut third_wait).is_pending());
            if seal {
                registry.seal();
            } else {
                second.cancel();
                third.cancel();
            }
            let Poll::Ready(Err(error)) = poll!(&mut second_wait) else {
                panic!("head must respond to cancellation or seal")
            };
            assert!(matches!(
                (seal, error),
                (true, EngineError::Closed) | (false, EngineError::Cancelled)
            ));
            let Poll::Ready(Err(error)) = poll!(&mut third_wait) else {
                panic!("token waiter must respond to cancellation or seal")
            };
            assert!(matches!(
                (seal, error),
                (true, EngineError::Closed) | (false, EngineError::Cancelled)
            ));
        }
        drop((grant, first, second, third));
        drained(&memory, &registry, &table).await;
    }
    let memory = Arc::new(QueryMemory::new(&config).unwrap());
    let registry = Arc::new(Registry::default());
    let registration = register(&memory, &registry, &table, minimum);
    for error in [
        EngineError::Dropped,
        EngineError::DropPending {
            operation: "drop".into(),
        },
    ] {
        assert!(
            memory
                .admit(registration.memory(), &registration, 1, || Err(
                    error.clone()
                ))
                .await
                .is_err()
        );
    }
    let task = tokio::spawn({
        let memory = memory.clone();
        let registration = registration.clone();
        async move {
            let _ = memory
                .admit(registration.memory(), &registration, 1, || {
                    panic!("capture unwind probe")
                })
                .await;
        }
    });
    assert!(task.await.unwrap_err().is_panic());
    let grant = memory
        .admit(registration.memory(), &registration, 1, || {
            table.capture(Visibility::Indexed)
        })
        .await
        .unwrap();
    drop((grant, registration));
    drained(&memory, &registry, &table).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn t12_recaptures_after_write_and_does_not_lose_release() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "recapture").await;
    // Leave the minimum available but make the first delta grant larger, so
    // admission really captures and fails before the recapture under test.
    table.inner.publication.lock().unwrap().index.pause = Some("recapture".into());
    table.put(tests::batch(vec![7])).await.unwrap();
    let minimum = QueryConfig::default().operator_min_bytes;
    let config = QueryConfig {
        memory_bytes: 2 * minimum,
        max_query_memory_bytes: 2 * minimum,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    let blocker = memory.view("running".into(), minimum);
    let pool: Arc<dyn MemoryPool> = blocker.clone();
    let reservation = MemoryConsumer::new("running").register(&pool);
    reservation.try_grow(minimum as usize).unwrap();
    let registration = register(&memory, &registry, &table, 2 * minimum);
    let (entered, release) = hold(&memory);
    let mut waiting = Box::pin(memory.admit(registration.memory(), &registration, 1, || {
        table.capture(Visibility::RealTime)
    }));
    assert!(poll!(&mut waiting).is_pending());
    entered.await.unwrap();
    released_readers(&table, 0).await;
    let waiting_readers = query_tests::readers(&table);
    eprintln!("T12 waiting_readers={waiting_readers}");
    let expected = vec![7, 8, 9];
    let token = table.put(tests::batch(vec![8, 9])).await.unwrap();
    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    table.await_indexed(token.commit_point()).await.unwrap();
    drop(reservation);
    release.send(()).unwrap();
    let Poll::Ready(Ok((snapshot, grant))) = poll!(&mut waiting) else {
        panic!("release before wait must not be lost")
    };
    let snapshot = snapshot
        .resolve(
            &Handle::current(),
            &table.inner.service.config.write,
            || false,
        )
        .await
        .unwrap();
    let plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    let batches = physical_plan::collect(plan, Arc::new(TaskContext::default()))
        .await
        .unwrap();
    let mut actual: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(
        actual, expected,
        "admission must capture the new Q after waking"
    );
    assert_eq!(
        waiting_readers, 0,
        "failed reservation releases the first snapshot"
    );
    drop(waiting);
    drop((batches, grant, registration));
    drained(&memory, &registry, &table).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn t11_public_cancel_close_and_drop_drain_waiters() {
    for action in ["cancel", "abandon", "close", "drop"] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        config.query.memory_bytes = config.query.operator_min_bytes;
        config.query.max_query_memory_bytes = config.query.operator_min_bytes;
        let db = crate::database::Database::initialize(
            Arc::new(Memory::default()),
            config,
            "lifecycle".into(),
        )
        .await
        .unwrap();
        let table = availability::create(&db, "lifecycle").await;
        let other = availability::create(&db, "other").await;
        let (entered, release_first) = super::hold(&table);
        let first = tokio::spawn({
            let table = table.clone();
            async move { table.query(super::indexed("SELECT 1")).await }
        });
        entered.await.unwrap();
        let (entered, release_second) = hold(table.inner.service.queries.memory());
        let second = tokio::spawn({
            let table = table.clone();
            async move { table.query(super::indexed("SELECT 1")).await }
        });
        entered.await.unwrap();
        released_readers(&table, 1).await;
        assert_eq!(query_tests::readers(&table), 1);
        let queued = db
            .queries()
            .unwrap()
            .into_iter()
            .find(|query| query.state == QueryState::Queued)
            .unwrap();
        match action {
            "cancel" => {
                let third = tokio::spawn({
                    let table = table.clone();
                    async move { table.query(super::indexed("SELECT 1")).await }
                });
                db.cancel_query(queued.id).unwrap();
                release_second.send(()).unwrap();
                assert!(matches!(second.await.unwrap(), Err(EngineError::Cancelled)));
                release_first.send(()).unwrap();
                let mut cursor = first.await.unwrap().unwrap();
                while cursor.next().await.unwrap().is_some() {}
                drop(cursor);
                let mut cursor = third.await.unwrap().unwrap();
                assert_eq!(
                    cursor.next().await.unwrap().unwrap().num_rows(),
                    1,
                    "third query runs after cancellation"
                );
                assert!(cursor.next().await.unwrap().is_none());
                drop(cursor);
                db.close().await.unwrap();
            }
            "abandon" => {
                second.abort();
                assert!(second.await.err().unwrap().is_cancelled());
                let _ = release_second.send(());
                tests::until(|| db.queries().unwrap().len() == 1).await;
                assert_eq!(query_tests::readers(&table), 1);
                release_first.send(()).unwrap();
                drop(first.await.unwrap().unwrap());
                db.close().await.unwrap();
            }
            "close" => {
                let closing = tokio::spawn({
                    let db = db.clone();
                    async move { db.close().await }
                });
                release_second.send(()).unwrap();
                assert!(matches!(second.await.unwrap(), Err(EngineError::Closed)));
                assert!(!closing.is_finished(), "Close retains the running query");
                release_first.send(()).unwrap();
                let mut cursor = first.await.unwrap().unwrap();
                assert_eq!(cursor.next().await.unwrap().unwrap().num_rows(), 1);
                assert!(cursor.next().await.unwrap().is_none());
                drop(cursor);
                closing.await.unwrap().unwrap();
            }
            "drop" => {
                let dropping = tokio::spawn({
                    let db = db.clone();
                    async move {
                        db.catalog()
                            .drop_table(
                                "lifecycle",
                                DropOptions {
                                    operation_id: "drop-queued".into(),
                                    if_exists: false,
                                },
                            )
                            .await
                    }
                });
                loop {
                    if table.inner.gate.lock().unwrap().drop_pending.is_some() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let _ = release_second.send(());
                assert!(matches!(
                    second.await.unwrap(),
                    Err(EngineError::Dropped | EngineError::DropPending { .. })
                ));
                release_first.send(()).unwrap();
                let mut cursor = first.await.unwrap().unwrap();
                while cursor.next().await.unwrap().is_some() {}
                drop(cursor);
                dropping.await.unwrap().unwrap();
                let mut cursor = other.query(super::indexed("SELECT 1")).await.unwrap();
                assert_eq!(cursor.next().await.unwrap().unwrap().num_rows(), 1);
                assert!(cursor.next().await.unwrap().is_none());
                drop(cursor);
                db.close().await.unwrap();
            }
            _ => unreachable!(),
        }
        released_readers(&table, 0).await;
        assert_eq!(query_tests::readers(&table), 0);
        assert!(db.queries().unwrap().is_empty());
        assert_eq!(table.inner.service.queries.memory().reserved(), 0);
        assert_eq!(
            table
                .inner
                .service
                .queries
                .spill_progress()
                .active_files_count,
            0
        );
    }
}

#[tokio::test(start_paused = true)]
async fn t11_cancelled_head_releases_third_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "cancel_head").await;
    let minimum = QueryConfig::default().operator_min_bytes;
    let config = QueryConfig {
        memory_bytes: minimum,
        max_query_memory_bytes: minimum,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    let first = register(&memory, &registry, &table, minimum);
    let first_grant = memory
        .admit(first.memory(), &first, 1, || {
            table.capture(Visibility::Indexed)
        })
        .await
        .unwrap();
    let second = register(&memory, &registry, &table, minimum);
    let third = register(&memory, &registry, &table, minimum);
    {
        let second_wait = memory.admit(second.memory(), &second, 1, || {
            table.capture(Visibility::Indexed)
        });
        let third_wait = memory.admit(third.memory(), &third, 1, || {
            table.capture(Visibility::Indexed)
        });
        tokio::pin!(second_wait, third_wait);
        assert!(poll!(&mut second_wait).is_pending());
        assert!(poll!(&mut third_wait).is_pending());
        second.cancel();
        let cancelled = poll!(&mut second_wait);
        drop(first_grant);
        let Poll::Ready(Ok(third_grant)) = poll!(&mut third_wait) else {
            panic!("third query must pass the barrier after head cancellation")
        };
        assert!(matches!(
            cancelled,
            Poll::Ready(Err(EngineError::Cancelled))
        ));
        drop(third_grant);
    }
    drop((first, second, third));
    drained(&memory, &registry, &table).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn t10_delta_grant_above_pool_is_rejected_without_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "grant_pool").await;
    table.inner.publication.lock().unwrap().index.pause = Some("grant bound".into());
    table.put(tests::batch(vec![1, 2])).await.unwrap();
    let snapshot = table.capture(Visibility::RealTime).unwrap();
    let minimum = QueryConfig::default().operator_min_bytes;
    let grant = minimum + snapshot.increment().unwrap().grant_bytes().unwrap();
    drop(snapshot);
    let config = QueryConfig {
        memory_bytes: minimum,
        max_query_memory_bytes: minimum,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    // The direct view isolates the global-pool bound from the smaller M_q bound.
    let registration = register(&memory, &registry, &table, grant);
    {
        let waiting = memory.admit(registration.memory(), &registration, 1, || {
            table.capture(Visibility::RealTime)
        });
        tokio::pin!(waiting);
        assert!(matches!(
            poll!(&mut waiting),
            Poll::Ready(Err(EngineError::ResourceExhausted {
                resource: "query memory grant"
            }))
        ));
    }
    drop(registration);
    drained(&memory, &registry, &table).await;
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}

#[tokio::test]
async fn admission_small_shrinks_do_not_recapture_below_minimum() {
    const SHRINKS: usize = 32;
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "small_shrinks").await;
    let expected = vec![11, 12, 13];
    let token = table.put(tests::batch(expected.clone())).await.unwrap();
    table.await_indexed(token.commit_point()).await.unwrap();
    let minimum = QueryConfig::default().operator_min_bytes;
    let config = QueryConfig {
        memory_bytes: 2 * minimum,
        max_query_memory_bytes: 2 * minimum,
        ..Default::default()
    };
    let memory = QueryMemory::new(&config).unwrap();
    let registry = Arc::new(Registry::default());
    let first = register(&memory, &registry, &table, config.memory_bytes);
    let first_grant = memory
        .admit(first.memory(), &first, 1, || {
            table.capture(Visibility::Indexed)
        })
        .await
        .unwrap();
    let pool: Arc<dyn MemoryPool> = first.memory().clone();
    let batches = MemoryConsumer::new("running batches").register(&pool);
    batches.try_grow(minimum as usize).unwrap();
    let head = register(&memory, &registry, &table, config.memory_bytes);
    let captures = AtomicUsize::new(0);
    let (entered, mut release) = hold(&memory);
    let mut waiting = Box::pin(memory.admit(head.memory(), &head, 1, || {
        captures.fetch_add(1, Ordering::Relaxed);
        table.capture(Visibility::Indexed)
    }));
    assert!(poll!(&mut waiting).is_pending());
    entered.await.unwrap();
    let before = captures.load(Ordering::Relaxed);
    for step in 1..=SHRINKS {
        let (entered, next_release) = hold(&memory);
        // Each notification occurs after enable/check but before awaiting it.
        // The next barrier proves that this distinct wake was processed.
        batches.shrink(1);
        release.send(()).unwrap();
        assert!(poll!(&mut waiting).is_pending());
        entered.await.unwrap();
        assert_eq!(memory.reserved(), config.memory_bytes as usize - step);
        assert!((step as u64) < minimum);
        assert_eq!(
            captures.load(Ordering::Relaxed),
            before,
            "small shrinks below the minimum must not add captures (wake {step})"
        );
        release = next_release;
    }
    assert_eq!(before, 0, "a full pool cannot admit any grant");
    drop(batches);
    release.send(()).unwrap();
    let Poll::Ready(Ok((snapshot, grant))) = poll!(&mut waiting) else {
        panic!("the head must proceed when the minimum becomes available")
    };
    assert_eq!(captures.load(Ordering::Relaxed), 1);
    eprintln!("ADMISSION shrinks={SHRINKS} waiting_captures={before} admitted_captures=1");
    drop(waiting);
    drop((first_grant, first));
    let plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    let batches = physical_plan::collect(plan, Arc::new(TaskContext::default()))
        .await
        .unwrap();
    let mut actual: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(actual, expected);
    drop((batches, grant, head));
    drained(&memory, &registry, &table).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn stateful_query_is_budgeted_before_snapshot_or_object_reads() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = publication_tests::configured(&dir);
    config.threads.total = 7;
    config.threads.read_ratio = 1.0;
    assert!(config.threads.groups().unwrap().read > 1);
    let minimum = config.query.operator_min_bytes;
    let db = Database::initialize(objects.clone(), config, "budget".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "budget").await;
    let put = table.put(tests::batch(vec![1, 2, 3])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let sql = "SELECT id,count(*) AS n FROM budget GROUP BY id ORDER BY n,id";
    let mut request = super::indexed(sql);
    request.memory_bytes = Some(minimum);
    objects.ranges.lock().unwrap().requests.clear();
    assert!(matches!(
        table.query(request).await,
        Err(EngineError::ResourceExhausted {
            resource: "query memory grant"
        })
    ));
    assert!(objects.ranges.lock().unwrap().requests.is_empty());
    assert_eq!(query_tests::readers(&table), 0);
    let mut cursor = table.query(super::indexed(sql)).await.unwrap();
    let mut count = 0;
    while let Some(batch) = cursor.next().await.unwrap() {
        count += batch.num_rows();
    }
    assert_eq!(count, 3);
    drop(cursor);
    db.close().await.unwrap();
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planning_queue_bounds_and_abandoned_future() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.threads.total = 6;
    config.threads.read_ratio = 0.75;
    config.query.queue_limit = 4;
    assert_eq!(config.threads.groups().unwrap().read, 2);
    let objects = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(objects.clone(), config, "planning".into())
        .await
        .unwrap();
    let table = availability::create(&db, "planning").await;
    let service = &table.inner.service.queries;
    let reads = objects.reads.lock().unwrap().len();
    let ranges = objects.ranges.lock().unwrap().requests.len();
    let mut entered = Vec::new();
    let mut release = Vec::new();
    for _ in 0..2 {
        let (notify, signal) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        service.hooks.planners.lock().unwrap().push_back(Hold {
            entered: notify,
            release: wait,
        });
        entered.push(signal);
        release.push(resume);
    }
    let start = || {
        let t = table.clone();
        tokio::spawn(async move { t.query(super::indexed("SELECT 1")).await })
    };
    let first = start();
    entered.remove(0).await.unwrap();
    let second = start();
    entered.remove(0).await.unwrap();
    let waiting = start();
    // The fourth query waits for planning with an eight-byte Arrow view
    // into a 16 MiB external owner. The queue may only pin its owned copy.
    let backing = Arc::new(vec![7u8; 16 << 20]);
    struct Owner(Arc<Vec<u8>>);
    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            self.0.as_slice()
        }
    }
    let bytes = bytes::Bytes::from_owner(Owner(backing.clone())).slice(..8);
    let mut request = super::indexed("SELECT $1");
    request.params.push(Arc::new(arrow_array::BinaryArray::new(
        arrow_buffer::OffsetBuffer::new(vec![0i32, 8].into()),
        bytes.into(),
        None,
    )));
    let fourth = tokio::spawn({
        let table = table.clone();
        async move { table.query(request).await }
    });
    tests::until(|| db.queries().unwrap().len() == 4).await;
    assert_eq!(Arc::strong_count(&backing), 1);
    assert!(matches!(
        table.query(super::indexed("SELECT 1")).await,
        Err(EngineError::ResourceExhausted {
            resource: "query admission queue"
        })
    ));
    assert_eq!(query_tests::readers(&table), 0);
    assert_eq!(service.hooks.sessions.load(Ordering::Relaxed), 0);
    assert_eq!(objects.reads.lock().unwrap().len(), reads);
    assert_eq!(objects.ranges.lock().unwrap().requests.len(), ranges);
    waiting.abort();
    assert!(waiting.await.err().unwrap().is_cancelled());
    tests::until(|| db.queries().unwrap().len() == 3).await;
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());
    assert_eq!(
        db.queries().unwrap().len(),
        3,
        "active planner retains its slot"
    );
    release.remove(0).send(()).unwrap();
    let mut cursor = fourth.await.unwrap().unwrap();
    let result = cursor.next().await.unwrap().unwrap();
    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap()
            .value(0),
        &[7; 8]
    );
    assert!(cursor.next().await.unwrap().is_none());
    drop(cursor);
    release.remove(0).send(()).unwrap();
    drop(second.await.unwrap().unwrap());
    tests::until(|| db.queries().unwrap().is_empty()).await;
    released_readers(&table, 0).await;
    assert_eq!(service.hooks.sessions.load(Ordering::Relaxed), 2);
    assert_eq!(service.memory().reserved(), 0);
    assert_eq!(query_tests::readers(&table), 0);
    db.close().await.unwrap();
}

#[tokio::test]
async fn abandoned_query_after_snapshot_stops_before_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(
        store.clone(),
        publication_tests::configured(&dir),
        "abandon".into(),
    )
    .await
    .unwrap();
    let table = availability::create(&db, "events").await;
    let put = table.put(tests::batch(vec![1, 2])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let (entered, release) = super::hold(&table);
    let running = tokio::spawn({
        let table = table.clone();
        async move { table.query(super::indexed("SELECT * FROM events")).await }
    });
    entered.await.unwrap();
    let reads = || {
        (
            store.reads.lock().unwrap().len(),
            store.ranges.lock().unwrap().requests.len(),
        )
    };
    let before = reads();
    running.abort();
    assert!(running.await.err().unwrap().is_cancelled());
    assert_eq!(query_tests::readers(&table), 1);
    assert!(table.inner.service.queries.memory().reserved() > 0);
    release.send(()).unwrap();
    tests::until(|| db.queries().unwrap().is_empty()).await;
    assert_eq!(reads(), before);
    assert_eq!(query_tests::readers(&table), 0);
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutation_lookup_waits_and_resolved_delta_shrinks_under_tight_query_memory() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.query.operator_min_bytes = 2 << 20;
    config.query.memory_bytes = 32 << 20;
    config.query.max_query_memory_bytes = 32 << 20;
    let db = crate::database::Database::initialize(
        Arc::new(Memory::default()),
        config,
        "tight-mutation-memory".into(),
    )
    .await
    .unwrap();
    let table = availability::create(&db, "tight_mut").await;
    // Pause Q so 16 revisions accumulate in (Q, I] (~16 MiB unshrunk delta grant).
    table.inner.publication.lock().unwrap().index.pause = Some("tight-memory".into());
    for batch_idx in 0..16_i64 {
        let base = batch_idx * 50;
        let ids: Vec<i64> = (base..base + 50).collect();
        table.put(tests::batch(ids)).await.unwrap();
    }
    let probe = table.capture(Visibility::RealTime).unwrap();
    let unshrunk = probe.increment().unwrap().grant_bytes().unwrap();
    drop(probe);
    assert!(
        unshrunk * 6 > (32 << 20),
        "test setup must exceed pool if 6 concurrent callers hold unshrunk grants: {unshrunk}"
    );

    // Concurrently execute 4 Delete mutations + 2 RealTime queries while Q is paused.
    let mut tasks = Vec::new();
    for target in 0..4_i64 {
        let table = table.clone();
        tasks.push(tokio::spawn(async move {
            let keys = arrow_array::RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![target]))],
            )
            .unwrap();
            table
                .delete(crate::api::Delete {
                    keys,
                    timeout: None,
                })
                .await
                .map(|_| ())
        }));
    }
    for _ in 0..2 {
        let table = table.clone();
        tasks.push(tokio::spawn(async move {
            let mut cursor = table
                .query(crate::api::QueryRequest::new(
                    "SELECT count(*) FROM tight_mut",
                ))
                .await?;
            while cursor.next().await?.is_some() {}
            Ok(())
        }));
    }
    for task in tasks {
        task.await.unwrap().expect(
            "waiting admission and delta grant shrink must prevent query memory exhaustion",
        );
    }
    tests::until(|| db.queries().unwrap().is_empty()).await;
    released_readers(&table, 0).await;
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}
