use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{QueryableTracker, ServiceLifecycle, Writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_history_sync_reaches_i_and_close_drains_canceled_observers() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.pending_capacity = 1;
    let (store, service, tables) = fixture(&c, &["one", "two"]).await;
    let fault = store.sync_fault(tables[0].identity());
    fault.arm(false);
    let first = tables[0].submit_put(batch(vec![1])).unwrap();
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    let later = tables[0].submit_put(batch(vec![2])).unwrap();
    let other = tables[1].submit_put(batch(vec![3])).unwrap();
    until(|| {
        tables[0].inner.hooks.prepared.load(Ordering::Acquire) == 2
            && tables[1].inner.hooks.prepared.load(Ordering::Acquire) == 1
    })
    .await;
    let overflow = tables[0].submit_put(batch(vec![99])).unwrap();
    drop(later);
    let other_result = tokio::time::timeout(Duration::from_secs(5), other.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other_result.original.revision, 1);
    assert_eq!(tables[1].progress().unwrap().ingested().revision, 1);
    assert_eq!(tables[0].progress().unwrap().ingested().revision, 0);
    let t = tables[0].clone();
    let waiter = tokio::spawn(async move { t.close().await });
    until(|| tables[0].inner.closing.load(Ordering::Acquire)).await;
    assert!(!waiter.is_finished());
    assert!(tables[0].inner.gate.lock().unwrap().accepted >= 2);
    waiter.abort();
    fault.release();
    assert_eq!(first.wait().await.unwrap().original.revision, 1);
    assert_eq!(overflow.wait().await.unwrap().original.revision, 3);
    close(&service, &tables).await;
    assert_eq!(tables[0].progress().unwrap().ingested().revision, 3);
    assert_eq!(tables[1].progress().unwrap().ingested().revision, 1);
    assert_eq!(service.resources.used("accepted bytes"), 0);
    eprintln!(
        "Put-to-I overlap: native backend sync held; same-history later IPC and other-history Put-to-I completed; canceled observers drained"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release profile of parallel WAL with checkpoint and reclaim"]
async fn profile_parallel_wal_with_maintenance() {
    use super::analytics_checkpoint_tests::database::Database;
    use super::maintenance_tests::{checkpoint, create};
    use super::publication_tests::{Memory, configured};
    for count in [1, 4, 16] {
        for slots in [1, 2, 4] {
            for mixed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let mut c = configured(&dir);
                c.write.wal_workers = slots;
                c.wal.sync_concurrency = slots + 1;
                c.wal.max_buffer_bytes = 2 << 30;
                c.write.accepted_bytes = 2 << 30;
                c.checkpoint.memory_bytes = 64 << 20;
                c.checkpoint.resident_bytes = 2 << 30;
                c.checkpoint.retry_interval = Duration::from_millis(5);
                c.write.maintenance_bytes = 3 << 30;
                let db = Database::initialize(Arc::new(Memory::default()), c, "profile".into())
                    .await
                    .unwrap();
                let mut tables = Vec::new();
                for i in 0..count {
                    tables.push(create(&db, &format!("t{i}")).await);
                }
                // Complete one base before timing. Keep overwrites and original
                // results bounded while checkpoint and reclaim run during writes.
                for t in &tables {
                    t.put(batch(vec![0])).await.unwrap();
                    checkpoint(t).await;
                }
                let barrier = Arc::new(tokio::sync::Barrier::new(count + 1));
                let mut tasks = tokio::task::JoinSet::new();
                for (index, t) in tables.iter().cloned().enumerate() {
                    let barrier = barrier.clone();
                    tasks.spawn(async move {
                        let rows = if mixed && index % 4 == 0 { 256 } else { 1 };
                        let mut latency = Vec::new();
                        let mut max_lag = 0;
                        let mut max_bytes = 0;
                        barrier.wait().await;
                        for n in 0..64 {
                            let started = Instant::now();
                            t.put(batch((0..rows).collect())).await.unwrap();
                            latency.push(started.elapsed());
                            let sample = t.maintenance_sample();
                            max_lag = max_lag.max(sample.checkpoint_lag);
                            max_bytes = max_bytes.max(sample.uncheckpointed_bytes);
                            if n == 31 {
                                checkpoint(&t).await;
                            } else if n % 16 == 15 {
                                t.request_maintenance().unwrap();
                            }
                        }
                        (latency, max_lag, max_bytes)
                    });
                }
                barrier.wait().await;
                let start = Instant::now();
                let mut latencies = Vec::new();
                let mut lag = 0;
                let mut bytes = 0;
                while let Some(result) = tasks.join_next().await {
                    let (samples, l, b) = result.unwrap();
                    latencies.extend(samples);
                    lag = lag.max(l);
                    bytes = bytes.max(b);
                }
                let put_seconds = start.elapsed().as_secs_f64();
                for t in &tables {
                    checkpoint(t).await;
                }
                let drained = start.elapsed().as_secs_f64();
                latencies.sort_unstable();
                let observed: u64 = tables
                    .iter()
                    .map(|t| t.maintenance_sample().wal_bytes_after_purge)
                    .sum();
                let end_lag: u64 = tables
                    .iter()
                    .map(|t| t.maintenance_sample().checkpoint_lag)
                    .sum();
                assert_eq!(end_lag, 0);
                eprintln!(
                    "maintenance_matrix,tables={count},slots={slots},mixed={mixed},puts={},puts_s={:.1},p95_us={},drain_s={drained:.3},max_c_lag={lag},max_tail_bytes={bytes},observed={observed},end_c_lag={end_lag}",
                    latencies.len(),
                    latencies.len() as f64 / put_seconds,
                    latencies[latencies.len() * 95 / 100].as_micros()
                );
                db.close().await.unwrap();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_histories_wait_for_wal_capacity_and_close_drains_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.wal.max_buffer_bytes = 256 << 20;
    let (store, service, tables) = fixture(&c, &["one", "two", "three"]).await;
    let mut faults = Vec::new();
    let mut tickets = Vec::new();
    for table in &tables[..2] {
        let fault = store.sync_fault(table.identity());
        fault.arm(false);
        tickets.push(table.submit_put(batch(vec![1])).unwrap());
        let hold = fault.clone();
        tokio::task::spawn_blocking(move || hold.wait())
            .await
            .unwrap();
        faults.push(fault);
    }
    let occupied = service.resources.used("WAL bytes");
    let pressure = service
        .resources
        .reserve(
            &mut service.resources.lock(),
            vec![crate::resources::Claim::global(
                "WAL bytes",
                c.wal.max_buffer_bytes - occupied,
                c.wal.max_buffer_bytes,
            )],
            "test pressure",
        )
        .unwrap();
    let third = tables[2].submit_put(batch(vec![3])).unwrap();
    until(|| tables[2].inner.hooks.prepared.load(Ordering::Acquire) == 1).await;
    assert_eq!(service.resources.used("WAL bytes"), c.wal.max_buffer_bytes);
    assert_eq!(tables[2].progress().unwrap().ingested().revision, 0);
    let table = tables[2].clone();
    let closing = tokio::spawn(async move { table.close().await });
    until(|| tables[2].inner.closing.load(Ordering::Acquire)).await;
    assert!(!closing.is_finished());
    assert!(!service.failed.load(Ordering::Acquire));
    drop(third);
    drop(pressure);
    faults[0].release();
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(tables[2].progress().unwrap().ingested().revision, 1);
    assert!(!service.failed.load(Ordering::Acquire));
    faults[1].release();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    tables[0].put(batch(vec![2])).await.unwrap();
    close(&service, &tables).await;
    assert_eq!(service.resources.used("WAL bytes"), 0);
    assert_eq!(service.resources.used("accepted bytes"), 0);
}
