use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_history_sync_reaches_i_and_close_drains_canceled_observers() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.pending_capacity = 1;
    let (store, service, tables) = fixture(&c, &["one", "two"]).await;
    let fault = store.sync_fault(tables[0].identity());
    fault.arm(false);
    let first = tables[0].try_submit_put(batch(vec![1])).unwrap();
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    let later = tables[0].try_submit_put(batch(vec![2])).unwrap();
    let other = tables[1].try_submit_put(batch(vec![3])).unwrap();
    until(|| {
        tables[0].inner.hooks.prepared.load(Ordering::Acquire) == 2
            && tables[1].inner.hooks.prepared.load(Ordering::Acquire) == 1
    })
    .await;
    let overflow = tables[0].try_submit_put(batch(vec![99])).unwrap();
    drop(later);
    let other_result = tokio::time::timeout(Duration::from_secs(5), other.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other_result.original.csn, 1);
    assert_eq!(tables[1].watermarks().unwrap().committed().csn, 1);
    assert_eq!(tables[0].watermarks().unwrap().committed().csn, 0);
    let t = tables[0].clone();
    let waiter = tokio::spawn(async move { t.close().await });
    until(|| tables[0].inner.closing.load(Ordering::Acquire)).await;
    assert!(!waiter.is_finished());
    assert!(tables[0].inner.gate.lock().unwrap().accepted >= 2);
    waiter.abort();
    fault.release();
    assert_eq!(first.wait().await.unwrap().original.csn, 1);
    assert_eq!(overflow.wait().await.unwrap().original.csn, 3);
    close(&service, &tables).await;
    assert_eq!(tables[0].watermarks().unwrap().committed().csn, 3);
    assert_eq!(tables[1].watermarks().unwrap().committed().csn, 1);
    assert_eq!(service.resources.used("accepted bytes"), 0);
    eprintln!(
        "Put-to-I overlap: native backend sync held; same-history later IPC and other-history Put-to-I completed; canceled observers drained"
    );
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
        tickets.push(table.try_submit_put(batch(vec![1])).unwrap());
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
    let third = tables[2].try_submit_put(batch(vec![3])).unwrap();
    until(|| tables[2].inner.hooks.prepared.load(Ordering::Acquire) == 1).await;
    assert_eq!(service.resources.used("WAL bytes"), c.wal.max_buffer_bytes);
    assert_eq!(tables[2].watermarks().unwrap().committed().csn, 0);
    let table = tables[2].clone();
    let closing = tokio::spawn(async move { table.close().await });
    until(|| tables[2].inner.closing.load(Ordering::Acquire)).await;
    assert!(!closing.is_finished());
    assert!(!service.health.is_failed());
    drop(third);
    drop(pressure);
    faults[0].release();
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(tables[2].watermarks().unwrap().committed().csn, 1);
    assert!(!service.health.is_failed());
    faults[1].release();
    for observer in tickets {
        observer.wait().await.unwrap();
    }
    tables[0].put(batch(vec![2])).await.unwrap();
    close(&service, &tables).await;
    assert_eq!(service.resources.used("WAL bytes"), 0);
    assert_eq!(service.resources.used("accepted bytes"), 0);
}
