use std::time::Duration;

use crate::api::{EngineError, IndexTracker, Put, Update, Writer};
use crate::resources::write_credit::RAW_RETAINED;
use crate::resources::{Claim, Lease};
use crate::write::{WriteTable, mutation_tests, tests};

fn pin(table: &WriteTable, bytes: u64) -> Lease {
    let ledger = &table.inner.service.resources;
    ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::history(
                RAW_RETAINED,
                table.identity(),
                bytes,
                8 << 20,
            )],
            "pin",
        )
        .unwrap()
}

#[derive(Debug)]
enum Finish {
    Publish,
    Timeout,
    Seal,
}
async fn growth(group: bool, finish: Finish) {
    let dir = tempfile::tempdir().unwrap();
    let wait = if matches!(finish, Finish::Timeout) {
        Duration::from_secs(1)
    } else {
        Duration::from_secs(5)
    };
    let (db, tables) = super::setup(
        &dir,
        &["borrower", "pinned", "extra"],
        8 << 20,
        2 << 20,
        wait,
    )
    .await;
    let (borrower, pinned) = (&tables[0], &tables[1]);
    let writer = db.writer(&mutation_tests::events(&db).await).unwrap();
    let ledger = &writer.inner.service.resources;
    let wide = "w".repeat(192 << 10);
    let put =
        |id, body: &str| Put::new(mutation_tests::cols(&[id], Some(&[1]), Some(&[Some(body)])));
    writer.put(put(1, &wide)).await.unwrap();
    mutation_tests::checkpoint(&writer).await;
    super::fill(borrower, 3).await;
    borrower.inner.checkpoint_hooks.hold();
    let hooks = &writer.inner.hooks;
    hooks.group.hold();
    let prefix = if group {
        let first = writer.try_submit_put(put(2, "prefix")).unwrap();
        hooks.group.ready(1).await;
        Some(first)
    } else {
        None
    };
    let mutation = writer
        .try_submit_update(Update::new(mutation_tests::cols(&[1], Some(&[2]), None)))
        .unwrap();
    hooks.group.ready(1 + usize::from(group)).await;
    let suffix = if group {
        let last = writer.try_submit_put(put(3, "suffix")).unwrap();
        hooks.group.ready(3).await;
        Some(last)
    } else {
        None
    };
    let snap = ledger.write_credit_snapshot(writer.identity());
    let local = pin(&writer, snap.exclusive_limit - snap.exclusive_used);
    let spare = ledger.write_credit_snapshot(pinned.identity());
    let holder = pin(
        pinned,
        spare.exclusive_limit + (spare.floating_limit - spare.floating_used) / 2,
    );
    let spare = ledger.write_credit_snapshot(tables[2].identity());
    let extra = pin(
        &tables[2],
        spare.exclusive_limit + spare.floating_limit - spare.floating_used,
    );
    let start = ledger.write_credit_snapshot(writer.identity());
    assert_eq!(start.floating_used, start.floating_limit);
    hooks.group.release();
    let observed = tokio::select! {
        result = mutation.wait() => Some(result),
        _ = tests::until(|| borrower.inner.checkpoint_hooks.entered()) => None,
    };
    let credit = hooks.mutation_credit.lock().unwrap().unwrap();
    let [raw, q, final_raw, final_q] = credit;
    assert_eq!(credit, [36_956, 46_616, 200_178, 44_680]);
    assert_eq!(final_raw + final_q - raw - q, 161_286);
    assert_eq!(
        (
            start.exclusive_used,
            start.exclusive_limit,
            start.floating_used
        ),
        (524_288, 524_288, 8_388_608)
    );
    assert!(final_raw + final_q > raw + q);
    assert!(final_raw < 8 << 20 && final_q < 2 << 20);
    if let Some(first) = prefix {
        assert_eq!(first.wait().await.unwrap().original.csn, 2);
        assert!(suffix.as_ref().unwrap().completion.borrow().is_none());
    }
    if matches!(finish, Finish::Seal) {
        writer.seal();
        borrower.inner.checkpoint_hooks.release();
        assert!(matches!(mutation.wait().await, Err(EngineError::Closed)));
        assert_eq!(writer.watermarks().unwrap().committed().csn, 1);
    } else if matches!(finish, Finish::Timeout) {
        let result = mutation.wait().await;
        borrower.inner.checkpoint_hooks.release();
        let Err(EngineError::ReservationRejected(error)) = result else {
            panic!("expected a credit timeout, got {result:?}");
        };
        assert_eq!(error.dimension, "write credit");
        assert_eq!(error.phase, "decided mutation");
        assert_eq!(error.required, final_raw + final_q - raw - q);
        assert_eq!(writer.watermarks().unwrap().committed().csn, 1);
    } else {
        borrower.inner.checkpoint_hooks.release();
        let result = mutation.wait().await.unwrap();
        assert_eq!(&result.operation, mutation.operation_id());
        assert_eq!(result.original.csn, if group { 3 } else { 2 });
        if let Some(last) = suffix {
            assert_eq!(last.wait().await.unwrap().original.csn, 4);
        }
        assert!(super::checkpoint(borrower) > 0);
    }
    assert_eq!(ledger.write_credit_snapshot(writer.identity()).waiters, 0);
    drop((local, holder, extra));
    tokio::time::timeout(Duration::from_secs(10), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(observed.is_none(), "premature completion {observed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_waits_for_borrower() {
    growth(false, Finish::Publish).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_drains_group_prefix_before_waiting() {
    growth(true, Finish::Publish).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_wait_expires_before_wal() {
    growth(false, Finish::Timeout).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_seal_drains_waiter() {
    growth(false, Finish::Seal).await;
}
