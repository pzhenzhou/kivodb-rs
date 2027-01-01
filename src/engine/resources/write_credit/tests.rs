use futures_util::FutureExt;

use super::*;

fn grant(ledger: &Arc<Ledger>, id: &TableHistory, amount: u64, raw: u64) -> Lease {
    let WriteAdmission::Granted(lease) = admit_write(
        ledger,
        id,
        raw_claims(id, amount, 1000),
        raw,
        Duration::ZERO,
        "test",
    )
    .unwrap() else {
        panic!("expected grant for {id:?}")
    };
    lease
}

fn queued(
    ledger: &Arc<Ledger>,
    id: &TableHistory,
    amount: u64,
    raw: u64,
    seconds: u64,
) -> WriteCreditWaiter {
    let WriteAdmission::Wait { waiter } = admit_write(
        ledger,
        id,
        raw_claims(id, amount, 1000),
        raw,
        Duration::from_secs(seconds),
        "test",
    )
    .unwrap() else {
        panic!("expected wait for {id:?}")
    };
    waiter
}

fn held_floor() -> (Arc<Ledger>, TableHistory, TableHistory, Lease) {
    let ledger = Arc::new(Ledger::with_write_credit(
        1,
        WriteCreditConfig::from_limits(1000, 2, 500),
    ));
    let (a, b) = (table_id("a"), table_id("b"));
    ledger.register_write_table(a.clone());
    ledger.register_write_table(b.clone());
    let hold = ledger
        .reserve(&mut ledger.lock(), raw_claims(&a, 900, 1000), "held")
        .unwrap();
    (ledger, a, b, hold)
}

fn table_id(name: &str) -> TableHistory {
    TableHistory {
        table_id: name.into(),
        history_id: "h1".into(),
    }
}

fn raw_claims(id: &TableHistory, bytes: u64, limit: u64) -> Vec<Claim> {
    vec![Claim::history(RAW_RETAINED, id, bytes, limit)]
}

#[tokio::test(start_paused = true)]
async fn undelivered_grants_refund_both_pools_and_retry_the_successor() {
    for amount in [100, 900] {
        let (ledger, a, _, hold) = held_floor();
        let wait = || queued(&ledger, &a, amount, 1, 1);
        let mut first = wait();
        let second = wait();
        // Refuse delivery while the head is still queued. 100 fits the
        // exclusive pass, 900 can only be granted by round-robin.
        first.rx.close();
        drop(hold);
        let grant = second.acquire().await.unwrap();
        let key = Claim::history(RAW_RETAINED, &a, amount, 1000).key;
        assert_eq!(ledger.lock().get(&key).copied(), Some(amount));
        assert!(ledger.credit_demand().is_none());
        let balance = ledger.write_credit_snapshot(&a);
        assert_eq!(
            (
                balance.waiting_bytes,
                balance.exclusive_used,
                balance.floating_used
            ),
            (0, 100, amount - 100)
        );
        drop((grant, first));
        assert_eq!(ledger.lock().get(&key), None);
    }
}

#[test]
fn closed_floor_tracks_only_the_remaining_pin() {
    let ledger = Arc::new(Ledger::with_write_credit(
        1,
        WriteCreditConfig::from_limits(1000, 2, 500),
    ));
    let a = table_id("a");
    ledger.register_write_table(a.clone());
    let pin = ledger
        .reserve(&mut ledger.lock(), raw_claims(&a, 60, 1000), "pin")
        .unwrap();
    ledger.unregister_write_table(&a, EngineError::Closed);
    let check = |held| {
        let s = ledger.write_credit_snapshot(&a);
        assert_eq!(
            (s.exclusive_limit, s.exclusive_used, s.floating_limit),
            (held, held, 1000 - held)
        );
    };
    check(60);
    pin.shrink(RAW_RETAINED, 20);
    check(20);
    drop(pin);
    check(0);
}

#[tokio::test(start_paused = true)]
async fn waiter_wakes_on_release_and_times_out_cleanly() {
    // 1000 B total -> 200 B exclusive pool (100 B/table for 2 logs), 800 B floating.
    let cfg = WriteCreditConfig::from_limits(1000, 2, 500);
    let ledger = Arc::new(Ledger::with_write_credit(1, cfg));
    let a = table_id("a");
    ledger.register_write_table(a.clone());

    // Retain 900 B. A second 200 B claim cannot fit.
    let holder = grant(&ledger, &a, 900, 100);

    // Timeout case: waiter with 2s timeout expires cleanly and zeros waiting_bytes.
    let waiter = queued(&ledger, &a, 200, 120, 2);
    assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 120);
    let task = tokio::spawn(waiter.acquire());
    time::advance(Duration::from_secs(2)).await;
    let err = task.await.unwrap().unwrap_err();
    assert!(matches!(
        err,
        EngineError::AdmissionTimeout {
            needed_bytes: 200,
            ..
        }
    ));
    assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 0);
    assert_eq!(ledger.write_credit_snapshot(&a).waiters, 0);

    // Wakeup case: waiter with 5s timeout wakes when holder drops at t = 1s.
    let waiter = queued(&ledger, &a, 200, 120, 5);
    let task = tokio::spawn(waiter.acquire());
    time::advance(Duration::from_secs(1)).await;
    drop(holder);
    let lease = task.await.unwrap().unwrap();
    assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 0);
    drop(lease);
    let snap = ledger.write_credit_snapshot(&a);
    assert_eq!((snap.exclusive_used, snap.floating_used), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn cancel_safety_and_wait_cap_and_multi_table_fairness() {
    // 1000 B total, 2 tables => exclusive_per_table = 100 B each, floating = 800 B, W_wait = 250 B.
    let cfg = WriteCreditConfig::from_limits(1000, 2, 250);
    let ledger = Arc::new(Ledger::with_write_credit(1, cfg));
    let a = table_id("a");
    let b = table_id("b");
    ledger.register_write_table(a.clone());
    ledger.register_write_table(b.clone());

    // Table A borrows all 800 B floating + its 100 B exclusive = 900 B.
    let hold_a = grant(&ledger, &a, 900, 100);
    assert!(ledger.credit_demand().is_none());

    // Table B STILL succeeds immediately using its own 100 B M_exclusive!
    let hold_b = grant(&ledger, &b, 100, 50);

    // Now queue one waiter on A (150 B raw) and one waiter on B (100 B raw) => total 250 B == W_wait.
    let wait_a = queued(&ledger, &a, 200, 150, 5);
    let (demand, borrowers) = ledger.credit_demand().unwrap();
    assert_eq!(demand.floating_deficit, 200);
    assert_eq!(borrowers.len(), 1);
    assert_eq!(borrowers[0].identity, a);
    let wait_b = queued(&ledger, &b, 200, 100, 5);

    // W_wait overflow must fast-reject in 0 ms.
    let overflow = admit_write(
        &ledger,
        &b,
        raw_claims(&b, 50, 1000),
        1,
        Duration::from_secs(5),
        "test",
    );
    assert!(matches!(
        overflow,
        Err(EngineError::ResourceExhausted {
            resource: "write backpressure wait bytes"
        })
    ));

    // Cancel wait_a (dropping waiter before acquire) -> immediately frees 150 B of W_wait.
    drop(wait_a);
    assert_eq!(ledger.write_credit_snapshot(&a).waiting_bytes, 100);
    assert_eq!(ledger.write_credit_snapshot(&a).waiters, 0);

    // Queue another waiter on A, then drop hold_a: both B (earlier in RR) and A must wake cleanly!
    let wait_a2 = queued(&ledger, &a, 200, 50, 5);

    // Drop hold_a BEFORE dropping wait_b -> wait_b receives a race grant via oneshot!
    // Dropping wait_b without calling acquire() must refund its grant cleanly!
    drop(hold_a);
    drop(wait_b);
    let lease_a2 = wait_a2.acquire().await.unwrap();
    drop((hold_b, lease_a2));

    let snap_a = ledger.write_credit_snapshot(&a);
    let snap_b = ledger.write_credit_snapshot(&b);
    assert_eq!(
        (
            snap_a.exclusive_used,
            snap_a.floating_used,
            snap_a.waiting_bytes
        ),
        (0, 0, 0)
    );
    assert_eq!(
        (
            snap_b.exclusive_used,
            snap_b.floating_used,
            snap_b.waiting_bytes
        ),
        (0, 0, 0)
    );
}
#[tokio::test(start_paused = true)]
async fn independent_maxima_follow_fifo_heads_and_grant_generation() {
    let (a, b, c) = (table_id("a"), table_id("b"), table_id("c"));
    let ledger = Arc::new(Ledger::with_write_credit(
        1,
        WriteCreditConfig::from_limits(1500, 3, 500),
    ));
    for table in [&a, &b, &c] {
        ledger.register_write_table(table.clone());
    }
    let hold = ledger
        .reserve(
            &mut ledger.lock(),
            vec![
                Claim::history(RAW_RETAINED, &a, 1000, 1500),
                Claim::history(Q_RETAINED, &a, 300, 500),
                Claim::global(Q_RETAINED, 300, 500),
            ],
            "held",
        )
        .unwrap();
    let queue = |table: &TableHistory, raw, q| {
        let admission = admit_write(
            &ledger,
            table,
            vec![
                Claim::history(RAW_RETAINED, table, raw, 1500),
                Claim::history(Q_RETAINED, table, q, 500),
                Claim::global(Q_RETAINED, q, 500),
            ],
            1,
            Duration::from_secs(1),
            "test",
        )
        .unwrap();
        let WriteAdmission::Wait { waiter } = admission else {
            panic!("expected waiter")
        };
        waiter
    };
    let first = queue(&b, 400, 100);
    let tail = queue(&b, 600, 500);
    let other = queue(&c, 0, 300);
    let (heads, borrowers) = ledger.credit_demand().unwrap();
    assert_eq!((heads.floating_deficit, heads.global_q_deficit), (400, 100));
    assert_eq!(
        (borrowers[0].floating_used, borrowers[0].q_used),
        (1200, 300)
    );
    drop(first);
    let (next, _) = ledger.credit_demand().unwrap();
    assert!(next.generation > heads.generation);
    assert_eq!((next.floating_deficit, next.global_q_deficit), (1000, 300));
    drop(hold);
    let granted = tail.acquire().await.unwrap();
    assert!(!ledger.credit_pressure(&a, next.generation));
    drop(granted);
    drop(other.acquire().await.unwrap());
    assert!(ledger.credit_demand().is_none());
}

#[tokio::test(start_paused = true)]
async fn removed_head_rechecks_an_already_fitting_successor() {
    for expired in [false, true] {
        let (ledger, a, b, hold) = held_floor();
        let head = queued(&ledger, &b, 200, 1, 1);
        let tail = queued(&ledger, &b, 100, 1, 2);
        assert_eq!(ledger.write_credit_snapshot(&b).waiters, 2);
        let generation = ledger.credit_demand().unwrap().0.generation;
        if expired {
            time::advance(Duration::from_secs(1)).await;
            assert!(matches!(
                admit_write(
                    &ledger,
                    &a,
                    vec![Claim::history(RAW_RETAINED, &a, 1, 1000)],
                    1,
                    Duration::ZERO,
                    "test"
                ),
                Err(EngineError::ReservationRejected(_))
            ));
            let _ = ledger.credit_demand();
            assert!(matches!(
                head.acquire().await,
                Err(EngineError::AdmissionTimeout { .. })
            ));
        } else {
            drop(head);
        }
        let grant = tail
            .acquire()
            .now_or_never()
            .expect("no other progress source")
            .unwrap();
        assert!(ledger.credit_demand().is_none());
        assert!(!ledger.credit_pressure(&a, generation));
        assert_eq!(ledger.write_credit_snapshot(&b).waiting_bytes, 0);
        assert_eq!(ledger.write_credit_snapshot(&b).exclusive_used, 100);
        drop((grant, hold));
        for id in [&a, &b] {
            let balance = ledger.write_credit_snapshot(id);
            assert_eq!((balance.exclusive_used, balance.floating_used), (0, 0));
        }
    }
}
