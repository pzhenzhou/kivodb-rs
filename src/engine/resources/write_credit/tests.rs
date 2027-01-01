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

fn raw_total(ledger: &Ledger) -> u64 {
    ledger
        .lock()
        .state
        .charges
        .iter()
        .filter(|(key, _)| key.dimension == RAW_RETAINED)
        .map(|(_, n)| *n)
        .sum()
}

#[tokio::test(start_paused = true)]
async fn nonblocking_claim_cannot_pass_a_larger_fifo_head() {
    let (ledger, _, b, hold) = held_floor();
    let head = queued(&ledger, &b, 200, 1, 2);
    let fast = ledger.reserve(&mut ledger.lock(), raw_claims(&b, 100, 1000), "submit");
    assert!(
        matches!(fast, Err(EngineError::ReservationRejected(_))),
        "100 bytes bypassed 200-byte head"
    );
    assert!(matches!(
        admit_write(
            &ledger,
            &b,
            raw_claims(&b, 100, 1000),
            1,
            Duration::ZERO,
            "submit"
        ),
        Err(EngineError::ReservationRejected(_))
    ));
    hold.shrink(RAW_RETAINED, 800);
    let first = head.acquire().await.unwrap();
    assert_eq!(first.amount(RAW_RETAINED), 200);
    assert_eq!(ledger.write_credit_snapshot(&b).waiting_bytes, 0);
    drop(first);
    drop(grant(&ledger, &b, 100, 1));
}

#[tokio::test(start_paused = true)]
async fn retired_history_cannot_be_recreated_by_admission_or_timeout() {
    let (ledger, _, b, hold) = held_floor();
    let stale = queued(&ledger, &b, 200, 1, 1);
    time::advance(Duration::from_secs(1)).await;
    assert!(ledger.credit_demand().is_none());
    ledger.unregister_write_table(&b, EngineError::Dropped);
    let timeout = stale.acquire().await;
    let after_timeout = ledger.write_credit_snapshot(&b);
    let late = admit_write(
        &ledger,
        &b,
        raw_claims(&b, 10, 1000),
        1,
        Duration::from_secs(1),
        "submit",
    );
    let after_late = ledger.write_credit_snapshot(&b);
    assert!(
        matches!(
            timeout,
            Err(EngineError::AdmissionTimeout {
                available_bytes: 0,
                ..
            })
        ) && matches!(late, Err(EngineError::Closed)),
        "timeout={after_timeout:?} late={after_late:?}"
    );
    for s in [after_timeout, after_late] {
        assert_eq!(
            (s.exclusive_limit, s.floating_limit, s.waiting_bytes),
            (0, 900, 0)
        );
    }
    drop(hold);
}

#[test]
fn closed_history_keeps_only_its_pin() {
    let (ledger, _, b, _hold) = held_floor();
    let pin = grant(&ledger, &b, 60, 1);
    ledger.unregister_write_table(&b, EngineError::Dropped);
    let late = admit_write(
        &ledger,
        &b,
        raw_claims(&b, 1, 1000),
        1,
        Duration::ZERO,
        "submit",
    );
    assert!(matches!(late, Err(EngineError::Closed)));
    assert!(matches!(
        ledger.reserve(&mut ledger.lock(), raw_claims(&b, 1, 1000), "late"),
        Err(EngineError::Closed)
    ));
    drop(pin);
    assert_eq!(ledger.write_credit_snapshot(&b).floating_limit, 900);
}

#[tokio::test(start_paused = true)]
async fn restored_floor_cannot_double_spend_borrowed_bytes() {
    let (ledger, b, a, holder) = held_floor();
    let mut pin = grant(&ledger, &a, 60, 1);
    ledger.unregister_write_table(&a, EngineError::Dropped);
    let mut borrow = grant(&ledger, &b, 40, 1);
    ledger.register_write_table(a.clone());
    let check = |exclusive, floating| {
        let snapshot = ledger.write_credit_snapshot(&a);
        assert_eq!(
            (
                snapshot.exclusive_limit,
                snapshot.exclusive_used,
                snapshot.floating_limit,
                snapshot.floating_used
            ),
            (100, exclusive, 800, floating)
        );
        assert_eq!(raw_total(&ledger), exclusive + 100 + floating);
    };
    check(60, 840);
    assert!(matches!(
        admit_write(
            &ledger,
            &a,
            raw_claims(&a, 1, 1000),
            1,
            Duration::ZERO,
            "test"
        ),
        Err(EngineError::ReservationRejected(_))
    ));
    assert!(pin.resize(RAW_RETAINED, 61, "growth").is_err());
    let waiting = queued(&ledger, &a, 20, 1, 2);
    assert_eq!(ledger.credit_demand().unwrap().0.floating_deficit, 20);
    borrow.shrink(RAW_RETAINED, 20);
    let next = waiting.acquire().await.unwrap();
    check(80, 820);
    assert!(pin.resize(RAW_RETAINED, 61, "growth").is_err());
    borrow.resize(RAW_RETAINED, 0, "release").unwrap();
    pin.resize(RAW_RETAINED, 80, "growth").unwrap();
    check(100, 800);
    drop((next, holder, pin, borrow));
    let end = ledger.write_credit_snapshot(&a);
    assert_eq!(
        (end.exclusive_used, end.floating_used, raw_total(&ledger)),
        (0, 0, 0)
    );
}

#[test]
fn registering_a_history_cannot_spend_outstanding_float() {
    let ledger = Arc::new(Ledger::with_write_credit(
        1,
        WriteCreditConfig::from_limits(1000, 2, 500),
    ));
    let (a, b) = (table_id("a"), table_id("b"));
    ledger.register_write_table(a.clone());
    let _hold = grant(&ledger, &a, 1000, 1);
    ledger.register_write_table(b.clone());
    let late = admit_write(
        &ledger,
        &b,
        raw_claims(&b, 1, 1000),
        1,
        Duration::ZERO,
        "test",
    );
    assert_eq!(raw_total(&ledger), 1000);
    assert!(matches!(late, Err(EngineError::ReservationRejected(_))));
}

fn retained(ledger: &Arc<Ledger>, id: &TableHistory, raw: u64, q: u64, limit: u64) -> Lease {
    ledger
        .reserve(
            &mut ledger.lock(),
            vec![
                Claim::history(RAW_RETAINED, id, raw, 1000),
                Claim::history(Q_RETAINED, id, q, limit),
                Claim::global(Q_RETAINED, q, limit),
            ],
            "accepted",
        )
        .unwrap()
}

#[test]
fn raw_growth_uses_released_q_without_an_intermediate_peak() {
    let (ledger, _, b, _hold) = held_floor();
    let mut lease = retained(&ledger, &b, 20, 80, 1000);
    assert!(
        resize_retained(&mut lease, 80, 20, Duration::ZERO)
            .unwrap()
            .is_none()
    );
    assert_eq!((raw_total(&ledger), ledger.used(Q_RETAINED)), (980, 20));
}

#[tokio::test(start_paused = true)]
async fn accepted_growth_precedes_waiters_and_merges_both_q_claims() {
    let (ledger, _, b, hold) = held_floor();
    let mut lease = retained(&ledger, &b, 50, 50, 1000);
    let later = queued(&ledger, &b, 10, 1, 2);
    let growth = resize_retained(&mut lease, 60, 70, Duration::from_secs(1))
        .unwrap()
        .unwrap();
    assert_eq!(ledger.credit_demand().unwrap().0.floating_deficit, 30);
    hold.shrink(RAW_RETAINED, 870);
    lease.merge(growth.acquire().await.unwrap());
    assert_eq!(
        (
            lease.amount(RAW_RETAINED),
            lease.amount(Q_RETAINED),
            ledger.used(Q_RETAINED)
        ),
        (60, 70, 70)
    );
    assert_eq!(ledger.write_credit_snapshot(&b).waiters, 1);
    drop(lease);
    drop(later.acquire().await.unwrap());
    assert_eq!((raw_total(&ledger), ledger.used(Q_RETAINED)), (870, 0));
}

#[tokio::test(start_paused = true)]
async fn retained_growth_rechecks_global_q_and_refunds_raced_grants() {
    enum Outcome {
        Merge,
        Unregister,
        Cancel,
    }
    for outcome in [Outcome::Merge, Outcome::Unregister, Outcome::Cancel] {
        let (ledger, a, b, hold) = held_floor();
        let mut lease = retained(&ledger, &b, 50, 50, 70);
        let mut growth = resize_retained(&mut lease, 60, 70, Duration::from_secs(1))
            .unwrap()
            .unwrap();
        hold.shrink(RAW_RETAINED, 880);
        let competing = retained(&ledger, &a, 0, 20, 70);
        hold.shrink(RAW_RETAINED, 850);
        let demand = ledger.credit_demand().unwrap().0;
        assert_eq!((demand.floating_deficit, demand.global_q_deficit), (0, 20));
        assert_eq!((raw_total(&ledger), ledger.used(Q_RETAINED)), (900, 70));
        assert!(matches!(
            growth.rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        match outcome {
            Outcome::Unregister => {
                ledger.unregister_write_table(&b, EngineError::Dropped);
                drop(competing);
                assert!(matches!(growth.acquire().await, Err(EngineError::Dropped)));
            }
            Outcome::Merge => {
                drop(competing);
                lease.merge(growth.acquire().await.unwrap());
                assert_eq!(
                    (
                        lease.amount(RAW_RETAINED),
                        lease.amount(Q_RETAINED),
                        ledger.used(Q_RETAINED)
                    ),
                    (60, 70, 70)
                );
            }
            Outcome::Cancel => {
                let later = queued(&ledger, &b, 40, 1, 2);
                drop(competing);
                assert_eq!(ledger.used(Q_RETAINED), 70);
                assert_eq!(ledger.write_credit_snapshot(&b).waiters, 1);
                drop(growth);
                drop(later.acquire().await.unwrap());
                assert_eq!(ledger.used(Q_RETAINED), 50);
            }
        }
        drop(lease);
        assert_eq!((raw_total(&ledger), ledger.used(Q_RETAINED)), (850, 0));
        let after = ledger.write_credit_snapshot(&b);
        assert_eq!(after.waiters, 0);
        if matches!(outcome, Outcome::Unregister) {
            assert_eq!(after.exclusive_limit, 0);
        }
    }
}
