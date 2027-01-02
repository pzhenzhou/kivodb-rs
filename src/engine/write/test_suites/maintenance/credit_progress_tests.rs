//! Real WAL and checkpoint workers must progress while foreground admission waits.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use super::WriteTable;
use super::publication_tests::{Memory, configured};
use super::tests::until;
use crate::api::{CheckpointPhase, EngineError, IndexTracker, Put, Writer};
use crate::catalog::CreateOptions;
use crate::database::Database;
use crate::resources::Claim;
use crate::resources::write_credit::{
    self, Q_RETAINED, RAW_RETAINED, WriteAdmission, WriteCreditWaiter,
};

async fn setup(
    dir: &tempfile::TempDir,
    names: &[&str],
    raw: u64,
    q: u64,
    timeout: Duration,
) -> (Database<Memory>, Vec<WriteTable>) {
    let mut cfg = configured(dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.backlog.enabled = false;
    cfg.wal.max_open_logs = 4;
    cfg.dynamic.max_input_bytes = 8 << 20;
    cfg.dynamic.max_output_bytes = 8 << 20;
    cfg.write.retained_bytes = raw;
    cfg.write.accepted_bytes = 32 << 20;
    cfg.write.index_retained_bytes = q;
    cfg.write.index_retained_global_bytes = q;
    cfg.write.admission_timeout = timeout;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let mut tables = Vec::new();
    for &name in names {
        let spec = serde_json::from_value(serde_json::json!({
            "name":name, "columns":{"id":{"type":"int64"}, "body":{"type":"utf8"}},
            "keys":{"pk":["id"]}, "primary_key":"pk"
        }))
        .unwrap();
        let r = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: name.into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        tables.push(db.writer(&r.identity).unwrap());
    }
    (db, tables)
}

pub(super) async fn standard(
    dir: &tempfile::TempDir,
    names: &[&str],
) -> (Database<Memory>, Vec<WriteTable>) {
    setup(dir, names, 8 << 20, 2 << 20, Duration::from_secs(3)).await
}

async fn filled_borrowers(dir: &tempfile::TempDir) -> (Database<Memory>, Vec<WriteTable>) {
    let (db, tables) = standard(dir, &["first", "second", "waiting"]).await;
    fill(&tables[0], 4).await;
    fill(&tables[1], 3).await;
    (db, tables)
}

async fn assert_idle_after_turn(table: &WriteTable, expected: u64) {
    let turns = table.maintenance_sample().turns;
    table.inner.service.maintenance_lane.request(&table.inner);
    until(|| table.maintenance_sample().turns > turns && *table.inner.maintenance_idle.borrow())
        .await;
    assert_eq!(checkpoint(table), expected);
    assert_eq!(table.checkpoint_sample().phase, CheckpointPhase::Idle);
    assert!(!table.inner.maintenance.lock().unwrap().driving());
}

fn batch(id: i64, kib: usize) -> Put {
    Put::new(
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            (
                "body",
                Arc::new(StringArray::from(vec!["x".repeat(kib << 10)])),
            ),
            ("value", Arc::new(StringArray::from(vec!["v"]))),
        ])
        .unwrap(),
    )
}

fn checkpoint(table: &WriteTable) -> u64 {
    table.watermarks().unwrap().checkpointed().csn
}

pub(super) async fn fill(table: &WriteTable, n: i64) {
    for i in 0..n {
        let r = table.put(batch(i, 400)).await.unwrap();
        table.await_indexed(r.commit_point()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inflight_borrower_survives_zero_cut() {
    two_cuts(Duration::from_millis(499)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inflight_borrower_expires_before_late_second_cut() {
    two_cuts(Duration::from_millis(500)).await;
}

async fn two_cuts(elapsed: Duration) {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = setup(
        &dir,
        &["ta", "tb", "tc", "td"],
        4 << 20,
        256 << 10,
        Duration::from_millis(500),
    )
    .await;
    let (a, b) = (&tables[0], &tables[1]);
    let ledger = &a.inner.service.resources;
    let clock = ledger.pause_credit_clock();
    let mut writes = Vec::new();
    let hooks = &a.inner.hooks;
    hooks.pause_ingest.store(true, Ordering::Release);
    // Hold the suffix until the first cut captures exactly one revision.
    let install = &a.inner.publication_hooks;
    install.arm(CheckpointPhase::PrepareInstall);
    for i in 1..=4 {
        writes.push(a.submit_put(batch(i, 105)).await.unwrap());
        if i == 1 {
            until(|| hooks.ingest_entered.load(Ordering::Acquire)).await;
            hooks.next_ingest.armed.store(true, Ordering::Release);
        }
    }
    assert_eq!(a.watermarks().unwrap().committed().csn, 0);
    let waiting = tokio::spawn({
        let b = b.clone();
        async move { b.submit_put(batch(10, 435)).await }
    });
    until(|| ledger.write_credit_snapshot(b.identity()).waiters == 1).await;
    assert_eq!(checkpoint(a), 0);
    hooks.release();
    until(|| install.entered.load(Ordering::Acquire)).await;
    assert_eq!(a.checkpoint_sample().target.unwrap().csn, 1);
    hooks.next_ingest.release.notify_one();
    for write in writes {
        a.await_indexed(write.wait().await.unwrap().commit_point())
            .await
            .unwrap();
    }
    a.inner.checkpoint_hooks.hold();
    install.release.notify_one();
    until(|| a.inner.checkpoint_hooks.entered()).await;
    let s = ledger.write_credit_snapshot(b.identity());
    assert_eq!(checkpoint(a), 1);
    assert_eq!(a.checkpoint_sample().target.unwrap().csn, 4);
    let available = s.exclusive_limit + s.floating_limit - s.floating_used;
    assert_eq!(available, 3_630_185);
    assert_eq!(ledger.credit_demand().unwrap().0.floating_deficit, 13_932);
    assert_eq!(s.waiters, 1);
    assert!(!waiting.is_finished());
    clock.send_modify(|now| *now += elapsed);
    let before_deadline = elapsed < Duration::from_millis(500);
    if before_deadline {
        a.inner.checkpoint_hooks.release();
    }
    until(|| waiting.is_finished()).await;
    let result = waiting.await.unwrap();
    if before_deadline {
        assert!(result.is_ok(), "C={}, waiter={result:?}", checkpoint(a));
        result.unwrap().wait().await.unwrap();
        assert_eq!(checkpoint(a), 4);
    } else {
        a.inner.checkpoint_hooks.release();
        let Err(EngineError::AdmissionTimeout {
            waited,
            needed_bytes,
            available_bytes,
            ..
        }) = result
        else {
            panic!("expected admission timeout, got {result:?}");
        };
        assert_eq!(waited, Duration::from_millis(500));
        assert_eq!((needed_bytes, available_bytes), (3_644_117, 3_630_185));
        until(|| {
            checkpoint(a) == 4 && ledger.write_credit_snapshot(a.identity()).exclusive_used == 0
        })
        .await;
        let end = ledger.write_credit_snapshot(b.identity());
        assert_eq!(
            (
                end.exclusive_used,
                end.floating_used,
                end.waiters,
                end.waiting_bytes
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(b.watermarks().unwrap().committed().csn, 0);
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_borrower_reclaims_enough_before_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["a1", "a2", "b"]).await;
    let (a1, a2, b) = (&tables[0], &tables[1], &tables[2]);
    fill(a1, 7).await;
    fill(a2, 6).await;
    let result = b.submit_put(batch(99, 940)).await;
    assert!(
        result.is_ok(),
        "C=({},{}), waiter={result:?}",
        checkpoint(a1),
        checkpoint(a2)
    );
    result.unwrap().wait().await.unwrap();
    assert!(checkpoint(a1) > 0 && checkpoint(a2) > 0);
    db.close().await.unwrap();
}

fn queue(table: &WriteTable, claims: Vec<Claim>) -> WriteCreditWaiter {
    let admission = write_credit::admit_write(
        &table.inner.service.resources,
        table.identity(),
        claims,
        1,
        Duration::from_secs(5),
        "credit test",
    )
    .unwrap();
    let WriteAdmission::Wait { waiter } = admission else {
        panic!("expected credit deficit")
    };
    waiter
}

fn short_by(table: &WriteTable, bytes: u64) -> WriteCreditWaiter {
    let s = table
        .inner
        .service
        .resources
        .write_credit_snapshot(table.identity());
    let available = s.exclusive_limit - s.exclusive_used + s.floating_limit - s.floating_used;
    queue(
        table,
        vec![Claim::history(
            RAW_RETAINED,
            table.identity(),
            available + bytes,
            s.total_write_limit,
        )],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advancing_prefix_discounts_only_covered_bytes() {
    for enough in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (db, tables) = filled_borrowers(&dir).await;
        let (first, second, waiting) = (&tables[0], &tables[1], &tables[2]);
        first.inner.checkpoint_hooks.hold();
        first.request_maintenance().unwrap();
        until(|| first.inner.checkpoint_hooks.entered()).await;
        let ledger = &first.inner.service.resources;
        let covered = ledger
            .write_credit_snapshot(first.identity())
            .table_floating_used;
        let waiter = short_by(waiting, if enough { covered / 2 } else { covered + 1 });
        if enough {
            until(|| first.tables.scans() >= 2).await;
            assert_eq!(
                second
                    .inner
                    .credit_pressure_generation
                    .load(Ordering::Acquire),
                0
            );
        } else {
            // One worker is held by the first build. The second must already
            // be queued before that worker can complete and release credit.
            until(|| second.checkpoint_sample().phase == CheckpointPhase::Build).await;
        }
        first.inner.checkpoint_hooks.release();
        drop(waiter.acquire().await.unwrap());
        assert_eq!(checkpoint(first), 4);
        assert_eq!(checkpoint(second), if enough { 0 } else { 3 });
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_q_only_and_cancel_finish_exactly_the_accepted_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["first", "waiting"]).await;
    let (first, waiting) = (&tables[0], &tables[1]);
    fill(first, 2).await;
    let ledger = &first.inner.service.resources;
    first.inner.checkpoint_hooks.hold();
    let q = 2 << 20;
    assert!(ledger.used(Q_RETAINED) > 0);
    let waiter = queue(
        waiting,
        vec![
            Claim::global(Q_RETAINED, q, q),
            Claim::history(Q_RETAINED, waiting.identity(), q, q),
        ],
    );
    until(|| first.inner.checkpoint_hooks.entered()).await;
    let (demand, _) = ledger.credit_demand().unwrap();
    assert_eq!(demand.floating_deficit, 0);
    assert!(demand.global_q_deficit > 0);
    assert!(!first.inner.maintenance.lock().unwrap().driving());
    drop(waiter);
    assert!(ledger.credit_demand().is_none());
    assert!(
        !super::table_core::checkpoint_pressure(&first.inner)
            .unwrap()
            .credit
    );
    let later = first.put(batch(3, 1)).await.unwrap();
    first.await_indexed(later.commit_point()).await.unwrap();
    first.inner.checkpoint_hooks.release();
    until(|| checkpoint(first) == 2 && first.checkpoint_sample().phase == CheckpointPhase::Idle)
        .await;
    assert_idle_after_turn(first, 2).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heavy_ineligible_borrower_never_hides_healthy_alternative() {
    for case in ["backoff", "drop", "terminal", "pinned"] {
        let dir = tempfile::tempdir().unwrap();
        let (db, tables) = standard(&dir, &["heavy", "light", "waiting"]).await;
        let (heavy, light, waiting) = (&tables[0], &tables[1], &tables[2]);
        let ledger = &heavy.inner.service.resources;
        fill(light, 2).await;
        let mut pin = None;
        if case == "pinned" {
            pin = Some(
                ledger
                    .reserve(
                        &mut ledger.lock(),
                        vec![Claim::history(
                            RAW_RETAINED,
                            heavy.identity(),
                            2 << 20,
                            8 << 20,
                        )],
                        "retained only",
                    )
                    .unwrap(),
            );
        } else {
            fill(heavy, 4).await;
        }
        match case {
            "drop" => heavy.begin_drop("drop".into()).unwrap(),
            "backoff" => {
                let mut state = heavy.inner.maintenance.lock().unwrap();
                let deferred = state.checkpoint_epoch() + Duration::from_secs(30);
                state.defer_checkpoint_capacity(
                    EngineError::ResourceExhausted {
                        resource: "test quota",
                    },
                    &heavy.inner.service.config.checkpoint,
                    deferred,
                );
            }
            "terminal" => heavy
                .inner
                .checkpoint
                .lock()
                .unwrap()
                .block_publication(EngineError::Closed, &heavy.inner.index_changed),
            _ => {}
        }
        drop(short_by(waiting, 1).acquire().await.unwrap());
        assert_eq!(checkpoint(light), 2, "{case}");
        assert_eq!(
            heavy
                .inner
                .credit_pressure_generation
                .load(Ordering::Acquire),
            0,
            "{case}"
        );
        if case == "drop" {
            heavy.abort_drop("drop").unwrap();
        }
        drop(pin);
        let closed = db.close().await;
        if case == "terminal" {
            assert!(matches!(
                closed,
                Err(crate::catalog::CatalogError::RecoveryRequired(_))
            ));
        } else {
            closed.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_cut_retargets_after_install_without_a_second_submission() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = filled_borrowers(&dir).await;
    let (first, second, waiting) = (&tables[0], &tables[1], &tables[2]);
    // The selected borrower advances C, but this reader still owns its raw
    // bytes. No second submission supplies the signal for retargeting.
    let held = first.read_view().unwrap();
    first.inner.checkpoint_hooks.hold();
    let waiter = short_by(waiting, 256 << 10);
    until(|| first.inner.checkpoint_hooks.entered()).await;
    assert_eq!(
        second
            .inner
            .credit_pressure_generation
            .load(Ordering::Acquire),
        0
    );
    first.inner.checkpoint_hooks.release();
    drop(waiter.acquire().await.unwrap());
    assert_eq!((checkpoint(first), checkpoint(second)), (4, 3));
    assert!(
        first
            .inner
            .service
            .resources
            .write_credit_snapshot(first.identity())
            .table_floating_used
            >= 256 << 10
    );
    drop(held);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inflight_selection_cancelled_before_ingest_without_sticky_driving() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["first", "waiting"]).await;
    let (first, waiting) = (&tables[0], &tables[1]);
    first
        .inner
        .hooks
        .pause_ingest
        .store(true, Ordering::Release);
    // Stay above the 512 KiB exclusive floor after preparation shrinks the lease.
    let put = first.submit_put(batch(1, 700)).await.unwrap();
    until(|| first.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    assert!(
        first
            .inner
            .service
            .resources
            .write_credit_snapshot(first.identity())
            .table_floating_used
            > 0
    );
    let waiter = short_by(waiting, 1);
    until(|| {
        super::table_core::checkpoint_pressure(&first.inner)
            .unwrap()
            .credit
    })
    .await;
    assert_eq!(first.watermarks().unwrap().committed().csn, 0);
    drop(waiter);
    assert!(
        !super::table_core::checkpoint_pressure(&first.inner)
            .unwrap()
            .credit
    );
    first.inner.hooks.release();
    let point = put.wait().await.unwrap();
    first.await_indexed(point.commit_point()).await.unwrap();
    assert_idle_after_turn(first, 0).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_limit_without_shared_deficit_preserves_local_progress() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["local", "other"]).await;
    let (local, other) = (&tables[0], &tables[1]);
    fill(local, 1).await;
    fill(other, 3).await;
    local.inner.checkpoint_hooks.hold();
    let amount = 8 << 20;
    let waiter = queue(
        local,
        vec![Claim::history(
            RAW_RETAINED,
            local.identity(),
            amount,
            amount,
        )],
    );
    until(|| local.inner.checkpoint_hooks.entered()).await;
    let (demand, borrowers) = local.inner.service.resources.credit_demand().unwrap();
    assert_eq!((demand.floating_deficit, demand.global_q_deficit), (0, 0));
    assert_eq!(borrowers.len(), 1);
    assert!(borrowers[0].local_history_deficit);
    local.inner.checkpoint_hooks.release();
    drop(waiter.acquire().await.unwrap());
    assert_eq!((checkpoint(local), checkpoint(other)), (1, 0));
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn try_submit_and_zero_timeout_respect_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["a", "b"]).await;
    let (a, b) = (&tables[0], &tables[1]);
    let ledger = &a.inner.service.resources;
    let hold = ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::history(RAW_RETAINED, a.identity(), 8 << 20, 8 << 20)],
            "held",
        )
        .unwrap();
    let head = short_by(b, 100);
    let fast = b.try_submit_put(batch(1, 1));
    let zero = b
        .submit_put(Put::with_timeout(batch(2, 1).records, Duration::ZERO))
        .await;
    let blocked = |r: &Result<crate::api::PendingWrite, EngineError>| matches!(r, Err(EngineError::ReservationRejected(e)) if e.dimension=="write credit");
    let results = (blocked(&fast), blocked(&zero));
    drop(hold);
    drop(head.acquire().await.unwrap());
    db.close().await.unwrap();
    assert_eq!(results, (true, true));
}

#[path = "credit_progress_tests/growth.rs"]
mod growth;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poisoned_abort_cannot_restore_the_floor() {
    use crate::catalog::TableLifecycle;
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["abort", "sealed"]).await;
    let w = &tables[0];
    let ledger = &w.inner.service.resources;
    let sealed = &tables[1];
    sealed.begin_drop("seal".into()).unwrap();
    sealed.seal();
    sealed.abort_drop("seal").unwrap();
    assert_eq!(
        ledger
            .write_credit_snapshot(sealed.identity())
            .exclusive_limit,
        0
    );
    let id = w.identity().clone();
    let floor = || ledger.write_credit_snapshot(&id).exclusive_limit;
    let full = floor();
    let pin = ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::history(RAW_RETAINED, &id, 60, 8 << 20)],
            "pin",
        )
        .unwrap();
    let lifecycle = db.test_lifecycle();
    lifecycle
        .begin_drop(id.clone(), "drop".into())
        .await
        .unwrap();
    lifecycle
        .abort_drop(id.clone(), "other".into())
        .await
        .unwrap();
    assert_eq!(floor(), 60);
    lifecycle
        .abort_drop(id.clone(), "drop".into())
        .await
        .unwrap();
    assert_eq!(floor(), full);
    lifecycle
        .begin_drop(id.clone(), "drop".into())
        .await
        .unwrap();
    std::thread::scope(|s| {
        assert!(
            s.spawn(|| {
                let _guard = w.inner.gate.lock().unwrap();
                panic!("poison pending DROP gate");
            })
            .join()
            .is_err()
        );
    });
    let result = lifecycle.abort_drop(id.clone(), "drop".into()).await;
    let observed = (result.is_err(), w.inner.service.health.is_failed(), floor());
    drop(pin);
    let _ = db.close().await;
    assert_eq!(observed, (true, true, 60));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_indexed_borrower_requires_local_floor_progress() {
    let dir = tempfile::tempdir().unwrap();
    let (db, tables) = standard(&dir, &["local", "pinned"]).await;
    let (a, b) = (&tables[0], &tables[1]);
    let ledger = &a.inner.service.resources;
    let r = a.put(batch(1, 100)).await.unwrap();
    a.await_indexed(r.commit_point()).await.unwrap();
    fill(b, 3).await;
    let pinned = b.read_view().unwrap();
    b.request_maintenance().unwrap();
    until(|| checkpoint(b) == 3 && b.checkpoint_sample().phase == CheckpointPhase::Idle).await;
    assert_idle_after_turn(a, 0).await;
    let snapshot = || ledger.write_credit_snapshot(b.identity());
    let borrowed = snapshot().table_floating_used;
    let local = ledger.write_credit_snapshot(a.identity());
    assert_eq!(local.table_floating_used, 0);
    assert!(local.exclusive_used > 0 && borrowed > 0);
    a.inner.checkpoint_hooks.hold();
    let scans = a.tables.scans();
    let waiter = short_by(a, 1);
    until(|| a.tables.scans() >= scans + 2).await;
    let directed = a.inner.credit_pressure_generation.load(Ordering::Acquire);
    a.inner.checkpoint_hooks.release();
    let result = waiter.acquire().await;
    let cuts = (checkpoint(a), checkpoint(b));
    let held = snapshot().table_floating_used;
    drop(pinned);
    until(|| snapshot().table_floating_used == 0).await;
    drop(result.unwrap());
    assert_eq!(cuts, (1, 3));
    assert_ne!(directed, 0, "coordinator omitted A");
    assert_eq!(held, borrowed);
    db.close().await.unwrap();
}

#[path = "credit_progress_tests/round2.rs"]
mod round2;
