//! A stored secondary key or body grows the decided relocation after lookup.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pool {
    Global,
    History,
    Raw,
}

async fn clustered(db: &Database<Memory>) -> WriteTable {
    create(db, json!({
        "name":"clustered","columns":{"id":{"type":"int64"},"bucket":{"type":"int64"},
            "tag":{"type":"utf8"},"body":{"type":"utf8"}},
        "keys":{"pk":["id"],"by_bucket":["bucket"],"by_tag":["tag"]},"primary_key":"pk",
        "analytics":{"layout":{"cluster_by":["bucket"]},"limits":crate::common::config::AnalyticsFormatLimits::correctness_profile()}
    })).await
}

fn row(id: i64, tag: &str, body: &str) -> Put {
    Put::new(
        RecordBatch::try_from_iter([
            ("id", ints(&[id])),
            ("bucket", ints(&[10])),
            ("tag", strings(tag, 1)),
            ("body", strings(body, 1)),
            ("value", strings("kept", 1)),
        ])
        .unwrap(),
    )
}

fn relocate(bucket: i64) -> Update {
    Update::new(
        RecordBatch::try_from_iter([("id", ints(&[1])), ("bucket", ints(&[bucket]))]).unwrap(),
    )
}

async fn exercise(pool: Pool, finish: Finish, group: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.write.index_retained_bytes = 4 << 20;
    cfg.write.index_retained_global_bytes = 8 << 20;
    cfg.write.retained_bytes = 8 << 20;
    let db = database(cfg).await;
    let w = clustered(&db).await;
    let borrower = items(&db, "borrower").await;
    let ledger = &w.inner.service.resources;
    let clock = ledger.pause_credit_clock();
    let tag = "t".repeat(1800);
    let body = "v".repeat(if pool == Pool::Raw { 192 << 10 } else { 1 });
    w.put(row(1, &tag, &body)).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    w.update(relocate(20)).await.unwrap();
    let [raw, q, actual_raw, actual_q] = w.inner.hooks.mutation_credit.lock().unwrap().unwrap();
    let (dimension, delta) = if pool == Pool::Raw {
        (RAW_RETAINED, actual_raw.checked_sub(raw).unwrap())
    } else {
        (Q_RETAINED, actual_q.checked_sub(q).unwrap())
    };
    assert!(delta > 0);
    mutation_tests::checkpoint(&w).await;
    let payer = if pool == Pool::Global { &borrower } else { &w };
    let seed = if pool == Pool::Global {
        Put::new(batch(&(0..300).collect::<Vec<_>>(), "x"))
    } else {
        row(2, "small", &"f".repeat(256 << 10))
    };
    let fill = payer.put(seed).await.unwrap();
    payer.await_indexed(fill.commit_point()).await.unwrap();
    idle(payer).await;
    let cut = checkpoint(payer);
    assert!(held(payer, dimension) > delta / 2);
    let before = committed(&w);
    payer.inner.checkpoint_hooks.hold();
    let barrier = &w.inner.hooks.group;
    barrier.hold();
    // Keep the prefix's admitted Q stable until the borrower is selected.
    let prefix = if group {
        w.hold_index_builds();
        let ticket = w.try_submit_put(row(3, "prefix", "p")).unwrap();
        barrier.ready(1).await;
        Some(ticket)
    } else {
        None
    };
    let pending = w.try_submit_update(relocate(30)).unwrap();
    barrier.ready(1 + usize::from(group)).await;
    let suffix = if group {
        let ticket = w.try_submit_put(row(4, "suffix", "s")).unwrap();
        barrier.ready(3).await;
        Some(ticket)
    } else {
        None
    };
    // Only the checkpoint can repay the missing half of the growth.
    // Keep the pin through completion so dropping it cannot grant the waiter.
    let pin = if pool == Pool::Global {
        pin_global(&w, delta / 2)
    } else {
        pin_history(&w, dimension, delta / 2)
    };
    barrier.release();
    blocked(&w, payer, &pending).await;
    let (demand, borrowers) = ledger.credit_demand().unwrap();
    assert_eq!(demand.global_q_deficit > 0, pool == Pool::Global);
    if pool != Pool::Global {
        assert!(
            borrowers
                .iter()
                .any(|b| &b.identity == w.identity() && b.local_history_deficit)
        );
    }
    if let Some(ticket) = prefix {
        assert_eq!(ticket.wait().await.unwrap().original.csn, before + 1);
        assert!(suffix.as_ref().unwrap().completion.borrow().is_none());
    }
    match finish {
        Finish::Commit => {
            payer.inner.checkpoint_hooks.release();
            let commit = pending.wait().await.unwrap();
            assert_eq!(commit.original.csn, before + 1 + u64::from(group));
            if let Some(ticket) = suffix {
                assert_eq!(ticket.wait().await.unwrap().original.csn, before + 3);
                w.release_index_builds();
            }
            assert!(checkpoint(payer) > cut);
            w.await_indexed(commit.commit_point()).await.unwrap();
            let sql = format!("SELECT count(*) FROM clustered WHERE id=1 AND bucket=30
                AND tag='{tag}' AND length(body)={} AND try_variant_get(value,'$','VARCHAR')='kept'", body.len());
            assert_eq!(count(&w, &sql).await, 1);
        }
        Finish::Timeout => {
            clock.send_modify(|now| *now += Duration::from_secs(5));
            let result = pending.wait().await;
            payer.inner.checkpoint_hooks.release();
            let Err(EngineError::ReservationRejected(reason)) = result else {
                panic!("{result:?}")
            };
            assert_eq!(
                (reason.dimension, reason.phase),
                (dimension, "decided mutation")
            );
            assert_eq!(reason.history.is_none(), pool == Pool::Global);
            assert_eq!(
                reason.required,
                if pool == Pool::Raw {
                    actual_raw
                } else {
                    actual_q
                }
            );
            assert_eq!(reason.available, reason.required - delta + delta / 2);
            uncommitted(&w, &pending, before).await;
        }
        Finish::Seal => {
            w.seal();
            payer.inner.checkpoint_hooks.release();
            assert!(matches!(pending.wait().await, Err(EngineError::Closed)));
            assert_eq!(committed(&w), before);
        }
    }
    assert_eq!(waiters(&w), 0);
    drop(pin);
    close(db, [w, borrower]).await;
}

#[tokio::test]
async fn relocation_borrower_progress() {
    exercise(Pool::Global, Finish::Commit, false).await;
}
#[tokio::test]
async fn relocation_prefix_and_suffix() {
    exercise(Pool::Global, Finish::Commit, true).await;
}
#[tokio::test]
async fn relocation_history_progress() {
    exercise(Pool::History, Finish::Commit, false).await;
}
#[tokio::test]
async fn relocation_raw_progress() {
    exercise(Pool::Raw, Finish::Commit, false).await;
}
#[tokio::test]
async fn relocation_timeout_before_wal() {
    for pool in [Pool::Global, Pool::History, Pool::Raw] {
        exercise(pool, Finish::Timeout, false).await;
    }
}
#[tokio::test]
async fn relocation_seal_drains() {
    for pool in [Pool::Global, Pool::History, Pool::Raw] {
        exercise(pool, Finish::Seal, false).await;
    }
}

#[tokio::test]
async fn close_drains_relocation_with_immediate_growth() {
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let db = database(config(&dir)).await;
    let w = clustered(&db).await;
    w.put(row(1, "old", &"v".repeat(192 << 10))).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    let group = &w.inner.hooks.group;
    group.hold();
    let ticket = w.try_submit_update(relocate(20)).unwrap();
    group.ready(1).await;
    // The close owner seals and unregisters the history before it waits for Accepted.
    assert!(futures_util::poll!(Box::pin(db.close())).is_pending());
    until(|| w.inner.closing.load(Ordering::Acquire)).await;
    group.release();
    let result = ticket.wait().await;
    let [raw, q, final_raw, final_q] = w.inner.hooks.mutation_credit.lock().unwrap().unwrap();
    assert!(final_raw + final_q > raw + q);
    assert_eq!(result.unwrap().original.csn, 2);
    close(db, [w]).await;
}
