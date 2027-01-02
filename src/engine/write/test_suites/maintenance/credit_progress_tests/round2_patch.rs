//! Hold the accepted owner after lookup. The pin then limits only settlement.
use std::sync::atomic::Ordering;

use super::*;

fn arm(w: &WriteTable) {
    w.inner
        .hooks
        .pause_mutation_lookup
        .store(true, Ordering::Release);
}

async fn looked_up(w: &WriteTable, ticket: &PendingWrite) {
    tokio::select! {
        result = ticket.wait() => panic!("failed before lookup: {result:?}"),
        _ = until(|| w.inner.hooks.mutation_lookup_entered.load(Ordering::Acquire)) => {}
    }
}

async fn pressure(w: &WriteTable, payer: &WriteTable, ticket: &PendingWrite, leave: u64) {
    let ledger = &w.inner.service.resources;
    let _clock = ledger.pause_credit_clock();
    let before = checkpoint(payer);
    payer.inner.checkpoint_hooks.hold();
    let pin = pin_global(w, leave);
    w.inner.hooks.release();
    blocked(w, payer, ticket).await;
    let deficit = ledger.credit_demand().unwrap().0.global_q_deficit;
    assert!(deficit > 0 && deficit <= payer.golden_retained_bytes());
    payer.inner.checkpoint_hooks.release();
    let result = ticket.wait().await.unwrap();
    assert!(checkpoint(payer) > before);
    drop(pin);
    w.await_indexed(result.commit_point()).await.unwrap();
    idle(w).await;
}

async fn fill(db: &Database<Memory>) -> WriteTable {
    let payer = items(db, "payer").await;
    let commit = payer
        .put(Put::new(batch(&(0..700).collect::<Vec<_>>(), "x")))
        .await
        .unwrap();
    payer.await_indexed(commit.commit_point()).await.unwrap();
    idle(&payer).await;
    payer
}

fn limits(dir: &tempfile::TempDir) -> KivoConfig {
    let mut cfg = config(dir);
    cfg.write.index_retained_bytes = 16 << 20;
    cfg.write.index_retained_global_bytes = 16 << 20;
    cfg
}

#[tokio::test]
async fn scattered_concurrent_member_growth() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(limits(&dir)).await;
    let w = items(&db, "items").await;
    let ids = (0..512).collect::<Vec<_>>();
    w.put(Put::new(batch(&ids, "old"))).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    let selected = ids.iter().copied().step_by(64).collect::<Vec<_>>();
    let other = ids
        .into_iter()
        .filter(|id| id % 64 != 0)
        .collect::<Vec<_>>();
    arm(&w);
    let ticket = w
        .try_submit_update_paths(paths(&selected, "x", "late"))
        .unwrap();
    looked_up(&w, &ticket).await;
    let earlier = w.update_paths(paths(&other, "x", "first")).await.unwrap();
    w.await_indexed(earlier.commit_point()).await.unwrap();
    let relookups = w.write_totals().mutation_relookups;
    // Eight scattered singletons fit in the spare 40 KiB without the 504
    // earlier cells. Revalidation must enlarge the touched member slices.
    pressure(&w, &w, &ticket, 40 << 10).await;
    assert_eq!(w.write_totals().mutation_relookups, relookups);
    for (value, n) in [("late", 8), ("first", 504)] {
        let sql = format!(
            "SELECT count(*) FROM items WHERE try_variant_get(value,'$.x','VARCHAR')='{value}'"
        );
        assert_eq!(count(&w, &sql).await, n);
    }
    close(db, [w]).await;
}

#[tokio::test]
async fn scattered_workspace_before_wal() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = limits(&dir);
    // Operation resolution needs 16 MiB. The 64 scattered chunks times 64 edits exceed it.
    cfg.write.index_workspace_bytes = 16 << 20;
    cfg.write.index_retained_bytes = 32 << 20;
    cfg.write.index_retained_global_bytes = 32 << 20;
    let db = database(cfg).await;
    let w = items(&db, "items").await;
    let ids = (0..4096).collect::<Vec<_>>();
    for slice in ids.chunks(256) {
        w.put(Put::new(batch(slice, "old"))).await.unwrap();
    }
    mutation_tests::checkpoint(&w).await;
    let before = committed(&w);
    let scattered = ids.into_iter().step_by(64).collect::<Vec<_>>();
    let mut request = paths(&scattered, "x", "change");
    request.edits = (0..64)
        .map(|i| PathEdit::SetPath {
            path: vec![format!("m{i}")],
            values: strings("change", scattered.len()),
        })
        .collect();
    let pending = w.submit_update_paths(request).await.unwrap();
    let result = pending.wait().await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "mutation Q workspace"
            })
        ),
        "{result:?}"
    );
    uncommitted(&w, &pending, before).await;
    assert_eq!(w.golden_retained_bytes(), 0);
    close(db, [w]).await;
}

async fn dynamic(wal_limit: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = limits(&dir);
    if wal_limit {
        cfg.wal.max_record_bytes = 32 << 10;
    }
    let db = database(cfg).await;
    let w = items(&db, "items").await;
    let ids = [1, 2];
    w.put(Put::new(batch(&ids, "kept"))).await.unwrap();
    mutation_tests::checkpoint(&w).await;
    // Two unequal strings force Variant buffer growth beyond logical size.
    let values = StringArray::from(vec!["a".repeat(60000), "b".repeat(20000)]);
    let patch =
        RecordBatch::try_from_iter([("id", ints(&ids)), ("value", Arc::new(values) as ArrayRef)])
            .unwrap();
    arm(&w);
    let ticket = w.try_submit_update(Update::new(patch)).unwrap();
    looked_up(&w, &ticket).await;
    if wal_limit {
        let ledger = &w.inner.service.resources;
        let _clock = ledger.pause_credit_clock();
        let pin = pin_global(&w, 0);
        let syncs = w.write_totals().wal_sync_calls;
        w.inner.hooks.release();
        let result = tokio::select! {
            result = ticket.wait() => result,
            _ = until(|| waiters(&w) > 0) => panic!("invalid WAL payload queued growth"),
        };
        assert!(
            matches!(
                result,
                Err(EngineError::ResourceExhausted {
                    resource: "WAL preparation/dispatch"
                })
            ),
            "{result:?}"
        );
        uncommitted(&w, &ticket, 1).await;
        assert_eq!(w.write_totals().wal_sync_calls, syncs);
        assert_eq!(w.golden_retained_bytes(), 0);
        assert_eq!(held(&w, RAW_RETAINED), 0);
        assert_eq!(ledger.used("accepted bytes"), 0);
        // Probe after cleanup. Even a waiter cancelled within the same poll
        // would have consumed the fresh ledger's first demand generation.
        let limit = w.inner.service.config.write.index_retained_global_bytes;
        let probe = super::super::queue(&w, vec![Claim::global(Q_RETAINED, limit, limit)]);
        assert_eq!(ledger.credit_demand().unwrap().0.generation, 1);
        drop(probe);
        drop(pin);
        close(db, [w]).await;
    } else {
        let payer = fill(&db).await;
        pressure(&w, &payer, &ticket, 0).await;
        assert!(w.inner.hooks.mutation_credit.lock().unwrap().is_none());
        let sql = "SELECT count(*) FROM items WHERE body='kept' AND
            length(try_variant_get(value,'$','VARCHAR'))=CASE id WHEN 1 THEN 60000 ELSE 20000 END";
        assert_eq!(count(&w, sql).await, 2);
        close(db, [w, payer]).await;
    }
}

#[tokio::test]
async fn sparse_dynamic_growth() {
    dynamic(false).await;
}

#[tokio::test]
async fn wal_failure_precedes_growth() {
    dynamic(true).await;
}
