//! Golden workload tests for request cancellation (`WriteTicket` and
//! `QueryCursor`) combined with `backlog.enabled = true` backpressure.
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::json;

use super::super::model::{self, Kind, Model, Op, Random};
use super::super::{Result, Table, checkpoint, config, create, oracle, stages};
use crate::api::{
    CheckpointTracker, CommitResult, EngineError, OperationState, OperationTracker, QueryRequest,
    QueryableTracker, Reader, RecordCursor, UnknownCause, Visibility,
};
use crate::database::Database;
use crate::query;
use crate::write::publication_tests::Memory;

fn padded_telemetry_row(tenant: &str, device: &str, ts: i64, pad_len: usize) -> Op {
    let payload = "x".repeat(pad_len);
    stages::telemetry(&[(
        tenant,
        device,
        ts,
        "site-a",
        Some(json!({"status": "ok", "pad": payload})),
    )])
}

async fn await_condition(
    timeout: Duration,
    label: &str,
    mut condition: impl FnMut() -> bool,
) -> Result<()> {
    tokio::time::timeout(timeout, async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| format!("timed out waiting for {label}"))?;
    Ok(())
}

// Multi-thread runtime is needed because writes commit through the write
// runtime while callers observe/cancel tickets and trigger automatic checkpoints.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_ticket_cancellation_under_backlog_headroom_preserves_accepted_commit() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let mut cfg = config(&dir, "base");
    cfg.backlog.enabled = true;
    cfg.backlog.pending_bytes = 1 << 20;
    cfg.backlog.high_bytes = 1;
    cfg.backlog.low_bytes = 0;
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;

    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "golden-cancel-write".into()).await?;
    let table = create(&db, Table::Telemetry).await?;
    let table_id = table.identity().clone();
    let mut model = Model::default();

    // Pause the write worker right before WAL ingest so accepted requests remain
    // in flight and occupy `pending_bytes`.
    table.hold_write_ingest();
    let mut accepted = Vec::new();
    let mut headroom_rejected = false;
    for index in 0..64_i64 {
        let op = padded_telemetry_row("t0", "d0", index, 512);
        match op.submit(&table) {
            Ok(ticket) => accepted.push((op, ticket)),
            Err(EngineError::Backlog {
                reason: "accepted completion headroom",
            }) => {
                headroom_rejected = true;
                break;
            }
            Err(other) => return Err(format!("unexpected submit failure: {other:?}").into()),
        }
    }
    assert!(
        !accepted.is_empty() && headroom_rejected,
        "expected accepted writes before pending_bytes headroom rejection (accepted={}, rejected={headroom_rejected})",
        accepted.len()
    );
    await_condition(Duration::from_secs(10), "write ingest barrier", || {
        table.write_ingest_entered()
    })
    .await?;

    assert!(table.backlog_sample().pending_bytes > 0);

    // Cancel caller observation via immediate deadline expiration AND by
    // dropping a polled `wait()` future. Neither cancels accepted work or
    // releases `pending_bytes` before actual completion.
    let first_id = accepted[0].1.operation_id().clone();
    let expired = accepted[0].1.wait_until(Instant::now()).await;
    assert!(
        matches!(
            expired,
            Err(EngineError::OutcomeUnknown {
                ref operation,
                cause: UnknownCause::Deadline,
                ..
            }) if operation == &first_id
        ),
        "expired ticket wait must report OutcomeUnknown(Deadline): {expired:?}"
    );
    {
        let wait_future = accepted[0].1.wait();
        tokio::pin!(wait_future);
        assert!(futures_util::poll!(&mut wait_future).is_pending());
    }
    assert!(table.backlog_sample().pending_bytes > 0);

    // Even after dropping the last ticket of every accepted request, their
    // reservations stay held until the write worker actually completes them.
    let dropped_ticket_ids: Vec<_> = accepted
        .iter()
        .map(|(_, ticket)| ticket.operation_id().clone())
        .collect();
    let accepted_ops: Vec<_> = accepted.into_iter().map(|(op, _)| op).collect();
    let remaining_pending = table.backlog_sample().pending_bytes;
    assert!(remaining_pending > 0);
    // A write whose conservative reservation exceeds the remaining headroom
    // still hits `accepted completion headroom` while the dropped-ticket writes
    // are in flight.
    let headroom = cfg.backlog.pending_bytes.saturating_sub(remaining_pending) as usize;
    let probe_pad = (headroom / 2 + (4 << 10)).clamp(4 << 10, 600 << 10);
    let probe = padded_telemetry_row("t0", "d0", 999, probe_pad).submit(&table);
    assert!(
        matches!(
            probe,
            Err(EngineError::Backlog {
                reason: "accepted completion headroom",
            })
        ),
        "remaining_pending={remaining_pending} pending_limit={} probe_pad={probe_pad} probe={probe:?}",
        cfg.backlog.pending_bytes
    );

    // Release the ingest barrier and verify every cancelled-observer write
    // commits cleanly and resolves to its exact original CommitResult.
    table.release_write_ingest();
    await_condition(Duration::from_secs(15), "pending_bytes drain", || {
        table.backlog_sample().pending_bytes == 0
    })
    .await?;

    let mut committed = Vec::new();
    for (op, operation_id) in accepted_ops.into_iter().zip(dropped_ticket_ids.iter()) {
        let resolved = table.resolve_operation(operation_id.clone()).await?;
        let OperationState::Committed(found) = resolved.state else {
            panic!(
                "cancelled-observer accepted write {operation_id:?} did not commit: {resolved:?}"
            );
        };
        committed.push((op, found.result));
    }
    // Preparation completion order determines commit order; replay into the
    // reference model in committed revision order.
    committed.sort_by_key(|(_, receipt)| receipt.original.revision);
    let mut committed_receipts = Vec::with_capacity(committed.len());
    for (op, receipt) in committed {
        let expected_affected = model.apply(Table::Telemetry, receipt.original.revision, &op);
        assert_eq!(receipt.original.affected_rows, expected_affected);
        committed_receipts.push(receipt);
    }

    // Uncheckpointed bytes now exceed `high_bytes`, so new writes hit backlog
    // hysteresis and trigger automatic checkpointing.
    let follow_up = padded_telemetry_row("t1", "d1", 500, 1024);
    assert!(matches!(
        follow_up.submit(&table),
        Err(EngineError::Backlog {
            reason: "uncheckpointed high watermark",
        })
    ));
    assert!(table.backlog_sample().paused);

    let last_revision = committed_receipts.last().unwrap().revision();
    tokio::time::timeout(
        Duration::from_secs(20),
        table.await_checkpoint(last_revision),
    )
    .await
    .map_err(|_| "timed out awaiting backlog-triggered checkpoint")??;
    await_condition(
        Duration::from_secs(10),
        "uncheckpointed_bytes drain",
        || table.maintenance_sample().uncheckpointed_bytes == 0,
    )
    .await?;

    let after_resume = follow_up.submit(&table)?.wait().await?;
    assert!(!table.backlog_sample().paused);
    let expected_affected =
        model.apply(Table::Telemetry, after_resume.original.revision, &follow_up);
    assert_eq!(after_resume.original.affected_rows, expected_affected);
    table.await_queryable(after_resume.revision()).await?;

    let schema = oracle::schema(&table, Table::Telemetry).await?;
    let query = QueryRequest::new("SELECT * FROM telemetry ORDER BY tenant, device, ts");
    let (actual, error) = oracle::actual(&table, query.clone()).await;
    assert!(error.is_none(), "{error:?}");
    let ctx = oracle::context(
        Table::Telemetry,
        schema,
        &model.at(after_resume.original.revision),
    )?;
    assert_eq!(actual, oracle::expected(&ctx, &query).await?);

    // Reopen and verify the cancelled-observer operation IDs still resolve.
    assert!(db.close().await?.unresolved_operation.is_none());
    let reopened = Database::open(store, cfg, "golden-cancel-write".into()).await?;
    let recovered = reopened.writer(&table_id)?;
    for receipt in &committed_receipts {
        let state = recovered
            .resolve_operation(receipt.operation.clone())
            .await?
            .state;
        assert!(matches!(
            state,
            OperationState::Committed(found) if found.result == *receipt
        ));
    }
    assert!(reopened.close().await?.unresolved_operation.is_none());
    Ok(())
}

// Multi-thread runtime is needed because the query stream runs on the read
// runtime while foreground writes, checkpoints, and cancellations interact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_slow_query_releases_retained_view_backlog_and_unblocks_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(&dir, "base");
    cfg.checkpoint.rows_per_file = 8;
    cfg.backlog.enabled = true;
    cfg.backlog.retained_high_bytes = 1;
    cfg.backlog.retained_low_bytes = 0;

    let db = Database::initialize(
        Arc::new(Memory::default()),
        cfg,
        "golden-cancel-query".into(),
    )
    .await?;
    let table = create(&db, Table::Telemetry).await?;
    let mut model = Model::default();

    // Create 6 checkpointed base files + 1 indexed tail batch so streaming scans
    // yield multiple batches and pin both base and tail memory.
    for file_idx in 0..6_i64 {
        let rows: Vec<_> = (0..8_i64)
            .map(|offset| {
                (
                    format!("t{}", file_idx % 2),
                    format!("d{file_idx}"),
                    file_idx * 10 + offset,
                    format!("s{file_idx}"),
                    Some(json!({"file": file_idx, "offset": offset})),
                )
            })
            .collect();
        let borrowed: Vec<_> = rows
            .iter()
            .map(|(t, d, ts, s, v)| (t.as_str(), d.as_str(), *ts, s.as_str(), v.clone()))
            .collect();
        let op = stages::telemetry(&borrowed);
        let receipt = op.submit(&table)?.wait().await?;
        model.apply(Table::Telemetry, receipt.original.revision, &op);
        checkpoint(&table).await?;
    }
    let tail_op = stages::telemetry(&[
        ("t0", "d-tail", 500, "s-tail", Some(json!({"tail": 1}))),
        ("t1", "d-tail", 501, "s-tail", Some(json!({"tail": 2}))),
    ]);
    let tail_receipt = tail_op.submit(&table)?.wait().await?;
    model.apply(Table::Telemetry, tail_receipt.original.revision, &tail_op);
    table.await_queryable(tail_receipt.revision()).await?;

    let mut slow_req = QueryRequest::new("SELECT tenant, device, ts, site FROM telemetry");
    slow_req.visibility = Visibility::Indexed;
    slow_req.threads = Some(NonZeroUsize::new(1).unwrap());

    // Open two concurrent slow streaming cursors and consume only batch 1 each.
    let mut cursor_explicit = table.query(slow_req.clone()).await?;
    let mut cursor_by_id = table.query(slow_req.clone()).await?;
    assert!(cursor_explicit.next().await?.is_some());
    assert!(cursor_by_id.next().await?.is_some());
    assert_eq!(db.queries()?.len(), 2);

    // Checkpoint advances C while both cursors pin the older ReadView.
    checkpoint(&table).await?;
    assert!(table.maintenance_sample().retained_view_bytes > 0);

    let blocked_op = stages::telemetry(&[("t0", "d-new", 700, "s-new", Some(json!({"n": 1})))]);
    assert!(matches!(
        blocked_op.submit(&table),
        Err(EngineError::Backlog {
            reason: "retained view high watermark",
        })
    ));
    assert!(table.backlog_sample().paused);
    let ingested_while_blocked = table.progress()?.ingested();

    // Cancel the first cursor directly; its stream must terminate with Cancelled
    // (never Ok(None)) within the bounded result queue.
    cursor_explicit.cancel();
    let mut buffered = 0usize;
    let err = loop {
        match cursor_explicit.next().await {
            Ok(Some(_)) => buffered += 1,
            Ok(None) => panic!("cancelled cursor must not end with Ok(None)"),
            Err(error) => break error,
        }
    };
    assert!(matches!(err, EngineError::Cancelled), "{err:?}");
    assert!(buffered <= query::RESULT_QUEUE + 1, "{buffered}");
    drop(cursor_explicit);

    // While the second cursor is still active, writes remain backpressured.
    await_condition(Duration::from_secs(10), "first cursor deregister", || {
        db.queries().is_ok_and(|list| list.len() == 1)
    })
    .await?;
    assert!(matches!(
        blocked_op.submit(&table),
        Err(EngineError::Backlog {
            reason: "retained view high watermark",
        })
    ));

    // Cancel the second cursor via `Database::cancel_query(id)`.
    db.cancel_query(cursor_by_id.id())?;
    let err = loop {
        match cursor_by_id.next().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("database-cancelled cursor must not end with Ok(None)"),
            Err(error) => break error,
        }
    };
    assert!(matches!(err, EngineError::Cancelled), "{err:?}");
    drop(cursor_by_id);

    await_condition(Duration::from_secs(10), "retained view drain", || {
        db.queries().is_ok_and(|list| list.is_empty())
            && table.maintenance_sample().retained_view_bytes == 0
            && table.golden_retained_bytes() == 0
    })
    .await?;
    assert_eq!(table.progress()?.ingested(), ingested_while_blocked);
    assert_eq!(table.read_sample().query_errors.cancelled, 2);

    // Backpressure clears and the previously rejected write succeeds.
    let resumed = blocked_op.submit(&table)?.wait().await?;
    assert!(!table.backlog_sample().paused);
    model.apply(Table::Telemetry, resumed.original.revision, &blocked_op);
    table.await_queryable(resumed.revision()).await?;

    // Also verify implicit cancellation via `drop(cursor)` mid-stream unblocks
    // retained-view backpressure without leaking registrations or leases.
    let mut cursor_dropped = table.query(slow_req).await?;
    assert!(cursor_dropped.next().await?.is_some());
    checkpoint(&table).await?;
    assert!(table.maintenance_sample().retained_view_bytes > 0);
    let final_op = stages::telemetry(&[("t1", "d-new", 701, "s-new", Some(json!({"n": 2})))]);
    assert!(matches!(
        final_op.submit(&table),
        Err(EngineError::Backlog {
            reason: "retained view high watermark",
        })
    ));
    drop(cursor_dropped);
    await_condition(Duration::from_secs(10), "dropped cursor drain", || {
        db.queries().is_ok_and(|list| list.is_empty())
            && table.maintenance_sample().retained_view_bytes == 0
            && table.golden_retained_bytes() == 0
    })
    .await?;

    let final_receipt = final_op.submit(&table)?.wait().await?;
    model.apply(Table::Telemetry, final_receipt.original.revision, &final_op);
    table.await_queryable(final_receipt.revision()).await?;

    let schema = oracle::schema(&table, Table::Telemetry).await?;
    let verify_req = QueryRequest::new("SELECT * FROM telemetry ORDER BY tenant, device, ts");
    let (actual, error) = oracle::actual(&table, verify_req.clone()).await;
    assert!(error.is_none(), "{error:?}");
    let ctx = oracle::context(
        Table::Telemetry,
        schema,
        &model.at(final_receipt.original.revision),
    )?;
    assert_eq!(actual, oracle::expected(&ctx, &verify_req).await?);

    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}

// Multi-thread runtime is needed to run concurrent writers, cancelling readers,
// and automatic backlog-driven checkpoints simultaneously.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backlog_enabled_concurrent_writes_and_query_cancellations_stay_consistent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(&dir, "base");
    cfg.backlog.enabled = true;
    cfg.backlog.high_bytes = 24 << 10;
    cfg.backlog.low_bytes = 8 << 10;
    cfg.backlog.retained_high_bytes = 64 << 10;
    cfg.backlog.retained_low_bytes = 16 << 10;
    cfg.checkpoint.interval = Duration::from_millis(40);
    cfg.checkpoint.trigger_bytes = 8192;
    cfg.checkpoint.rows_per_file = 16;

    let db = Database::initialize(
        Arc::new(Memory::default()),
        cfg,
        "golden-cancel-concurrent".into(),
    )
    .await?;
    let table = create(&db, Table::Telemetry).await?;
    let mut model = Model::default();

    let seed_op = stages::telemetry(&[
        ("t0", "d0", 1, "s0", Some(json!({"seed": 1}))),
        ("t1", "d1", 2, "s1", Some(json!({"seed": 2}))),
    ]);
    let seed_receipt = seed_op.submit(&table)?.wait().await?;
    model.apply(Table::Telemetry, seed_receipt.original.revision, &seed_op);
    table.await_queryable(seed_receipt.revision()).await?;

    let done = Arc::new(AtomicBool::new(false));
    let backlog_hits = Arc::new(AtomicUsize::new(0));
    let cancelled_ticket_waits = Arc::new(AtomicUsize::new(0));
    let completed_queries = Arc::new(AtomicUsize::new(0));
    let cancelled_queries = Arc::new(AtomicUsize::new(0));

    let write_worker = |worker_seed: u64| {
        let table = table.clone();
        let backlog_hits = backlog_hits.clone();
        let cancelled_ticket_waits = cancelled_ticket_waits.clone();
        async move {
            let mut rng = Random(worker_seed);
            let mut journal: Vec<(Op, CommitResult)> = Vec::new();
            for step in 0..40 {
                for op in model::generated(Table::Telemetry, step / 10, step, &mut rng) {
                    if op.kind == Kind::Update
                        && op.batch.num_columns() == Table::Telemetry.keys().len()
                    {
                        continue;
                    }
                    let deadline = Instant::now() + Duration::from_secs(30);
                    let ticket = loop {
                        match op.submit(&table) {
                            Ok(ticket) => break ticket,
                            Err(EngineError::Backlog { .. }) => {
                                backlog_hits.fetch_add(1, Ordering::Relaxed);
                                assert!(
                                    Instant::now() < deadline,
                                    "writer stuck in backlog without recovery"
                                );
                                tokio::task::yield_now().await;
                            }
                            Err(error) => {
                                return Err::<_, Box<dyn std::error::Error + Send + Sync>>(
                                    format!("unexpected write admission error: {error:?}").into(),
                                );
                            }
                        }
                    };
                    // Periodically cancel/expire the caller's wait on an accepted
                    // ticket, then recover the exact committed outcome.
                    let receipt = if step % 4 == 0 {
                        match ticket.wait_until(Instant::now()).await {
                            Ok(result) => result,
                            Err(EngineError::OutcomeUnknown {
                                cause: UnknownCause::Deadline,
                                ..
                            }) => {
                                cancelled_ticket_waits.fetch_add(1, Ordering::Relaxed);
                                ticket.wait().await?
                            }
                            Err(error) => return Err(error.into()),
                        }
                    } else {
                        ticket.wait().await?
                    };
                    journal.push((op, receipt));
                }
            }
            Ok(journal)
        }
    };

    let reader_task = {
        let table = table.clone();
        let done = done.clone();
        let completed_queries = completed_queries.clone();
        let cancelled_queries = cancelled_queries.clone();
        async move {
            let mut iteration = 0usize;
            while !done.load(Ordering::Acquire) || cancelled_queries.load(Ordering::Relaxed) < 4 {
                let mut req = QueryRequest::new("SELECT tenant, device, ts, site FROM telemetry");
                req.visibility = if iteration.is_multiple_of(2) {
                    Visibility::RealTime
                } else {
                    Visibility::Indexed
                };
                req.threads = Some(NonZeroUsize::new(1).unwrap());
                let mut cursor = table.query(req).await?;
                if iteration.is_multiple_of(2) {
                    // Cancel mid-stream (either before or after batch 1).
                    let _ = cursor.next().await;
                    cursor.cancel();
                    loop {
                        match cursor.next().await {
                            Ok(Some(_)) => {}
                            Ok(None) | Err(EngineError::Cancelled) => break,
                            Err(error) => {
                                return Err::<(), Box<dyn std::error::Error + Send + Sync>>(
                                    error.into(),
                                );
                            }
                        }
                    }
                    cancelled_queries.fetch_add(1, Ordering::Relaxed);
                } else {
                    while cursor.next().await?.is_some() {}
                    completed_queries.fetch_add(1, Ordering::Relaxed);
                }
                iteration += 1;
                if done.load(Ordering::Acquire) && iteration >= 16 {
                    break;
                }
            }
            Ok(())
        }
    };

    let writers = async {
        let (left, right) = tokio::join!(write_worker(17), write_worker(101));
        done.store(true, Ordering::Release);
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((left?, right?))
    };

    let (journals, reader_result) = tokio::join!(writers, reader_task);
    reader_result?;
    let (mut journal, right_journal) = journals?;
    journal.extend(right_journal);
    journal.sort_by_key(|(_, receipt)| receipt.original.revision);

    // Every accepted write must appear with contiguous revisions and exact
    // model-matched affected_rows.
    let mut previous = seed_receipt.original.revision;
    for (op, receipt) in &journal {
        assert_eq!(receipt.original.revision, previous + 1);
        previous = receipt.original.revision;
        let expected_affected = model.apply(Table::Telemetry, receipt.original.revision, op);
        assert_eq!(receipt.original.affected_rows, expected_affected);
    }
    assert_eq!(table.progress()?.ingested().revision, previous);

    // Confirm backpressure and cancellations actually exercised both paths.
    assert!(
        backlog_hits.load(Ordering::Relaxed) > 0,
        "workload must trigger backlog backpressure"
    );
    assert!(
        cancelled_queries.load(Ordering::Relaxed) >= 4
            && completed_queries.load(Ordering::Relaxed) > 0,
        "workload must exercise both cancelled and completed queries"
    );

    // Drain queryability and final maintenance checkpoint through the automatic
    // maintenance owner, then verify exact state and zero leaked leases.
    let target = table.progress()?.ingested();
    table.await_queryable(target.clone()).await?;
    table.request_maintenance()?;
    tokio::time::timeout(Duration::from_secs(30), table.await_checkpoint(target))
        .await
        .map_err(|_| "timed out awaiting final maintenance checkpoint")??;
    await_condition(Duration::from_secs(10), "post-workload drain", || {
        db.queries().is_ok_and(|list| list.is_empty())
            && table.backlog_sample().pending_bytes == 0
            && table.maintenance_sample().retained_view_bytes == 0
            && table.golden_retained_bytes() == 0
    })
    .await?;

    let schema = oracle::schema(&table, Table::Telemetry).await?;
    let verify_sql = QueryRequest::new("SELECT * FROM telemetry ORDER BY tenant, device, ts");
    let ctx = oracle::context(Table::Telemetry, schema, &model.at(previous))?;
    let expected = oracle::expected(&ctx, &verify_sql).await?;
    for visibility in [Visibility::RealTime, Visibility::Indexed] {
        let mut req = verify_sql.clone();
        req.visibility = visibility;
        let (actual, error) = oracle::actual(&table, req).await;
        assert!(error.is_none(), "{visibility:?}: {error:?}");
        assert_eq!(actual, expected, "{visibility:?} final mismatch");
    }

    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}
