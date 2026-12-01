//! Golden workload tests for single-knob resource derivation (`resources.memory_limit`),
//! bounded incremental checkpoints, process-wide credit-based write backpressure, and
//! per-request admission timeouts.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array};
use serde_json::json;

use super::super::model::{self, Kind, Model, Op};
use super::super::{Result, Table, checkpoint, config, create, oracle, stages};
use crate::api::{
    Delete, EngineError, Put, QueryRequest, QueryableTracker, Update, Visibility, Writer,
};
use crate::common::config::KivoConfig;
use crate::database::Database;
use crate::storage;
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

fn padded_telemetry_batch(batch_idx: i64, rows_per_batch: i64, pad_len: usize) -> Op {
    let payload = "p".repeat(pad_len);
    let owned: Vec<(String, String, i64, String, Option<serde_json::Value>)> = (0..rows_per_batch)
        .map(|offset| {
            let ts = batch_idx * 100 + offset;
            (
                format!("tenant-{}", offset % 2),
                format!("dev-{batch_idx}"),
                ts,
                format!("site-{}", batch_idx % 3),
                Some(json!({
                    "batch": batch_idx,
                    "offset": offset,
                    "pad": payload,
                })),
            )
        })
        .collect();
    let borrowed: Vec<(&str, &str, i64, &str, Option<serde_json::Value>)> = owned
        .iter()
        .map(|(t, d, ts, s, v)| (t.as_str(), d.as_str(), *ts, s.as_str(), v.clone()))
        .collect();
    stages::telemetry(&borrowed)
}

fn dyn_types_row(id: i64, pad_len: usize) -> Op {
    let payload = "q".repeat(pad_len);
    let batch = model::records(vec![
        stages::column(
            "id",
            Arc::new(Int64Array::from_iter_values([id])) as ArrayRef,
        ),
        (
            Arc::new(storage::variant_field("value", true)),
            oracle::encoded_json(&[Some(json!({"id": id, "pad": payload}))]),
        ),
    ]);
    Op {
        kind: Kind::Put,
        batch,
    }
}

async fn apply_async(
    table: &WriteTable,
    kind: Table,
    op: &Op,
    timeout: Option<Duration>,
    model: &mut Model,
) -> Result<u64> {
    let ticket = match op.kind {
        Kind::Put => {
            table
                .submit_put(Put {
                    records: op.batch.clone(),
                    timeout,
                })
                .await?
        }
        Kind::Update => {
            table
                .submit_update(Update {
                    records: op.batch.clone(),
                    timeout,
                })
                .await?
        }
        Kind::Delete => {
            table
                .submit_delete(Delete {
                    keys: op.batch.clone(),
                    timeout,
                })
                .await?
        }
    };
    let receipt = ticket.wait().await?;
    let expected = model.apply(kind, receipt.original.revision, op);
    assert_eq!(receipt.original.affected_rows, expected);
    Ok(receipt.original.revision)
}

// Multi-thread runtime overlaps background incremental checkpoint publication
// with concurrent async writes and SQL queries under the minimum 512 MiB profile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minimal_memory_limit_runs_incremental_checkpoints_and_concurrent_queries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = KivoConfig::default();
    cfg.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
    cfg.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
    cfg.s3.bucket = "golden-minimal-memory".into();
    cfg.resources.memory_limit = Some(512 << 20);
    cfg.resources.local_disk_space = Some(8 << 30);
    cfg.compaction.enabled = true;
    cfg.compaction.interval = Duration::from_secs(3600);
    cfg.gc.enabled = true;
    cfg.gc.interval = Duration::from_secs(3600);
    cfg.resolve_resources()?;
    // Keep incremental anchor batches small so continuous writes trigger
    // multiple bounded checkpoint generations during the test.
    cfg.checkpoint.batch_bytes = 64 << 10;
    cfg.checkpoint.batch_rows = 32;
    cfg.checkpoint.trigger_bytes = 64 << 10;
    cfg.checkpoint.interval = Duration::from_millis(20);
    cfg.checkpoint.rows_per_file = 32;

    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg, "golden-512m".into()).await?;

    let profile = db.capacity_profile();
    assert_eq!(profile.memory_limit, 512 << 20);
    assert!(profile.m_maint >= 128 << 20);
    let partitioned =
        profile.m_maint + profile.m_write + profile.w_wait + profile.m_query + profile.m_cache;
    assert!(
        partitioned <= profile.memory_limit,
        "derived partitions ({partitioned}) must stay within memory_limit ({})",
        profile.memory_limit
    );

    let table = create(&db, Table::Telemetry).await?;
    let mut model = Model::default();
    let sql = "SELECT tenant, device, ts, site FROM telemetry ORDER BY tenant, device, ts";
    let mut schema = None;

    for batch_idx in 0..16_i64 {
        let put_op = padded_telemetry_batch(batch_idx, 12, 1024);
        apply_async(&table, Table::Telemetry, &put_op, None, &mut model).await?;
        if schema.is_none() {
            schema = Some(oracle::schema(&table, Table::Telemetry).await?);
        }

        if batch_idx % 4 == 1 {
            let update_rows = padded_telemetry_batch(batch_idx, 4, 0)
                .project(Kind::Update, &["tenant", "device", "ts", "site"]);
            apply_async(&table, Table::Telemetry, &update_rows, None, &mut model).await?;
        }
        if batch_idx % 4 == 3 {
            let delete_rows = padded_telemetry_batch(batch_idx, 2, 0)
                .project(Kind::Delete, Table::Telemetry.keys());
            apply_async(&table, Table::Telemetry, &delete_rows, None, &mut model).await?;
        }

        // Run a concurrent RealTime query every 4 batches and compare with oracle.
        if batch_idx % 4 == 3 {
            let rev = table.progress()?.ingested().revision;
            let (actual, error) = oracle::actual(&table, QueryRequest::new(sql)).await;
            assert!(
                error.is_none(),
                "concurrent RealTime query failed: {error:?}"
            );
            let ctx = oracle::context(
                Table::Telemetry,
                schema.clone().expect("schema captured"),
                &model.at(rev),
            )?;
            assert_eq!(
                actual,
                oracle::expected(&ctx, &QueryRequest::new(sql)).await?
            );
        }
    }

    // Wait for automatic incremental checkpoints to advance through multiple
    // generations without exhausting memory or checkpoint capacity.
    let final_ingested = table.progress()?.ingested();
    table.await_queryable(final_ingested.clone()).await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let progress = table.progress()?;
            let generation = table.read_view()?.directories().map_or(0, |d| d.generation);
            if progress.checkpoint().revision >= final_ingested.revision && generation >= 2 {
                return Ok::<_, EngineError>(());
            }
            if progress.checkpoint().revision < final_ingested.revision {
                let _ = table.request_checkpoint();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| "timed out waiting for incremental checkpoints to catch up")??;

    // If background checkpoints collapsed all remaining rows into < 2 rounds,
    // verify an extra write + checkpoint advances cleanly as well.
    let extra = padded_telemetry_batch(99, 8, 512);
    apply_async(&table, Table::Telemetry, &extra, None, &mut model).await?;
    checkpoint(&table).await?;

    let final_rev = table.progress()?.ingested().revision;
    let final_gen = table.read_view()?.directories().map_or(0, |d| d.generation);
    assert!(
        final_gen >= 2,
        "expected >= 2 checkpoint generations under incremental checkpointing, got {final_gen}"
    );
    assert_eq!(table.progress()?.checkpoint().revision, final_rev);

    // Verify final RealTime and Indexed query equivalence against the oracle.
    let ctx = oracle::context(
        Table::Telemetry,
        schema.expect("schema captured"),
        &model.at(final_rev),
    )?;
    let expected = oracle::expected(&ctx, &QueryRequest::new(sql)).await?;
    for visibility in [Visibility::RealTime, Visibility::Indexed] {
        let mut req = QueryRequest::new(sql);
        req.visibility = visibility;
        let (actual, error) = oracle::actual(&table, req).await;
        assert!(
            error.is_none(),
            "final {visibility:?} query failed: {error:?}"
        );
        assert_eq!(actual, expected, "final {visibility:?} rows diverged");
    }

    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}

// Multi-thread runtime lets a waiting `submit_put` block on the write credit
// queue while the main task verifies peer-table isolation, timeout zero side
// effects, and wakeup once a checkpoint releases retained write memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credit_backpressure_isolates_tables_and_enforces_put_timeout() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = config(&dir, "base");
    cfg.write.retained_bytes = 1 << 20;
    cfg.write.index_retained_global_bytes = 1 << 20;
    cfg.write.index_retained_bytes = 1 << 20;
    cfg.write.wait_bytes_limit = 2 << 20;
    cfg.write.admission_timeout = Duration::from_millis(120);
    // Disable automatic checkpoints so the test controls exact credit release timing.
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;

    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg, "golden-credit-bp".into()).await?;
    let heavy = create(&db, Table::Telemetry).await?;
    let peer = create(&db, Table::DynTypes).await?;
    let mut heavy_model = Model::default();
    let mut peer_model = Model::default();

    // Fill `heavy`'s exclusive pool and borrow from the shared floating pool
    // until a non-blocking `try_submit_put` is rejected by the write credit pool.
    let mut filled = 0_i64;
    let mut saturated = false;
    for batch_idx in 0..128_i64 {
        let op = padded_telemetry_batch(batch_idx, 4, 4 << 10);
        match op.submit(&heavy) {
            Ok(ticket) => {
                let receipt = ticket.wait().await?;
                heavy.await_queryable(receipt.revision()).await?;
                let expected = heavy_model.apply(Table::Telemetry, receipt.original.revision, &op);
                assert_eq!(receipt.original.affected_rows, expected);
                filled += 1;
            }
            Err(EngineError::ReservationRejected(_)) => {
                saturated = true;
                break;
            }
            Err(other) => return Err(format!("unexpected fill error: {other:?}").into()),
        }
    }
    assert!(
        filled > 0 && saturated,
        "expected heavy table to saturate write credits (filled={filled}, saturated={saturated})"
    );
    heavy.await_queryable(heavy.progress()?.ingested()).await?;

    // Pin the saturated view like an active slow reader so even when
    // backpressure triggers an urgent background checkpoint, the old retained
    // leases remain held until `pin` drops.
    let pin = heavy.read_view()?;

    // 1. Peer-table isolation: `peer` still owns its exclusive credit share and
    //    must accept a small write immediately without waiting on `heavy`.
    let peer_op = dyn_types_row(1, 2 << 10);
    apply_async(
        &peer,
        Table::DynTypes,
        &peer_op,
        Some(Duration::from_secs(2)),
        &mut peer_model,
    )
    .await?;

    // 2. Per-write timeout with zero side effects: a blocked `Put` on `heavy`
    //    times out before WAL append or revision assignment.
    let rev_before_timeout = heavy.progress()?.ingested().revision;
    let timed_out_op = padded_telemetry_batch(100, 4, 4 << 10);
    let timed_out = heavy
        .submit_put(Put::with_timeout(
            timed_out_op.batch.clone(),
            Duration::from_millis(120),
        ))
        .await;
    assert!(
        matches!(timed_out, Err(EngineError::AdmissionTimeout { .. })),
        "expected AdmissionTimeout while credits remain exhausted, got {timed_out:?}"
    );
    assert_eq!(
        heavy.progress()?.ingested().revision,
        rev_before_timeout,
        "timed-out Put must not advance ingested revision"
    );

    // 3. Backpressure wakeup: a waiting `Put` with a longer timeout parks in
    //    the credit queue while `pin` holds the retained leases, and wakes
    //    automatically once `pin` drops and the urgent checkpoint finishes.
    let waiting_op = padded_telemetry_batch(200, 4, 4 << 10);
    let heavy_clone = heavy.clone();
    let waiting_batch = waiting_op.batch.clone();
    let waiter = tokio::spawn(async move {
        let ticket = heavy_clone
            .submit_put(Put::with_timeout(waiting_batch, Duration::from_secs(15)))
            .await?;
        ticket.wait().await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiter.is_finished(),
        "waiting Put should stay parked in the credit queue while retained leases are pinned"
    );

    drop(pin);
    let receipt = waiter.await??;
    let expected_affected =
        heavy_model.apply(Table::Telemetry, receipt.original.revision, &waiting_op);
    assert_eq!(receipt.original.affected_rows, expected_affected);

    // Verify both tables match the independent oracle exactly.
    let heavy_schema = oracle::schema(&heavy, Table::Telemetry).await?;
    let heavy_sql = "SELECT tenant, device, ts, site FROM telemetry ORDER BY tenant, device, ts";
    let (heavy_actual, heavy_err) = oracle::actual(&heavy, QueryRequest::new(heavy_sql)).await;
    assert!(heavy_err.is_none(), "heavy query failed: {heavy_err:?}");
    let heavy_rev = heavy.progress()?.ingested().revision;
    let heavy_ctx = oracle::context(Table::Telemetry, heavy_schema, &heavy_model.at(heavy_rev))?;
    assert_eq!(
        heavy_actual,
        oracle::expected(&heavy_ctx, &QueryRequest::new(heavy_sql)).await?
    );

    let peer_schema = oracle::schema(&peer, Table::DynTypes).await?;
    let peer_sql = "SELECT id FROM dyn_types ORDER BY id";
    let (peer_actual, peer_err) = oracle::actual(&peer, QueryRequest::new(peer_sql)).await;
    assert!(peer_err.is_none(), "peer query failed: {peer_err:?}");
    let peer_rev = peer.progress()?.ingested().revision;
    let peer_ctx = oracle::context(Table::DynTypes, peer_schema, &peer_model.at(peer_rev))?;
    assert_eq!(
        peer_actual,
        oracle::expected(&peer_ctx, &QueryRequest::new(peer_sql)).await?
    );

    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}
