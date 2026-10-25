use super::maintenance_tests::{checkpoint, create};
use super::publication_tests::{Memory, configured};
use super::tests::{batch, until};
use super::*;
use crate::api::{
    CheckpointTracker, EngineError, OperationState, OperationTracker, Put, QueryableTracker,
    ServiceLifecycle, Writer,
};
use crate::catalog::{CatalogError, DropOptions};
use crate::database::Database;
use crate::wal::RevisionToken;
fn drop_options(id: &str) -> DropOptions {
    DropOptions {
        operation_id: id.into(),
        if_exists: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_drop_detaches_name_before_accepted_work_and_retires_after_readers() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.catalog.drop_retention = Duration::ZERO;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "old").await;
    let other = create(&db, "other").await;
    let first = t.put(batch(vec![1, 1])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    checkpoint(&t).await;
    let view = t.read_view().unwrap();
    let consumer = t.retain_wal(first.revision()).unwrap();
    let original_base = view.resident_base().unwrap().clone();
    let escaped = original_base
        .data
        .values()
        .next()
        .unwrap()
        .column(0)
        .slice(0, 1);
    *t.inner.hooks.prepare.lock().unwrap() = (true, false, false);
    let accepted = t.submit_put(batch(vec![-1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    let receipt = tokio::time::timeout(
        Duration::from_secs(3),
        db.catalog().drop_table("old", drop_options("drop-old")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(receipt.identity.as_ref(), Some(t.identity()));
    assert!(matches!(
        t.submit_put(batch(vec![3])),
        Err(EngineError::Dropped)
    ));
    assert!(matches!(t.read_view(), Err(EngineError::Dropped)));
    assert!(matches!(
        db.catalog().open_table("old").await,
        Err(CatalogError::NotFound)
    ));
    // A distinct CREATE identity can reuse the name before the old work completes.
    let spec = serde_json::from_value(serde_json::json!({"name":"old","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let new = db
        .catalog()
        .create_table(
            spec,
            crate::catalog::CreateOptions {
                operation_id: "recreate-old".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    assert_ne!(&new.identity, t.identity());
    t.inner.hooks.release();
    let result = accepted.wait().await.unwrap();
    assert_eq!(result.original.affected_rows, 1);
    assert_eq!(result.original.revision, 2);
    until(|| t.inner.closing.load(Ordering::Acquire) && t.inner.close_done.borrow().is_some())
        .await;
    assert!(
        !t.inner
            .service
            .store
            .histories()
            .unwrap()
            .iter()
            .find(|h| &h.identity == t.identity())
            .unwrap()
            .retired
    );
    assert_eq!(view.resident_base().unwrap().primary.len(), 1);
    drop(view);
    assert!(!t.retirement_ready());
    drop(consumer);
    until(|| {
        t.inner
            .service
            .store
            .histories()
            .unwrap()
            .iter()
            .find(|h| &h.identity == t.identity())
            .unwrap()
            .retired
    })
    .await;
    assert_eq!(original_base.primary.len(), 1);
    drop(original_base);
    assert!(
        t.inner.service.resident_space.available_permits() < c.checkpoint.resident_bytes as usize
    );
    assert_eq!(escaped.len(), 1);
    assert_eq!(
        escaped
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    drop(escaped);
    until(|| {
        t.inner.service.resident_space.available_permits() == c.checkpoint.resident_bytes as usize
    })
    .await;
    let survived = other.put(batch(vec![7])).await.unwrap();
    db.close().await.unwrap();
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    assert_eq!(
        db.catalog().resolve_drop("drop-old".into()).await.unwrap(),
        receipt
    );
    assert!(db.writer(t.identity()).is_err());
    let other = db.writer(other.identity()).unwrap();
    assert!(matches!(
        other
            .resolve_operation(survived.operation)
            .await
            .unwrap()
            .state,
        OperationState::Committed(_)
    ));
    assert_eq!(
        db.catalog().open_table("old").await.unwrap().identity(),
        &new.identity
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_drop_keeps_barrier_and_exact_receipt_through_restart() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "unknown_drop").await;
    t.put(batch(vec![1])).await.unwrap();
    objects.mode.store(1, Ordering::Release);
    assert!(matches!(
        db.catalog()
            .drop_table("unknown_drop", drop_options("lost-drop"))
            .await,
        Err(CatalogError::OutcomeUnknown { .. })
    ));
    assert!(matches!(
        t.submit_put(batch(vec![2])),
        Err(EngineError::DropPending { .. })
    ));
    objects.mode.store(0, Ordering::Release);
    let r = db.catalog().resolve_drop("lost-drop".into()).await.unwrap();
    assert_eq!(r.identity.as_ref(), Some(t.identity()));
    until(|| t.inner.close_done.borrow().is_some()).await;
    assert!(
        !t.inner
            .service
            .store
            .histories()
            .unwrap()
            .iter()
            .find(|h| &h.identity == t.identity())
            .unwrap()
            .retired,
        "the default retirement deadline is still in the future"
    );
    let noop = db
        .catalog()
        .drop_table(
            "absent",
            DropOptions {
                operation_id: "noop-drop".into(),
                if_exists: true,
            },
        )
        .await
        .unwrap();
    assert!(noop.identity.is_none());
    assert_eq!(
        db.catalog().resolve_drop("noop-drop".into()).await.unwrap(),
        noop
    );
    db.close().await.unwrap();
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    assert_eq!(
        db.catalog().resolve_drop("lost-drop".into()).await.unwrap(),
        r
    );
    assert!(matches!(
        db.catalog().open_table("unknown_drop").await,
        Err(CatalogError::NotFound)
    ));
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backlog_hysteresis_preserves_results_and_rechecks_recovered_tail() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    c.backlog.high_bytes = 1;
    c.backlog.low_bytes = 0;
    c.checkpoint.interval = Duration::ZERO;
    c.checkpoint.trigger_bytes = u64::MAX;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "backlog").await;
    let first = t.put(batch(vec![1, 1])).await.unwrap();
    db.close().await.unwrap();
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    let t = db.writer(t.identity()).unwrap();
    assert!(matches!(
        t.submit_put(batch(vec![2])),
        Err(EngineError::Backlog { .. })
    ));
    assert!(t.backlog_sample().paused);
    t.await_checkpoint(first.revision()).await.unwrap();
    until(|| t.maintenance_sample().uncheckpointed_bytes == 0).await;
    let second = t.put(batch(vec![2])).await.unwrap();
    assert_eq!(second.original.revision, 2);
    assert!(
        matches!(t.resolve_operation(first.operation).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 2)
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backlog_headroom_retained_view_and_result_capacity_have_distinct_limits() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    c.backlog.retained_high_bytes = 1;
    c.backlog.retained_low_bytes = 0;
    c.checkpoint.max_result_records = 2;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects, c, "db".into()).await.unwrap();
    let t = create(&db, "limits").await;
    let first = t.put(batch(vec![1, 1])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    let view = t.read_view().unwrap();
    checkpoint(&t).await;
    assert!(matches!(
        t.submit_put(batch(vec![2])),
        Err(EngineError::Backlog {
            reason: "retained view high watermark"
        })
    ));
    drop(view);
    until(|| t.maintenance_sample().retained_view_bytes == 0).await;
    let second = t.put(batch(vec![1])).await.unwrap();
    checkpoint(&t).await;
    assert!(matches!(
        t.submit_put(batch(vec![3])),
        Err(EngineError::Backlog {
            reason: "complete result history capacity"
        })
    ));
    assert_eq!(t.progress().unwrap().ingested(), second.revision());
    assert!(
        matches!(t.resolve_operation(first.operation).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 2)
    );
    db.close().await.unwrap();
}

fn profile_batch(
    rows: usize,
    start: usize,
    width: usize,
    pk_width: usize,
    depth: usize,
    duplicate: bool,
) -> Put {
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
    use arrow_schema::{DataType, Field, Schema};
    let ids = (0..rows)
        .map(|n| {
            format!(
                "{}{:08}",
                "k".repeat(pk_width),
                if duplicate { start } else { start + n }
            )
        })
        .collect::<Vec<_>>();
    let mut value: ArrayRef = Arc::new(StringArray::from(vec!["v".repeat(width); rows]));
    for _ in 0..depth {
        value = Arc::new(StructArray::new(
            vec![Arc::new(Field::new(
                "child",
                value.data_type().clone(),
                true,
            ))]
            .into(),
            vec![value],
            None,
        ));
    }
    Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("tag", DataType::Int64, false),
                Field::new("value", value.data_type().clone(), true),
            ])),
            vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(Int64Array::from(vec![1; rows])),
                value,
            ],
        )
        .unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated process-wide allocation and maintained write-path profile"]
async fn profile_integrated_delivery() {
    // Representative cases, not a Cartesian matrix. Every round waits for C;
    // this measures a capacity-managed loop rather than ingestion-only speed.
    for (label, base_rows, rows, width, pk_width, depth, duplicate, table_count, slow_ms) in [
        ("small", 64, 1, 16, 8, 0, false, 1, 0),
        ("small_held", 64, 1, 16, 8, 0, false, 1, 0),
        ("medium", 512, 32, 128, 64, 2, false, 2, 0),
        ("overwrite_slow", 512, 16, 256, 64, 4, true, 1, 5),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.backlog.enabled = true;
        c.checkpoint.memory_bytes = 64 << 20;
        c.checkpoint.resident_bytes = 320 << 20;
        c.write.maintenance_bytes = 512 << 20;
        c.checkpoint.retry_interval = Duration::from_millis(5);
        c.dynamic.max_output_bytes = 8 << 20;
        let objects = Arc::new(Memory::default());
        let db = Database::initialize(objects.clone(), c.clone(), "profile".into())
            .await
            .unwrap();
        let mut tables = Vec::new();
        for n in 0..table_count {
            let name = format!("profile_{n}");
            let mut wire = serde_json::json!({"name":name,"columns":{"id":{"type":"utf8"},"tag":{"type":"int64"}},"keys":{"pk":["tag","id"],"tag":["tag"]},"primary_key":"pk","partition_key":"tag","value":{"nullable":true}});
            if label.starts_with("small") {
                wire["keys"].as_object_mut().unwrap().remove("tag");
                wire.as_object_mut().unwrap().remove("partition_key");
            }
            let spec = serde_json::from_value(wire).unwrap();
            let r = db
                .catalog()
                .create_table(
                    spec,
                    crate::catalog::CreateOptions {
                        operation_id: name,
                        if_not_exists: false,
                    },
                )
                .await
                .unwrap();
            let t = db.writer(&r.identity).unwrap();
            t.put(profile_batch(base_rows, 0, width, pk_width, depth, false))
                .await
                .unwrap();
            checkpoint(&t).await;
            tables.push(t);
        }
        let retained = tables[0].read_view().unwrap();
        objects.delay_ms.store(slow_ms, Ordering::Release);
        let mut latencies = Vec::new();
        let mut input_bytes = 0u64;
        let mut artifacts = 0;
        let mut logical = 0;
        let mut copies = 0;
        let mut wal_bytes = 0;
        let mut sync = 0;
        let mut conversion = 0;
        let mut ipc = 0;
        let mut max_backlog = 0;
        let mut max_age = 0;
        let mut max_q = 0;
        let mut max_c = 0;
        let rounds = if duplicate { 64 } else { 16 };
        super::tests::allocation::process_start();
        let started = Instant::now();
        let mut originals = Vec::new();
        for round in 0..rounds {
            let mut tickets = Vec::new();
            for t in &tables {
                if label == "small_held" {
                    t.inner.index_hooks.hold();
                }
                let input = profile_batch(
                    rows,
                    if duplicate {
                        1
                    } else {
                        base_rows + round * rows
                    },
                    width,
                    pk_width,
                    depth,
                    duplicate,
                );
                input_bytes += input::input_bytes(&input.records);
                let begin = Instant::now();
                tickets.push((t, begin, t.submit_put(input).unwrap()));
            }
            let completed = futures_util::future::join_all(tickets.into_iter().map(
                |(t, begin, ticket)| async move {
                    let result = ticket.wait().await.unwrap();
                    (t, begin.elapsed().as_micros(), result)
                },
            ))
            .await;
            for (t, latency, result) in completed {
                latencies.push(latency);
                if label == "small_held" {
                    assert!(t.progress().unwrap().queryable().revision < result.original.revision);
                    t.inner.index_hooks.release();
                }
                assert_eq!(result.original.affected_rows, rows as u64);
                originals.push((t.clone(), result));
                let s = t.last_write_sample();
                copies += s.wal.entry_copy_bytes;
                wal_bytes += s.wal.written_bytes;
                sync += s.wal.sync.as_micros();
                conversion += s.validation_digest.as_micros();
                ipc += s.ipc.as_micros();
                let m = t.maintenance_sample();
                logical += m.uncheckpointed_bytes;
                max_backlog = max_backlog.max(m.uncheckpointed_bytes);
                max_age = max_age.max(m.oldest_uncheckpointed_age.as_micros());
                max_q = max_q.max(m.queryable_lag);
                max_c = max_c.max(m.checkpoint_lag);
                checkpoint(t).await;
                artifacts += t.checkpoint_sample().utilization.artifact_bytes;
            }
        }
        let elapsed = started.elapsed();
        let (alloc_calls, alloc_bytes, moved) = super::tests::allocation::process_stop();
        latencies.sort();
        let quantile = |p: usize| latencies[(latencies.len() - 1) * p / 100];
        let m = tables[0].maintenance_sample();
        eprintln!(
            "delivery_profile case={label} base={base_rows} rows={rows} width={width} pk={pk_width} depth={depth} tables={table_count} concurrency={table_count} rounds={rounds} remote_delay_ms={slow_ms} duration_ms={} p50_us={} p95_us={} p99_us={} batches_s={:.2} rows_s={:.2} bytes_s={:.2} alloc_calls={alloc_calls} alloc_bytes={alloc_bytes} realloc_moved={moved} entry_copies={copies} wal_written={wal_bytes} validation_conversion_key_digest_us={conversion} ipc_us={ipc} sync_us={sync} max_backlog={max_backlog} max_age_us={max_age} max_q_lag={max_q} max_c_lag={max_c} end_backlog={} end_q_lag={} end_c_lag={} retained={} result_records={} rewrite_amplification={:.2} workspace={}",
            elapsed.as_millis(),
            quantile(50),
            quantile(95),
            quantile(99),
            latencies.len() as f64 / elapsed.as_secs_f64(),
            (rows * latencies.len()) as f64 / elapsed.as_secs_f64(),
            input_bytes as f64 / elapsed.as_secs_f64(),
            m.uncheckpointed_bytes,
            m.queryable_lag,
            m.checkpoint_lag,
            m.retained_view_bytes,
            m.result_records,
            artifacts as f64 / logical as f64,
            tables[0].checkpoint_sample().utilization.workspace_bytes
        );
        for (t, r) in &originals {
            assert!(
                matches!(t.resolve_operation(r.operation.clone()).await.unwrap().state,OperationState::Committed(saved) if saved.result.original == r.original)
            );
        }
        db.close().await.unwrap();
        let db = Database::open(objects, c, "profile".into()).await.unwrap();
        for (old, r) in originals {
            let t = db.writer(old.identity()).unwrap();
            assert!(
                matches!(t.resolve_operation(r.operation).await.unwrap().state,OperationState::Committed(saved) if saved.result.original==r.original)
            );
        }
        assert_eq!(retained.resident_base().unwrap().primary.len(), base_rows);
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn definite_drop_rejection_reopens_only_a_live_handle() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c, "db".into())
        .await
        .unwrap();
    let t = create(&db, "reject_drop").await;
    objects.mode.store(4, Ordering::Release);
    assert!(matches!(
        db.catalog()
            .drop_table("reject_drop", drop_options("reject"))
            .await,
        Err(CatalogError::Object(
            crate::object_store::ObjectError::Authorization(_)
        ))
    ));
    t.put(batch(vec![1])).await.unwrap();
    t.close().await.unwrap();
    t.abort_drop("reject");
    assert!(matches!(
        t.submit_put(batch(vec![1])),
        Err(EngineError::Closed)
    ));
    objects.mode.store(0, Ordering::Release);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn near_capacity_base_preserves_committed_result_when_rewrite_cannot_finish() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.max_rows = 256;
    c.checkpoint.rows_per_file = 256;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "capacity").await;
    let first = t.put(batch((0..256).collect())).await.unwrap();
    checkpoint(&t).await;
    let old = t.read_view().unwrap();
    let last = t.put(batch(vec![256])).await.unwrap();
    t.await_queryable(last.revision()).await.unwrap();
    let result = t.request_checkpoint().unwrap().wait().await;
    assert!(matches!(
        result,
        Err(EngineError::CheckpointCapacity { .. })
    ));
    assert_eq!(t.progress().unwrap().checkpoint(), first.revision());
    assert_eq!(t.progress().unwrap().ingested(), last.revision());
    assert!(t.submit_put(batch(vec![257])).is_err());
    assert_eq!(old.resident_base().unwrap().primary.len(), 256);
    assert!(matches!(
        db.close().await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    let t = db.writer(t.identity()).unwrap();
    assert!(
        matches!(t.resolve_operation(last.operation).await.unwrap().state,OperationState::Committed(r) if r.result.original == last.original)
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backlog_reserves_pending_completion_before_assigning_another_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    c.backlog.pending_bytes = input::shape(&batch(vec![-1]).records).unwrap().reservation(
        true,
        1,
        c.wal.max_record_bytes,
    );
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into())
        .await
        .unwrap();
    let t = create(&db, "headroom").await;
    *t.inner.hooks.prepare.lock().unwrap() = (true, false, false);
    let first = t.submit_put(batch(vec![-1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    assert!(matches!(
        t.submit_put(batch(vec![-1])),
        Err(EngineError::Backlog {
            reason: "accepted completion headroom"
        })
    ));
    assert_eq!(t.inner.gate.lock().unwrap().pending.len(), 1);
    t.inner.hooks.release();
    let committed = first.wait().await.unwrap();
    until(|| t.backlog_sample().pending_bytes == 0).await;
    assert_eq!(committed.original.revision, 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wal_watermarks_pause_only_the_growing_history_and_refresh_after_restart() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.wal.segment_bytes = 512 << 10;
    c.wal.max_record_bytes = 128 << 10;
    c.wal.max_group_bytes = 256 << 10;
    c.write.max_group_encoded_bytes = c.wal.max_group_bytes;
    c.dynamic.max_output_bytes = 96 << 10;
    c.checkpoint.memory_bytes = 64 << 20;
    c.checkpoint.resident_bytes = 320 << 20;
    c.write.maintenance_bytes = 1 << 30;
    c.backlog.enabled = true;
    c.backlog.wal_high_bytes = 4 * c.wal.segment_bytes;
    c.backlog.wal_low_bytes = 3 * c.wal.segment_bytes;
    c.checkpoint.retry_interval = Duration::from_millis(100);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let a = create(&db, "disk_a").await;
    let b = create(&db, "disk_b").await;
    until(|| a.backlog_sample().wal_bytes.is_some() && b.backlog_sample().wal_bytes.is_some())
        .await;
    let consumer = a
        .retain_wal(RevisionToken {
            identity: a.identity().clone(),
            revision: 0,
        })
        .unwrap();
    for _ in 0..64 {
        if a.backlog_sample()
            .wal_bytes
            .is_some_and(|n| n >= c.backlog.wal_high_bytes)
        {
            break;
        }
        let input = Put {
            records: RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(StringArray::from(vec!["x".repeat(64 << 10)])),
                ],
            )
            .unwrap(),
        };
        match a.put(input).await {
            Ok(_) => (),
            Err(EngineError::Backlog { .. }) => break,
            other => panic!("unexpected write outcome: {other:?}"),
        }
    }
    until(|| {
        a.backlog_sample()
            .wal_bytes
            .is_some_and(|n| n >= c.backlog.wal_high_bytes)
    })
    .await;
    assert!(matches!(
        a.submit_put(batch(vec![2])),
        Err(EngineError::Backlog { .. })
    ));
    assert!(b.backlog_sample().wal_bytes.unwrap() < c.backlog.wal_high_bytes);
    b.put(batch(vec![7])).await.unwrap();
    drop(consumer);
    checkpoint(&a).await;
    until(|| {
        a.backlog_sample()
            .wal_bytes
            .is_some_and(|n| n <= c.backlog.wal_low_bytes)
    })
    .await;
    a.put(batch(vec![3])).await.unwrap();
    let a_id = a.identity().clone();
    let b_id = b.identity().clone();
    db.close().await.unwrap();
    let db = Database::open(objects, c, "db".into()).await.unwrap();
    let a = db.writer(&a_id).unwrap();
    let b = db.writer(&b_id).unwrap();
    until(|| a.backlog_sample().wal_bytes.is_some() && b.backlog_sample().wal_bytes.is_some())
        .await;
    b.put(batch(vec![8])).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "bounded-backlog automatic maintenance delivery profile"]
async fn profile_automatic_backlog_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    c.backlog.high_bytes = 64 << 10;
    c.backlog.low_bytes = 16 << 10;
    c.checkpoint.max_result_records = 300;
    c.checkpoint.memory_bytes = 64 << 20;
    c.checkpoint.resident_bytes = 320 << 20;
    c.write.maintenance_bytes = 512 << 20;
    c.checkpoint.trigger_bytes = u64::MAX;
    c.checkpoint.interval = Duration::from_secs(3600);
    c.checkpoint.retry_interval = Duration::from_millis(5);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), c.clone(), "auto".into())
        .await
        .unwrap();
    let t = create(&db, "auto_delivery").await;
    t.put(batch((0..64).collect())).await.unwrap();
    checkpoint(&t).await;
    let held = t.read_view().unwrap();
    objects.delay_ms.store(2, Ordering::Release);
    let mut originals = Vec::new();
    let mut paused = 0;
    let mut peak = 0;
    let mut ages = 0;
    let mut qlag = 0;
    let mut clag = 0;
    let mut latencies = Vec::new();
    let started = Instant::now();
    for _ in 0..256 {
        loop {
            assert!(started.elapsed() < Duration::from_secs(60));
            let start = Instant::now();
            match t.submit_put(batch(vec![1, 1])) {
                Ok(ticket) => {
                    originals.push(ticket.wait().await.unwrap());
                    latencies.push(start.elapsed().as_micros());
                    break;
                }
                Err(EngineError::Backlog { .. }) => {
                    paused += 1;
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                Err(error) => panic!("unexpected admission failure: {error}"),
            }
        }
        let m = t.maintenance_sample();
        peak = peak.max(m.uncheckpointed_bytes);
        ages = ages.max(m.oldest_uncheckpointed_age.as_micros());
        qlag = qlag.max(m.queryable_lag);
        clag = clag.max(m.checkpoint_lag);
    }
    // Only the final drain is manual. All intermediate publication is caused
    // by the backlog policy, with byte/interval triggers effectively disabled.
    checkpoint(&t).await;
    let duration = started.elapsed();
    latencies.sort();
    let quantile = |p: usize| latencies[(latencies.len() - 1) * p / 100];
    let m = t.maintenance_sample();
    assert!(paused > 0);
    assert!(peak <= c.backlog.high_bytes + c.backlog.pending_bytes);
    assert_eq!(m.uncheckpointed_bytes, 0);
    assert_eq!(m.result_records, 257);
    eprintln!(
        "automatic_profile operations=256 rows=512 base=64 remote_delay_ms=2 old_view=true high=65536 low=16384 duration_ms={} paused_attempts={paused} p50_us={} p95_us={} p99_us={} batches_s={:.2} rows_s={:.2} peak_backlog={peak} max_age_us={ages} max_q_lag={qlag} max_c_lag={clag} end_backlog={} end_c_lag={} retained={} results={}",
        duration.as_millis(),
        quantile(50),
        quantile(95),
        quantile(99),
        256.0 / duration.as_secs_f64(),
        512.0 / duration.as_secs_f64(),
        m.uncheckpointed_bytes,
        m.checkpoint_lag,
        m.retained_view_bytes,
        m.result_records
    );
    db.close().await.unwrap();
    let db = Database::open(objects, c, "auto".into()).await.unwrap();
    let t = db.writer(t.identity()).unwrap();
    for r in originals {
        assert!(
            matches!(t.resolve_operation(r.operation).await.unwrap().state,OperationState::Committed(saved) if saved.result.original==r.original)
        );
    }
    assert_eq!(held.resident_base().unwrap().primary.len(), 64);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_queue_capacity_waits_without_failing_other_tables() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.write.queue_capacity = 1;
    c.checkpoint.workers = 2;
    c.catalog.drop_retention = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), c, "queue".into())
        .await
        .unwrap();
    let a = create(&db, "a").await;
    let b = create(&db, "b").await;
    let healthy = create(&db, "healthy").await;
    let consumer = a
        .retain_wal(RevisionToken {
            identity: a.identity().clone(),
            revision: 0,
        })
        .unwrap();
    a.put(batch(vec![1])).await.unwrap();
    checkpoint(&a).await;
    let fault = a.inner.service.store.sync_fault(a.identity());
    fault.arm(false);
    drop(consumer);
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    db.catalog()
        .drop_table("b", drop_options("queue-drop"))
        .await
        .unwrap();
    until(|| a.inner.service.wal.maintenance_busy_count() > 0).await;
    assert!(!a.inner.service.failed.load(Ordering::Acquire));
    healthy.put(batch(vec![7])).await.unwrap();
    fault.release();
    until(|| {
        a.inner
            .service
            .store
            .histories()
            .unwrap()
            .iter()
            .any(|h| &h.identity == b.identity() && h.retired)
    })
    .await;
    healthy.put(batch(vec![8])).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_reclaim_keeps_other_observations_fresh_and_close_drains() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    c.backlog.wal_high_bytes = 8 << 30;
    c.backlog.wal_low_bytes = 4 << 30;
    c.checkpoint.retry_interval = Duration::from_millis(30);
    let db = Database::initialize(Arc::new(Memory::default()), c, "observe".into())
        .await
        .unwrap();
    let a = create(&db, "a").await;
    let b = create(&db, "b").await;
    until(|| a.backlog_sample().wal_bytes.is_some() && b.backlog_sample().wal_bytes.is_some())
        .await;
    let consumer = a
        .retain_wal(RevisionToken {
            identity: a.identity().clone(),
            revision: 0,
        })
        .unwrap();
    a.put(batch(vec![1])).await.unwrap();
    checkpoint(&a).await;
    let fault = a.inner.service.store.sync_fault(a.identity());
    fault.arm(false);
    drop(consumer);
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    let held_at = Instant::now();
    until(|| {
        b.inner
            .backlog
            .lock()
            .unwrap()
            .wal
            .is_some_and(|(_, at)| at > held_at + Duration::from_millis(120))
    })
    .await;
    b.put(batch(vec![2])).await.unwrap();
    b.inner.backlog.lock().unwrap().fail_observation = true;
    until(|| b.backlog_sample().wal_bytes.is_none()).await;
    assert!(matches!(
        b.submit_put(batch(vec![3])),
        Err(EngineError::Backlog {
            reason: "WAL observation unavailable or stale"
        })
    ));
    b.inner.backlog.lock().unwrap().fail_observation = false;
    until(|| b.backlog_sample().wal_bytes.is_some()).await;
    b.put(batch(vec![3])).await.unwrap();
    let closing = {
        let a = a.clone();
        tokio::spawn(async move { a.close().await })
    };
    until(|| a.inner.index_stopped.load(Ordering::Acquire) && *a.inner.timer_done.borrow()).await;
    assert!(!closing.is_finished());
    fault.release();
    assert!(closing.await.unwrap().unwrap().failures.is_empty());
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resident_base_admission_preserves_handoff_and_recovery_capacity() {
    for count in [3, 4] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.resident_bytes = (count + 1) * c.checkpoint.memory_bytes;
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(memory.clone(), c.clone(), "bases".into())
            .await
            .unwrap();
        let mut tables = Vec::new();
        for n in 0..count {
            let t = create(&db, &format!("t{n}")).await;
            t.put(batch(vec![1])).await.unwrap();
            checkpoint(&t).await;
            tables.push(t);
        }
        for t in &tables {
            t.put(batch(vec![2])).await.unwrap();
            checkpoint(t).await;
        }
        let extra = create(&db, "extra").await;
        let put = extra.put(batch(vec![1])).await.unwrap();
        extra.await_queryable(put.revision()).await.unwrap();
        extra.request_checkpoint().unwrap().wait().await.unwrap();
        let objects = memory.objects.lock().unwrap().len();
        assert!(matches!(
            extra.publish_checkpoint().unwrap().wait().await,
            Err(EngineError::ReservationRejected(e)) if e.dimension == "resident histories"
        ));
        assert_eq!(memory.objects.lock().unwrap().len(), objects);
        extra.discard_local_checkpoint().await.unwrap();
        // The explicit failed attempt remains in the close report.
        let _ = db.close().await;
        drop(tables);
        drop(extra);
        drop(db);
        let reopened = Database::open(memory.clone(), c.clone(), "bases".into())
            .await
            .unwrap();
        reopened.close().await.unwrap();
        drop(reopened);
        if count == 4 {
            c.checkpoint.resident_bytes = 64 << 20;
            assert!(
                Database::open(memory.clone(), c.clone(), "bases".into())
                    .await
                    .is_err()
            );
            c.checkpoint.resident_bytes = 80 << 20;
            let recovered = Database::open(memory, c, "bases".into()).await.unwrap();
            recovered.close().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncertain_retirement_execution_still_seals_service() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.catalog.drop_retention = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), c, "retire-fail".into())
        .await
        .unwrap();
    let a = create(&db, "a").await;
    let b = create(&db, "b").await;
    let fault = a.inner.service.store.sync_fault(a.identity());
    fault.arm(true);
    let receipt = db
        .catalog()
        .drop_table("a", drop_options("failed-retire"))
        .await
        .unwrap();
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    fault.release();
    until(|| b.inner.service.failed.load(Ordering::Acquire)).await;
    assert!(b.put(batch(vec![1])).await.is_err());
    assert!(a.inner.service.store.is_failed());
    assert_eq!(
        db.catalog()
            .resolve_drop("failed-retire".into())
            .await
            .unwrap(),
        receipt
    );
    assert!(db.close().await.is_err());
}
