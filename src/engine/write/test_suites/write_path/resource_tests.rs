use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{IndexTracker, Put, Writer};
use crate::domain::error::EngineError;
use crate::wal::TableHistory;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_capacity_is_reserved_before_prepare_and_rejection_leaves_no_charge() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.queue_capacity = 1;
    let (_, service, tables) = fixture(&c, &["coverage"]).await;
    let t = &tables[0];
    t.inner.hooks.prepare.lock().unwrap().0 = true;
    let first = t.try_submit_put(batch(vec![-1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    let used = service.resources.used("accepted bytes");
    let rejected = t.try_submit_put(batch(vec![2]));
    assert_eq!(service.resources.used("accepted bytes"), used);
    t.inner.hooks.release();
    assert!(
        matches!(rejected, Err(EngineError::ReservationRejected(e)) if e.dimension == "accepted requests")
    );
    assert!(used > 0);
    let committed = first.wait().await.unwrap();
    t.await_indexed(committed.commit_point()).await.unwrap();
    until(|| service.resources.used("accepted bytes") == 0).await;
    assert_eq!(t.watermarks().unwrap().committed().csn, 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn q_transient_recovers_without_new_i_but_capacity_and_corruption_do_not() {
    for source in [
        EngineError::Object(crate::object_store::ObjectError::Transient(
            "read unavailable".into(),
        )),
        EngineError::ResourceExhausted {
            resource: "injected Q capacity",
        },
        EngineError::Unsupported {
            operation: "injected reader",
        },
        EngineError::Corruption {
            reason: "injected identity mismatch".into(),
        },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.checkpoint.retry_interval = Duration::from_millis(20);
        c.checkpoint.retry_backoff_max = Duration::from_millis(40);
        let (_, service, tables) = fixture(&c, &["retry"]).await;
        let t = &tables[0];
        *t.inner.index_hooks.error.lock().unwrap() = Some(source.clone());
        let result = t.put(batch(vec![1])).await.unwrap();
        until(|| t.index_sample().retry.rounds == 1).await;
        let failed_waiter = t.await_indexed(result.commit_point()).await;
        assert!(failed_waiter.is_err());
        if source.retry_class() != crate::api::RetryClass::Transient {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(t.watermarks().unwrap().indexed().csn, 0);
            if matches!(source, EngineError::Corruption { .. }) {
                assert!(matches!(
                    t.resume_indexing(),
                    Err(EngineError::Corruption { .. })
                ));
                close(&service, &tables).await;
                continue;
            }
            t.resume_indexing().unwrap();
        }
        until(|| t.watermarks().unwrap().indexed().csn == 1).await;
        assert!(t.index_sample().retry.failure.is_none());
        assert!(failed_waiter.is_err());
        t.put(batch(vec![2])).await.unwrap();
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_small_dynamic_requests_exceed_three_and_raw_slice_keeps_lease() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.accepted_bytes = crate::common::config::WriteConfig::default().accepted_bytes;
    let (_, service, tables) = fixture(&c, &["small"]).await;
    let t = &tables[0];
    t.inner.hooks.pause_ingest.store(true, Ordering::Release);
    let mut tickets = vec![t.try_submit_put(batch(vec![1])).unwrap()];
    until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    for id in 2..=8 {
        tickets.push(t.try_submit_put(batch(vec![id])).unwrap());
    }
    assert_eq!(t.inner.gate.lock().unwrap().accepted, 8);
    t.inner.hooks.release();
    for observer in tickets {
        observer.wait().await.unwrap();
    }
    until(|| service.resources.used("accepted bytes") == 0).await;
    let pin = t.pin_committed(0, 8).unwrap();
    let raw = pin.records().next().unwrap();
    let crate::wal::CommitBody::Data {
        payload: Some(payload),
        ..
    } = &raw.record.body
    else {
        panic!("data");
    };
    let slice = payload.column(0).slice(0, 1);
    let raw_key = crate::resources::Key {
        dimension: "raw retained",
        history: Some(t.identity().clone()),
    };
    let before = *service.resources.lock().get(&raw_key).unwrap();
    drop(pin);
    close(&service, &tables).await;
    drop(tables);
    // Close drops runtime roots; the escaped Arrow allocation still owns its charge.
    let retained = service.resources.lock().get(&raw_key).copied().unwrap_or(0);
    assert!(retained > 0 && retained < before);
    assert_eq!(slice.len(), 1);
    drop(slice);
    assert_eq!(
        service.resources.lock().get(&raw_key).copied().unwrap_or(0),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_small_structured_requests_exceed_three() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.accepted_bytes = crate::common::config::WriteConfig::default().accepted_bytes;
    let (_, service, _) = fixture(&c, &[]).await;
    let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
        "name":"structured", "columns":{"id":{"type":"int64"}},
        "keys":{"pk":["id"]}, "primary_key":"pk",
        "value":{"mode":"nested","fields":{"text":{"type":"utf8"}}}
    }))
    .unwrap();
    let def = Arc::new(
        spec.compile(
            TableHistory {
                table_id: "structured".into(),
                history_id: "structured-history".into(),
            },
            &crate::common::config::SchemaLimits::default(),
        )
        .unwrap(),
    );
    service
        .wal
        .create_history(
            def.identity().clone(),
            crate::wal::SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(def.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let t = WriteTable::prepared(def, service.clone());
    t.activate().unwrap();
    t.inner.hooks.pause_ingest.store(true, Ordering::Release);
    let mut tickets = Vec::new();
    for id in 1..=8 {
        let source = batch(vec![id]).records;
        let value = arrow_array::StructArray::from(vec![(
            Arc::new(arrow_schema::Field::new(
                "text",
                arrow_schema::DataType::Utf8,
                false,
            )),
            source.column(1).clone(),
        )]);
        let records = arrow_array::RecordBatch::try_from_iter([
            ("id", source.column(0).clone()),
            ("value", Arc::new(value) as arrow_array::ArrayRef),
        ])
        .unwrap();
        tickets.push(
            t.try_submit_put(Put {
                records,
                timeout: None,
            })
            .unwrap(),
        );
        if id == 1 {
            until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
        }
    }
    assert_eq!(t.inner.gate.lock().unwrap().accepted, 8);
    t.inner.hooks.release();
    for observer in tickets {
        observer.wait().await.unwrap();
    }
    close(&service, &[t]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn q_capacity_rejects_before_accepted_and_checkpoint_releases_generation() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.index_retained_bytes = 512 << 10;
    c.write.index_retained_global_bytes = 512 << 10;
    let (_, service, tables) = fixture(&c, &["bounded"]).await;
    let t = &tables[0];
    super::publication_tests::bind(t, &c).await;
    let mut last = None;
    for id in 1..100 {
        match t.try_submit_put(batch(vec![id])) {
            Ok(observer) => {
                let result = observer.wait().await.unwrap();
                t.await_indexed(result.commit_point()).await.unwrap();
                last = Some(result);
            }
            Err(EngineError::ReservationRejected(e)) => {
                assert_eq!(e.dimension, "Q retained");
                break;
            }
            Err(e) => panic!("unexpected admission: {e}"),
        }
    }
    let last = last.unwrap();
    assert!(last.original.csn < 99);
    let keys = batch(vec![101]).records.project(&[0]).unwrap();
    assert!(matches!(
        t.update(crate::api::Update {
            records: keys,
            timeout: None
        })
        .await,
        Err(EngineError::InvalidInput { .. })
    ));
    assert_eq!(t.watermarks().unwrap().committed(), last.commit_point());
    let old = t.read_view().unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    assert!(
        t.try_submit_put(batch(vec![101])).is_err(),
        "old view keeps generation charge"
    );
    drop(old);
    until(|| service.resources.used("Q retained") == 0).await;
    let next = t.put(batch(vec![102])).await.unwrap();
    t.await_indexed(next.commit_point()).await.unwrap();
    assert_eq!(next.original.csn, last.original.csn + 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_schema_and_data_share_contiguous_checkpoint_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_result_records = 2;
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, _) = fixture(&c, &[]).await;
    let def = super::tests::definition("schema");
    let definition = crate::wal::SchemaDefinition {
        format_version: 1,
        definition: serde_json::to_value(def.as_ref()).unwrap(),
    };
    service
        .wal
        .create_history(def.identity().clone(), definition.clone())
        .await
        .unwrap();
    let record = crate::wal::CommitRecord {
        csn: 1,
        schema_version: def.schema_version(),
        body: crate::wal::CommitBody::Schema { definition },
    };
    service
        .wal
        .submit(crate::wal::AppendGroup {
            identity: def.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    let t = WriteTable::prepared(def, service.clone());
    t.replay(record).unwrap();
    t.activate().unwrap();
    let data = t.put(batch(vec![1])).await.unwrap();
    assert_eq!(data.original.csn, 2);
    let next = t.put(batch(vec![2])).await.unwrap();
    assert_eq!(next.original.csn, 3);
    super::publication_tests::bind(&t, &c).await;
    t.await_indexed(next.commit_point()).await.unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target, next.commit_point());
    close(&service, &[t]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_admission_uses_history_ledger_and_minimum_unit_returns_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    let limits = crate::common::config::AnalyticsFormatLimits::correctness_profile();
    let unit = crate::common::config::index_node_charge(limits.directory_page.decoded).unwrap();
    c.write.index_retained_bytes = unit;
    c.write.index_retained_global_bytes = unit;
    let (_, service, tables) = fixture(&c, &["nodes"]).await;
    let t = &tables[0];
    let owner = t.reserve_index_nodes(&limits, 1).unwrap();
    assert_eq!(owner.remaining_bytes().unwrap(), unit);
    assert!(matches!(t.reserve_index_nodes(&limits, 1),
        Err(EngineError::ReservationRejected(e)) if e.dimension == "Q retained"));
    assert_eq!(service.resources.used("Q retained"), unit);
    assert_eq!(t.watermarks().unwrap().committed().csn, 0);
    drop(owner);
    assert_eq!(service.resources.used("Q retained"), 0);
    drop(t.reserve_index_nodes(&limits, 1).unwrap());
    close(&service, &tables).await;
    assert!(matches!(
        t.reserve_index_nodes(&limits, 1),
        Err(EngineError::Closed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_thousand_row_narrow_batch_fits_default_workspace_and_tracks_live_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    let defaults = crate::common::config::WriteConfig::default();
    c.write.accepted_bytes = defaults.accepted_bytes;
    c.write.retained_bytes = defaults.retained_bytes;
    c.write.index_workspace_bytes = defaults.index_workspace_bytes;
    c.write.index_retained_bytes = defaults.index_retained_bytes;
    c.write.index_retained_global_bytes = defaults.index_retained_global_bytes;
    let (_, service, tables) = fixture(&c, &["narrow_10k"]).await;
    let t = &tables[0];

    let rows = 10_000_i64;
    let committed = t.put(batch((0..rows).collect())).await.unwrap();
    t.await_indexed(committed.commit_point()).await.unwrap();
    until(|| service.resources.used("accepted bytes") == 0).await;

    let raw_key = crate::resources::Key {
        dimension: "raw retained",
        history: Some(t.identity().clone()),
    };
    let q_retained = service.resources.used("Q retained");
    let raw_retained = service.resources.lock().get(&raw_key).copied().unwrap_or(0);
    // Post-index Q retained must stay tight (< 1 KiB/row, previously ~2.8 KiB/row)
    // and raw retained must stay proportional to live batch + primary-key buffers.
    assert!(
        q_retained > 0 && q_retained < (rows as u64) * 1024,
        "unexpected Q retained for {rows} narrow rows: {q_retained} bytes"
    );
    assert!(
        raw_retained > 0 && raw_retained < (rows as u64) * 512,
        "unexpected raw retained for {rows} narrow rows: {raw_retained} bytes"
    );
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_backpressure_waits_for_release_and_times_out_with_zero_side_effects() {
    use crate::api::{Put, QueryRequest, Reader, RecordCursor, Visibility};

    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.interval = std::time::Duration::ZERO;
    c.checkpoint.trigger_bytes = u64::MAX;
    c.write.index_retained_bytes = 256 << 10;
    c.write.index_retained_global_bytes = 256 << 10;
    c.write.retained_bytes = 256 << 10;
    let (_, service, tables) = fixture(&c, &["bp"]).await;
    service.open_query_storage().await.unwrap();
    let t = &tables[0];

    // Hold full Q retained so the table cannot admit new writes until released.
    let held = t.hold_retained_for_test(c.write.index_retained_bytes);
    let timed_out = t
        .put(Put::with_timeout(
            batch(vec![42]).records,
            std::time::Duration::from_millis(50),
        ))
        .await;
    assert!(
        matches!(timed_out, Err(EngineError::AdmissionTimeout { .. })),
        "expected AdmissionTimeout, got {timed_out:?}"
    );
    assert_eq!(t.watermarks().unwrap().committed().csn, 0);
    assert_eq!(
        service
            .resources
            .write_credit_snapshot(t.identity())
            .waiting_bytes,
        0
    );

    // Spawn a put with 5s timeout, release the hold after 30ms, and confirm
    // RealTime visibility immediately after put() returns Ok.
    let waiter_table = t.clone();
    let put_task = tokio::spawn(async move {
        waiter_table
            .put(Put::with_timeout(
                batch(vec![7, 8, 9]).records,
                std::time::Duration::from_secs(5),
            ))
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    drop(held);
    let committed = put_task.await.unwrap().unwrap();
    assert_eq!(committed.original.affected_rows, 3);

    let mut req = QueryRequest::new("SELECT count(*) FROM bp");
    req.visibility = Visibility::RealTime;
    let mut cursor = t.query(req).await.unwrap();
    let mut rows = 0i64;
    while let Some(b) = cursor.next().await.unwrap() {
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        for i in 0..col.len() {
            rows += col.value(i);
        }
    }
    assert_eq!(rows, 3);
    close(&service, &tables).await;
}

#[tokio::test]
async fn one_rate_token_across_physical_suffix_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.max_rps = 1;
    let (_, service, tables) = fixture(&c, &["rate"]).await;
    let w = &tables[0];
    let pricing = w
        .read_view()
        .unwrap()
        .roots()
        .physical_plan(&[], &[], c.write.accepted_bytes)
        .unwrap()
        .pricing;
    let suffix = Arc::new(super::lanes::PhysicalSuffix {
        pricing,
        remaining: Default::default(),
        retired: Default::default(),
    });
    w.inner.gate.lock().unwrap().suffix = Arc::downgrade(&suffix);
    let mut request = Box::pin(w.submit_put(batch(vec![1])));
    assert!(futures_util::poll!(&mut request).is_pending());
    assert_eq!(suffix.retired.receiver_count(), 1);
    assert_eq!(
        w.inner.gate.lock().unwrap().pending_remap,
        Default::default()
    );
    w.hold_write_ingest();
    drop(suffix);
    let pending = request.await.unwrap();
    let demand = w.inner.gate.lock().unwrap().pending_remap;
    assert_eq!(
        (demand.fixed, demand.member_cells, demand.member_path_bytes),
        (256, 0, 0)
    );
    assert!(matches!(
        w.submit_put(batch(vec![2])).await,
        Err(EngineError::RateLimited)
    ));
    assert_eq!(w.inner.gate.lock().unwrap().pending_remap, demand);
    w.release_write_ingest();
    assert_eq!(pending.wait().await.unwrap().original.csn, 1);
    close(&service, &tables).await;
    assert_eq!(
        w.inner.gate.lock().unwrap().pending_remap,
        Default::default()
    );
}
