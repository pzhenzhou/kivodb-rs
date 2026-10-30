use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{Put, QueryableTracker, Writer};
use crate::domain::error::EngineError;
use crate::wal::LogIdentity;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coverage_is_reserved_before_prepare_and_rejected_vector_leaves_no_charge() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_result_records = 1;
    let (_, service, tables) = fixture(&c, &["coverage"]).await;
    let t = &tables[0];
    t.inner.hooks.prepare.lock().unwrap().0 = true;
    let first = t.submit_put(batch(vec![-1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    let used = service.resources.used("accepted bytes");
    let rejected = t.submit_put(batch(vec![2]));
    t.inner.hooks.release();
    assert!(
        matches!(rejected, Err(EngineError::ReservationRejected(e)) if e.dimension == "revision coverage")
    );
    assert!(used > 0);
    let committed = first.wait().await.unwrap();
    t.await_queryable(committed.revision()).await.unwrap();
    until(|| service.resources.used("accepted bytes") == 0).await;
    assert_eq!(t.progress().unwrap().ingested().revision, 1);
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
        let failed_waiter = t.await_queryable(result.revision()).await;
        assert!(failed_waiter.is_err());
        if source.retry_class() != crate::api::RetryClass::Transient {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(t.progress().unwrap().queryable().revision, 0);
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
        until(|| t.progress().unwrap().queryable().revision == 1).await;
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
    let mut tickets = vec![t.submit_put(batch(vec![1])).unwrap()];
    until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    for id in 2..=8 {
        tickets.push(t.submit_put(batch(vec![id])).unwrap());
    }
    assert_eq!(t.inner.gate.lock().unwrap().accepted, 8);
    t.inner.hooks.release();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    until(|| service.resources.used("accepted bytes") == 0).await;
    let pin = t.pin_ingested(0, 8).unwrap();
    let raw = pin.records().next().unwrap();
    let crate::wal::RecordBody::Data {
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
            LogIdentity {
                table_id: "structured".into(),
                history_epoch: "structured-history".into(),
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
        tickets.push(t.submit_put(Put { records }).unwrap());
        if id == 1 {
            until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
        }
    }
    assert_eq!(t.inner.gate.lock().unwrap().accepted, 8);
    t.inner.hooks.release();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    close(&service, &[t]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn q_capacity_rejects_before_accepted_and_checkpoint_releases_generation() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.index_retained_bytes = 2 << 20;
    c.write.index_retained_global_bytes = 2 << 20;
    let (_, service, tables) = fixture(&c, &["bounded"]).await;
    let t = &tables[0];
    super::publication_tests::bind(t, &c).await;
    let mut last = None;
    for id in 1..100 {
        match t.submit_put(batch(vec![id])) {
            Ok(ticket) => {
                let result = ticket.wait().await.unwrap();
                t.await_queryable(result.revision()).await.unwrap();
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
    assert!(last.original.revision < 99);
    let old = t.read_view().unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    assert!(
        t.submit_put(batch(vec![101])).is_err(),
        "old view keeps generation charge"
    );
    drop(old);
    until(|| service.resources.used("Q retained") == 0).await;
    let next = t.put(batch(vec![102])).await.unwrap();
    t.await_queryable(next.revision()).await.unwrap();
    assert_eq!(next.original.revision, last.original.revision + 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_schema_revision_consumes_coverage_headroom() {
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
    let record = crate::wal::DecidedRecord {
        revision: 1,
        schema_version: def.schema_version(),
        body: crate::wal::RecordBody::Schema { definition },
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
    assert_eq!(data.original.revision, 2);
    assert!(
        matches!(t.submit_put(batch(vec![2])), Err(EngineError::ReservationRejected(e)) if e.dimension == "revision coverage")
    );
    super::publication_tests::bind(&t, &c).await;
    t.await_queryable(data.revision()).await.unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target.revision, 2);
    close(&service, &[t]).await;
}

// Model the pre-reservation writer at its durable-decision boundary. This bypass
// exists only in the fixture: current admission must never produce this history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_unreserved_coverage_overflow_cannot_be_checkpointed_or_reclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_result_records = 1;
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["legacy_coverage"]).await;
    let t = &tables[0];
    let first = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    let mut record = t
        .inner
        .publication
        .lock()
        .unwrap()
        .runs
        .runs
        .get(&1)
        .unwrap()
        .record
        .clone();
    record.revision = 2;
    if let crate::wal::RecordBody::Data {
        operation_id,
        result,
        ..
    } = &mut record.body
    {
        *operation_id = "legacy-already-accepted".into();
        result.revision = 2;
    }
    service
        .wal
        .submit(crate::wal::AppendGroup {
            identity: t.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    t.inner
        .publication
        .lock()
        .unwrap()
        .runs
        .append(t.identity(), record, c.write.retained_bytes)
        .unwrap();
    t.inner.service.scheduler.request(&t.inner);
    let target = crate::api::RevisionToken {
        identity: t.identity().clone(),
        revision: 2,
    };
    t.await_queryable(target).await.unwrap();
    for _ in 0..2 {
        let result = match t.request_checkpoint() {
            Ok(ticket) => ticket.wait().await,
            Err(error) => Err(error),
        };
        assert!(matches!(
            result,
            Err(EngineError::CheckpointCapacity { .. })
        ));
        assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
        assert_eq!(t.progress().unwrap().ingested().revision, 2);
        assert!(t.submit_put(batch(vec![3])).is_err());
    }
    assert_eq!(t.inner.publication.lock().unwrap().runs.covered, 0);
    assert_eq!(t.inner.publication.lock().unwrap().runs.runs.len(), 2);
    close(&service, &tables).await;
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
    assert_eq!(t.progress().unwrap().ingested().revision, 0);
    drop(owner);
    assert_eq!(service.resources.used("Q retained"), 0);
    drop(t.reserve_index_nodes(&limits, 1).unwrap());
    close(&service, &tables).await;
    assert!(matches!(
        t.reserve_index_nodes(&limits, 1),
        Err(EngineError::Closed)
    ));
}
