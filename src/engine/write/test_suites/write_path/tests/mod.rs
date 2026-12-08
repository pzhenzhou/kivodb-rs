use std::sync::atomic::AtomicUsize;

use arrow_array::types::Int8Type;
use arrow_array::{Array, Int8Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use tokio::{task, time};

use super::*;
use crate::api::{
    CheckpointTracker, OperationState, OperationTracker, Put, QueryableTracker, ServiceLifecycle,
    Writer,
};
use crate::catalog::TableSpec;
use crate::common::config::DynamicLimits;
use crate::common::identity::OperationId;
use crate::domain::error::{EngineError, UnknownCause};
use crate::wal::{
    LogIdentity, RecordBody, RecoveryBaseline, RecoveryReader, RevisionToken, SchemaDefinition,
    WalStorage, WalStore,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_i_order_duplicates_pending_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    *t.inner.hooks.prepare.lock().unwrap() = (true, false, false);
    let a = t.try_submit_put(batch(vec![-1, -1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    assert!(matches!(
        a.wait_until(Instant::now()).await,
        Err(EngineError::OutcomeUnknown {
            cause: UnknownCause::Deadline,
            ..
        })
    ));
    let b = t.try_submit_put(batch(vec![-1, -1, -1])).unwrap();
    assert!(a.operation_id().as_str() < b.operation_id().as_str());
    let b_result = b.wait().await.unwrap();
    assert_eq!(b_result.original.revision, 1);
    assert_eq!(b_result.original.affected_rows, 3);
    t.inner.hooks.pause_ingest.store(true, Ordering::Release);
    t.inner.hooks.prepare.lock().unwrap().2 = true;
    t.inner.hooks.changed.notify_all();
    until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    assert_eq!(t.progress().unwrap().ingested().revision, 1);
    assert!(matches!(
        t.resolve_operation(a.operation_id().clone())
            .await
            .unwrap()
            .state,
        OperationState::Pending
    ));
    assert!(matches!(
        a.wait_until(Instant::now()).await,
        Err(EngineError::OutcomeUnknown {
            cause: UnknownCause::Deadline,
            ..
        })
    ));
    t.inner.hooks.release();
    let a_result = a.wait().await.unwrap();
    assert_eq!(a_result.original.revision, 2);
    assert!(
        t.progress().unwrap().queryable().revision <= t.progress().unwrap().ingested().revision
    );
    assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
    let pin = t.pin_ingested(0, 2).unwrap();
    let records = pin.records().collect::<Vec<_>>();
    if let RecordBody::Data {
        mutations, payload, ..
    } = &records[1].record.body
    {
        assert_eq!(mutations.len(), 2);
        assert_eq!(mutations[1].payload_row, Some(1));
        assert_eq!(payload.as_ref().unwrap().num_rows(), 2);
    } else {
        panic!();
    }
    let child = match &records[0].record.body {
        RecordBody::Data {
            payload: Some(b), ..
        } => b.column(1).clone(),
        _ => panic!(),
    };
    let unpolled = t.put(batch(vec![9]));
    drop(unpolled);
    assert_eq!(t.progress().unwrap().ingested().revision, 2);
    close(&service, &tables).await;
    assert_eq!(child.len(), 3);
    assert_eq!(pin.records().count(), 2);
    assert_eq!(a.wait().await.unwrap(), a_result);
    assert!(matches!(
        t.try_submit_put(batch(vec![4])),
        Err(EngineError::Closed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returned_unknown_replays_original_and_fatal_sync_seals_service() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (store, service, tables) = fixture(&c, &["one"]).await;
    store.fail_next_write(tables[0].identity());
    let ticket = tables[0].try_submit_put(batch(vec![4, 4])).unwrap();
    let id = ticket.operation_id().clone();
    assert!(matches!(
        ticket.wait().await,
        Err(EngineError::OutcomeUnknown { .. })
    ));
    assert!(
        tables[0]
            .resolve_operation(OperationId::new("absent".into()).unwrap())
            .await
            .is_err()
    );
    tables[0].close().await.unwrap();
    service.wal.close().await.unwrap();
    drop(tables);
    drop(service);
    drop(store);
    let cfg = c.wal.clone();
    let store = Arc::new(
        task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let t = WriteTable::prepared(definition("one"), service.clone());
    assert!(matches!(
        t.try_submit_put(batch(vec![1])),
        Err(EngineError::NotFound)
    ));
    let owner = t.clone();
    let s = store.clone();
    task::spawn_blocking(move || {
        let mut reader = s
            .recover(RecoveryBaseline {
                checkpoint: RevisionToken {
                    identity: owner.identity().clone(),
                    revision: 0,
                },
                manifest_generation: 1,
                schemas: vec![],
            })
            .unwrap();
        while let Some(record) = reader.next().unwrap() {
            owner.replay(record).unwrap();
        }
        s.finish_recovery(reader).unwrap();
    })
    .await
    .unwrap();
    t.activate().unwrap();
    let OperationState::Committed(original) = t.resolve_operation(id).await.unwrap().state else {
        panic!()
    };
    assert_eq!(original.result.original.affected_rows, 2);
    assert_eq!(original.result.original.observed_checkpoint, 0);
    let fault = store.sync_fault(t.identity());
    fault.arm(true);
    let ticket = t.try_submit_put(batch(vec![5])).unwrap();
    let f = fault.clone();
    task::spawn_blocking(move || f.wait()).await.unwrap();
    fault.release();
    assert!(matches!(
        ticket.wait().await,
        Err(EngineError::OutcomeUnknown { .. })
    ));
    assert!(matches!(
        t.try_submit_put(batch(vec![6])),
        Err(EngineError::ComponentFailed { .. })
    ));
    assert!(matches!(
        time::timeout(
            Duration::from_secs(1),
            t.await_checkpoint(original.result.revision())
        )
        .await
        .unwrap(),
        Err(EngineError::ComponentFailed { .. })
    ));
    assert!(!t.close().await.unwrap().failures.is_empty());
    assert!(service.wal.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_invalid_rows_and_exact_group_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.max_rps = 2;
    let (_store, service, tables) = fixture(&c, &["one", "two"]).await;
    let a = tables[0].try_submit_put(batch(vec![1])).unwrap();
    let b = tables[1].try_submit_put(batch(vec![2])).unwrap();
    assert!(matches!(
        tables[0].try_submit_put(batch(vec![3])),
        Err(EngineError::RateLimited)
    ));
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    service.clock.advance(Duration::from_millis(500));
    let wrong = Put {
        records: batch(vec![1]).records.project(&[0]).unwrap(),
        timeout: None,
    };
    assert!(matches!(
        tables[0].put(wrong).await,
        Err(EngineError::InvalidInput { .. })
    ));
    assert!(matches!(
        tables[1].try_submit_put(batch(vec![4])),
        Err(EngineError::RateLimited)
    ));
    service.clock.advance(Duration::from_millis(500));
    assert_eq!(
        tables[1]
            .put(batch(vec![4]))
            .await
            .unwrap()
            .original
            .revision,
        2
    );
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_millis(10);
    c.write.max_group_encoded_bytes = 2300;
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let bad = Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(StringArray::from(vec!["old", "new"])),
            ],
        )
        .unwrap(),
        timeout: None,
    };
    assert!(matches!(
        t.try_submit_put(bad).unwrap().wait().await,
        Err(EngineError::InvalidInput { .. })
    ));
    let a = t.try_submit_put(batch(vec![1])).unwrap();
    let b = t.try_submit_put(batch(vec![1])).unwrap();
    let a = a.wait().await.unwrap();
    let b = b.wait().await.unwrap();
    assert_ne!(a.original.revision, b.original.revision);
    assert_eq!(t.progress().unwrap().ingested().revision, 2);
    assert_eq!(t.last_write_sample().requests, 1);
    let huge = t.try_submit_put(batch((0..1000).collect())).unwrap();
    assert!(matches!(
        huge.wait().await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(t.put(batch(vec![3])).await.unwrap().original.revision, 3);
    close(&service, &tables).await;
}

#[tokio::test(start_paused = true)]
async fn fixed_oldest_deadline_and_immediate_default() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_secs(1);
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let oldest = time::Instant::now();
    let a = t.try_submit_put(batch(vec![1])).unwrap();
    while t.inner.hooks.prepared.load(Ordering::Acquire) < 1 {
        task::yield_now().await;
    }
    task::yield_now().await;
    time::advance(Duration::from_millis(500)).await;
    let b = t.try_submit_put(batch(vec![2])).unwrap();
    while t.inner.hooks.prepared.load(Ordering::Acquire) < 2 {
        task::yield_now().await;
    }
    time::advance(Duration::from_millis(499)).await;
    assert_eq!(t.progress().unwrap().ingested().revision, 0);
    time::advance(Duration::from_millis(1)).await;
    while t.progress().unwrap().ingested().revision < 2 {
        task::yield_now().await;
    }
    assert_eq!(time::Instant::now(), oldest + Duration::from_secs(1));
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    assert_eq!(t.last_write_sample().requests, 2);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = time::Instant::now();
    let ticket = t.try_submit_put(batch(vec![1])).unwrap();
    while t.progress().unwrap().ingested().revision == 0 {
        task::yield_now().await;
    }
    ticket.wait().await.unwrap();
    assert_eq!(time::Instant::now(), now);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_secs(10);
    c.write.max_group_records = 2;
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = time::Instant::now();
    let a = t.try_submit_put(batch(vec![1])).unwrap();
    let b = t.try_submit_put(batch(vec![2])).unwrap();
    let guard = Instant::now();
    while t.progress().unwrap().ingested().revision < 2 {
        assert!(guard.elapsed() < Duration::from_secs(10));
        task::yield_now().await;
    }
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    assert_eq!(time::Instant::now(), now);
    assert_eq!(t.last_write_sample().requests, 2);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_secs(10);
    c.write.max_group_encoded_bytes = 2300;
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = time::Instant::now();
    let oversized = t.try_submit_put(batch((0..8).collect())).unwrap();
    let guard = Instant::now();
    while oversized.completion.borrow().is_none() {
        assert!(guard.elapsed() < Duration::from_secs(10));
        task::yield_now().await;
    }
    assert!(matches!(
        oversized.wait().await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(t.progress().unwrap().ingested().revision, 0);
    assert_eq!(time::Instant::now(), now);
    close(&service, &tables).await;
}

#[test]
fn logical_digest_ignores_dictionary_layout_slices_and_dynamic_field_order() {
    let def = definition("one");
    let c = DynamicLimits::default();
    let input = batch(vec![1, 2]).records;
    let (_, _, digest) = input::prepare(&def, input.clone(), &c).unwrap();
    let ids = arrow_array::DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![1, 0]),
        Arc::new(Int64Array::from(vec![2, 1])),
    )
    .unwrap();
    let dictionary = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", ids.data_type().clone(), false),
            Field::new("value", DataType::Utf8, true),
        ])),
        vec![Arc::new(ids), input.column(1).clone()],
    )
    .unwrap();
    assert_eq!(input::prepare(&def, dictionary, &c).unwrap().2, digest);
    assert_eq!(
        input::prepare(&def, batch(vec![0, 1, 2, 3]).records.slice(1, 2), &c)
            .unwrap()
            .2,
        digest
    );
}

#[path = "../../../../../../test/bench/allocation.rs"]
pub(crate) mod allocation;
#[global_allocator]
static ALLOCATOR: allocation::CountingAllocator = allocation::CountingAllocator;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compiled_key_limit_rejects_before_durable_revision() {
    use crate::common::config::SchemaLimits;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &[]).await;
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"bounded", "columns":{"id":{"type":"utf8"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    let identity = LogIdentity {
        table_id: "bounded".into(),
        history_epoch: "bounded-history".into(),
    };
    let limits = SchemaLimits {
        max_key_bytes: 16,
        ..SchemaLimits::default()
    };
    let def = Arc::new(spec.clone().compile(identity.clone(), &limits).unwrap());
    // The smallest string tuple needs a version, a type tag and a terminator.
    assert!(
        spec.compile(
            identity,
            &SchemaLimits {
                max_key_bytes: 3,
                ..limits.clone()
            }
        )
        .is_err()
    );
    let restored =
        crate::format::HistoryFormat::decode_table(&def.encode(&limits).unwrap(), &limits).unwrap();
    assert_eq!(restored.limits(), &limits);
    service
        .wal
        .create_history(
            def.identity().clone(),
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(def.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let table = WriteTable::prepared(def, service.clone());
    table.activate().unwrap();
    let put = |key: &str| Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec![key])),
                Arc::new(StringArray::from(vec![Some("value")])),
            ],
        )
        .unwrap(),
        timeout: None,
    };
    // Zero bytes expand during tuple escaping: raw input length is insufficient.
    assert!(matches!(
        table.put(put("\0\0\0\0\0\0\0")).await,
        Err(EngineError::ResourceExhausted {
            resource: "encoded key bytes"
        })
    ));
    assert_eq!(table.progress().unwrap().ingested().revision, 0);
    let accepted = table.put(put("abcd")).await.unwrap();
    assert_eq!(accepted.original.revision, 1);
    table.await_queryable(accepted.revision()).await.unwrap();
    let encoded = serde_json::to_vec(table.read_view().unwrap().schema().as_ref()).unwrap();
    let restored = crate::format::HistoryFormat::decode_table(&encoded, &limits).unwrap();
    assert_eq!(restored.limits(), &limits);
    assert!(
        crate::format::HistoryFormat::decode_table(
            &encoded,
            &SchemaLimits {
                max_key_bytes: 3,
                ..limits.clone()
            }
        )
        .is_err()
    );
    table.close().await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operation_id_failure_completes_accepted_without_leaking_admission() {
    struct FailOnce {
        calls: AtomicUsize,
        ids: operation_id::TimeOrderedIds,
    }
    impl operation_id::OperationIds for FailOnce {
        fn generate(&self) -> Result<OperationId, EngineError> {
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(EngineError::ResourceExhausted {
                    resource: "injected ID sequence",
                });
            }
            self.ids.generate()
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let ids = Arc::new(FailOnce {
        calls: AtomicUsize::new(0),
        ids: operation_id::TimeOrderedIds::new().unwrap(),
    });
    let (_store, service, tables) = fixture_with_ids(&c, &["one"], ids).await;
    let table = &tables[0];
    assert!(matches!(
        table.try_submit_put(batch(vec![1])),
        Err(EngineError::ResourceExhausted {
            resource: "injected ID sequence"
        })
    ));
    assert_eq!(service.resources.used("accepted bytes"), 0);
    assert_eq!(service.resources.used("accepted requests"), 0);
    assert!(!service.health.is_failed());
    {
        let gate = table.inner.gate.lock().unwrap();
        assert_eq!(gate.accepted, 0);
        assert_eq!(gate.pending_bytes, 0);
        assert!(gate.pending.is_empty());
    }
    assert_eq!(table.progress().unwrap().ingested().revision, 0);
    let result = table.put(batch(vec![2])).await.unwrap();
    assert_eq!(result.original.revision, 1);
    assert!(result.operation.as_str().starts_with("op1_"));
    let resolved = table
        .resolve_operation(result.operation.clone())
        .await
        .unwrap();
    assert!(
        matches!(resolved.state, OperationState::Committed(ref original) if original.result.original == result.original)
    );
    close(&service, &tables).await;
}

mod profile;
mod recovery;

mod fixtures;
use fixtures::fixture_with_ids;
pub(super) use fixtures::{Hooks, batch, close, config, definition, fixture, until};

pub(super) fn base_values(view: &ReadView) -> Vec<crate::directory::ExactLocation> {
    view.directories()
        .unwrap()
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 64 << 20)
        .map(|entry| entry.unwrap().value)
        .collect()
}
