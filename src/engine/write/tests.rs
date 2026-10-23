use std::sync::atomic::AtomicUsize;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use super::*;
use crate::wal::{RecoveryBaseline, RecoveryReader, SchemaDefinition, WalStorage};

#[derive(Default)]
pub(super) struct Hooks {
    pub(super) accepted_at_drain: AtomicU64,
    pub(super) prepare: Mutex<(bool, bool, bool)>,
    changed: std::sync::Condvar,
    pub prepared: AtomicUsize,
    pub(super) pause_ingest: AtomicBool,
    pub(super) ingest_entered: AtomicBool,
    resume: Notify,
}
impl Hooks {
    pub fn before_prepare(&self, b: &RecordBatch) {
        if b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .is_none_or(|a| a.value(0) != -1)
        {
            return;
        }
        let mut s = self.prepare.lock().unwrap();
        if !s.0 {
            return;
        }
        s.0 = false;
        s.1 = true;
        self.changed.notify_all();
        let (s, t) = self
            .changed
            .wait_timeout_while(s, Duration::from_secs(10), |s| !s.2)
            .unwrap();
        assert!(!t.timed_out() && s.2);
    }

    pub async fn before_ingest(&self) {
        if self.pause_ingest.load(Ordering::Acquire) {
            self.ingest_entered.store(true, Ordering::Release);
            while self.pause_ingest.load(Ordering::Acquire) {
                self.resume.notified().await;
            }
        }
    }

    pub(super) fn release(&self) {
        self.prepare.lock().unwrap().2 = true;
        self.changed.notify_all();
        self.pause_ingest.store(false, Ordering::Release);
        self.resume.notify_one();
    }
}
pub(super) fn config(dir: &tempfile::TempDir) -> KivoConfig {
    let mut c = KivoConfig::default();
    c.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
    c.dynamic.max_input_bytes = 1 << 20;
    c.dynamic.max_output_bytes = 1 << 20;
    c.write.accepted_bytes = 512 << 20;
    c.wal.max_buffer_bytes = 512 << 20;
    c
}
pub(super) fn definition(name: &str) -> Arc<TableDef> {
    let spec:crate::catalog::TableSpec=serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    Arc::new(
        spec.compile(
            LogIdentity {
                table_id: name.into(),
                history_epoch: format!("{name}-history"),
            },
            &crate::common::config::SchemaLimits::default(),
        )
        .unwrap(),
    )
}
pub(super) fn batch(ids: Vec<i64>) -> Put {
    let strings = ids.iter().map(|i| format!("value-{i}")).collect::<Vec<_>>();
    Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(strings)),
            ],
        )
        .unwrap(),
    }
}
pub(super) async fn fixture(
    c: &KivoConfig,
    names: &[&str],
) -> (Arc<WalStore>, Arc<WriteService>, Vec<WriteTable>) {
    fixture_with_ids(
        c,
        names,
        Arc::new(operation_id::TimeOrderedIds::new().unwrap()),
    )
    .await
}
async fn fixture_with_ids(
    c: &KivoConfig,
    names: &[&str],
    ids: Arc<dyn operation_id::OperationIds>,
) -> (Arc<WalStore>, Arc<WriteService>, Vec<WriteTable>) {
    let config = c.wal.clone();
    let store = Arc::new(
        tokio::task::spawn_blocking(move || WalStore::initialize(config, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new_with_ids(store.clone(), c, ids).unwrap();
    let mut tables = Vec::new();
    for name in names {
        let def = definition(name);
        let initial = SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(def.as_ref()).unwrap(),
        };
        service
            .wal
            .create_history(def.identity().clone(), initial)
            .await
            .unwrap();
        let table = WriteTable::prepared(def, service.clone());
        table.activate().unwrap();
        tables.push(table);
    }
    (store, service, tables)
}
pub(super) async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}
pub(super) async fn close(service: &WriteService, tables: &[WriteTable]) {
    for table in tables {
        table.close().await.unwrap();
    }
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_i_order_duplicates_pending_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    *t.inner.hooks.prepare.lock().unwrap() = (true, false, false);
    let a = t.submit_put(batch(vec![-1, -1])).unwrap();
    until(|| t.inner.hooks.prepare.lock().unwrap().1).await;
    assert!(matches!(
        a.wait_until(Instant::now()).await,
        Err(EngineError::OutcomeUnknown {
            cause: UnknownCause::Deadline,
            ..
        })
    ));
    let b = t.submit_put(batch(vec![-1, -1, -1])).unwrap();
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
    if let crate::wal::RecordBody::Data {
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
        crate::wal::RecordBody::Data {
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
        t.submit_put(batch(vec![4])),
        Err(EngineError::Closed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returned_unknown_replays_original_and_fatal_sync_seals_service() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (store, service, tables) = fixture(&c, &["one"]).await;
    store.fail_next_write(tables[0].identity());
    let ticket = tables[0].submit_put(batch(vec![4, 4])).unwrap();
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
        tokio::task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let t = WriteTable::prepared(definition("one"), service.clone());
    assert!(matches!(
        t.submit_put(batch(vec![1])),
        Err(EngineError::NotFound)
    ));
    let owner = t.clone();
    let s = store.clone();
    tokio::task::spawn_blocking(move || {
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
    let ticket = t.submit_put(batch(vec![5])).unwrap();
    let f = fault.clone();
    tokio::task::spawn_blocking(move || f.wait()).await.unwrap();
    fault.release();
    assert!(matches!(
        ticket.wait().await,
        Err(EngineError::OutcomeUnknown { .. })
    ));
    assert!(matches!(
        t.submit_put(batch(vec![6])),
        Err(EngineError::ComponentFailed { .. })
    ));
    assert!(matches!(
        tokio::time::timeout(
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
    let a = tables[0].submit_put(batch(vec![1])).unwrap();
    let b = tables[1].submit_put(batch(vec![2])).unwrap();
    assert!(matches!(
        tables[0].submit_put(batch(vec![3])),
        Err(EngineError::RateLimited)
    ));
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    service.clock.advance(Duration::from_millis(500));
    let wrong = Put {
        records: batch(vec![1]).records.project(&[0]).unwrap(),
    };
    assert!(matches!(
        tables[0].put(wrong).await,
        Err(EngineError::InvalidInput { .. })
    ));
    assert!(matches!(
        tables[1].submit_put(batch(vec![4])),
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
    };
    assert!(matches!(
        t.submit_put(bad).unwrap().wait().await,
        Err(EngineError::InvalidInput { .. })
    ));
    let a = t.submit_put(batch(vec![1])).unwrap();
    let b = t.submit_put(batch(vec![1])).unwrap();
    let a = a.wait().await.unwrap();
    let b = b.wait().await.unwrap();
    assert_ne!(a.original.revision, b.original.revision);
    assert_eq!(t.progress().unwrap().ingested().revision, 2);
    assert_eq!(t.last_write_sample().requests, 1);
    let huge = t.submit_put(batch((0..1000).collect())).unwrap();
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
    let oldest = tokio::time::Instant::now();
    let a = t.submit_put(batch(vec![1])).unwrap();
    while t.inner.hooks.prepared.load(Ordering::Acquire) < 1 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(500)).await;
    let b = t.submit_put(batch(vec![2])).unwrap();
    while t.inner.hooks.prepared.load(Ordering::Acquire) < 2 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(499)).await;
    assert_eq!(t.progress().unwrap().ingested().revision, 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    while t.progress().unwrap().ingested().revision < 2 {
        tokio::task::yield_now().await;
    }
    assert_eq!(tokio::time::Instant::now(), oldest + Duration::from_secs(1));
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    assert_eq!(t.last_write_sample().requests, 2);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = tokio::time::Instant::now();
    let ticket = t.submit_put(batch(vec![1])).unwrap();
    while t.progress().unwrap().ingested().revision == 0 {
        tokio::task::yield_now().await;
    }
    ticket.wait().await.unwrap();
    assert_eq!(tokio::time::Instant::now(), now);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_secs(10);
    c.write.max_group_records = 2;
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = tokio::time::Instant::now();
    let a = t.submit_put(batch(vec![1])).unwrap();
    let b = t.submit_put(batch(vec![2])).unwrap();
    let guard = Instant::now();
    while t.progress().unwrap().ingested().revision < 2 {
        assert!(guard.elapsed() < Duration::from_secs(10));
        tokio::task::yield_now().await;
    }
    a.wait().await.unwrap();
    b.wait().await.unwrap();
    assert_eq!(tokio::time::Instant::now(), now);
    assert_eq!(t.last_write_sample().requests, 2);
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_secs(10);
    c.write.max_group_encoded_bytes = 2300;
    let (_store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let now = tokio::time::Instant::now();
    let oversized = t.submit_put(batch((0..8).collect())).unwrap();
    let guard = Instant::now();
    while oversized.completion.borrow().is_none() {
        assert!(guard.elapsed() < Duration::from_secs(10));
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        oversized.wait().await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(t.progress().unwrap().ingested().revision, 0);
    assert_eq!(tokio::time::Instant::now(), now);
    close(&service, &tables).await;
}

#[test]
fn logical_digest_ignores_dictionary_layout_slices_and_dynamic_field_order() {
    let def = definition("one");
    let c = crate::common::config::DynamicLimits::default();
    let input = batch(vec![1, 2]).records;
    let (_, _, digest) = input::prepare(&def, input.clone(), &c).unwrap();
    let ids = arrow_array::DictionaryArray::<arrow_array::types::Int8Type>::try_new(
        arrow_array::Int8Array::from(vec![1, 0]),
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

#[path = "../../../test/bench/allocation.rs"]
pub(super) mod allocation;
#[global_allocator]
static ALLOCATOR: allocation::CountingAllocator = allocation::CountingAllocator;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release Put-to-I performance profile"]
async fn profile_put_to_i() {
    if cfg!(debug_assertions) {
        panic!("run with --release");
    }
    fn workload(rows: usize, duplicates: bool, wide: bool) -> Put {
        let ids = (0..rows)
            .map(|i| if duplicates { 1 } else { i as i64 })
            .collect();
        let mut b = batch(ids).records;
        if wide {
            let children = (0..8)
                .map(|i| Field::new(format!("f{i}"), DataType::Utf8, false))
                .collect::<Vec<_>>();
            let arrays = (0..8)
                .map(|i| {
                    Arc::new(StringArray::from(vec![
                        format!("{i}-{}", "x".repeat(62));
                        rows
                    ])) as arrow_array::ArrayRef
                })
                .collect();
            let values = arrow_array::StructArray::new(children.clone().into(), arrays, None);
            b = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Struct(children.into()), false),
                ])),
                vec![b.column(0).clone(), Arc::new(values)],
            )
            .unwrap();
        }
        Put { records: b }
    }
    fn report(name: &str, times: &[(Duration, WriteSample)], seconds: f64) {
        let values: Vec<(&str, Vec<f64>)> = vec![
            (
                "total",
                times.iter().map(|(t, _)| t.as_secs_f64() * 1e6).collect(),
            ),
            (
                "preparation_queue",
                times
                    .iter()
                    .map(|(_, s)| s.preparation_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "validation_conversion_digest",
                times
                    .iter()
                    .map(|(_, s)| s.validation_digest.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "ipc_and_size",
                times
                    .iter()
                    .map(|(_, s)| s.ipc.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "finalize_queue",
                times
                    .iter()
                    .map(|(_, s)| s.finalize_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "finalize_and_staging",
                times
                    .iter()
                    .map(|(_, s)| s.finalization.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "intentional_collection",
                times
                    .iter()
                    .map(|(_, s)| s.batch_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "prepared_wait",
                times
                    .iter()
                    .map(|(_, s)| s.group_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "dispatch",
                times
                    .iter()
                    .map(|(_, s)| s.wal.dispatch_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "lease",
                times
                    .iter()
                    .map(|(_, s)| s.wal.lease_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "framing",
                times
                    .iter()
                    .map(|(_, s)| s.wal.framing.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "sync",
                times
                    .iter()
                    .map(|(_, s)| s.wal.sync.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "ingestion_lock",
                times
                    .iter()
                    .map(|(_, s)| s.ingestion.as_secs_f64() * 1e6)
                    .collect(),
            ),
        ];
        for (phase, mut values) in values {
            values.sort_by(f64::total_cmp);
            let n = values.len();
            eprintln!(
                "put_sample,{name},{phase},{n},{:.3},{:.3},{:.3}",
                values[n / 2],
                values[(n as f64 * 0.95).ceil() as usize - 1],
                values[(n as f64 * 0.99).ceil() as usize - 1]
            );
        }
        let rows: u64 = times.iter().map(|(_, s)| s.rows).sum();
        let bytes: u64 = times.iter().map(|(_, s)| s.encoded_bytes).sum();
        let syncs: u64 = times.iter().map(|(_, s)| s.wal.sync_calls).sum();
        let written: u64 = times.iter().map(|(_, s)| s.wal.written_bytes).sum();
        eprintln!(
            "put_window,{name},requests={},rows={rows},encoded={bytes},written={written},syncs={syncs},seconds={seconds:.6},requests_per_second={:.1}",
            times.len(),
            times.len() as f64 / seconds
        );
    }
    eprintln!(
        "put_profile,release=true,warmup=8,samples=64,cpu_prepare=2,cpu_finalize=2,physical=1,rows_small=8,rows_large=2048,wide_fields=8,value_bytes=64"
    );
    for (name, rows, duplicate, wide) in [
        ("tiny", 8, false, false),
        ("wide_unique", 2048, false, true),
        ("wide_repeated", 2048, true, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.dynamic.max_input_bytes = 8 << 20;
        c.dynamic.max_output_bytes = 8 << 20;
        let (_store, service, tables) = fixture(&c, &["one"]).await;
        let t = &tables[0];
        let raw = workload(rows, duplicate, wide).records;
        let input_bytes = raw.get_array_memory_size();
        allocation::start();
        let (converted, mutations, digest) =
            input::prepare(&t.inner.definition, raw, &c.dynamic).unwrap();
        let prep = allocation::stop();
        allocation::start();
        let payload = crate::wal::PutPayload::new(
            t.identity().clone(),
            1,
            "00000000000000000000000000000000".into(),
            digest,
            mutations,
            converted,
            &c.wal,
        )
        .unwrap();
        let ipc = allocation::stop();
        allocation::start();
        let encoded = payload
            .finalize(crate::wal::OperationResult {
                status: crate::wal::OperationStatus::Succeeded,
                revision: 1,
                affected_rows: rows as u64,
                observed_checkpoint: 0,
            })
            .unwrap();
        let finalization = allocation::stop();
        eprintln!(
            "put_allocations,{name},input_bytes={input_bytes},envelope_bytes={},prepare={prep:?},ipc={ipc:?},finalize={finalization:?}",
            encoded.len()
        );
        for _ in 0..8 {
            t.put(workload(rows, duplicate, wide)).await.unwrap();
        }
        let start = Instant::now();
        let mut times = Vec::new();
        for _ in 0..64 {
            let p = workload(rows, duplicate, wide);
            let now = Instant::now();
            t.put(p).await.unwrap();
            times.push((now.elapsed(), t.last_write_sample()));
        }
        report(name, &times, start.elapsed().as_secs_f64());
        assert_eq!(t.progress().unwrap().ingested().revision, 72);
        assert!(
            t.progress().unwrap().queryable().revision <= t.progress().unwrap().ingested().revision
        );
        close(&service, &tables).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.dynamic.max_input_bytes = 8 << 20;
    c.dynamic.max_output_bytes = 8 << 20;
    let (_store, service, tables) = fixture(&c, &["small", "large"]).await;
    let large = tables[1].clone();
    let done = Arc::new(AtomicBool::new(false));
    let finished = done.clone();
    let task = tokio::spawn(async move {
        let now = Instant::now();
        let mut times = Vec::new();
        for _ in 0..64 {
            let p = workload(2048, true, true);
            let start = Instant::now();
            large.put(p).await.unwrap();
            times.push((start.elapsed(), large.last_write_sample()));
        }
        finished.store(true, Ordering::Release);
        report("mixed_large", &times, now.elapsed().as_secs_f64());
    });
    let now = Instant::now();
    let mut times = Vec::new();
    while !done.load(Ordering::Acquire) || times.len() < 64 {
        let p = workload(8, false, false);
        let start = Instant::now();
        tables[0].put(p).await.unwrap();
        times.push((start.elapsed(), tables[0].last_write_sample()));
    }
    task.await.unwrap();
    report("mixed_small", &times, now.elapsed().as_secs_f64());
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_millis(2);
    let (_store, service, tables) = fixture(&c, &["batch"]).await;
    let t = &tables[0];
    let tickets = (0..16)
        .map(|_| t.submit_put(workload(8, true, false)).unwrap())
        .collect::<Vec<_>>();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    let sample = t.last_write_sample();
    eprintln!(
        "put_group,last_requests={},rows={},bytes={},syncs={},prepared_wait_us={:.3},collection_us={:.3}",
        sample.requests,
        sample.rows,
        sample.encoded_bytes,
        sample.wal.sync_calls,
        sample.group_wait.as_secs_f64() * 1e6,
        sample.batch_wait.as_secs_f64() * 1e6
    );
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_null_containers_recover_privately() {
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, ListArray, NullArray, StructArray, UnionArray};
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let branches: Vec<ArrayRef> = vec![
        Arc::new(NullArray::new(3)),
        Arc::new(StructArray::new_empty_fields(3, None)),
        Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("present", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![None; 3])) as ArrayRef,
        )])),
    ];
    let fields = arrow_schema::UnionFields::try_new(
        [0, 2, 4],
        branches
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(i.to_string(), a.data_type().clone(), true)),
    )
    .unwrap();
    let union =
        Arc::new(UnionArray::try_new(fields, vec![0_i8, 2, 4].into(), None, branches).unwrap())
            as ArrayRef;
    let arrays: Vec<ArrayRef> = vec![
        union,
        Arc::new(StructArray::new_empty_fields(
            2,
            Some(vec![false, true].into()),
        )),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            None,
            Some(Vec::<Option<i64>>::new()),
        ])),
    ];
    for value in arrays {
        let records = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", value.data_type().clone(), true),
            ])),
            vec![Arc::new(Int64Array::from(vec![1; value.len()])), value],
        )
        .unwrap();
        t.put(Put { records }).await.unwrap();
    }
    // An invalid overwritten row must reject the entire request before revision.
    let bad = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(arrow_array::Float64Array::from(vec![f64::NAN, 1.0])),
        ],
    )
    .unwrap();
    assert!(matches!(
        t.put(Put { records: bad }).await,
        Err(EngineError::InvalidInput { .. })
    ));
    let unsupported = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "value",
                DataType::Duration(arrow_schema::TimeUnit::Microsecond),
                false,
            ),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(arrow_array::DurationMicrosecondArray::from(vec![1, 2])),
        ],
    )
    .unwrap();
    assert!(matches!(
        t.put(Put {
            records: unsupported
        })
        .await,
        Err(EngineError::Unsupported { .. })
    ));
    let pin = t.pin_ingested(0, 3).unwrap();
    let original = pin.records().map(|r| r.record.clone()).collect::<Vec<_>>();
    close(&service, &tables).await;
    drop(tables);
    drop(service);
    drop(store);
    let cfg = c.wal.clone();
    let store = Arc::new(
        tokio::task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let table = WriteTable::prepared(definition("one"), service.clone());
    let owner = table.clone();
    let s = store.clone();
    tokio::task::spawn_blocking(move || {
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
        let mut seen = Vec::new();
        while let Some(record) = reader.next().unwrap() {
            seen.push(record.clone());
            owner.replay(record).unwrap();
        }
        assert_eq!(seen, original);
        s.finish_recovery(reader).unwrap();
    })
    .await
    .unwrap();
    table.activate().unwrap();
    assert_eq!(
        table.put(batch(vec![2])).await.unwrap().original.revision,
        4
    );
    close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_and_result_only_replay_keep_original_coverage() {
    use crate::wal::{AppendGroup, DecidedRecord, OperationResult, OperationStatus, RecordBody};
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let def = definition("one");
    let cfg = c.wal.clone();
    let d = def.clone();
    tokio::task::spawn_blocking(move || {
        let store = WalStore::initialize(cfg, "test".into()).unwrap();
        let schema = SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(d.as_ref()).unwrap(),
        };
        store
            .create_history(d.identity().clone(), schema.clone())
            .unwrap();
        store
            .append_group(AppendGroup {
                identity: d.identity().clone(),
                records: vec![
                    DecidedRecord {
                        revision: 1,
                        schema_version: 1,
                        body: RecordBody::Schema { definition: schema },
                    },
                    DecidedRecord {
                        revision: 2,
                        schema_version: 1,
                        body: RecordBody::Data {
                            operation_id: "result-only".into(),
                            request_digest: [19; 32],
                            result: OperationResult {
                                status: OperationStatus::ConditionNotMet,
                                revision: 2,
                                observed_checkpoint: 0,
                                affected_rows: 0,
                            },
                            mutations: vec![],
                            payload: None,
                        },
                    },
                ],
            })
            .unwrap();
        store.close().unwrap();
    })
    .await
    .unwrap();
    let cfg = c.wal.clone();
    let store = Arc::new(
        tokio::task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let table = WriteTable::prepared(def, service.clone());
    let owner = table.clone();
    let s = store.clone();
    tokio::task::spawn_blocking(move || {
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
    table.activate().unwrap();
    table
        .await_queryable(RevisionToken {
            identity: table.identity().clone(),
            revision: 2,
        })
        .await
        .unwrap();
    assert_eq!(table.read_view().unwrap().queryable(), 2);
    assert!(table.read_view().unwrap().roots().primary().is_empty());
    let resolved = table
        .resolve_operation(OperationId::new("result-only".into()).unwrap())
        .await
        .unwrap();
    assert_eq!((resolved.retained_from, resolved.retained_through), (1, 2));
    let OperationState::Committed(result) = resolved.state else {
        panic!()
    };
    assert_eq!(
        result.result.original.status,
        OperationStatus::ConditionNotMet
    );
    assert_eq!(result.request_digest, [19; 32]);
    assert_eq!(table.pin_ingested(0, 2).unwrap().records().count(), 2);
    assert_eq!(
        table.put(batch(vec![9])).await.unwrap().original.revision,
        3
    );
    close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compiled_key_limit_rejects_before_durable_revision() {
    use crate::common::config::SchemaLimits;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_store, service, tables) = fixture(&c, &[]).await;
    let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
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
    let restored = TableDef::decode(&def.encode(&limits).unwrap(), &limits).unwrap();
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
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let manifest = table.checkpoint_sample().manifest.unwrap();
    let restored = manifest.validate(&c.checkpoint, &limits).unwrap();
    assert_eq!(restored.limits(), &limits);
    assert!(
        manifest
            .validate(
                &c.checkpoint,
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
        table.submit_put(batch(vec![1])),
        Err(EngineError::ResourceExhausted {
            resource: "injected ID sequence"
        })
    ));
    assert_eq!(service.resources.used("accepted bytes"), 0);
    assert_eq!(service.resources.used("accepted requests"), 0);
    assert!(!service.failed.load(Ordering::Acquire));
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
