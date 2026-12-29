//! Recovery reservations are checked against the real index builder.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use tokio::task;

use super::{WriteService, WriteTable, input, tests};
use crate::api::IndexTracker;
use crate::catalog::TableSpec;
use crate::common::config::{KivoConfig, SchemaLimits, WriteConfig};
use crate::common::identity::{CommitSeq, TableHistory};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::format::SELECTION_PAGE_ROWS;
use crate::index::{EncodedKey, IndexSnapshot, KeyCodec, LivePage, snapshot};
use crate::wal::{
    AppendGroup, CommitBody, CommitPoint, CommitRecord, Mutation, MutationKind, OperationResult,
    OperationStatus, RecoveryBaseline, RecoveryReader, SchemaDefinition, WalStorage, WalStore,
};

struct Recovered {
    service: Arc<WriteService>,
    table: WriteTable,
    result: Result<(), EngineError>,
}

impl Recovered {
    async fn close(self) {
        tests::close(&self.service, &[self.table]).await;
    }
}

/// The WAL validates the records, then a new store and table recover them.
async fn recover(
    config: &KivoConfig,
    definition: Arc<TableDef>,
    records: Vec<CommitRecord>,
) -> Recovered {
    let (store, service, tables) = tests::fixture(config, &[]).await;
    service
        .wal
        .create_history(
            definition.identity().clone(),
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(definition.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    for record in records {
        service
            .wal
            .submit(AppendGroup {
                identity: definition.identity().clone(),
                records: vec![record],
            })
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    service.wal.close().await.unwrap();
    drop((tables, service, store));

    let wal_config = config.wal.clone();
    let store = Arc::new(
        task::spawn_blocking(move || WalStore::open(wal_config, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), config).unwrap();
    let table = WriteTable::prepared(definition, service.clone());
    let recovered = table.clone();
    let result = task::spawn_blocking(move || {
        let mut reader = store
            .recover(RecoveryBaseline {
                checkpoint: CommitPoint {
                    history: recovered.identity().clone(),
                    csn: 0,
                },
                manifest_generation: 1,
                schemas: vec![],
            })
            .unwrap();
        while let Some(record) = reader.next().unwrap() {
            recovered.replay(record)?;
        }
        store.finish_recovery(reader).unwrap();
        Ok(())
    })
    .await
    .unwrap();
    Recovered {
        service,
        table,
        result,
    }
}

fn keys(definition: &TableDef, batch: &RecordBatch) -> Vec<EncodedKey> {
    KeyCodec::new(definition.limits())
        .bind(definition, batch)
        .unwrap()
        .encode_primary()
        .unwrap()
        .into_iter()
        .map(|row| row.key)
        .collect()
}

fn delete(definition: &TableDef, csn: CommitSeq, keys: Vec<EncodedKey>) -> CommitRecord {
    CommitRecord {
        csn,
        schema_version: definition.schema_version(),
        body: CommitBody::Data {
            path_effect: None,
            effect_digest: None,
            operation_id: format!("delete-{csn}"),
            request_digest: [0; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                csn,
                observed_checkpoint: 0,
                affected_rows: keys.len() as u64,
            },
            mutations: keys
                .into_iter()
                .map(|key| Mutation {
                    primary_key: key.as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect(),
            payload: None,
        },
    }
}

fn budget(config: &WriteConfig, workspace: u64) -> WriteConfig {
    WriteConfig {
        index_max_revisions: usize::MAX,
        index_max_input_bytes: u64::MAX,
        index_cpu_budget: Duration::MAX,
        index_workspace_bytes: workspace,
        ..config.clone()
    }
}

fn string_fixture(count: usize) -> (Arc<TableDef>, RecordBatch) {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"long_keys", "columns":{"id":{"type":"utf8"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    let definition = Arc::new(
        spec.compile(
            TableHistory {
                table_id: "long_keys".into(),
                history_id: "long_keys_history".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap(),
    );
    let make_batch = |values: Vec<String>| {
        let values: ArrayRef = Arc::new(StringArray::from(values));
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                values,
                Arc::new(StringArray::from(vec![None::<&str>; count])),
            ],
        )
        .unwrap()
    };
    // Derive codec overhead from an encoded empty value, not a second format rule.
    let empty = make_batch(vec![String::new(); count]);
    let overhead = keys(&definition, &empty)[0].as_bytes().len();
    let mut values: Vec<_> = (0..count).map(|row| row.to_string()).collect();
    values[0] = "x".repeat(definition.limits().max_key_bytes - overhead);
    let batch = make_batch(values);
    assert_eq!(
        keys(&definition, &batch)[0].as_bytes().len(),
        definition.limits().max_key_bytes
    );
    (definition, batch)
}

#[tokio::test]
async fn replay_delete_new_keys_fit_retained_reservation() {
    for long_key in [false, true] {
        for count in [1, 7, 16, 256] {
            let dir = tempfile::tempdir().unwrap();
            let config = tests::config(&dir);
            let (definition, batch) = if long_key {
                string_fixture(count)
            } else {
                (
                    tests::definition("new_keys"),
                    tests::batch((0..count as i64).collect()).records,
                )
            };
            let record = delete(&definition, 1, keys(&definition, &batch));
            let recovered = recover(&config, definition.clone(), vec![record]).await;
            assert!(recovered.result.is_ok(), "replay: {:?}", recovered.result);
            let pin = recovered.table.pin_committed(0, 1).unwrap();
            let raw = pin.records().next().unwrap();
            let retained = raw.q_lease.as_ref().unwrap().amount("Q retained");
            let workspace = raw.q_workspace;
            let previous = IndexSnapshot::empty(&definition);
            let result = snapshot::build(
                &previous,
                &definition,
                &pin,
                &budget(&config.write, workspace),
                || false,
            );
            drop(pin);
            recovered.close().await;
            let built =
                result.expect("recovered workspace must admit the complete Delete revision");
            assert_eq!(built.through, 1);
            assert_eq!(built.roots.winners().len(), count);
            let growth = built
                .roots
                .estimated_bytes()
                .saturating_sub(previous.estimated_bytes());
            println!(
                "A1 count={count} long_key={long_key} growth={growth} retained={retained} workspace={workspace}"
            );
            assert!(
                growth <= retained,
                "A1 retained growth {growth} exceeds reservation {retained}"
            );
        }
    }
}

fn put_record(
    config: &KivoConfig,
    definition: &TableDef,
    csn: CommitSeq,
    ids: Vec<i64>,
) -> CommitRecord {
    let (payload, mutations, request_digest) =
        input::prepare(definition, tests::batch(ids).records, &config.dynamic).unwrap();
    CommitRecord {
        csn,
        schema_version: definition.schema_version(),
        body: CommitBody::Data {
            path_effect: None,
            effect_digest: None,
            operation_id: format!("put-{csn}"),
            request_digest,
            result: OperationResult {
                status: OperationStatus::Succeeded,
                csn,
                observed_checkpoint: 0,
                affected_rows: mutations.len() as u64,
            },
            mutations,
            payload: Some(payload),
        },
    }
}

#[tokio::test]
async fn replay_delete_old_pages_fit_workspace_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = tests::config(&dir);
    // These are ledger capacities for a large recovered revision, not allocations.
    config.dynamic.max_input_bytes = 64 << 20;
    config.dynamic.max_output_bytes = 64 << 20;
    config.write.index_workspace_bytes = 4 << 30;
    config.write.maintenance_bytes = 32 << 30;
    config.write.index_retained_bytes = 128 << 30;
    config.write.index_retained_global_bytes = 256 << 30;
    config.write.index_handoff_bytes = (128 << 30) + (64 << 10);
    config.write.index_handoff_pool_bytes = 1 << 40;
    let definition = tests::definition("old_pages");
    let mut records = vec![
        put_record(&config, &definition, 1, vec![1; SELECTION_PAGE_ROWS]),
        put_record(&config, &definition, 2, vec![2]),
        put_record(&config, &definition, 3, vec![3]),
    ];
    let deleted = keys(&definition, &tests::batch(vec![1, 2, 3]).records);
    records.push(delete(&definition, 4, deleted.clone()));
    let recovered = recover(&config, definition.clone(), records).await;
    assert!(recovered.result.is_ok(), "replay: {:?}", recovered.result);
    let old = recovered.table.pin_committed(0, 3).unwrap();
    let workspace = old.records().map(|raw| raw.q_workspace).sum();
    let previous = snapshot::build(
        &IndexSnapshot::empty(&definition),
        &definition,
        &old,
        &budget(&config.write, workspace),
        || false,
    )
    .unwrap()
    .roots;
    assert_eq!(
        previous.live_pages().len(),
        deleted.len(),
        "one distinct page per Delete"
    );
    let maximum = LivePage::allocation_bytes(SELECTION_PAGE_ROWS as u64, 0).unwrap();
    assert_eq!(
        previous.live_pages().map(|(_, page)| page.bytes()).max(),
        Some(maximum)
    );
    let delta = recovered.table.pin_committed(3, 4).unwrap();
    let workspace = delta.records().next().unwrap().q_workspace;
    let result = snapshot::build(
        &previous,
        &definition,
        &delta,
        &budget(&config.write, workspace),
        || false,
    );
    drop((old, delta));
    recovered.close().await;
    println!(
        "A2 old_pages={} maximum_page_bytes={maximum} workspace={workspace}",
        previous.live_pages().len()
    );
    let built = result.expect("A2 workspace must cover every old live page copy");
    assert_eq!(built.through, 4);
    assert!(built.roots.live_pages().next().is_none());
    for key in deleted {
        assert_eq!(
            built.roots.winner(key.as_bytes()).unwrap().kind,
            MutationKind::Delete
        );
    }
}

#[tokio::test]
async fn replay_delete_rejects_workspace_above_limit() {
    let definition = tests::definition("workspace_limit");
    let record = delete(
        &definition,
        1,
        keys(&definition, &tests::batch((0..256).collect()).records),
    );
    let first_dir = tempfile::tempdir().unwrap();
    let config = tests::config(&first_dir);
    let recovered = recover(&config, definition.clone(), vec![record.clone()]).await;
    assert!(recovered.result.is_ok(), "replay: {:?}", recovered.result);
    let pin = recovered.table.pin_committed(0, 1).unwrap();
    let workspace = pin.records().next().unwrap().q_workspace;
    drop(pin);
    recovered.close().await;

    let limited_dir = tempfile::tempdir().unwrap();
    let mut limited = tests::config(&limited_dir);
    limited.write.index_workspace_bytes = workspace - 1;
    let rejected = recover(&limited, definition, vec![record]).await;
    assert!(
        matches!(
            rejected.result,
            Err(EngineError::ResourceExhausted {
                resource: "replay Q workspace"
            })
        ),
        "A3: {:?}",
        rejected.result
    );
    assert_eq!(
        rejected
            .table
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .committed_csn(),
        0
    );
    assert_eq!(rejected.service.resources.used("Q retained"), 0);
    assert_eq!(rejected.service.resources.used("raw retained"), 0);
    rejected.close().await;
}

#[tokio::test]
async fn replay_checks_materialized_effect_digest_for_updates_and_deletes() {
    for update in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let config = tests::config(&dir);
        let definition = tests::definition("bad_effect");
        let mut record = if update {
            put_record(&config, &definition, 1, vec![1, 2])
        } else {
            delete(
                &definition,
                1,
                keys(&definition, &tests::batch(vec![1, 2]).records),
            )
        };
        let CommitBody::Data { effect_digest, .. } = &mut record.body else {
            unreachable!()
        };
        *effect_digest = Some([0xff; 32]);
        let recovered = recover(&config, definition, vec![record]).await;
        assert!(matches!(
            recovered.result,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(recovered.table.watermarks().unwrap().committed().csn, 0);
        recovered.close().await;
    }
}

async fn append_suffix(table: &WriteTable, record: CommitRecord) {
    table
        .inner
        .service
        .wal
        .submit(AppendGroup {
            identity: table.identity().clone(),
            records: vec![record],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn private_replay_shrinks_before_the_next_reservation() {
    use crate::api::{OperationState, OperationTracker, Writer};
    use crate::database::Database;
    use crate::write::analytics_checkpoint_tests::availability;
    use crate::write::publication_tests;
    for base in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = publication_tests::configured(&dir);
        c.checkpoint.interval = Duration::ZERO;
        c.checkpoint.trigger_bytes = u64::MAX;
        c.write.index_retained_bytes = 288 * 5120;
        c.write.index_retained_global_bytes = c.write.index_retained_bytes;
        let store = crate::write::recovery_tests::Disk::new(dir.path());
        let db = Database::initialize(store.clone(), c.clone(), "db".into())
            .await
            .unwrap();
        let t = availability::create(&db, "pressure").await;
        if base > 0 {
            let put = t.put(tests::batch(vec![11])).await.unwrap();
            t.await_indexed(put.commit_point()).await.unwrap();
            t.request_checkpoint().unwrap().wait().await.unwrap();
            t.publish_checkpoint().unwrap().wait().await.unwrap();
        }
        let id = t.identity().clone();
        for csn in base + 1..=base + 256 {
            append_suffix(&t, delete(&t.inner.definition, csn, vec![])).await;
        }
        db.close().await.unwrap();
        drop(t);
        crate::write::recovery_tests::crash_on_open(&dir, &c, &id, "before_finish").await;
        let started = std::time::Instant::now();
        let db = Database::open(store, c, "db".into()).await.unwrap();
        let t = db.writer(&id).unwrap();
        let view = t.read_view().unwrap();
        assert_eq!(
            (view.checkpoint_csn(), view.indexed_csn()),
            (base, base + 256)
        );
        let suffix: u64 = view
            .tail()
            .records()
            .map(|r| r.q_lease.as_ref().unwrap().amount("Q retained"))
            .sum();
        assert_eq!(suffix, 256 * 5120);
        let total = t.inner.service.resources.used("Q retained");
        assert!((suffix..=288 * 5120).contains(&total));
        assert_eq!(total == suffix, base == 0);
        eprintln!(
            "zero-row base={base} Q={} elapsed={:?}",
            view.indexed_csn(),
            started.elapsed()
        );
        for csn in [base + 1, base + 256] {
            let op = crate::common::identity::OperationId::new(format!("delete-{csn}")).unwrap();
            assert!(
                matches!(t.resolve_operation(op).await.unwrap().state,OperationState::Committed(r) if r.result.original.affected_rows==0 && r.result.original.csn==csn)
            );
        }
        drop(view);
        db.close().await.unwrap();
    }
}

fn bounded_history(dir: &tempfile::TempDir) -> KivoConfig {
    let mut c = tests::config(dir);
    c.s3.bucket = "checkpoint-test".into();
    c.wal.max_open_logs = 32;
    c.wal.max_mutations = 65536;
    c.dynamic.max_input_bytes = 64 << 20;
    c.dynamic.max_output_bytes = 64 << 20;
    c.write.accepted_bytes = 256 << 20;
    c.write.index_retained_bytes = 480 << 20;
    c.write.index_retained_global_bytes = 480 << 20;
    c.write.retained_bytes = 480 << 20;
    c.write.index_workspace_bytes = 128 << 20;
    c.write.maintenance_bytes = 1 << 30;
    c.write.index_handoff_bytes = 503382016;
    c.write.index_handoff_pool_bytes = 1008795648;
    c.write.index_max_revisions = 64;
    c.checkpoint.max_rows = 131072;
    c.checkpoint.rows_per_file = 65536;
    c.checkpoint.memory_bytes = 162179754;
    c.checkpoint.temp_bytes = 1374389535;
    c.checkpoint.interval = Duration::ZERO;
    c.checkpoint.trigger_bytes = u64::MAX;
    c.checkpoint.retry_round_timeout = Duration::from_secs(60);
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn full_revision_admits_put_then_delete() {
    use crate::api::{Delete, Writer};
    let dir = tempfile::tempdir().unwrap();
    let c = bounded_history(&dir);
    let (_, service, tables) = tests::fixture(&c, &["shape"]).await;
    let t = &tables[0];
    let put = tests::batch((0..65536).collect());
    let keys = put.records.project(&[0]).unwrap();
    let first = t.put(put).await.unwrap();
    t.await_indexed(first.commit_point()).await.unwrap();
    let next = t
        .delete(Delete {
            keys,
            timeout: None,
        })
        .await
        .unwrap();
    t.await_indexed(next.commit_point()).await.unwrap();
    assert_eq!(t.read_view().unwrap().roots().winners().len(), 65536);
    assert_eq!(
        t.read_view()
            .unwrap()
            .roots()
            .live_pages()
            .map(|(_, p)| p.cardinality())
            .sum::<u64>(),
        0
    );
    tests::close(&service, &tables).await;
}

/// Run explicitly in release mode. Exercise large legacy suffixes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "large legacy WAL and automatic drain"]
async fn legacy_wal_partial_drain() {
    use crate::api::{CheckpointTracker, Writer};
    use crate::database::Database;
    use crate::write::analytics_checkpoint_tests::availability;
    for (base, count, disjoint) in [
        (0, 9, true),
        (1, 20, false),
        (1, 19, true),
        (0, 20, false),
        (1, 9, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = bounded_history(&dir);
        let store = crate::write::recovery_tests::Disk::new(dir.path());
        let db = Database::initialize(store.clone(), c.clone(), "db".into())
            .await
            .unwrap();
        let t = availability::create(&db, "legacy").await;
        if base == 1 {
            let receipt = t.put(tests::batch(vec![0])).await.unwrap();
            t.await_indexed(receipt.commit_point()).await.unwrap();
            t.request_checkpoint().unwrap().wait().await.unwrap();
            t.publish_checkpoint().unwrap().wait().await.unwrap();
        }
        let id = t.identity().clone();
        for i in 0..count {
            let start = if disjoint { i as i64 * 65536 } else { 0 };
            let record = put_record(
                &c,
                &t.inner.definition,
                base + i + 1,
                (start..start + 65536).collect(),
            );
            append_suffix(&t, record).await;
        }
        db.close().await.unwrap();
        drop(t);
        crate::write::recovery_tests::crash_on_open(&dir, &c, &id, "before_finish").await;
        let start = std::time::Instant::now();
        let db = Database::open(store, c, "db".into()).await.unwrap();
        let t = db.writer(&id).unwrap();
        let progress = t.watermarks().unwrap();
        let end = progress.committed();
        assert_eq!(end.csn, base + count);
        assert_eq!(progress.indexed(), end);
        eprintln!(
            "base={base} revisions={count} recovery={:?} Q retained={} keys={}",
            start.elapsed(),
            t.inner.service.resources.used("Q retained"),
            t.read_view().unwrap().roots().winners().len()
        );
        assert_eq!(
            t.read_view().unwrap().roots().winners().len(),
            if disjoint {
                count as usize * 65536
            } else {
                65536
            }
        );
        t.request_maintenance().unwrap();
        tokio::time::timeout(Duration::from_secs(300), t.await_checkpointed(end.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(t.watermarks().unwrap().committed(), end);
        assert_eq!(t.watermarks().unwrap().checkpointed(), end);
        eprintln!("base={base} through first drain={:?}", start.elapsed());
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn low_fanout_admits_over_four_hundred_thousand_distinct_keys() {
    use crate::api::Writer;
    let dir = tempfile::tempdir().unwrap();
    let c = bounded_history(&dir);
    let (_, service, tables) = tests::fixture(&c, &["credit"]).await;
    let t = &tables[0];
    // No publisher is attached. The base stays empty until all writes reach Q.
    for start in (0..400000).step_by(10000) {
        let put = t
            .put(tests::batch((start..start + 10000).collect()))
            .await
            .unwrap();
        t.await_indexed(put.commit_point()).await.unwrap();
    }
    let held = t.inner.service.resources.used("Q retained");
    let raw = t.inner.publication.lock().unwrap().runs.bytes;
    let view = t.read_view().unwrap();
    eprintln!(
        "checkpoint={} Q={} keys={} Q retained={held} raw={raw}",
        view.checkpoint_csn(),
        view.indexed_csn(),
        view.roots().winners().len()
    );
    assert_eq!(view.checkpoint_csn(), 0);
    assert_eq!(view.roots().winners().len(), 400000);
    assert!(held < 480 << 20 && raw < 256 << 20);
    let observer = t
        .try_submit_put(tests::batch((400000..400100).collect()))
        .unwrap();
    let last = observer.wait().await.unwrap();
    t.await_indexed(last.commit_point()).await.unwrap();
    assert_eq!(t.read_view().unwrap().roots().winners().len(), 400100);
    tests::close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assignment_after_delete_is_corrupt_even_before_another_put() {
    let dir = tempfile::tempdir().unwrap();
    let config = tests::config(&dir);
    let def = tests::definition("assignment_liveness");
    let first = put_record(&config, &def, 1, vec![1]);
    let mut assign = put_record(&config, &def, 3, vec![1]);
    let CommitBody::Data {
        payload,
        mutations,
        effect_digest,
        ..
    } = &mut assign.body
    else {
        unreachable!()
    };
    let deleted = delete(&def, 2, keys(&def, payload.as_ref().unwrap()));
    mutations[0].kind = MutationKind::Patch;
    let checked = crate::storage::ValidatedBatch::try_new(payload.take().unwrap()).unwrap();
    *payload = Some(
        checked
            .patch(&def, arrow_array::UInt64Array::from(vec![0]))
            .unwrap()
            .into_batch(),
    );
    *effect_digest = Some(input::assignment::digest(&def, mutations, payload.as_ref()).unwrap());
    let last = put_record(&config, &def, 4, vec![1]);
    let recovered = recover(&config, def, vec![first, deleted, assign, last]).await;
    assert!(recovered.result.is_ok(), "{:?}", recovered.result);
    let table = recovered.table.clone();
    let error = task::spawn_blocking(move || table.index_recovery())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, EngineError::Corruption { .. }), "{error:?}");
    recovered.close().await;
}
