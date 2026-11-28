//! Recovery reservations are checked against the real index builder.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use tokio::task;

use super::{WriteService, WriteTable, input, tests};
use crate::api::QueryableTracker;
use crate::catalog::TableSpec;
use crate::common::config::{KivoConfig, SchemaLimits, WriteConfig};
use crate::common::identity::LogIdentity;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::format::SELECTION_PAGE_ROWS;
use crate::index::{EncodedKey, IndexSnapshot, KeyCodec, LivePage, snapshot};
use crate::wal::{
    AppendGroup, DecidedRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    RecordBody, RecoveryBaseline, RecoveryReader, RevisionToken, SchemaDefinition, WalStorage,
    WalStore,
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
    records: Vec<DecidedRecord>,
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
                checkpoint: RevisionToken {
                    identity: recovered.identity().clone(),
                    revision: 0,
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

fn delete(definition: &TableDef, revision: u64, keys: Vec<EncodedKey>) -> DecidedRecord {
    DecidedRecord {
        revision,
        schema_version: definition.schema_version(),
        body: RecordBody::Data {
            effect_digest: None,
            operation_id: format!("delete-{revision}"),
            request_digest: [0; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision,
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
            LogIdentity {
                table_id: "long_keys".into(),
                history_epoch: "long_keys_history".into(),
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
            let pin = recovered.table.pin_ingested(0, 1).unwrap();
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
            assert_eq!(built.roots.primary().len(), count);
            let growth = built
                .roots
                .estimated_bytes
                .saturating_sub(previous.estimated_bytes);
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
    revision: u64,
    ids: Vec<i64>,
) -> DecidedRecord {
    let (payload, mutations, request_digest) =
        input::prepare(definition, tests::batch(ids).records, &config.dynamic).unwrap();
    DecidedRecord {
        revision,
        schema_version: definition.schema_version(),
        body: RecordBody::Data {
            effect_digest: None,
            operation_id: format!("put-{revision}"),
            request_digest,
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision,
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
    let old = recovered.table.pin_ingested(0, 3).unwrap();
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
        previous.live().len(),
        deleted.len(),
        "one distinct page per Delete"
    );
    let maximum = LivePage::allocation_bytes(SELECTION_PAGE_ROWS as u64, 0).unwrap();
    assert_eq!(
        previous.live().values().map(|page| page.bytes()).max(),
        Some(maximum)
    );
    let delta = recovered.table.pin_ingested(3, 4).unwrap();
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
        previous.live().len()
    );
    let built = result.expect("A2 workspace must cover every old live page copy");
    assert_eq!(built.through, 4);
    assert!(built.roots.live().is_empty());
    for key in deleted {
        assert_eq!(
            built.roots.primary().get(&key).unwrap().kind,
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
    let pin = recovered.table.pin_ingested(0, 1).unwrap();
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
            .ingested_revision(),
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
        let RecordBody::Data { effect_digest, .. } = &mut record.body else {
            unreachable!()
        };
        *effect_digest = Some([0xff; 32]);
        let recovered = recover(&config, definition, vec![record]).await;
        assert!(matches!(
            recovered.result,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(recovered.table.progress().unwrap().ingested().revision, 0);
        recovered.close().await;
    }
}
