use super::*;
use crate::common::identity::CommitSeq;

pub(super) fn reopened_fixture() -> (tempfile::TempDir, WalStore) {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    (directory, store)
}

pub(in crate::wal) fn id(name: &str) -> TableHistory {
    TableHistory {
        table_id: name.into(),
        history_id: "epoch".into(),
    }
}
pub(in crate::wal) fn group(name: &str, csn: CommitSeq) -> AppendGroup {
    AppendGroup {
        identity: id(name),
        records: vec![result_only(csn, 1)],
    }
}
pub(in crate::wal) fn replay(
    store: &WalStore,
    name: &str,
    manifest_generation: ManifestGeneration,
) -> Vec<CommitRecord> {
    let mut reader = store
        .recover(RecoveryBaseline {
            checkpoint: CommitPoint {
                history: id(name),
                csn: 0,
            },
            manifest_generation,
            schemas: vec![],
        })
        .unwrap();
    let mut result = Vec::new();
    while let Some(record) = reader.next().unwrap() {
        result.push(record);
    }
    store.finish_recovery(reader).unwrap();
    result
}

pub(in crate::wal) fn identity() -> TableHistory {
    TableHistory {
        table_id: "table-a".into(),
        history_id: "history-a".into(),
    }
}
pub(in crate::wal) fn definition(version: u64) -> SchemaDefinition {
    SchemaDefinition {
        format_version: 1,
        definition: json!({"version": version, "key": "id"}),
    }
}
pub(in crate::wal) fn fixtures() -> Vec<CommitRecord> {
    let dictionary: DictionaryArray<Int8Type> =
        [Some("red"), None, Some("blue")].into_iter().collect();
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![Some(7), None, Some(i64::MAX)])),
        Arc::new(StringArray::from(vec![Some("你好"), Some(""), None])),
        Arc::new(dictionary),
    ];
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Utf8, true)
                .with_metadata(HashMap::from([("custom".into(), "retained".into())])),
            Field::new("dictionary", arrays[2].data_type().clone(), true),
        ],
        HashMap::from([("kivodb.variant_encoding".into(), "parquet.variant/1".into())]),
    ));
    let batch = RecordBatch::try_new(schema, arrays).unwrap().slice(1, 2);
    vec![
        CommitRecord {
            csn: 1,
            schema_version: 1,
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "op-1".into(),
                effect_digest: None,
                request_digest: [42; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: 1,
                    observed_checkpoint: 0,
                    affected_rows: 2,
                },
                mutations: vec![
                    Mutation {
                        primary_key: vec![0, 255],
                        kind: MutationKind::Put,
                        payload_row: Some(1),
                    },
                    Mutation {
                        primary_key: vec![1, 255],
                        kind: MutationKind::Put,
                        payload_row: Some(0),
                    },
                    Mutation {
                        primary_key: vec![2],
                        kind: MutationKind::Delete,
                        payload_row: None,
                    },
                ],
                payload: Some(batch),
            },
        },
        CommitRecord {
            csn: 2,
            schema_version: 2,
            body: CommitBody::Schema {
                definition: definition(2),
            },
        },
        result_only(3, 2),
    ]
}
pub(in crate::wal) fn result_only(csn: CommitSeq, schema_version: u64) -> CommitRecord {
    CommitRecord {
        csn,
        schema_version,
        body: CommitBody::Data {
            path_effect: None,
            effect_digest: None,
            operation_id: format!("op-{csn}"),
            request_digest: [255; 32],
            result: OperationResult {
                status: OperationStatus::ConditionNotMet,
                csn,
                observed_checkpoint: csn - 1,
                affected_rows: 0,
            },
            mutations: vec![],
            payload: None,
        },
    }
}

pub(in crate::wal) fn config(directory: &tempfile::TempDir) -> WalConfig {
    WalConfig {
        dir: directory.path().join("nested/wal").to_str().unwrap().into(),
        ..WalConfig::default()
    }
}
pub(in crate::wal) fn baseline(checkpoint: u64) -> RecoveryBaseline {
    RecoveryBaseline {
        checkpoint: CommitPoint {
            history: identity(),
            csn: checkpoint,
        },
        manifest_generation: 7,
        schemas: if checkpoint == 0 {
            vec![]
        } else {
            vec![
                SchemaSnapshot {
                    version: 1,
                    definition: definition(1),
                },
                SchemaSnapshot {
                    version: 2,
                    definition: definition(2),
                },
            ]
        },
    }
}
pub(in crate::wal) fn append(
    store: &WalStore,
    records: Vec<CommitRecord>,
) -> Result<DurableReceipt, AppendError> {
    store.append_group(AppendGroup {
        identity: identity(),
        records,
    })
}

pub(super) fn rejection(error: AppendError) -> WalError {
    match error {
        AppendError::Rejected { source } => *source,
        other => panic!("expected definite rejection, got {other}"),
    }
}
