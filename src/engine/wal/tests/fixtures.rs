use super::*;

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

pub(in crate::wal) fn identity() -> LogIdentity {
    LogIdentity {
        table_id: "table-a".into(),
        history_epoch: "history-a".into(),
    }
}
pub(in crate::wal) fn definition(version: u64) -> SchemaDefinition {
    SchemaDefinition {
        format_version: 1,
        definition: json!({"version": version, "key": "id"}),
    }
}
pub(in crate::wal) fn fixtures() -> Vec<DecidedRecord> {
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
        DecidedRecord {
            revision: 1,
            schema_version: 1,
            body: RecordBody::Data {
                operation_id: "op-1".into(),
                effect_digest: None,
                request_digest: [42; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    revision: 1,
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
        DecidedRecord {
            revision: 2,
            schema_version: 2,
            body: RecordBody::Schema {
                definition: definition(2),
            },
        },
        result_only(3, 2),
    ]
}
pub(in crate::wal) fn result_only(revision: u64, schema_version: u64) -> DecidedRecord {
    DecidedRecord {
        revision,
        schema_version,
        body: RecordBody::Data {
            effect_digest: None,
            operation_id: format!("op-{revision}"),
            request_digest: [255; 32],
            result: OperationResult {
                status: OperationStatus::ConditionNotMet,
                revision,
                observed_checkpoint: revision - 1,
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
        checkpoint: RevisionToken {
            identity: identity(),
            revision: checkpoint,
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
    records: Vec<DecidedRecord>,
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
