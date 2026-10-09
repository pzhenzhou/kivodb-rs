use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::common::config::WalConfig;

pub(super) fn identity() -> LogIdentity {
    LogIdentity {
        table_id: "table-a".into(),
        history_epoch: "history-a".into(),
    }
}
pub(super) fn definition(version: u64) -> SchemaDefinition {
    SchemaDefinition {
        format_version: 1,
        definition: json!({"version": version, "key": "id"}),
    }
}
pub(super) fn fixtures() -> Vec<DecidedRecord> {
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
pub(super) fn result_only(revision: u64, schema_version: u64) -> DecidedRecord {
    DecidedRecord {
        revision,
        schema_version,
        body: RecordBody::Data {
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

#[test]
fn codec_round_trip_and_validation() {
    let config = WalConfig::default();
    let id = identity();
    for record in fixtures() {
        let bytes = codec::encode(&id, &record, &config).unwrap();
        assert_eq!(
            codec::decode(&id, record.revision, &bytes, &config).unwrap(),
            record
        );
        let mut corrupt = bytes.clone();
        corrupt[24] ^= 1;
        assert!(matches!(
            codec::decode(&id, record.revision, &corrupt, &config),
            Err(WalError::Corruption { .. })
        ));
        assert!(codec::decode(&id, record.revision, &bytes[..bytes.len() - 1], &config).is_err());
    }
    let mut record = fixtures().remove(0);
    if let RecordBody::Data { mutations, .. } = &mut record.body {
        mutations[0].payload_row = Some(0);
    }
    assert!(matches!(
        codec::encode(&id, &record, &config),
        Err(WalError::InvalidInput { .. })
    ));
    let mut tiny = config.clone();
    tiny.max_record_bytes = 1024;
    let large = DecidedRecord {
        revision: 1,
        schema_version: 1,
        body: RecordBody::Schema {
            definition: SchemaDefinition {
                format_version: 1,
                definition: json!({"big": "x".repeat(2048)}),
            },
        },
    };
    assert!(matches!(
        codec::encode(&id, &large, &tiny),
        Err(WalError::ResourceExhausted { .. })
    ));
    assert!(
        codec::parse_json::<SchemaDefinition>(
            br#"{"format_version":1,"definition":{"x":1,"x":2}}"#,
            &config
        )
        .is_err()
    );
    assert!(
        codec::parse_json::<SchemaDefinition>(
            br#"{"format_version":1,"definition":{},"extra":1}"#,
            &config
        )
        .is_err()
    );
}

pub(super) fn config(directory: &tempfile::TempDir) -> WalConfig {
    WalConfig {
        dir: directory.path().join("nested/wal").to_str().unwrap().into(),
        ..WalConfig::default()
    }
}
pub(super) fn baseline(checkpoint: u64) -> RecoveryBaseline {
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
pub(super) fn append(
    store: &WalStore,
    records: Vec<DecidedRecord>,
) -> Result<DurableReceipt, AppendError> {
    store.append_group(AppendGroup {
        identity: identity(),
        records,
    })
}

#[test]
fn local_workflow_restart_recover_and_append() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "database".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let records = fixtures();
    let receipt = append(&store, records.clone()).unwrap();
    assert_eq!(
        (
            receipt.first_revision,
            receipt.last_revision,
            receipt.record_count
        ),
        (1, 3, 3)
    );
    assert_eq!(
        receipt.encoded_bytes,
        records
            .iter()
            .map(|r| codec::encode(&identity(), r, &config).unwrap().len() as u64)
            .sum::<u64>()
    );
    store.close().unwrap();
    let store = WalStore::open(config.clone(), "database".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    assert!(
        matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
    );
    let mut reader = store.recover(baseline(0)).unwrap();
    assert!(reader.summary().is_none());
    let mut recovered = vec![];
    while let Some(record) = reader.next().unwrap() {
        recovered.push(record);
    }
    assert_eq!(recovered, records);
    assert_eq!(reader.summary().unwrap().replayed_records, 3);
    assert!(reader.next().unwrap().is_none());
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
    assert!(matches!(reader.next(), Err(WalError::Closed)));
    assert_eq!(reader.summary().unwrap().recovered_revision, 3);
    // Arrow data remains owned by the caller after both store and reader close.
    assert_eq!(recovered, records);
    let store = WalStore::open(config, "database".into()).unwrap();
    let mut reader = store.recover(baseline(4)).unwrap();
    assert!(reader.next().unwrap().is_none());
    assert_eq!(reader.summary().unwrap().replayed_records, 0);
    append(&store, vec![result_only(5, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn checkpoint_and_incomplete_recovery_gate() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    assert!(matches!(
        store.recover(baseline(4)),
        Err(WalError::RevisionMismatch { .. })
    ));
    let mut reader = store.recover(baseline(1)).unwrap();
    assert!(matches!(
        store.recover(baseline(1)),
        Err(WalError::Conflict { .. })
    ));
    assert_eq!(reader.next().unwrap().unwrap().revision, 2);
    drop(reader);
    assert!(
        matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
    );
    let mut reader = store.recover(baseline(1)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), fixtures()[1]);
    assert_eq!(reader.next().unwrap().unwrap(), fixtures()[2]);
    assert!(reader.summary().is_none());
    assert!(append(&store, vec![result_only(4, 2)]).is_err());
    assert!(reader.next().unwrap().is_none());
    assert_eq!(reader.summary().unwrap().replayed_records, 2);
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn lifecycle_identity_exclusion_and_reserved_operations() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    assert!(matches!(
        WalStore::open(config.clone(), "db".into()),
        Err(WalError::NotInitialized { .. })
    ));
    assert!(!std::path::Path::new(&config.dir).exists());
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    assert!(matches!(
        WalStore::open(config.clone(), "db".into()),
        Err(WalError::Locked { .. })
    ));
    assert!(matches!(
        WalStore::initialize(config.clone(), "db".into()),
        Err(WalError::Locked { .. })
    ));
    store.create_history(identity(), definition(1)).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    assert!(matches!(
        store.create_history(identity(), definition(2)),
        Err(WalError::Conflict { .. })
    ));
    // The length-prefixed mapping must distinguish identities with common text.
    for id in [
        LogIdentity {
            table_id: "ab".into(),
            history_epoch: "c".into(),
        },
        LogIdentity {
            table_id: "a".into(),
            history_epoch: "bc".into(),
        },
    ] {
        store.create_history(id, definition(1)).unwrap();
    }
    assert!(matches!(store.purge(), Err(WalError::Unsupported { .. })));
    assert!(matches!(
        store.retire_history(identity()),
        Err(WalError::Unsupported { .. })
    ));
    let token = baseline(0).checkpoint;
    assert!(matches!(
        store.reclaim(ReclaimBoundary {
            checkpoint: token.clone(),
            consumer_floor: token
        }),
        Err(WalError::Unsupported { .. })
    ));
    store.close().unwrap();
    store.close().unwrap();
    assert!(matches!(
        store.create_history(identity(), definition(1)),
        Err(WalError::Closed)
    ));
    assert!(matches!(
        WalStore::open(config.clone(), "other".into()),
        Err(WalError::DatabaseIdentityMismatch { .. })
    ));
    assert!(matches!(
        WalStore::initialize(config.clone(), "db".into()),
        Err(WalError::AlreadyInitialized { .. })
    ));
    let store = WalStore::open(config.clone(), "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    store.close().unwrap();
    assert!(matches!(reader.next(), Err(WalError::Closed)));
    // An idle cursor does not retain the directory lock.
    let store = WalStore::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert!(reader.next().unwrap().is_none());
    append(&store, vec![result_only(1, 1)]).unwrap();
    store.close().unwrap();
}

#[test]
fn append_rejections_leave_revision_and_schema_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = config(&directory);
    config.max_record_bytes = 1024;
    config.max_group_bytes = 2048;
    config.max_group_records = 2;
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    for records in [
        vec![],
        vec![result_only(2, 1)],
        vec![result_only(1, 7)],
        vec![result_only(1, 1), result_only(3, 1)],
        vec![result_only(1, 1), result_only(2, 1), result_only(3, 1)],
    ] {
        assert!(matches!(
            append(&store, records),
            Err(AppendError::Rejected { .. })
        ));
    }
    let mut oversized = result_only(1, 1);
    if let RecordBody::Data { operation_id, .. } = &mut oversized.body {
        *operation_id = "x".repeat(2048);
    }
    assert!(
        matches!(append(&store, vec![oversized]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::ResourceExhausted { .. }))
    );
    let new_schema = DecidedRecord {
        revision: 1,
        schema_version: 2,
        body: RecordBody::Schema {
            definition: definition(2),
        },
    };
    assert!(append(&store, vec![new_schema, result_only(3, 2)]).is_err());
    assert!(append(&store, vec![result_only(1, 2)]).is_err());
    append(&store, vec![result_only(1, 1)]).unwrap();
    assert!(append(&store, vec![result_only(1, 1)]).is_err());
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
    assert!(reader.next().unwrap().is_none());
    store.close().unwrap();
}

#[test]
fn codec_rejects_unknown_formats_and_incomplete_ipc_with_valid_crc() {
    fn checksum(bytes: &mut [u8]) {
        let end = bytes.len() - 4;
        let crc = crc32c::crc32c(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
    }
    let config = WalConfig::default();
    let record = fixtures().remove(0);
    let original = codec::encode(&identity(), &record, &config).unwrap();
    let mut unknown = original.clone();
    unknown[8..10].copy_from_slice(&2u16.to_le_bytes());
    checksum(&mut unknown);
    assert!(matches!(
        codec::decode(&identity(), 1, &unknown, &config),
        Err(WalError::UnsupportedVersion {
            format: "envelope",
            version: 2
        })
    ));
    let mut incomplete = original.clone();
    // Remove the IPC end marker, then rebuild envelope lengths and CRC. The
    // logical checksum is valid; IPC completeness must still reject the entry.
    let end = incomplete.len();
    incomplete.drain(end - 12..end - 4);
    let total = incomplete.len() as u32;
    let payload_len = u32::from_le_bytes(incomplete[20..24].try_into().unwrap()) - 8;
    incomplete[12..16].copy_from_slice(&total.to_le_bytes());
    incomplete[20..24].copy_from_slice(&payload_len.to_le_bytes());
    checksum(&mut incomplete);
    assert!(matches!(
        codec::decode(&identity(), 1, &incomplete, &config),
        Err(WalError::Corruption { .. })
    ));
    let tight = WalConfig {
        max_decode_bytes: original.len() as u64,
        ..config
    };
    assert!(matches!(
        codec::decode(&identity(), 1, &original, &tight),
        Err(WalError::ResourceExhausted { .. })
    ));
    assert!(matches!(
        codec::encode(&identity(), &record, &tight),
        Err(WalError::ResourceExhausted { .. })
    ));
}
