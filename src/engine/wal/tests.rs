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

fn rejection(error: AppendError) -> WalError {
    match error {
        AppendError::Rejected { source } => *source,
        other => panic!("expected definite rejection, got {other}"),
    }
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
    let summary = store.finish_recovery(reader).unwrap();
    assert_eq!(summary.recovered_revision, 3);
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
    // Arrow data remains owned by the caller after both store and reader close.
    assert_eq!(recovered, records);
    let store = WalStore::open(config, "database".into()).unwrap();
    let mut reader = store.recover(baseline(4)).unwrap();
    assert!(reader.next().unwrap().is_none());
    assert_eq!(reader.summary().unwrap().replayed_records, 0);
    store.finish_recovery(reader).unwrap();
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
    store.finish_recovery(reader).unwrap();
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
    assert!(store.purge(&identity()).is_ok());
    let token = baseline(0).checkpoint;
    assert_eq!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: token
            })
            .unwrap()
            .reclaimed_through
            .revision,
        0
    );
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
    store.finish_recovery(reader).unwrap();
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
    for (case, records) in [
        vec![],
        vec![result_only(2, 1)],
        vec![result_only(1, 7)],
        vec![result_only(1, 1), result_only(3, 1)],
        vec![result_only(1, 1), result_only(2, 1), result_only(3, 1)],
    ]
    .into_iter()
    .enumerate()
    {
        let error = rejection(append(&store, records).unwrap_err());
        match case {
            0 | 2 => assert!(matches!(error, WalError::InvalidInput { .. })),
            1 | 3 => assert!(matches!(error, WalError::RevisionMismatch { .. })),
            4 => assert!(matches!(
                error,
                WalError::ResourceExhausted {
                    resource: "group records",
                    ..
                }
            )),
            _ => unreachable!(),
        }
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
    assert!(matches!(
        rejection(append(&store, vec![new_schema, result_only(3, 2)]).unwrap_err()),
        WalError::RevisionMismatch {
            expected: 2,
            actual: 3,
            ..
        }
    ));
    assert!(matches!(
        rejection(append(&store, vec![result_only(1, 2)]).unwrap_err()),
        WalError::InvalidInput { .. }
    ));
    append(&store, vec![result_only(1, 1)]).unwrap();
    assert!(matches!(
        rejection(append(&store, vec![result_only(1, 1)]).unwrap_err()),
        WalError::RevisionMismatch {
            expected: 2,
            actual: 1,
            ..
        }
    ));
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
    unknown[8..10].copy_from_slice(&3u16.to_le_bytes());
    checksum(&mut unknown);
    assert!(matches!(
        codec::decode(&identity(), 1, &unknown, &config),
        Err(WalError::UnsupportedVersion {
            format: "envelope",
            version: 3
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

fn reopened_fixture() -> (tempfile::TempDir, WalStore) {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    (directory, store)
}

#[test]
fn eof_requires_confirmation_including_empty_checkpoint_tail() {
    for checkpoint in [0, 3] {
        let (_directory, store) = reopened_fixture();
        let mut reader = store.recover(baseline(checkpoint)).unwrap();
        let mut applied = vec![];
        while let Some(record) = reader.next().unwrap() {
            applied.push(record);
        }
        assert_eq!(applied, fixtures()[checkpoint as usize..]);
        let summary = reader.summary().unwrap().clone();
        assert_eq!(summary.replayed_records, 3 - checkpoint);
        assert!(reader.next().unwrap().is_none());
        store.create_history(identity(), definition(1)).unwrap();
        assert!(
            matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
        );
        assert!(matches!(
            store.recover(baseline(checkpoint)),
            Err(WalError::Conflict { .. })
        ));

        // The caller can fail during final replay processing, after WAL EOF.
        // Abandoning that attempt must permit full replay without opening append.
        drop(reader);
        assert!(
            matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
        );
        let mut reader = store.recover(baseline(checkpoint)).unwrap();
        while reader.next().unwrap().is_some() {}
        assert_eq!(store.finish_recovery(reader).unwrap(), summary);
        assert!(matches!(
            store.recover(baseline(checkpoint)),
            Err(WalError::Conflict { .. })
        ));
        append(&store, vec![result_only(4, 2)]).unwrap();
        store.close().unwrap();
    }
}

#[test]
fn premature_confirmation_consumes_reader_and_permits_fresh_replay() {
    let (_directory, store) = reopened_fixture();
    for delivered in [0, 1, 3] {
        let mut reader = store.recover(baseline(0)).unwrap();
        for _ in 0..delivered {
            assert!(reader.next().unwrap().is_some());
        }
        // Reading the last record is not the EOF step, even for the exact range.
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::Conflict { .. })
        ));
        assert!(
            matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
        );
    }
    let reader = store.recover(baseline(3)).unwrap();
    assert!(matches!(
        store.finish_recovery(reader),
        Err(WalError::Conflict { .. })
    ));
    let mut reader = store.recover(baseline(0)).unwrap();
    while reader.next().unwrap().is_some() {}
    store.finish_recovery(reader).unwrap();
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn foreign_store_confirmation_does_not_change_target_session() {
    // Both stores deliberately have the same database and history identities.
    let (_first_directory, first) = reopened_fixture();
    let (_second_directory, second) = reopened_fixture();
    let mut first_reader = first.recover(baseline(0)).unwrap();
    let mut second_reader = second.recover(baseline(0)).unwrap();
    while first_reader.next().unwrap().is_some() {}
    assert!(matches!(
        second.finish_recovery(first_reader),
        Err(WalError::Conflict { .. })
    ));
    assert!(matches!(
        second.recover(baseline(0)),
        Err(WalError::Conflict { .. })
    ));
    assert!(
        matches!(append(&second, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. }))
    );
    while second_reader.next().unwrap().is_some() {}
    second.finish_recovery(second_reader).unwrap();
    append(&second, vec![result_only(4, 2)]).unwrap();
    let mut first_reader = first.recover(baseline(0)).unwrap();
    while first_reader.next().unwrap().is_some() {}
    first.finish_recovery(first_reader).unwrap();
    append(&first, vec![result_only(4, 2)]).unwrap();
    first.close().unwrap();
    second.close().unwrap();
}

#[test]
fn closed_store_reader_cannot_confirm_after_reopen() {
    for target_new_instance in [false, true] {
        let (directory, old_store) = reopened_fixture();
        let mut old_reader = old_store.recover(baseline(0)).unwrap();
        while old_reader.next().unwrap().is_some() {}
        old_store.close().unwrap();
        assert_eq!(old_reader.summary().unwrap().recovered_revision, 3);
        assert!(matches!(old_reader.next(), Err(WalError::Closed)));
        // A cursor at EOF does not retain the directory lock either.
        let store = WalStore::open(config(&directory), "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        if target_new_instance {
            assert!(matches!(
                store.finish_recovery(old_reader),
                Err(WalError::Conflict { .. })
            ));
        } else {
            assert!(matches!(
                old_store.finish_recovery(old_reader),
                Err(WalError::Closed)
            ));
        }
        assert!(matches!(
            store.recover(baseline(0)),
            Err(WalError::Conflict { .. })
        ));
        while reader.next().unwrap().is_some() {}
        store.finish_recovery(reader).unwrap();
        append(&store, vec![result_only(4, 2)]).unwrap();
        store.close().unwrap();
    }
}

#[test]
fn incomplete_physical_tail_recovers_only_complete_batches() {
    // Each case shortens a real final LogBatch at a known batch boundary.
    // This models persisted bytes from an interrupted write, not loss of an
    // acknowledged suffix or arbitrary media corruption.
    for cut in 0..4 {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        append(&store, vec![result_only(1, 1)]).unwrap();
        store.close().unwrap();
        let logs: Vec<_> = std::fs::read_dir(store.history_directory(&identity()))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "raftlog"))
            .collect();
        assert_eq!(logs.len(), 1);
        let path = &logs[0];
        let prefix = std::fs::read(path).unwrap();

        let store = WalStore::open(config.clone(), "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        let tail = vec![
            DecidedRecord {
                revision: 2,
                schema_version: 2,
                body: RecordBody::Schema {
                    definition: definition(2),
                },
            },
            result_only(3, 2),
        ];
        append(&store, tail.clone()).unwrap();
        store.close().unwrap();
        let complete = std::fs::read(path).unwrap();
        assert!(complete.starts_with(&prefix));
        let batch_len = complete.len() - prefix.len();
        assert!(batch_len > 2);
        // Partial header, partial batch, missing final byte, and complete control.
        let retained = [1, batch_len / 2, batch_len - 1, batch_len][cut];
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_len((prefix.len() + retained) as u64).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let store = WalStore::open(config.clone(), "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
        if cut == 3 {
            for record in tail {
                assert_eq!(reader.next().unwrap().unwrap(), record);
            }
        }
        assert!(reader.next().unwrap().is_none());
        let end = if cut == 3 { 3 } else { 1 };
        assert_eq!(
            store.finish_recovery(reader).unwrap().recovered_revision,
            end
        );
        if cut != 3 {
            // A discarded batch must not publish its schema or last_revision.
            assert!(matches!(append(&store, vec![result_only(2, 2)]),
                Err(AppendError::Rejected { source }) if matches!(*source, WalError::InvalidInput { .. })));
        }
        let next = result_only(end + 1, if cut == 3 { 2 } else { 1 });
        append(&store, vec![next.clone()]).unwrap();
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(end)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), next);
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        store.close().unwrap();
    }
}

#[test]
fn invalid_checkpoint_schemas_do_not_consume_recovery_session() {
    let (_directory, store) = reopened_fixture();
    let cases = [
        vec![],
        vec![SchemaSnapshot {
            version: 0,
            definition: definition(1),
        }],
        vec![SchemaSnapshot {
            version: 1,
            definition: definition(99),
        }],
        vec![
            SchemaSnapshot {
                version: 2,
                definition: definition(2),
            },
            SchemaSnapshot {
                version: 2,
                definition: definition(99),
            },
        ],
    ];
    for schemas in cases {
        let mut input = baseline(1);
        input.schemas = schemas;
        assert!(matches!(
            store.recover(input),
            Err(WalError::InvalidInput { .. })
        ));
    }
    let mut reader = store.recover(baseline(1)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), fixtures()[1]);
    assert_eq!(reader.next().unwrap().unwrap(), fixtures()[2]);
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn missing_or_conflicting_replay_schema_fails_without_eof() {
    for checkpoint in [1, 2] {
        let (directory, store) = reopened_fixture();
        let mut input = baseline(checkpoint);
        if checkpoint == 1 {
            input.schemas[1].definition = definition(99);
        } else {
            input.schemas.truncate(1);
        }
        let mut reader = store.recover(input).unwrap();
        assert!(matches!(reader.next(), Err(WalError::Corruption {
            identity: Some(id), revision: Some(revision), ..
        }) if id == identity() && revision == checkpoint + 1));
        assert!(reader.summary().is_none());
        assert!(matches!(
            reader.next(),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(append(&store, vec![result_only(4, 2)]),
            Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryFailed { .. })));
        store.close().unwrap();
        let store = WalStore::open(config(&directory), "db".into()).unwrap();
        let mut reader = store.recover(baseline(checkpoint)).unwrap();
        while reader.next().unwrap().is_some() {}
        store.finish_recovery(reader).unwrap();
        append(&store, vec![result_only(4, 2)]).unwrap();
        store.close().unwrap();
    }
}

#[test]
fn independent_resource_limits_reject_without_persisting() {
    for resource in ["group bytes", "mutations", "histories"] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(&directory);
        config.max_record_bytes = 1024;
        config.max_group_bytes = 1024;
        config.max_mutations = 1;
        config.max_open_logs = 1;
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let error = match resource {
            "group bytes" => {
                let records: Vec<_> = (1..=4).map(|rev| result_only(rev, 1)).collect();
                let sizes: Vec<_> = records
                    .iter()
                    .map(|r| codec::encode(&identity(), r, &config).unwrap().len() as u64)
                    .collect();
                assert!(sizes.iter().all(|size| *size <= config.max_record_bytes));
                assert!(sizes.iter().sum::<u64>() > config.max_group_bytes);
                rejection(append(&store, records).unwrap_err())
            }
            "mutations" => rejection(append(&store, vec![fixtures().remove(0)]).unwrap_err()),
            _ => {
                let other = LogIdentity {
                    table_id: "other".into(),
                    ..identity()
                };
                store.create_history(other, definition(1)).unwrap_err()
            }
        };
        assert!(
            matches!(error, WalError::ResourceExhausted { resource: actual, .. } if actual == resource)
        );
        append(&store, vec![result_only(1, 1)]).unwrap();
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        append(&store, vec![result_only(2, 1)]).unwrap();
        store.close().unwrap();
    }
}

#[test]
fn partial_initialization_is_preserved_and_failed_open_releases_locks() {
    let directory = tempfile::tempdir().unwrap();
    let partial_config = config(&directory);
    std::fs::create_dir_all(&partial_config.dir).unwrap();
    assert!(matches!(
        WalStore::open(partial_config.clone(), "db".into()),
        Err(WalError::NotInitialized { .. })
    ));
    let marker = std::path::Path::new(&partial_config.dir).join("partial-data");
    std::fs::write(&marker, b"must survive initialization attempts").unwrap();
    for _ in 0..2 {
        assert!(matches!(
            WalStore::initialize(partial_config.clone(), "db".into()),
            Err(WalError::AlreadyInitialized { .. })
        ));
        assert!(matches!(
            WalStore::open(partial_config.clone(), "db".into()),
            Err(WalError::NotInitialized { .. })
        ));
        assert_eq!(
            std::fs::read(&marker).unwrap(),
            b"must survive initialization attempts"
        );
    }
    // A separate initialized directory reaches the backend before identity fails.
    let (initialized, store) = reopened_fixture();
    store.close().unwrap();
    assert!(matches!(
        WalStore::open(config(&initialized), "wrong-db".into()),
        Err(WalError::DatabaseIdentityMismatch { .. })
    ));
    let store = WalStore::open(config(&initialized), "db".into()).unwrap();
    store.close().unwrap();
}

#[test]
fn history_mappings_remain_distinct_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let identities = [
        identity(),
        LogIdentity {
            history_epoch: "history-b".into(),
            ..identity()
        },
        LogIdentity {
            table_id: "ab".into(),
            history_epoch: "c".into(),
        },
        LogIdentity {
            table_id: "a".into(),
            history_epoch: "bc".into(),
        },
    ];
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    for (i, id) in identities.iter().enumerate() {
        store
            .create_history(id.clone(), definition(i as u64 + 1))
            .unwrap();
        store
            .append_group(AppendGroup {
                identity: id.clone(),
                records: (1..=i as u64 + 1).map(|rev| result_only(rev, 1)).collect(),
            })
            .unwrap();
    }
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    let unknown = LogIdentity {
        history_epoch: "unknown".into(),
        ..identity()
    };
    let mut input = baseline(0);
    input.checkpoint.identity = unknown.clone();
    assert!(matches!(
        store.recover(input),
        Err(WalError::HistoryNotFound { .. })
    ));
    assert!(matches!(store.append_group(AppendGroup {
        identity: unknown, records: vec![result_only(1, 1)],
    }), Err(AppendError::Rejected { source }) if matches!(*source, WalError::HistoryNotFound { .. })));
    for (i, id) in identities.iter().enumerate() {
        store
            .create_history(id.clone(), definition(i as u64 + 1))
            .unwrap();
        assert!(matches!(
            store.create_history(id.clone(), definition(99)),
            Err(WalError::Conflict { .. })
        ));
        let mut input = baseline(0);
        input.checkpoint.identity = id.clone();
        let mut reader = store.recover(input).unwrap();
        for rev in 1..=i as u64 + 1 {
            assert_eq!(reader.next().unwrap().unwrap(), result_only(rev, 1));
        }
        assert!(reader.next().unwrap().is_none());
        let summary = store.finish_recovery(reader).unwrap();
        assert_eq!(summary.identity, *id);
        assert_eq!(summary.recovered_revision, i as u64 + 1);
        store
            .append_group(AppendGroup {
                identity: id.clone(),
                records: vec![result_only(i as u64 + 2, 1)],
            })
            .unwrap();
    }
    store.close().unwrap();
}

#[test]
fn independent_stores_recover_their_own_original_results_on_one_caller_thread() {
    // Equal-sized records at matching physical positions must still belong to
    // their own database. Runtime blocking threads can be reused across opens.
    for marker in [17u8, 29u8] {
        let directory = tempfile::tempdir().unwrap();
        let cfg = config(&directory);
        let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let mut record = result_only(1, 1);
        if let RecordBody::Data { request_digest, .. } = &mut record.body {
            *request_digest = [marker; 32];
        }
        append(&store, vec![record.clone()]).unwrap();
        store.close().unwrap();
        let reopened = WalStore::open(cfg, "db".into()).unwrap();
        let mut reader = reopened.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap(), Some(record));
        assert!(reader.next().unwrap().is_none());
        reopened.finish_recovery(reader).unwrap();
        reopened.close().unwrap();
    }
}

#[test]
fn reclaimed_prefix_is_durable_empty_and_shared_history_safe() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let store = WalStore::initialize(c.clone(), "db".into()).unwrap();
    let other = LogIdentity {
        table_id: "other".into(),
        history_epoch: "epoch".into(),
    };
    store.create_history(identity(), definition(1)).unwrap();
    store.create_history(other.clone(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store
        .append_group(AppendGroup {
            identity: other.clone(),
            records: vec![fixtures()[0].clone()],
        })
        .unwrap();
    let through = baseline(3).checkpoint;
    assert!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: baseline(4).checkpoint
            })
            .is_err()
    );
    store
        .reclaim(ReclaimBoundary {
            safe_through: through.clone(),
        })
        .unwrap();
    assert_eq!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: baseline(1).checkpoint
            })
            .unwrap()
            .reclaimed_through,
        through
    );
    store.purge(&identity()).unwrap();
    store.close().unwrap();
    let store = WalStore::open(c.clone(), "db".into()).unwrap();
    assert!(store.recover(baseline(2)).is_err());
    let mut reader = store.recover(baseline(3)).unwrap();
    assert!(reader.next().unwrap().is_none());
    assert!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: through
            })
            .is_err()
    );
    assert!(append(&store, vec![result_only(4, 2)]).is_err());
    // A crash/abandoned Engine replay after EOF has no append authorization.
    drop(reader);
    let mut reader = store.recover(baseline(3)).unwrap();
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    append(&store, vec![result_only(4, 2)]).unwrap();
    let mut b = baseline(0);
    b.checkpoint.identity = other;
    let mut reader = store.recover(b).unwrap();
    assert_eq!(reader.next().unwrap(), Some(fixtures()[0].clone()));
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    store.close().unwrap();
    let store = WalStore::open(c, "db".into()).unwrap();
    let mut reader = store.recover(baseline(3)).unwrap();
    assert_eq!(reader.next().unwrap(), Some(result_only(4, 2)));
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    store.close().unwrap();
}

#[test]
fn reclaim_lost_completion_recovers_atomic_metadata_without_republication() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let store = WalStore::initialize(c.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.fail_next_write(&identity());
    assert!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: baseline(3).checkpoint
            })
            .is_err()
    );
    assert!(append(&store, vec![result_only(4, 2)]).is_err());
    store.close().unwrap();
    let store = WalStore::open(c, "db".into()).unwrap();
    assert_eq!(store.histories().unwrap()[0].reclaimed_through, 3);
    let mut reader = store.recover(baseline(3)).unwrap();
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    assert_eq!(
        store
            .reclaim(ReclaimBoundary {
                safe_through: baseline(3).checkpoint
            })
            .unwrap()
            .reclaimed_through
            .revision,
        3
    );
    store.close().unwrap();
}

#[test]
fn physical_purge_preserves_other_history_files_and_results() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.segment_bytes = 1 << 20;
    c.max_record_bytes = 512 << 10;
    c.max_group_bytes = 512 << 10;
    let store = WalStore::initialize(c.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let other = LogIdentity {
        table_id: "other".into(),
        history_epoch: "epoch".into(),
    };
    store.create_history(other.clone(), definition(1)).unwrap();
    store
        .append_group(AppendGroup {
            identity: other.clone(),
            records: vec![fixtures()[0].clone()],
        })
        .unwrap();
    let other_directory = store.history_directory(&other);
    let before: Vec<_> = std::fs::read_dir(&other_directory)
        .unwrap()
        .map(|e| {
            let p = e.unwrap().path();
            (p.clone(), std::fs::read(p).unwrap())
        })
        .collect();
    for revision in 1..=16 {
        let mut record = fixtures().remove(0);
        record.revision = revision;
        if let RecordBody::Data {
            operation_id,
            result,
            payload,
            ..
        } = &mut record.body
        {
            *operation_id = format!("large-{revision}");
            result.revision = revision;
            *payload = Some(
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)])),
                    vec![Arc::new(StringArray::from(vec![
                        "x".repeat(128 << 10),
                        "y".repeat(128 << 10),
                    ]))],
                )
                .unwrap(),
            );
        }
        append(&store, vec![record]).unwrap();
    }
    store
        .reclaim(ReclaimBoundary {
            safe_through: baseline(16).checkpoint,
        })
        .unwrap();
    let report = store.purge(&identity()).unwrap();
    assert!(
        report.observed_bytes_after < report.observed_bytes_before,
        "{report:?}"
    );
    for (path, bytes) in before {
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }
    store.close().unwrap();
    let store = WalStore::open(c, "db".into()).unwrap();
    let mut b = baseline(0);
    b.checkpoint.identity = other;
    let mut reader = store.recover(b).unwrap();
    assert_eq!(reader.next().unwrap(), Some(fixtures()[0].clone()));
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    let mut reader = store.recover(baseline(16)).unwrap();
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    store.close().unwrap();
}

#[test]
fn retirement_is_durable_and_prevents_identity_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, vec![result_only(1, 1)]).unwrap();
    store.retire_history(identity()).unwrap();
    store.retire_history(identity()).unwrap();
    assert!(append(&store, vec![result_only(2, 1)]).is_err());
    store.purge(&identity()).unwrap();
    store.close().unwrap();
    let store = WalStore::open(cfg, "db".into()).unwrap();
    assert!(store.histories().unwrap()[0].retired);
    assert!(store.create_history(identity(), definition(1)).is_err());
    assert!(store.recover(baseline(1)).is_err());
    store.close().unwrap();
}
