use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::common::config::WalConfig;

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
    assert!(!Path::new(&config.dir).exists());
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

mod codec_rejection;
mod encoding;
mod lifecycle;
mod recovery;
mod validated;

mod fixtures;
pub(super) use fixtures::{append, baseline, config, definition, fixtures, identity, result_only};
use fixtures::{rejection, reopened_fixture};
