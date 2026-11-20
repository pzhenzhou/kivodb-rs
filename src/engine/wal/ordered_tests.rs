//! Ordered mutation fixtures preserve payload rows and original decisions.

use super::tests::{append, baseline, config, definition, fixtures, identity, result_only};
use super::*;
use crate::common::config::WalConfig;

pub(super) fn ordered_record(revision: u64, with_delete: bool) -> DecidedRecord {
    let mut record = fixtures().remove(0);
    record.revision = revision;
    let RecordBody::Data {
        operation_id,
        request_digest,
        result,
        mutations,
        ..
    } = &mut record.body
    else {
        unreachable!()
    };
    *operation_id = format!("ordered-{revision}");
    *request_digest = [revision as u8; 32];
    result.revision = revision;
    result.observed_checkpoint = revision - 1;
    result.affected_rows = 2;
    // Payload order intentionally differs from mutation order. An intervening
    // Delete has a mutation ordinal but no payload ordinal.
    *mutations = vec![
        Mutation {
            primary_key: vec![0, 255],
            kind: MutationKind::Put,
            payload_row: Some(1),
        },
        Mutation {
            primary_key: vec![0, 255],
            kind: MutationKind::Put,
            payload_row: Some(0),
        },
    ];
    if with_delete {
        mutations.insert(
            1,
            Mutation {
                primary_key: vec![0, 255],
                kind: MutationKind::Delete,
                payload_row: None,
            },
        );
    }
    record
}

fn checksum(bytes: &mut [u8]) {
    let end = bytes.len() - 4;
    let crc = crc32c::crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
}

fn rewrite_metadata(bytes: &[u8], change: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
    let meta_len = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
    let mut metadata = serde_json::from_slice(&bytes[24..24 + meta_len]).unwrap();
    change(&mut metadata);
    let metadata = serde_json::to_vec(&metadata).unwrap();
    let mut changed = bytes[..24].to_vec();
    changed.extend_from_slice(&metadata);
    changed.extend_from_slice(&bytes[24 + meta_len..]);
    let total = changed.len() as u32;
    changed[12..16].copy_from_slice(&total.to_le_bytes());
    changed[16..20].copy_from_slice(&(metadata.len() as u32).to_le_bytes());
    checksum(&mut changed);
    changed
}

#[test]
fn envelope_versions_preserve_distinct_validation_and_unchanged_layout() {
    let config = WalConfig::default();
    for record in fixtures() {
        let v1 = codec::encode_v1(&identity(), &record, &config).unwrap();
        let v2 = codec::encode(&identity(), &record, &config).unwrap();
        assert_eq!(&v1[..8], b"KIVOWAL1");
        assert_eq!(&v1[8..10], &1u16.to_le_bytes());
        assert_eq!(&v2[8..10], &2u16.to_le_bytes());
        // Version and CRC are the only changed bytes for a v1-compatible record.
        assert_eq!(&v1[10..v1.len() - 4], &v2[10..v2.len() - 4]);
        for bytes in [&v1, &v2] {
            assert_eq!(
                codec::decode(&identity(), record.revision, bytes, &config).unwrap(),
                record
            );
        }
    }
    for with_delete in [false, true] {
        let record = ordered_record(1, with_delete);
        assert!(matches!(
            codec::encode_v1(&identity(), &record, &config),
            Err(WalError::InvalidInput { .. })
        ));
        let mut bytes = codec::encode(&identity(), &record, &config).unwrap();
        assert_eq!(
            codec::decode(&identity(), 1, &bytes, &config).unwrap(),
            record
        );
        // Valid CRC does not allow an ordered record to masquerade as v1.
        bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
        checksum(&mut bytes);
        assert!(matches!(codec::decode(&identity(), 1, &bytes, &config),
            Err(WalError::Corruption { identity: Some(id), revision: Some(1), .. }) if id == identity()));
    }
}

#[test]
fn prepared_data_binds_late_decision_and_combined_record_limit() {
    fn input(record: DecidedRecord) -> codec::DataInput {
        let RecordBody::Data {
            operation_id,
            effect_digest,
            request_digest,
            mutations,
            payload,
            ..
        } = record.body
        else {
            unreachable!()
        };
        codec::DataInput {
            identity: identity(),
            schema_version: record.schema_version,
            operation_id,
            effect_digest,
            request_digest,
            mutations,
            payload,
        }
    }

    let config = WalConfig::default();
    let mut expected = ordered_record(1, true);
    if let RecordBody::Data { mutations, .. } = &mut expected.body {
        for mutation in mutations {
            mutation.primary_key = (0..513).map(|n| n as u8).collect();
        }
    }
    let prepared = codec::PreparedData::new(input(expected.clone()), &config).unwrap();
    // No result or revision was supplied to preparation. The commit owner now
    // binds the decision without re-encoding or replacing the prepared rows.
    expected.revision = 42;
    let RecordBody::Data { result, .. } = &mut expected.body else {
        unreachable!()
    };
    result.revision = 42;
    result.observed_checkpoint = 7;
    let decision = result.clone();
    let bytes = prepared.finalize(decision.clone()).unwrap();
    assert_eq!(
        codec::decode(&identity(), 42, &bytes, &config).unwrap(),
        expected
    );
    assert_eq!(
        bytes,
        codec::encode(&identity(), &expected, &config).unwrap()
    );

    let tight = WalConfig {
        max_record_bytes: bytes.len() as u64 - 1,
        ..config
    };
    // IPC alone fits. Adding decision metadata must still enforce the complete
    // record limit before any backend write or revision reservation.
    let prepared = codec::PreparedData::new(input(expected), &tight).unwrap();
    assert!(matches!(
        prepared.finalize(decision),
        Err(WalError::ResourceExhausted { resource: "record bytes", limit, .. })
            if limit == tight.max_record_bytes
    ));
}

#[test]
fn ordered_append_rejects_invalid_relationships_without_consuming_revision() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    for case in 0..3 {
        let mut record = ordered_record(1, true);
        let RecordBody::Data { mutations, .. } = &mut record.body else {
            unreachable!()
        };
        match case {
            0 => mutations[2].payload_row = Some(1), // Duplicate payload reference.
            1 => mutations[2].payload_row = Some(2), // Out of range.
            2 => mutations[1].payload_row = Some(0), // Delete cannot reference a row.
            _ => unreachable!(),
        }
        assert!(
            matches!(append(&store, vec![record]),
            Err(AppendError::Rejected { source }) if matches!(*source, WalError::InvalidInput { .. })),
            "case {case}"
        );
    }
    let original = ordered_record(1, true);
    append(&store, vec![original.clone()]).unwrap();
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), original);
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    store.close().unwrap();
}

#[test]
fn persisted_ordered_relationship_corruption_is_never_accepted() {
    let config = WalConfig::default();
    let bytes = codec::encode(&identity(), &ordered_record(1, true), &config).unwrap();
    for case in 0..3 {
        let damaged = rewrite_metadata(&bytes, |m| match case {
            0 => m["mutations"][2]["payload_row"] = 1.into(),
            1 => {
                m["mutations"].as_array_mut().unwrap().pop();
            }
            2 => m["result"]["status"] = "condition_not_met".into(),
            _ => unreachable!(),
        });
        assert!(
            matches!(codec::decode(&identity(), 1, &damaged, &config),
            Err(WalError::Corruption { identity: Some(id), revision: Some(1), .. }) if id == identity()),
            "case {case}"
        );
    }
}

#[test]
fn ordered_real_storage_preserves_all_rows_and_original_results() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let records = vec![
        ordered_record(1, false),
        ordered_record(2, true),
        result_only(3, 1),
    ];
    let receipt = append(&store, records.clone()).unwrap();
    assert_eq!(
        (
            receipt.first_revision,
            receipt.last_revision,
            receipt.record_count
        ),
        (1, 3, 3)
    );
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    for original in records {
        // Full equality includes mutation order, every payload row, digest,
        // operation identity, affected_rows, and original observed checkpoint.
        assert_eq!(reader.next().unwrap().unwrap(), original);
    }
    assert!(reader.next().unwrap().is_none());
    assert!(matches!(append(&store, vec![result_only(4, 1)]),
        Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryRequired { .. })));
    assert_eq!(store.finish_recovery(reader).unwrap().recovered_revision, 3);
    append(&store, vec![result_only(4, 1)]).unwrap();
    store.close().unwrap();
}
