use std::fs;
use std::fs::OpenOptions;

use super::*;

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
        let logs: Vec<_> = fs::read_dir(store.history_directory(&identity()))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "raftlog"))
            .collect();
        assert_eq!(logs.len(), 1);
        let path = &logs[0];
        let prefix = fs::read(path).unwrap();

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
        let complete = fs::read(path).unwrap();
        assert!(complete.starts_with(&prefix));
        let batch_len = complete.len() - prefix.len();
        assert!(batch_len > 2);
        // Partial header, partial batch, missing final byte, and complete control.
        let retained = [1, batch_len / 2, batch_len - 1, batch_len][cut];
        let file = OpenOptions::new().write(true).open(path).unwrap();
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
