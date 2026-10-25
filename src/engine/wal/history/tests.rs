use std::sync::{Barrier, mpsc};
use std::thread;
use std::time::Duration;

use raft_engine::Command;

use super::*;
use crate::wal::DecidedRecord;
use crate::wal::backend::Entries;
use crate::wal::ordered_tests::ordered_record;
use crate::wal::storage::RecoveryReader;
use crate::wal::tests::{baseline, config, definition, fixtures, identity, result_only};

fn append(store: &HistoryLog, records: Vec<DecidedRecord>) -> Result<DurableReceipt, AppendError> {
    store.append_group(AppendGroup {
        identity: identity(),
        records,
    })
}

#[test]
fn prepared_group_rechecks_revision_before_backend_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let store = HistoryLog::initialize(config(&directory), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let entered = store.shared.enter_append().unwrap();
    let prepared = PreparedAppend::new(
        AppendGroup {
            identity: identity(),
            records: vec![ordered_record(1, false)],
        },
        &store.shared.config,
    )
    .unwrap();
    append(&store, vec![result_only(1, 1)]).unwrap();
    assert!(matches!(store.append_prepared(&entered, prepared),
        Err(AppendError::Rejected { source }) if matches!(*source,
            WalError::RevisionMismatch { expected: 2, actual: 1, .. })));
    drop(entered);
    append(&store, vec![result_only(2, 1)]).unwrap();
    store.close().unwrap();
}

#[test]
fn prepared_group_rechecks_retirement_and_unknown_retirement_reopens_sealed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let store = HistoryLog::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let entered = store.shared.enter_append().unwrap();
    let prepared = PreparedAppend::new(
        AppendGroup {
            identity: identity(),
            records: vec![ordered_record(1, false)],
        },
        &store.shared.config,
    )
    .unwrap();
    store.retire_history(identity()).unwrap();
    assert!(
        matches!(store.append_prepared(&entered, prepared), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Conflict { .. }))
    );
    drop(entered);
    store.close().unwrap();
    let store = HistoryLog::open(cfg, "db".into()).unwrap();
    assert!(store.histories().unwrap()[0].retired);
    store.close().unwrap();
    let second = tempfile::tempdir().unwrap();
    let cfg = config(&second);
    let store = HistoryLog::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, vec![result_only(1, 1)]).unwrap();
    store.fail_next_write();
    assert!(store.retire_history(identity()).is_err());
    store.close().unwrap();
    let store = HistoryLog::open(cfg, "db".into()).unwrap();
    let h = &store.histories().unwrap()[0];
    assert!(h.retired);
    assert_eq!(h.reclaimed_through, 1);
    store.retire_history(identity()).unwrap();
    assert!(store.recover(baseline(1)).is_err());
    store.close().unwrap();
}

#[test]
fn mixed_envelope_history_recovers_in_order_and_can_continue() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let records = fixtures();
    // Seed real raft-engine entries with the historical encoder. This is
    // test-only storage setup; production append cannot submit raw bytes.
    {
        let mut op = store.shared.enter().unwrap();
        let r = op.resources();
        let history = r
            .history
            .as_mut()
            .filter(|h| h.metadata.identity == identity())
            .unwrap();
        let entries: Vec<_> = records
            .iter()
            .map(|record| {
                let mut entry = KivoWalEntry::new();
                entry.index = record.revision;
                entry.record = codec::encode_v1(&identity(), record, &config).unwrap();
                entry
            })
            .collect();
        history.metadata.last_revision = 3;
        let mut batch = LogBatch::default();
        batch
            .add_entries::<Entries>(history.group, &entries)
            .unwrap();
        put(
            &mut batch,
            history.group,
            HISTORY,
            &history.metadata,
            &config,
        )
        .unwrap();
        backend::write(&r.backend, &mut batch).unwrap();
    }
    store.close().unwrap();
    let store = HistoryLog::open(config.clone(), "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    for record in &records {
        assert_eq!(reader.next().unwrap().as_ref(), Some(record));
    }
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    let mut ordered = ordered_record(4, true);
    ordered.schema_version = 2;
    append(&store, vec![ordered.clone()]).unwrap();
    store.close().unwrap();

    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    for record in records.into_iter().chain([ordered]) {
        assert_eq!(reader.next().unwrap().unwrap(), record);
    }
    assert!(reader.next().unwrap().is_none());
    assert_eq!(store.finish_recovery(reader).unwrap().recovered_revision, 4);
    append(&store, vec![result_only(5, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn unknown_ordered_group_recovers_exact_atomic_records() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    let records = vec![ordered_record(1, false), ordered_record(2, true)];
    store.shared.enter().unwrap().resources().fail_after_write = true;
    assert!(matches!(append(&store, records.clone()),
        Err(AppendError::OutcomeUnknown { identity: id, first_revision: 1, last_revision: 2, .. }) if id == identity()));
    assert!(matches!(append(&store, vec![result_only(3, 1)]),
        Err(AppendError::Rejected { source }) if matches!(*source, WalError::Failed)));
    store.close().unwrap();
    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    for original in records {
        assert_eq!(reader.next().unwrap().unwrap(), original);
    }
    assert!(reader.next().unwrap().is_none());
    assert_eq!(store.finish_recovery(reader).unwrap().recovered_revision, 2);
    append(&store, vec![result_only(3, 1)]).unwrap();
    store.close().unwrap();
}

#[test]
fn unknown_completion_fails_store_and_preserves_original_record() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    store.shared.enter().unwrap().resources().fail_after_write = true;
    let error = append(&store, vec![result_only(1, 1)]).unwrap_err();
    match error {
        AppendError::OutcomeUnknown {
            first_revision,
            last_revision,
            source,
            ..
        } => {
            assert_eq!((first_revision, last_revision), (1, 1));
            let WalError::Backend { source, .. } = *source else {
                panic!("backend source missing")
            };
            assert!(source.downcast_ref::<raft_engine::Error>().is_some());
        }
        other => panic!("wrong outcome: {other}"),
    }
    assert!(
        matches!(append(&store, vec![result_only(2, 1)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Failed))
    );
    assert!(matches!(
        store.create_history(identity(), definition(1)),
        Err(WalError::Failed)
    ));
    store.close().unwrap();
    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    append(&store, vec![result_only(2, 1)]).unwrap();
    store.close().unwrap();
}

#[test]
fn complete_corrupt_entry_fails_recovery_without_eof() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    // Write valid physical framing around a damaged logical entry. This is
    // logical corruption, not an incomplete backend tail simulation.
    {
        let mut op = store.shared.enter().unwrap();
        let r = op.resources();
        let history = r
            .history
            .as_mut()
            .filter(|h| h.metadata.identity == identity())
            .unwrap();
        let mut entry = KivoWalEntry::new();
        entry.index = 1;
        entry.record = codec::encode(&identity(), &result_only(1, 1), &config).unwrap();
        entry.record[24] ^= 1;
        history.metadata.last_revision = 1;
        let mut batch = LogBatch::default();
        batch
            .add_entries::<Entries>(history.group, &[entry])
            .unwrap();
        put(
            &mut batch,
            history.group,
            HISTORY,
            &history.metadata,
            &config,
        )
        .unwrap();
        backend::write(&r.backend, &mut batch).unwrap();
    }
    store.close().unwrap();
    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert!(matches!(reader.next(), Err(WalError::Corruption { .. })));
    assert!(reader.summary().is_none());
    assert!(matches!(
        reader.next(),
        Err(WalError::RecoveryFailed { .. })
    ));
    assert!(matches!(
        store.finish_recovery(reader),
        Err(WalError::RecoveryFailed { .. })
    ));
    assert!(matches!(
        store.recover(baseline(0)),
        Err(WalError::RecoveryFailed { .. })
    ));
    assert!(
        matches!(append(&store, vec![result_only(2, 1)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryFailed { .. }))
    );
    store.close().unwrap();
}

#[test]
fn missing_revision_during_replay_fails_without_eof() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.close().unwrap();
    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = store.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), fixtures()[0]);
    // Test-only removal after the reader captures its range forces a
    // missing next entry while revision 3 still exists. This is a logical
    // read fault, not a physical tail-write simulation or public reclaim.
    {
        let mut operation = store.shared.enter().unwrap();
        let r = operation.resources();
        let group = r.history.as_ref().unwrap().group;
        let mut batch = LogBatch::default();
        batch.add_command(group, Command::Compact { index: 3 });
        backend::write(&r.backend, &mut batch).unwrap();
        assert!(r.reader.read(group, 2).unwrap().is_none());
        assert!(r.reader.read(group, 3).unwrap().is_some());
    }
    assert!(matches!(reader.next(), Err(WalError::Corruption {
        identity: Some(id), revision: Some(2), ..
    }) if id == identity()));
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
}

#[test]
fn concurrent_close_stops_admission_and_waits_for_active_call() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = Arc::new(HistoryLog::initialize(config.clone(), "db".into()).unwrap());
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    let active = store.shared.enter().unwrap();
    let closer = {
        let store = store.clone();
        thread::spawn(move || store.close())
    };
    // Wait for the close transition, without a clock or sleep.
    let mut gate = store.shared.gate.lock().unwrap();
    while gate.state == State::Open {
        gate = store.shared.changed.wait(gate).unwrap();
    }
    assert!(matches!(gate.state, State::Closing));
    drop(gate);
    assert!(
        matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Closed))
    );
    let second = {
        let store = store.clone();
        thread::spawn(move || store.close())
    };
    drop(active);
    closer.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    let reopened = HistoryLog::open(config, "db".into()).unwrap();
    reopened.close().unwrap();
}

#[test]
fn competing_appends_cannot_overwrite_a_revision() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(HistoryLog::initialize(config(&directory), "db".into()).unwrap());
    store.create_history(identity(), definition(1)).unwrap();
    let start = Arc::new(Barrier::new(3));
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let (store, start) = (store.clone(), start.clone());
            thread::spawn(move || {
                start.wait();
                append(&store, vec![result_only(1, 1)])
            })
        })
        .collect();
    start.wait();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results.iter().any(|r| matches!(r, Err(AppendError::Rejected { source }) if matches!(**source, WalError::RevisionMismatch { .. }))));
    store.close().unwrap();
}
#[test]
fn stale_session_cannot_confirm_or_abandon_current_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, fixtures()).unwrap();
    store.close().unwrap();
    let store = HistoryLog::open(config, "db".into()).unwrap();
    let mut stale = store.recover(baseline(0)).unwrap();
    while stale.next().unwrap().is_some() {}
    // Inject a superseded session to verify the private token guard. Public
    // readers cannot be cloned or superseded while they remain active.
    store
        .shared
        .enter()
        .unwrap()
        .resources()
        .history
        .as_mut()
        .filter(|h| h.metadata.identity == identity())
        .unwrap()
        .state = HistoryState::NeedsRecovery;
    let mut current = store.recover(baseline(0)).unwrap();
    assert!(matches!(stale.next(), Err(WalError::Conflict { .. })));
    assert!(matches!(
        store.finish_recovery(stale),
        Err(WalError::Conflict { .. })
    ));
    assert!(matches!(
        store.recover(baseline(0)),
        Err(WalError::Conflict { .. })
    ));
    while current.next().unwrap().is_some() {}
    store.finish_recovery(current).unwrap();
    append(&store, vec![result_only(4, 2)]).unwrap();
    store.close().unwrap();
}

#[test]
fn closing_store_rejects_confirmation_without_waiting_for_idle_reader() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = HistoryLog::initialize(config.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    store.close().unwrap();
    let store = Arc::new(HistoryLog::open(config.clone(), "db".into()).unwrap());
    let mut reader = store.recover(baseline(0)).unwrap();
    assert!(reader.next().unwrap().is_none());
    let active = store.shared.enter().unwrap();
    let closer = {
        let store = store.clone();
        thread::spawn(move || store.close())
    };
    let mut gate = store.shared.gate.lock().unwrap();
    while gate.state == State::Open {
        gate = store.shared.changed.wait(gate).unwrap();
    }
    drop(gate);
    // Both confirmation and the consumed reader's Drop must respect Closing.
    assert!(matches!(
        store.finish_recovery(reader),
        Err(WalError::Closed)
    ));
    drop(active);
    closer.join().unwrap().unwrap();
    let reopened = HistoryLog::open(config, "db".into()).unwrap();
    reopened.close().unwrap();
}
#[test]
fn preparation_progresses_without_write_lease_and_close_drains_entered_call() {
    let directory = tempfile::tempdir().unwrap();
    let config = config(&directory);
    let store = Arc::new(HistoryLog::initialize(config.clone(), "db".into()).unwrap());
    store.create_history(identity(), definition(1)).unwrap();
    let busy = store.shared.enter().unwrap();
    let (ready, prepared) = mpsc::channel();
    let writer = {
        let store = store.clone();
        thread::spawn(move || {
            let entered = store.shared.enter_append().unwrap();
            let group = PreparedAppend::new(
                AppendGroup {
                    identity: identity(),
                    records: vec![ordered_record(1, true)],
                },
                &store.shared.config,
            )
            .unwrap();
            ready.send(group.encoded_bytes).unwrap();
            store.append_prepared(&entered, group)
        })
    };
    // The exclusive operation is still held. Full IPC/envelope preparation
    // must finish before that operation releases its write turn.
    assert!(prepared.recv_timeout(Duration::from_secs(5)).unwrap() > 0);
    let closer = {
        let store = store.clone();
        thread::spawn(move || store.close())
    };
    let mut gate = store.shared.gate.lock().unwrap();
    while gate.state == State::Open {
        gate = store.shared.changed.wait(gate).unwrap();
    }
    assert_eq!(gate.active_appends, 1);
    drop(gate);
    assert!(!closer.is_finished());
    assert!(matches!(append(&store, vec![result_only(2, 1)]),
        Err(AppendError::Rejected { source }) if matches!(*source, WalError::Closed)));
    drop(busy);
    assert_eq!(writer.join().unwrap().unwrap().last_revision, 1);
    closer.join().unwrap().unwrap();
    let reopened = HistoryLog::open(config, "db".into()).unwrap();
    let mut reader = reopened.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), ordered_record(1, true));
    assert!(reader.next().unwrap().is_none());
    reopened.finish_recovery(reader).unwrap();
    reopened.close().unwrap();
}
