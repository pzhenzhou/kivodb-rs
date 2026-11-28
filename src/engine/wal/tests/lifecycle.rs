use std::fs::{self, OpenOptions, TryLockError};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;

use super::*;

#[test]
fn partial_initialization_is_preserved_and_failed_open_releases_locks() {
    let directory = tempfile::tempdir().unwrap();
    let partial_config = config(&directory);
    fs::create_dir_all(&partial_config.dir).unwrap();
    assert!(matches!(
        WalStore::open(partial_config.clone(), "db".into()),
        Err(WalError::NotInitialized { .. })
    ));
    let marker = Path::new(&partial_config.dir).join("partial-data");
    fs::write(&marker, b"must survive initialization attempts").unwrap();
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
            fs::read(&marker).unwrap(),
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
    let before: Vec<_> = fs::read_dir(&other_directory)
        .unwrap()
        .map(|e| {
            let p = e.unwrap().path();
            (p.clone(), fs::read(p).unwrap())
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
        assert_eq!(fs::read(path).unwrap(), bytes);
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

struct StopFlag(Arc<AtomicBool>);

impl Drop for StopFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn close_waits_for_backend_lock_before_releasing_directory_locks() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, vec![result_only(1, 1)]).unwrap();
    let history_dir = store.history_directory(&identity());

    let (closed_tx, closed_rx) = mpsc::sync_channel(1);
    thread::scope(|scope| {
        let pause = store.pause_next_backend_lock_fence(&identity());
        scope.spawn(|| {
            let _ = closed_tx.send(store.close());
        });
        pause.entered.recv().unwrap();

        let kivo_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(history_dir.join("KIVO.LOCK"))
            .unwrap();
        assert!(matches!(
            kivo_lock.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        drop(kivo_lock);

        let inherited_backend_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(history_dir.join("LOCK"))
            .unwrap();
        inherited_backend_lock.lock().unwrap();
        pause.release.send(()).unwrap();

        for _ in 0..64 {
            thread::yield_now();
        }
        assert!(matches!(
            WalStore::open(cfg.clone(), "db".into()),
            Err(WalError::Locked { .. })
        ));
        assert!(matches!(
            closed_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        inherited_backend_lock.unlock().unwrap();
        drop(inherited_backend_lock);
        closed_rx.recv().unwrap().unwrap();
    });

    let reopened = WalStore::open(cfg, "db".into()).unwrap();
    let mut reader = reopened.recover(baseline(0)).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
    assert!(reader.next().unwrap().is_none());
    reopened.finish_recovery(reader).unwrap();
    reopened.close().unwrap();
}

#[test]
fn close_and_failed_open_release_locks_during_child_spawns() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    let mut store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
    store.create_history(identity(), definition(1)).unwrap();
    append(&store, vec![result_only(1, 1)]).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    thread::scope(|scope| {
        let _guard = StopFlag(stop.clone());
        for _ in 0..4 {
            let stop = stop.clone();
            scope.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    assert!(Command::new("/usr/bin/true").status().unwrap().success());
                }
            });
        }
        for round in 0..64 {
            if round == 16 || round == 48 {
                let extra = LogIdentity {
                    table_id: format!("extra-{round}"),
                    history_epoch: "epoch".into(),
                };
                store.create_history(extra.clone(), definition(1)).unwrap();
                store
                    .append_group(AppendGroup {
                        identity: extra,
                        records: vec![result_only(1, 1)],
                    })
                    .unwrap();
            }
            store.close().unwrap();
            assert!(matches!(
                WalStore::open(cfg.clone(), "wrong-db".into()),
                Err(WalError::DatabaseIdentityMismatch { .. })
            ));
            store = WalStore::open(cfg.clone(), "db".into()).unwrap();
            let mut reader = store.recover(baseline(1)).unwrap();
            while reader.next().unwrap().is_some() {}
            store.finish_recovery(reader).unwrap();
            if round >= 16 {
                let mut reader = store
                    .recover(RecoveryBaseline {
                        checkpoint: RevisionToken {
                            identity: LogIdentity {
                                table_id: "extra-16".into(),
                                history_epoch: "epoch".into(),
                            },
                            revision: 1,
                        },
                        manifest_generation: 0,
                        schemas: vec![SchemaSnapshot {
                            version: 1,
                            definition: definition(1),
                        }],
                    })
                    .unwrap();
                assert!(reader.next().unwrap().is_none());
                store.finish_recovery(reader).unwrap();
            }
            if round >= 48 {
                let mut reader = store
                    .recover(RecoveryBaseline {
                        checkpoint: RevisionToken {
                            identity: LogIdentity {
                                table_id: "extra-48".into(),
                                history_epoch: "epoch".into(),
                            },
                            revision: 1,
                        },
                        manifest_generation: 0,
                        schemas: vec![SchemaSnapshot {
                            version: 1,
                            definition: definition(1),
                        }],
                    })
                    .unwrap();
                assert!(reader.next().unwrap().is_none());
                store.finish_recovery(reader).unwrap();
            }
        }
    });
    store.close().unwrap();
}
