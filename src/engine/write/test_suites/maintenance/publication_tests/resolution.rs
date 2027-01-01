//! A failed resolution request changes scheduling, never the pending CAS identity.
use super::*;
use crate::api::{Reader, RetryClass};
use crate::query::QueryRequest;

fn one_attempt(dir: &tempfile::TempDir) -> KivoConfig {
    let mut config = configured(dir);
    config.checkpoint.retry_attempts = 1;
    config.checkpoint.retry_interval = Duration::from_secs(30);
    config
}

async fn delayed(table: &WriteTable, config: &KivoConfig) -> (Arc<Memory>, String) {
    let (memory, _, id) = local_proposal(table, config).await;
    memory.mode.store(2, Ordering::Release);
    assert!(matches!(
        table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == id
    ));
    memory.mode.store(0, Ordering::Release);
    assert_eq!(
        memory.attempts.lock().unwrap().len(),
        config.checkpoint.retry_attempts
    );
    (memory, id)
}

async fn assert_unknown(table: &WriteTable, id: &str) {
    assert!(
        matches!(table.query(QueryRequest::new("SELECT 1")).await, Err(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == id)
    );
    assert!(
        matches!(table.try_submit_put(batch(vec![2])), Err(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == id)
    );
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    assert!(
        matches!(table.inner.checkpoint.lock().unwrap().close_failure(), Some(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == id)
    );
}

async fn expedited_turn(table: &WriteTable) {
    use crate::write::lanes::MaintenanceHost;

    // The lane coalesces requests while a previous turn owns the table.
    // Claim one whole turn so the retry check runs after the fault is removed.
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    {
        let mut state = table.inner.maintenance.lock().unwrap();
        let ready = state.checkpoint_epoch();
        state.request_drive(1, ready);
    }
    crate::write::maintenance::turn(&table.inner).await;
    table.inner.release_maintenance();
}

fn assert_fence_retries(memory: &Memory, start: usize, count: usize) {
    let attempts = memory.attempts.lock().unwrap();
    assert_eq!(attempts.len(), start + count);
    let fences = &attempts[start..];
    assert_ne!(attempts[0].0.as_slice(), fences[0].0.as_slice());
    let WriteCondition::IfVersion(parent) = &attempts[0].1 else {
        panic!()
    };
    for (bytes, condition) in fences {
        assert_eq!(bytes.as_slice(), fences[0].0.as_slice());
        assert!(matches!(condition, WriteCondition::IfVersion(version) if version == parent));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fence_retries_reuse_bytes_and_condition_then_exclude() {
    let dir = tempfile::tempdir().unwrap();
    let config = one_attempt(&dir);
    let (_, service, tables) = fixture(&config, &["retry_fence"]).await;
    let table = &tables[0];
    let (memory, id) = delayed(table, &config).await;
    for (source, class) in [
        (
            ObjectError::Transient("network".into()),
            RetryClass::Transient,
        ),
        (ObjectError::ResourceExhausted, RetryClass::Capacity),
    ] {
        *memory.current_put_error.lock().unwrap() = Some(source);
        let error = table
            .recover_publication(&id)
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        assert_eq!(error.retry_class(), class);
        assert_unknown(table, &id).await;
        let retry = table.maintenance_sample().checkpoint_retry;
        assert_eq!(retry.class, Some(class));
        assert!(retry.next_retry_in.is_some());
    }
    expedited_turn(table).await;
    until(|| *table.inner.checkpoint_idle.borrow()).await;
    assert!(!table.inner.checkpoint.lock().unwrap().test_has_pending());
    assert_fence_retries(&memory, 1, 3);
    assert_eq!(table.read_view().unwrap().checkpoint_csn(), 0);
    table.put(batch(vec![2])).await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_errors_and_denied_fence_leave_explicit_recovery_available() {
    let dir = tempfile::tempdir().unwrap();
    let config = one_attempt(&dir);
    let (_, service, tables) = fixture(&config, &["denied_fence"]).await;
    let table = &tables[0];
    let (memory, id) = delayed(table, &config).await;
    for fenced in [false, true] {
        for source in [
            ObjectError::Transient("read deadline".into()),
            ObjectError::ResourceExhausted,
            ObjectError::Closed,
            ObjectError::Unclassified {
                writing: false,
                reason: "transport".into(),
            },
            ObjectError::Configuration("bucket".into()),
            ObjectError::Authorization("read".into()),
        ] {
            let expected = source.to_string();
            *memory.current_read_error.lock().unwrap() = Some(source);
            let before = memory.attempts.lock().unwrap().len();
            let waiter = if fenced {
                table.recover_publication(&id)
            } else {
                *memory.current_put_error.lock().unwrap() = Some(ObjectError::PreconditionFailed);
                table.resume_publication(&id)
            }
            .unwrap();
            assert!(
                matches!(waiter.wait().await, Err(EngineError::Object(error)) if error.to_string() == expected)
            );
            assert!(
                matches!(table.checkpoint_sample().last_remote_error, Some(EngineError::RemotePublication {source, ..}) if source.to_string() == expected)
            );
            assert_eq!(
                memory.attempts.lock().unwrap().len(),
                before + usize::from(!fenced)
            );
            assert_unknown(table, &id).await;
        }
    }
    for fenced in [false, true] {
        for source in [
            ObjectError::Transient("network".into()),
            ObjectError::ResourceExhausted,
            ObjectError::Closed,
            ObjectError::Configuration("endpoint".into()),
        ] {
            let expected = source.to_string();
            *memory.current_put_error.lock().unwrap() = Some(source);
            let waiter = if fenced {
                table.recover_publication(&id)
            } else {
                table.resume_publication(&id)
            }
            .unwrap();
            assert!(
                matches!(waiter.wait().await, Err(EngineError::Object(error)) if error.to_string() == expected)
            );
            assert_unknown(table, &id).await;
        }
    }
    memory.mode.store(4, Ordering::Release);
    assert!(matches!(
        table.recover_publication(&id).unwrap().wait().await,
        Err(EngineError::Object(ObjectError::Authorization(_)))
    ));
    assert_unknown(table, &id).await;
    assert!(
        table
            .maintenance_sample()
            .checkpoint_retry
            .next_retry_in
            .is_none()
    );
    let attempts = memory.attempts.lock().unwrap().len();
    memory.mode.store(0, Ordering::Release);
    let current_reads = || {
        memory
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|key| key.as_str().ends_with("CURRENT.json"))
            .count()
    };
    let reads = current_reads();
    for _ in 0..3 {
        expedited_turn(table).await;
    }
    assert_eq!(current_reads(), reads);
    assert_eq!(memory.attempts.lock().unwrap().len(), attempts);
    assert!(
        matches!(table.recover_publication(&id).unwrap().wait().await, Err(EngineError::PublicationExcluded {publication_id}) if publication_id == id)
    );
    assert_eq!(memory.attempts.lock().unwrap().len(), attempts + 1);
    assert!(table.read_view().is_ok());
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_original_and_lost_fence_are_decided_by_exact_observation() {
    enum Case {
        Original,
        LostResume,
        LostRecover,
    }
    for case in [Case::Original, Case::LostResume, Case::LostRecover] {
        let original_wins = matches!(case, Case::Original);
        let dir = tempfile::tempdir().unwrap();
        let config = one_attempt(&dir);
        let (_, service, tables) = fixture(&config, &["fence_race"]).await;
        let table = &tables[0];
        let (memory, id) = delayed(table, &config).await;
        memory.before_current.arm(CheckpointPhase::Publish);
        let waiter = table.recover_publication(&id).unwrap();
        until(|| memory.before_current.entered.load(Ordering::Acquire)).await;
        if original_wins {
            let key = crate::authority::current_key(table.identity()).unwrap();
            let (bytes, condition) = memory.attempts.lock().unwrap()[0].clone();
            memory.write(key, bytes, condition).unwrap();
        } else {
            memory.mode.store(1, Ordering::Release);
        }
        memory.before_current.release.notify_one();
        assert!(matches!(
            waiter.wait().await,
            Err(EngineError::PublicationUnknown { .. })
        ));
        assert_unknown(table, &id).await;
        memory.mode.store(0, Ordering::Release);
        if matches!(case, Case::LostRecover) {
            assert!(matches!(
                table.recover_publication(&id).unwrap().wait().await,
                Err(EngineError::PublicationExcluded { publication_id }) if publication_id == id
            ));
            assert_eq!(memory.attempts.lock().unwrap().len(), 2);
            let report = table.close().await.unwrap();
            service.wal.close().await.unwrap();
            assert!(report.failures.is_empty(), "{report:?}");
            continue;
        }
        if original_wins {
            assert_eq!(
                table
                    .recover_publication(&id)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .csn,
                1
            );
            assert_eq!(memory.attempts.lock().unwrap().len(), 2);
        } else {
            assert!(matches!(
                table.resume_publication(&id).unwrap().wait().await,
                Err(EngineError::PublicationExcluded { .. })
            ));
            assert_eq!(memory.attempts.lock().unwrap().len(), 3);
        }
        assert_eq!(
            table.read_view().unwrap().checkpoint_csn(),
            u64::from(original_wins)
        );
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_foreign_and_reversioned_current_stop_both_owners() {
    for case in ["malformed", "foreign", "reversioned"] {
        let dir = tempfile::tempdir().unwrap();
        let config = one_attempt(&dir);
        let (_, service, tables) = fixture(&config, &[case]).await;
        let table = &tables[0];
        let (memory, id) = delayed(table, &config).await;
        let parent = memory.previous.lock().unwrap().clone().unwrap();
        let bytes = match case {
            "malformed" => ObjectBytes::new(b"{".to_vec(), 65536).unwrap(),
            "foreign" => {
                let mut current: crate::authority::Current =
                    serde_json::from_slice(parent.bytes.as_slice()).unwrap();
                current.fence = "foreign".into();
                crate::catalog::persistence::encode(&current, 65536).unwrap()
            }
            _ => parent.bytes,
        };
        memory
            .write(
                parent.identity.key,
                bytes,
                WriteCondition::IfVersion(parent.identity.version),
            )
            .unwrap();
        let result = table.recover_publication(&id).unwrap().wait().await;
        assert!(matches!(result, Err(EngineError::Corruption { .. })));
        assert!(matches!(
            table.resume_publication(&id),
            Err(EngineError::Corruption { .. })
        ));
        assert!(matches!(
            table.recover_publication(&id),
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        assert!(!table.close().await.unwrap().failures.is_empty());
        service.wal.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_precondition_rejects_without_leaving_a_resolvable_proposal() {
    let dir = tempfile::tempdir().unwrap();
    let config = one_attempt(&dir);
    let (_, service, tables) = fixture(&config, &["stale_parent"]).await;
    let table = &tables[0];
    let (memory, _, _) = local_proposal(table, &config).await;
    *memory.current_put_error.lock().unwrap() = Some(ObjectError::PreconditionFailed);
    assert!(matches!(
        table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    assert!(!table.inner.checkpoint.lock().unwrap().test_has_pending());
    assert!(matches!(
        table.try_submit_put(batch(vec![2])),
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert!(!table.close().await.unwrap().failures.is_empty());
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authority_change_during_put_blocks_confirmation_and_exclusion() {
    for fence in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let config = one_attempt(&dir);
        let (_, service, tables) = fixture(&config, &["lost_owner"]).await;
        let table = &tables[0];
        let (memory, id) = delayed(table, &config).await;
        memory.response.arm(CheckpointPhase::Publish);
        let waiter = if fence {
            table.recover_publication(&id)
        } else {
            table.resume_publication(&id)
        }
        .unwrap();
        until(|| memory.response.entered.load(Ordering::Acquire)).await;
        {
            let mut publication = table.inner.publication.lock().unwrap();
            Arc::make_mut(&mut publication.index.view).base = None;
        }
        memory.response.release.notify_one();
        assert!(matches!(
            waiter.wait().await,
            Err(EngineError::Corruption { .. })
        ));
        assert!(matches!(
            table.recover_publication(&id),
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(memory.attempts.lock().unwrap().len(), 2);
        assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
        assert!(!table.close().await.unwrap().failures.is_empty());
        service.wal.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_current_io_retries_within_one_round() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.retry_attempts = 3;
    config.checkpoint.retry_interval = Duration::from_secs(30);
    let (_, service, tables) = fixture(&config, &["retry_exclusion", "retry_confirmation"]).await;

    // The first GET fails, the next fence PUT fails, and the third attempt fences.
    let table = &tables[0];
    let (memory, id) = delayed(table, &config).await;
    let before = memory.attempts.lock().unwrap().len();
    *memory.current_read_error.lock().unwrap() = Some(ObjectError::Transient("GET".into()));
    *memory.current_put_error.lock().unwrap() = Some(ObjectError::Transient("fence PUT".into()));
    let result = table.recover_publication(&id).unwrap().wait().await;
    assert!(
        matches!(&result, Err(EngineError::PublicationExcluded { publication_id }) if publication_id == &id),
        "{result:?}"
    );
    assert_eq!(table.checkpoint_sample().attempts, 3);
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    assert_fence_retries(&memory, before, 2);
    // Release the excluded proposal's encoding reservation before the next build.
    table.discard_local_checkpoint().await.unwrap();

    // Commit the first PUT but lose its reply and fail its confirming GET.
    // The identical retry loses the precondition and confirms by reading CURRENT.
    let table = &tables[1];
    let (memory, point, _) = local_proposal(table, &config).await;
    memory.before_current.arm(CheckpointPhase::Publish);
    *memory.current_put_error.lock().unwrap() =
        Some(ObjectError::OutcomeUnknown("reply lost".into()));
    *memory.current_read_error.lock().unwrap() =
        Some(ObjectError::Transient("confirmation GET".into()));
    let waiter = table.publish_checkpoint().unwrap();
    until(|| memory.before_current.entered.load(Ordering::Acquire)).await;
    let (proposal, condition) = memory.attempts.lock().unwrap()[0].clone();
    let key = crate::authority::current_key(table.identity()).unwrap();
    memory.write(key, proposal.clone(), condition).unwrap();
    memory.before_current.release.notify_one();
    assert_eq!(waiter.wait().await.unwrap(), point);
    assert_eq!(table.checkpoint_sample().attempts, 2);
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 1);
    {
        let attempts = memory.attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].0.as_slice(), proposal.as_slice());
    }
    close(&service, &tables).await;
}
