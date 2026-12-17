use super::analytics_checkpoint_tests::database::Database;
use super::publication_tests::{Memory, bind, configured};
use super::tests::{batch, close, fixture, until};
use super::*;
use crate::api::{
    CheckpointPhase, CheckpointTracker, OperationState, OperationTracker, QueryableTracker, Writer,
};
use crate::catalog::{CreateOptions, TableSpec};
use crate::common::identity::OperationId;
use crate::domain::error::EngineError;
use crate::wal::{RevisionToken, WalStore};

pub(super) async fn create<S: crate::storage::analytics::file_write::DataObjects + 'static>(
    db: &Database<S>,
    name: &str,
) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let r = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: format!("create-{name}"),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&r.identity).unwrap()
}
pub(super) async fn checkpoint(t: &WriteTable) {
    let token = t.request_maintenance().unwrap();
    tokio::time::timeout(Duration::from_secs(15), t.await_checkpoint(token))
        .await
        .unwrap_or_else(|e| {
            panic!(
                "checkpoint timeout: {e}; progress={:?}; checkpoint={:?}; maintenance={:?}",
                t.progress(),
                t.checkpoint_sample(),
                t.maintenance_sample()
            )
        })
        .unwrap();
    until(|| {
        t.checkpoint_sample().phase == CheckpointPhase::Idle
            && t.maintenance_sample().reclaim_pending.is_none()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacted_base_tail_results_and_next_rewrite_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(20);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "compact").await;
    let first = t.put(batch(vec![9, 9, 5])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    let old = t.read_view().unwrap();
    checkpoint(&t).await;
    until(|| t.maintenance_sample().reclaimed_through == 1).await;
    assert_eq!(t.maintenance_sample().checkpoint_lag, 0);
    assert!(t.maintenance_sample().retained_view_bytes > 0);
    assert_eq!(old.tail().records().count(), 1);
    assert!(t.pin_ingested(0, 1).is_err());
    let second = t.put(batch(vec![9, 7])).await.unwrap();
    db.close().await.unwrap();
    let db = Database::open(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = db.writer(t.identity()).unwrap();
    assert_eq!(t.progress().unwrap().checkpoint().revision, 1);
    assert_eq!(t.progress().unwrap().ingested().revision, 2);
    let resolution = t.resolve_operation(first.operation.clone()).await.unwrap();
    assert!(
        matches!(resolution.state, OperationState::Committed(r) if r.result.original == first.original)
    );
    t.await_queryable(second.revision()).await.unwrap();
    assert_eq!(super::tests::base_values(&t.read_view().unwrap()).len(), 2);
    checkpoint(&t).await;
    let view = t.read_view().unwrap();
    let base = super::tests::base_values(&view);
    assert_eq!(base.len(), 3);
    assert_eq!(view.directories().unwrap().generation, 3);
    assert_eq!(view.checkpoint(), 2);
    assert_eq!(base.iter().filter(|r| r.stamp.revision == 2).count(), 2);
    until(|| t.maintenance_sample().reclaimed_through == 2).await;
    db.close().await.unwrap();
    let db = Database::open(memory, c, "db".into()).await.unwrap();
    let t = db.writer(t.identity()).unwrap();
    assert_eq!(t.progress().unwrap().ingested().revision, 2);
    assert_eq!(t.progress().unwrap().checkpoint().revision, 2);
    assert!(matches!(
        t.resolve_operation(first.operation).await.unwrap().state,
        OperationState::Committed(_)
    ));
    assert_eq!(t.put(batch(vec![10])).await.unwrap().original.revision, 3);
    db.close().await.unwrap();
    assert_eq!(old.tail().records().next().unwrap().record.revision, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_floor_reclaim_retry_and_retained_views_have_separate_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(30);
    let (_, service, tables) = fixture(&c, &["retained"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    let consumer = t
        .retain_wal(RevisionToken {
            identity: t.identity().clone(),
            revision: 0,
        })
        .unwrap();
    let put = t.put(batch(vec![1, 1])).await.unwrap();
    t.await_queryable(put.revision()).await.unwrap();
    let old = t.read_view().unwrap();
    checkpoint(t).await;
    assert_eq!(t.maintenance_sample().reclaimed_through, 0);
    let publications = memory.attempts.lock().unwrap().len();
    t.inner
        .maintenance
        .lock()
        .unwrap()
        .inject_reclaim_failures(1);
    consumer.advance(put.revision()).unwrap();
    until(|| t.maintenance_sample().failure.is_some()).await;
    assert_eq!(t.maintenance_sample().reclaim_pending, Some(1));
    until(|| t.maintenance_sample().reclaimed_through == 1).await;
    assert_eq!(memory.attempts.lock().unwrap().len(), publications);
    assert_eq!(t.maintenance_sample().reclaim_attempts, 2);
    assert!(
        t.retain_wal(RevisionToken {
            identity: t.identity().clone(),
            revision: 0
        })
        .is_err()
    );
    assert!(t.maintenance_sample().retained_view_bytes > 0);
    drop(old);
    until(|| t.maintenance_sample().retained_view_bytes == 0).await;
    drop(consumer);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_row_trigger_advances_at_one_batch_below_byte_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.batch_rows = 2;
    c.checkpoint.interval = Duration::ZERO;
    let (_, service, tables) = fixture(&c, &["row_trigger"]).await;
    let table = &tables[0];
    bind(table, &c).await;
    let first = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    maintenance::turn(&table.inner).await;
    assert_eq!(table.checkpoint_sample().builds, 0);
    assert!(table.maintenance_sample().uncheckpointed_bytes < c.checkpoint.trigger_bytes / 2);

    let second = table.put(batch(vec![2])).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        table.await_checkpoint(second.revision()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(table.checkpoint_sample().builds, 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_byte_and_interval_triggers_progress_and_manual_requests_coalesce() {
    for byte_trigger in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.retry_interval = Duration::from_millis(15);
        c.checkpoint.interval = if byte_trigger {
            Duration::ZERO
        } else {
            Duration::from_millis(30)
        };
        c.checkpoint.trigger_bytes = if byte_trigger { 1 } else { 0 };
        let (_, service, tables) = fixture(&c, &["auto_a", "auto_b"]).await;
        for t in &tables {
            bind(t, &c).await;
        }
        let first = tables[0].put(batch(vec![1])).await.unwrap();
        let second = tables[1].put(batch(vec![2])).await.unwrap();
        for _ in 0..20 {
            tables[0].request_maintenance().unwrap();
        }
        for (t, result) in tables.iter().zip([first, second]) {
            tokio::time::timeout(
                Duration::from_secs(10),
                t.await_checkpoint(result.revision()),
            )
            .await
            .unwrap()
            .unwrap();
        }
        let next = tables[0].put(batch(vec![3])).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            tables[0].await_checkpoint(next.revision()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(tables[0].maintenance_sample().turns > 0);
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_quota_waits_and_release_recovers_without_manual_request() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(20);
    c.checkpoint.retry_attempts = 2;
    let (_, service, tables) = fixture(&c, &["retry"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    let all = service
        .resources
        .reserve(
            &mut service.resources.lock(),
            vec![crate::resources::Claim::global(
                "index handoff",
                c.write.index_handoff_pool_bytes,
                c.write.index_handoff_pool_bytes,
            )],
            "test handoff exhaustion",
        )
        .unwrap();
    let put = t.put(batch(vec![1])).await.unwrap();
    t.request_maintenance().unwrap();
    until(|| {
        t.maintenance_sample().checkpoint_retry.class == Some(crate::api::RetryClass::Capacity)
    })
    .await;
    let before = t.checkpoint_sample().publication_id;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(t.checkpoint_sample().publication_id, before);
    assert!(t.await_checkpoint(put.revision()).await.is_err());
    assert_eq!(t.progress().unwrap().ingested().revision, 1);
    drop(all);
    until(|| t.progress().unwrap().checkpoint().revision == 1).await;
    assert!(t.maintenance_sample().checkpoint_retry.failure.is_none());
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupted_remote_artifact_cannot_activate_compacted_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(20);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "corrupt").await;
    let put = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(put.revision()).await.unwrap();
    checkpoint(&t).await;
    let data = crate::object_store::ObjectKey::new(
        t.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .index
            .key(),
    )
    .unwrap();
    until(|| t.maintenance_sample().reclaimed_through == 1).await;
    db.close().await.unwrap();
    {
        let mut objects = memory.objects.lock().unwrap();
        let object = objects.get_mut(&data).unwrap();
        object.bytes = crate::object_store::ObjectBytes::new(vec![0], 1).unwrap();
    }
    assert!(Database::open(memory, c, "db".into()).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "checkpoint base/delta/result history cost report"]
async fn profile_checkpoint_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(5);
    let (_, service, tables) = fixture(&c, &["profile"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    let initial = t.put(batch((0..256).collect())).await.unwrap();
    t.await_queryable(initial.revision()).await.unwrap();
    checkpoint(t).await;
    for round in 1..=128 {
        let started = Instant::now();
        // A fixed base and a growing original-result history with a two-row delta.
        let put = t.put(batch(vec![1, 1])).await.unwrap();
        t.await_queryable(put.revision()).await.unwrap();
        let logical = t.maintenance_sample().uncheckpointed_bytes;
        checkpoint(t).await;
        if [1, 32, 64, 128].contains(&round) {
            let s = t.checkpoint_sample();
            let m = t.maintenance_sample();
            eprintln!(
                "checkpoint_profile round={round} base_rows=256 delta_rows=2 results={} result_bytes={} artifact_bytes={} logical_delta={} rewrite_amplification={:.2} build_us={} total_us={} reclaimed={} wal_before={} wal_after={} retained_debt={} build_queue_us={} upload_queue_us={} prepare_queue_us={}",
                s.utilization.result_records,
                s.utilization.result_bytes,
                s.utilization.artifact_bytes,
                logical,
                s.utilization.artifact_bytes as f64 / logical as f64,
                s.utilization.build_time.as_micros(),
                started.elapsed().as_micros(),
                m.reclaimed_through,
                m.wal_bytes_before_purge,
                m.wal_bytes_after_purge,
                m.retained_view_bytes,
                s.build_queue.as_micros(),
                s.upload_cpu_queue.as_micros(),
                s.prepare_install_cpu_queue.as_micros()
            );
        }
    }
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_only_checkpoint_recovers_without_any_retained_entries() {
    use crate::wal::{
        AppendGroup, DecidedRecord, OperationResult, OperationStatus, RecordBody, RecoveryBaseline,
        RecoveryReader, WalStorage,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(20);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "empty_results").await;
    let id = t.identity().clone();
    db.close().await.unwrap();
    let config = c.wal.clone();
    let history = id.clone();
    let original = OperationResult {
        status: OperationStatus::ConditionNotMet,
        revision: 1,
        observed_checkpoint: 0,
        affected_rows: 0,
    };
    let result = original.clone();
    tokio::task::spawn_blocking(move || {
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut r = store
            .recover(RecoveryBaseline {
                checkpoint: RevisionToken {
                    identity: history.clone(),
                    revision: 0,
                },
                manifest_generation: 1,
                schemas: vec![],
            })
            .unwrap();
        assert!(r.next().unwrap().is_none());
        store.finish_recovery(r).unwrap();
        store
            .append_group(AppendGroup {
                identity: history,
                records: vec![DecidedRecord {
                    revision: 1,
                    schema_version: 1,
                    body: RecordBody::Data {
                        operation_id: "original_rejection".into(),
                        effect_digest: None,
                        request_digest: [9; 32],
                        result,
                        mutations: vec![],
                        payload: None,
                    },
                }],
            })
            .unwrap();
        store.close().unwrap();
    })
    .await
    .unwrap();
    let db = Database::open(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let t = db.writer(&id).unwrap();
    t.await_queryable(t.progress().unwrap().ingested().clone())
        .await
        .unwrap();
    checkpoint(&t).await;
    assert!(super::tests::base_values(&t.read_view().unwrap()).is_empty());
    db.close().await.unwrap();
    let db = Database::open(memory, c, "db".into()).await.unwrap();
    let t = db.writer(&id).unwrap();
    assert_eq!(t.progress().unwrap().checkpoint().revision, 1);
    assert!(
        matches!(t.resolve_operation(OperationId::new("original_rejection".into()).unwrap()).await.unwrap().state, OperationState::Committed(r) if r.result.original == original && r.request_digest == [9;32])
    );
    assert_eq!(t.put(batch(vec![1])).await.unwrap().original.revision, 2);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_automatic_publication_releases_workers_and_keeps_original_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.workers = 2;
    c.checkpoint.trigger_bytes = 1;
    c.checkpoint.retry_interval = Duration::from_millis(20);
    let (_, service, tables) = fixture(&c, &["unknown_auto", "healthy_auto"]).await;
    let memory = bind(&tables[0], &c).await;
    bind(&tables[1], &c).await;
    memory.mode.store(1, Ordering::Release);
    let first = tables[0].put(batch(vec![1])).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        tables[0].await_checkpoint(first.revision()),
    )
    .await
    .unwrap();
    let id = match result {
        Err(EngineError::PublicationUnknown { publication_id, .. }) => publication_id,
        other => panic!("{other:?}"),
    };
    until(|| *tables[0].inner.checkpoint_idle.borrow()).await;
    let attempts = memory.attempts.lock().unwrap().len();
    let healthy = tables[1].put(batch(vec![2])).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        tables[1].await_checkpoint(healthy.revision()),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(memory.attempts.lock().unwrap().len() >= attempts);
    assert_eq!(
        tables[0].checkpoint_sample().publication_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(tables[0].maintenance_sample().reclaimed_through, 0);
    assert!(matches!(
        tables[0].put(batch(vec![3])).await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    memory.mode.store(0, Ordering::Release);
    until(|| tables[0].progress().unwrap().checkpoint().revision == 1).await;
    close(&service, &tables).await;
}

pub(super) fn assert_admission_counters(t: &WriteTable) {
    let cheap = super::maintenance::admission_sample(&t.inner);
    let full = t.maintenance_sample();
    assert_eq!(cheap.result_bytes, full.result_bytes);
    assert_eq!(cheap.uncheckpointed_bytes, full.uncheckpointed_bytes);
    assert_eq!(cheap.index_backlog_bytes, full.index_backlog_bytes);
    assert_eq!(cheap.retained_view_bytes, full.retained_view_bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_counters_follow_i_q_c_recovery_and_last_buffer_owner() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c.clone(), "counters".into())
        .await
        .unwrap();
    let t = create(&db, "t").await;
    t.inner.index_hooks.hold();
    let first = t.put(batch(vec![1, 1])).await.unwrap();
    assert_admission_counters(&t);
    assert!(super::maintenance::admission_sample(&t.inner).index_backlog_bytes > 0);
    t.inner.index_hooks.release();
    t.await_queryable(first.revision()).await.unwrap();
    let old = t.read_view().unwrap();
    let raw = old.tail().records().next().unwrap();
    let crate::wal::RecordBody::Data {
        payload: Some(payload),
        ..
    } = &raw.record.body
    else {
        panic!("data required")
    };
    let escaped = payload.column(0).slice(0, 1);
    checkpoint(&t).await;
    drop(old);
    assert_admission_counters(&t);
    assert!(super::maintenance::admission_sample(&t.inner).retained_view_bytes > 0);
    drop(escaped);
    until(|| super::maintenance::admission_sample(&t.inner).retained_view_bytes == 0).await;
    let base = t.read_view().unwrap();
    let escaped = base.directories().unwrap().exact.as_ref().unwrap().clone();
    let old_generation = escaped.generation();
    t.put(batch(vec![1])).await.unwrap();
    checkpoint(&t).await;
    drop(base);
    assert_admission_counters(&t);
    assert_eq!(escaped.generation(), old_generation);
    assert_eq!(escaped.scan_prefix(&[], 1 << 20).count(), 1);
    drop(escaped);
    db.close().await.unwrap();
    let reopened = Database::open(memory, c, "counters".into()).await.unwrap();
    let restored = reopened.writer(t.identity()).unwrap();
    assert_admission_counters(&restored);
    assert_eq!(restored.maintenance_sample().result_records, 2);
    restored.put(batch(vec![1])).await.unwrap();
    checkpoint(&restored).await;
    assert_admission_counters(&restored);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "admission cost with fixed live PK and growing original result history"]
async fn profile_admission_result_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.backlog.enabled = true;
    // Keep the v1 full rewrite capacity from confounding the admission measurement.
    c.checkpoint.memory_bytes = 256 << 20;
    c.checkpoint.resident_bytes = 512 << 20;
    c.write.maintenance_bytes = 1 << 30;
    c.checkpoint.retry_interval = Duration::from_millis(20);
    let (_, service, tables) = fixture(&c, &["profile"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    let mut count = 0;
    for target in [16, 128, 1024] {
        while count < target {
            t.put(batch(vec![1])).await.unwrap();
            count += 1;
        }
        checkpoint(t).await;
        assert_admission_counters(t);
        let gate = t.inner.gate.lock().unwrap();
        let started = Instant::now();
        for _ in 0..100_000 {
            std::hint::black_box(t.admit_backlog(&gate, 0)).unwrap();
        }
        let ns = started.elapsed().as_nanos() / 100_000;
        eprintln!("admission results={target} live_pk=1 samples=100000 mean_wall_ns={ns}");
        drop(gate);
    }
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_rounds_recover_and_terminal_sources_stay_stopped() {
    use crate::domain::error::{RemotePhase, RetryClass};
    use crate::object_store::ObjectError;
    for terminal in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.retry_interval = Duration::from_millis(10);
        c.checkpoint.retry_backoff_max = Duration::from_millis(50);
        let (_, service, tables) = fixture(&c, &["rounds"]).await;
        let t = &tables[0];
        let memory = bind(t, &c).await;
        *memory.upload_failure.lock().unwrap() = Some(if terminal {
            ObjectError::Authorization("denied".into())
        } else {
            ObjectError::OutcomeUnknown("lost upload".into())
        });
        let put = t.put(batch(vec![1, 2, 3])).await.unwrap();
        t.await_queryable(put.revision()).await.unwrap();
        let old = t.read_view().unwrap();
        t.request_maintenance().unwrap();
        until(|| t.maintenance_sample().checkpoint_retry.rounds >= if terminal { 1 } else { 2 })
            .await;
        let sample = t.maintenance_sample();
        assert_eq!(
            sample.checkpoint_retry.class,
            Some(if terminal {
                RetryClass::Terminal
            } else {
                RetryClass::Transient
            })
        );
        assert!(matches!(
            sample.checkpoint_retry.failure,
            Some(EngineError::RemotePublication {
                phase: RemotePhase::Artifact,
                cas_may_have_started: false,
                ..
            })
        ));
        assert!(memory.attempts.lock().unwrap().is_empty());
        assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
        let orphan = sample.last_orphan.unwrap();
        assert_eq!(orphan.attempted_objects, 1);
        assert!(orphan.possible_bytes > 0);
        assert_eq!(orphan.outcome_unknown, !terminal);
        *memory.upload_failure.lock().unwrap() = None;
        if terminal {
            // Even explicit request cannot clear authorization/integrity failures.
            t.request_maintenance().unwrap();
            let turns = t.maintenance_sample().turns;
            until(|| t.maintenance_sample().turns >= turns + 4).await;
            assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
        } else {
            until(|| t.progress().unwrap().checkpoint().revision == 1).await;
            assert!(t.maintenance_sample().checkpoint_retry.failure.is_none());
        }
        assert_eq!(old.tail().records().count(), 1);
        close(&service, &tables).await;
    }
}
