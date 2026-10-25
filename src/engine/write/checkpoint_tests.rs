use std::sync::Mutex;

use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{
    CheckpointPhase, EngineError, OperationState, OperationTracker, Put, QueryableTracker,
    ServiceLifecycle, Writer,
};
use crate::checkpoint::{ArtifactKind, Manifest, ResultSegment};
use crate::wal::RevisionToken;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_checkpoint_winners_results_and_fixed_capture() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    c.checkpoint.rows_per_file = 1;
    c.checkpoint.max_rows = 4;
    let (_, service, tables) = fixture(&c, &["one", "two"]).await;
    let t = &tables[0];
    let other = &tables[1];
    assert!(
        t.request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .publication
            .is_none()
    );
    let one = t.put(batch(vec![9, 7, 9])).await.unwrap();
    let two = t.put(batch(vec![7])).await.unwrap();
    t.await_queryable(two.revision()).await.unwrap();
    let old = t.read_view().unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target, two.revision());
    assert_eq!(ready.utilization.winners, 2);
    assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
    assert_eq!(t.checkpoint_sample().phase, CheckpointPhase::LocalReady);
    let directory = t.checkpoint_sample().local_directory.unwrap();
    let m = Manifest::decode(
        &std::fs::read(directory.join("manifest.json")).unwrap(),
        &c.checkpoint,
        t.inner.definition.limits(),
    )
    .unwrap();
    let data_descriptors = m
        .artifacts
        .iter()
        .filter(|a| matches!(a.kind, ArtifactKind::Data { .. }))
        .cloned()
        .collect::<Vec<_>>();
    let path = directory.clone();
    let restored = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        let codec = crate::storage::VortexCodec::new(
            crate::common::config::StorageLimits::default(),
            vortex::io::runtime::tokio::TokioRuntime::current(),
        )
        .unwrap();
        data_descriptors
            .iter()
            .map(|a| {
                runtime
                    .block_on(codec.restore(
                        std::fs::read(path.join(&a.name)).unwrap(),
                        Arc::new(a.schema.clone().unwrap()),
                        a.rows as usize,
                    ))
                    .unwrap()
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap();
    let u64value = |batch: &arrow_array::RecordBatch, column| {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .unwrap()
            .value(0)
    };
    assert_eq!(restored.len(), 2);
    assert_eq!(
        (u64value(&restored[0], 1), u64value(&restored[0], 2)),
        (2, 0)
    );
    assert_eq!(
        (u64value(&restored[1], 1), u64value(&restored[1], 2)),
        (1, 2)
    );
    let descriptor = m
        .artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::Results)
        .unwrap();
    let results: ResultSegment =
        serde_json::from_slice(&std::fs::read(directory.join(&descriptor.name)).unwrap()).unwrap();
    assert_eq!(results.records.len(), 2);
    match &results.records[0] {
        crate::checkpoint::ResultRecord::Data { original, .. } => {
            assert_eq!(original.affected_rows, 3)
        }
        _ => panic!(),
    }
    let later = t.put(batch(vec![11])).await.unwrap();
    t.await_queryable(later.revision()).await.unwrap();
    assert_eq!(
        t.request_checkpoint().unwrap().wait().await.unwrap().target,
        two.revision()
    );
    assert_eq!(old.queryable(), 2);
    assert!(matches!(
        t.resolve_operation(one.operation).await.unwrap().state,
        OperationState::Committed(_)
    ));
    let b = other.put(batch(vec![1])).await.unwrap();
    other.await_queryable(b.revision()).await.unwrap();
    let waiting = other.request_checkpoint().unwrap();
    assert!(other.checkpoint_sample().waiting_for_workspace);
    // Workspace pressure does not close write or index admission.
    let b2 = other.put(batch(vec![2])).await.unwrap();
    other.await_queryable(b2.revision()).await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    let ready = waiting.wait().await.unwrap();
    assert_eq!(ready.target, b.revision());
    assert_eq!(ready.utilization.winners, 1);
    assert!(!directory.exists());
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn impossible_result_history_blocks_only_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_result_records = 1;
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let first = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    assert!(matches!(
        t.submit_put(batch(vec![2])),
        Err(EngineError::ReservationRejected(e)) if e.dimension == "revision coverage"
    ));
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target.revision, 1);
    assert_eq!(t.progress().unwrap().ingested().revision, 1);
    close(&service, &tables).await;
}

#[derive(Default)]
pub(super) struct Hooks {
    state: Mutex<(bool, bool, bool)>,
    changed: std::sync::Condvar,
}
impl Hooks {
    pub fn before_build(&self) {
        let mut state = self.state.lock().unwrap();
        if !state.0 {
            return;
        }
        state.1 = true;
        self.changed.notify_all();
        let (state, timeout) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(20), |s| !s.2)
            .unwrap();
        assert!(!timeout.timed_out() && state.2);
    }

    fn hold(&self) {
        self.state.lock().unwrap().0 = true;
    }

    fn release(&self) {
        self.state.lock().unwrap().2 = true;
        self.changed.notify_all();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_close_joins_build_and_keeps_cleanup_debt() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["one", "two"]).await;
    let t = &tables[0];
    let other = &tables[1];
    let result = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(result.revision()).await.unwrap();
    t.inner.checkpoint_hooks.hold();
    drop(t.request_checkpoint().unwrap());
    until(|| t.inner.checkpoint_hooks.state.lock().unwrap().1).await;
    let other_result = other.put(batch(vec![2])).await.unwrap();
    other
        .await_queryable(other_result.revision())
        .await
        .unwrap();
    let waiting = other.request_checkpoint().unwrap();
    // A queued Close can finish without waiting for another history's local lease.
    assert!(other.close().await.unwrap().failures.is_empty());
    assert!(matches!(waiting.wait().await, Err(EngineError::Closed)));
    let observer = t.clone();
    let close_waiter = tokio::spawn(async move { observer.close().await });
    until(|| t.inner.closing.load(Ordering::Acquire)).await;
    assert!(t.inner.close_done.borrow().is_none());
    close_waiter.abort();
    t.inner.checkpoint_hooks.release();
    assert!(t.close().await.unwrap().failures.is_empty());
    assert!(
        std::fs::read_dir(&c.checkpoint.directory)
            .unwrap()
            .next()
            .is_none()
    );
    service.wal.close().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["debt"]).await;
    let t = &tables[0];
    let result = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(result.revision()).await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let path = t.checkpoint_sample().local_directory.unwrap();
    let displaced = path.with_extension("held");
    std::fs::rename(&path, &displaced).unwrap();
    std::fs::write(&path, b"not a directory").unwrap();
    assert!(t.discard_local_checkpoint().await.is_err());
    assert!(t.checkpoint_sample().cleanup_debt_bytes > 0);
    assert_eq!(service.checkpoint_space.available_permits(), 0);
    assert!(t.request_checkpoint().is_err());
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(displaced, &path).unwrap();
    t.discard_local_checkpoint().await.unwrap();
    assert_eq!(service.checkpoint_space.available_permits(), 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_only_and_schema_positions_are_complete() {
    use crate::wal::{
        DecidedRecord, OperationResult, OperationStatus, RecordBody, SchemaDefinition,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &[]).await;
    let def = super::tests::definition("records");
    let t = WriteTable::prepared(def.clone(), service.clone());
    t.replay(DecidedRecord {
        revision: 1,
        schema_version: 1,
        body: RecordBody::Schema {
            definition: SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(def.as_ref()).unwrap(),
            },
        },
    })
    .unwrap();
    t.replay(DecidedRecord {
        revision: 2,
        schema_version: 1,
        body: RecordBody::Data {
            operation_id: "failed-condition".into(),
            request_digest: [7; 32],
            result: OperationResult {
                status: OperationStatus::ConditionNotMet,
                revision: 2,
                observed_checkpoint: 0,
                affected_rows: 0,
            },
            mutations: vec![],
            payload: None,
        },
    })
    .unwrap();
    super::maintenance_tests::assert_admission_counters(&t);
    assert_eq!(
        super::maintenance::admission_sample(&t.inner).uncheckpointed_bytes,
        2048
    );
    let (payload, mutations, digest) =
        super::input::prepare(&def, batch(vec![7]).records, &c.dynamic).unwrap();
    let pk = mutations[0].primary_key.clone();
    t.replay(DecidedRecord {
        revision: 3,
        schema_version: 1,
        body: RecordBody::Data {
            operation_id: "put-before-delete".into(),
            request_digest: digest,
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision: 3,
                observed_checkpoint: 0,
                affected_rows: 1,
            },
            mutations,
            payload: Some(payload),
        },
    })
    .unwrap();
    t.replay(DecidedRecord {
        revision: 4,
        schema_version: 1,
        body: RecordBody::Data {
            operation_id: "delete".into(),
            request_digest: [8; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision: 4,
                observed_checkpoint: 0,
                affected_rows: 1,
            },
            mutations: vec![crate::wal::Mutation {
                primary_key: pk,
                kind: crate::wal::MutationKind::Delete,
                payload_row: None,
            }],
            payload: None,
        },
    })
    .unwrap();
    t.activate().unwrap();
    t.await_queryable(RevisionToken {
        identity: t.identity().clone(),
        revision: 4,
    })
    .await
    .unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.utilization.winners, 0);
    let m = t.checkpoint_sample().manifest.unwrap();
    assert!(m.all_visible.is_empty());
    assert_eq!(m.artifacts.len(), 1);
    let path = t.checkpoint_sample().local_directory.unwrap();
    let c2 = c.checkpoint.clone();
    let schema_limits = t.inner.definition.limits().clone();
    tokio::task::spawn_blocking(move || crate::checkpoint::validate(&path, &c2, &schema_limits))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
    t.close().await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release local checkpoint capacity and rewrite profile"]
async fn profile_local_checkpoint() {
    for (name, operations, rows, duplicate) in [
        ("small", 32, 1, false),
        ("growing", 64, 8, false),
        ("overwrite", 64, 8, true),
        ("capacity", 128, 8, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.checkpoint.directory = dir
            .path()
            .join("checkpoints")
            .to_string_lossy()
            .into_owned();
        let (_, service, tables) = fixture(&c, &[name]).await;
        let t = &tables[0];
        let mut latencies = Vec::new();
        let started = Instant::now();
        let mut last = None;
        for n in 0..operations {
            let before = Instant::now();
            let result = t
                .put(batch(
                    (0..rows)
                        .map(|i| if duplicate { 1 } else { n * rows + i })
                        .collect(),
                ))
                .await
                .unwrap();
            latencies.push(before.elapsed().as_nanos());
            last = Some(result);
        }
        let ingest = started.elapsed();
        t.await_queryable(last.unwrap().revision()).await.unwrap();
        let ticket = t.request_checkpoint().unwrap();
        // A real later Put executes while checkpoint work is outstanding.
        let before = Instant::now();
        let later = t.put(batch(vec![1])).await.unwrap();
        let concurrent_put = before.elapsed();
        t.await_queryable(later.revision()).await.unwrap();
        let outcome = ticket.wait().await;
        if name == "capacity" {
            let error = outcome.unwrap_err();
            assert!(matches!(error, EngineError::CheckpointCapacity { .. }));
            assert!(matches!(
                t.submit_put(batch(vec![2])),
                Err(EngineError::CheckpointCapacity { .. })
            ));
            let sample = t.checkpoint_sample();
            eprintln!(
                "local_checkpoint,{name},operations={operations},rows_per_put={rows},input_bytes={},workspace_bytes={},build_ns={},I={},Q={},C={},error={error}",
                sample.utilization.input_bytes,
                sample.utilization.workspace_bytes,
                sample.utilization.build_time.as_nanos(),
                t.progress().unwrap().ingested().revision,
                t.progress().unwrap().queryable().revision,
                t.progress().unwrap().checkpoint().revision
            );
            close(&service, &tables).await;
            continue;
        }
        let report = outcome.unwrap();
        let u = &report.utilization;
        latencies.sort_unstable();
        eprintln!(
            "local_checkpoint,{name},operations={operations},rows_per_put={rows},put_p50_ns={},put_p95_ns={},ingest_ns={},concurrent_put_ns={},T={},I={},Q={},C={},build_ns={},input_bytes={},workspace_bytes={},winners={},result_bytes={},artifact_bytes={},artifacts={}",
            latencies[latencies.len() / 2],
            latencies[latencies.len() * 95 / 100],
            ingest.as_nanos(),
            concurrent_put.as_nanos(),
            report.target.revision,
            t.progress().unwrap().ingested().revision,
            t.progress().unwrap().queryable().revision,
            t.progress().unwrap().checkpoint().revision,
            u.build_time.as_nanos(),
            u.input_bytes,
            u.workspace_bytes,
            u.winners,
            u.result_bytes,
            u.artifact_bytes,
            u.artifact_count
        );
        assert_eq!(report.target.revision, operations as u64);
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_artifact_corruption_and_late_capacity_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let r = t.put(batch(vec![3, 1, 3])).await.unwrap();
    t.await_queryable(r.revision()).await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let sample = t.checkpoint_sample();
    let path = sample.local_directory.unwrap();
    let mut manifest = sample.manifest.unwrap();
    let index = manifest
        .artifacts
        .iter()
        .position(|a| matches!(a.kind, ArtifactKind::Ordered { .. }))
        .unwrap();
    let original = std::fs::read(path.join(&manifest.artifacts[index].name)).unwrap();
    std::fs::write(path.join(&manifest.artifacts[index].name), b"truncated").unwrap();
    let schema_limits = t.inner.definition.limits().clone();
    let check = |path: std::path::PathBuf, c: crate::common::config::CheckpointConfig| {
        let schema_limits = schema_limits.clone();
        tokio::task::spawn_blocking(move || crate::checkpoint::validate(&path, &c, &schema_limits))
    };
    assert!(matches!(
        check(path.clone(), c.checkpoint.clone()).await.unwrap(),
        Err(EngineError::Corruption { .. })
    ));
    std::fs::write(path.join(&manifest.artifacts[index].name), original).unwrap();
    manifest.artifacts[index].record_start = 1;
    std::fs::write(
        path.join("manifest.json"),
        manifest
            .encode(&c.checkpoint, t.inner.definition.limits())
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        check(path, c.checkpoint.clone()).await.unwrap(),
        Err(EngineError::Corruption { .. })
    ));
    let mut unknown = manifest.clone();
    unknown.format = 2;
    assert!(matches!(
        Manifest::decode(
            &serde_json::to_vec(&unknown).unwrap(),
            &c.checkpoint,
            t.inner.definition.limits()
        ),
        Err(EngineError::Unsupported { .. })
    ));
    close(&service, &tables).await;

    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_manifest_bytes = 64;
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["limited"]).await;
    let t = &tables[0];
    let r = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(r.revision()).await.unwrap();
    assert!(matches!(
        t.request_checkpoint().unwrap().wait().await,
        Err(EngineError::CheckpointCapacity {
            resource: "manifest bytes",
            ..
        })
    ));
    assert!(
        std::fs::read_dir(&c.checkpoint.directory)
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(service.checkpoint_space.available_permits(), 1);
    assert_eq!(t.progress().unwrap().ingested(), r.revision());
    assert_eq!(t.progress().unwrap().checkpoint().revision, 0);
    assert_eq!(t.pin_ingested(0, 1).unwrap().records().count(), 1);
    close(&service, &tables).await;
    let bloom = crate::common::config::CheckpointConfig {
        base_bloom: true,
        ..Default::default()
    };
    assert!(bloom.validate().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_splits_bounded_objects_before_assigning_final_positions() {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    c.checkpoint.max_object_bytes = 16384;
    c.checkpoint.max_result_bytes = 16384;
    c.checkpoint.max_rows = 128;
    c.checkpoint.rows_per_file = 128;
    c.checkpoint.max_files = 32;
    let (_, service, tables) = fixture(&c, &["split"]).await;
    let t = &tables[0];
    let values = (0..128)
        .map(|_| {
            (0..8)
                .map(|_| crate::common::identity::fresh_id())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    let records = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from((0..128).rev().collect::<Vec<_>>())) as ArrayRef,
        ),
        ("value", Arc::new(StringArray::from(values)) as ArrayRef),
    ])
    .unwrap();
    let r = t.put(Put { records }).await.unwrap();
    t.await_queryable(r.revision()).await.unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.utilization.winners, 128);
    let m = t.checkpoint_sample().manifest.unwrap();
    assert!(m.all_visible.len() > 1);
    assert_eq!(m.all_visible.iter().map(|f| f.rows).sum::<u64>(), 128);
    assert!(m.artifacts.iter().all(|a| a.bytes <= 16384));
    close(&service, &tables).await;

    // Entropic keys make ordered entries larger than their data row domains.
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    c.checkpoint.max_object_bytes = 16384;
    c.checkpoint.max_result_bytes = 16384;
    c.checkpoint.max_rows = 2048;
    c.checkpoint.rows_per_file = 2048;
    c.checkpoint.max_files = 32;
    // This codec splitting fixture deliberately uses a 2K-row revision.
    c.write.index_workspace_bytes = 128 << 20;
    c.write.maintenance_bytes = 512 << 20;
    c.write.index_retained_bytes = 4 << 30;
    c.write.index_retained_global_bytes = 8 << 30;
    c.write.index_handoff_bytes = (4 << 30) + (64 << 10);
    c.write.index_handoff_pool_bytes = (16 << 30) + (128 << 10);
    let (_, service, tables) = fixture(&c, &["index_split"]).await;
    let t = &tables[0];
    let ids = (0u64..2048)
        .map(|n| i64::from_be_bytes(Sha256::digest(n.to_be_bytes())[..8].try_into().unwrap()))
        .collect::<Vec<_>>();
    let records = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
        (
            "value",
            Arc::new(StringArray::from(vec!["v"; 2048])) as ArrayRef,
        ),
    ])
    .unwrap();
    let r = t.put(Put { records }).await.unwrap();
    t.await_queryable(r.revision()).await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let m = t.checkpoint_sample().manifest.unwrap();
    assert!(m.artifacts.iter().any(|a| a.record_start > 0));
    assert!(m.artifacts.iter().all(|a| a.bytes <= 16384));
    close(&service, &tables).await;
}
