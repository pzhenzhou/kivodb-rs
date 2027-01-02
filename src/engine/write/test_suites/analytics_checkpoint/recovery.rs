use std::slice;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use super::super::publication_tests::Memory;
use super::super::recovery::UnavailableRecoverySource;
use super::super::{input, publication_tests};
use super::*;
use crate::api::{
    IndexTracker, OperationState, OperationTracker, ServiceLifecycle, Visibility, Writer,
};
use crate::catalog::persistence::Limits;
use crate::catalog::{AnalyticsSpec, CatalogError};
use crate::common::config::AnalyticsFormatLimits;
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::storage::analytics::ObjectKind;
use crate::wal::{
    CommitBody, CommitPoint, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
};
use crate::{authority, lifecycle};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_roots_only_then_tail_replay_and_original_result() {
    let dir = tempfile::tempdir().unwrap();
    let c = publication_tests::configured(&dir);
    let (service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_indexed(tail.commit_point()).await.unwrap();
    let raw = table
        .read_view()
        .unwrap()
        .tail()
        .record(tail.original.csn)
        .unwrap()
        .record
        .clone();
    let limits = Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = authority::restore(memory.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let recovered = WriteTable::prepared(table.inner.definition.clone(), service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(memory.clone(), lifecycle::remote_bounds(&limits), head);
    assert!(matches!(
        recovered
            .recover_analytics(&UnavailableRecoverySource, memory.as_ref())
            .await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(
        recovered
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .committed_csn(),
        0
    );
    reader.reads.lock().unwrap().clear();
    let source = RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    };
    assert_eq!(
        recovered
            .recover_analytics(&source, memory.as_ref())
            .await
            .unwrap()
            .0,
        first.original.csn
    );
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|k| **k == ObjectKind::DirectoryPack)
            .count(),
        // Operation, revision and file roots. No sparse overrides yet.
        3
    );
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|kind| **kind == ObjectKind::FileMetadata)
            .count(),
        3
    );
    assert!(!reader.reads.lock().unwrap().iter().any(|k| matches!(
        k,
        ObjectKind::Data | ObjectKind::Results | ObjectKind::Selection
    )));
    {
        let p = recovered.inner.publication.lock().unwrap();
        assert_eq!(p.runs.committed_csn(), first.original.csn);
        assert_eq!(p.index.view.indexed_csn(), first.original.csn);
        assert_eq!(p.runs.result_memory_bytes(), 0);
    }
    recovered.replay(raw).unwrap();
    // Key 1 is in the base file at C. Its Delete after C goes to the Tail;
    // the exact PK directory keeps the base location until the next C.
    let definition = &table.inner.definition;
    let (_, mutations, _) = input::prepare(definition, batch(vec![1]).records, &c.dynamic).unwrap();
    let deleted = mutations[0].primary_key.clone();
    let delete = tail.original.csn + 1;
    recovered
        .replay(CommitRecord {
            csn: delete,
            schema_version: definition.schema_version(),
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "delete".into(),
                effect_digest: None,
                request_digest: [8; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: delete,
                    observed_checkpoint: first.original.csn,
                    affected_rows: 1,
                },
                mutations: vec![Mutation {
                    primary_key: deleted.clone(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                }],
                payload: None,
            },
        })
        .unwrap();
    recovered.activate().unwrap();
    let identity = recovered.identity().clone();
    let token = CommitPoint {
        history: identity,
        csn: delete,
    };
    recovered.await_indexed(token).await.unwrap();
    let view = recovered.read_view().unwrap();
    assert_eq!(view.checkpoint_csn(), first.original.csn);
    assert_eq!(view.indexed_csn(), delete);
    assert_eq!(view.roots().overlays().len(), 1);
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    // The tail delete is the newest version, so the PK lookup stops
    // in the Tail and finds no row. It does not use the stale base location.
    let key = EncodedKey::from_record(&deleted).unwrap();
    let query_snapshot = recovered.capture(Visibility::Indexed).unwrap();
    let latest = query_snapshot
        .view()
        .roots
        .winner(key.as_bytes())
        .map(|version| version.kind);
    assert_eq!(latest, Some(MutationKind::Delete));
    let directories = query_snapshot.view().directories().unwrap();
    let exact = directories.exact.clone().unwrap();
    let stale = exact.lookup_batch(slice::from_ref(&key), 1 << 20).unwrap();
    assert!(stale[0].is_some());
    let batches = recovered
        .inner
        .service
        .queries
        .lookup(query_snapshot, vec![key])
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    let _ = recovered.close().await;
    let _ = table.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_database_startup_uses_injected_roots_and_retained_wal() {
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::database::Database;
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.gc.enabled = true;
    c.write.maintenance_bytes += 2 * c.gc.scan_bytes;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize_with_analytics_recovery(
        crate::RuntimeObjects::new(memory.clone()).unwrap(),
        c.clone(),
        "recovery".into(),
        Arc::new(UnavailableRecoverySource),
    )
    .await
    .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    spec.analytics = Some(AnalyticsSpec {
        layout: Default::default(),
        limits: AnalyticsFormatLimits::correctness_profile(),
    });
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(memory.clone()).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
        )
        .unwrap();
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_indexed(tail.commit_point()).await.unwrap();
    db.close().await.unwrap();
    assert!(matches!(
        Database::open_metadata_only(memory.clone(), c.clone(), "recovery".into()).await,
        Err(CatalogError::Unsupported(_))
    ));
    reader.reads.lock().unwrap().clear();
    let source = Arc::new(RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    });
    let reopened = Database::open_with_analytics_recovery(
        crate::RuntimeObjects::new(memory.clone()).unwrap(),
        c.clone(),
        "recovery".into(),
        source,
    )
    .await
    .unwrap();
    let recovered = reopened.writer(&created.identity).unwrap();
    recovered.await_indexed(tail.commit_point()).await.unwrap();
    assert_eq!(
        recovered.watermarks().unwrap().checkpointed().csn,
        first.original.csn
    );
    assert_eq!(
        recovered.watermarks().unwrap().committed().csn,
        tail.original.csn
    );
    assert!(!reader.reads.lock().unwrap().contains(&ObjectKind::Data));
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    reopened.close().await.unwrap();
    let before = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert!(
        Database::initialize(memory.clone(), c, "recovery".into())
            .await
            .is_err()
    );
    let after = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert_eq!(before, after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_restart_keeps_shards_and_recovery_gates_admission() {
    use std::any::Any;

    use tokio::sync::Semaphore;

    use crate::directory::bbtree::{BbtreeDirectory, local};

    struct Paused {
        source: RecoveryFixture,
        entered: Arc<Semaphore>,
        release: Arc<Semaphore>,
    }
    impl super::super::recovery::RecoverySource for Paused {
        fn load(
            &self,
            request: super::super::recovery::RecoveryRequest,
        ) -> BoxFuture<'_, Result<super::super::recovery::RecoveryRoots, EngineError>> {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                self.source.load(request).await
            })
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    let (service, table, objects, reader) = setup(&config).await;
    let put = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let generation = table.read_view().unwrap().directories().unwrap().generation;
    table.request_exact_rewrite(table.identity()).unwrap();
    super::super::tests::until(|| {
        table.read_view().unwrap().directories().unwrap().generation > generation
    })
    .await;
    super::super::tests::until(|| {
        table.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle
    })
    .await;
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap();
    let exact = (snapshot.exact.as_ref().unwrap().as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .unwrap();
    let shard_key = exact.remote_for_test().shards[0].object.key().to_owned();
    let mut roots = (**snapshot).clone();
    roots.exact = None;
    let expected: Vec<_> = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect();
    drop(view);
    assert!(table.close().await.unwrap().failures.is_empty());
    assert!(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .view
            .directories()
            .unwrap()
            .exact
            .is_none()
    );
    let path = local::directory(
        std::path::Path::new(&config.checkpoint.directory),
        table.identity(),
    );
    assert!(path.join("installed.json").exists());
    std::fs::write(path.join("abandoned.bbtree"), [0; 128]).unwrap();
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = authority::restore(objects.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let recovered = WriteTable::prepared(table.inner.definition.clone(), service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(objects.clone(), lifecycle::remote_bounds(&limits), head);
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let source = Paused {
        source: RecoveryFixture {
            reader,
            snapshot: Arc::new(roots),
        },
        entered: entered.clone(),
        release: release.clone(),
    };
    let owner = recovered.clone();
    objects.reads.lock().unwrap().clear();
    let recovery_objects = objects.clone();
    let recovery = tokio::spawn(async move {
        owner
            .recover_analytics(&source, recovery_objects.as_ref())
            .await
    });
    entered.acquire().await.unwrap().forget();
    assert!(recovered.put(batch(vec![4])).await.is_err());
    assert_eq!(
        recovered
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .view
            .indexed_csn(),
        0
    );
    release.add_permits(1);
    recovery.await.unwrap().unwrap();
    assert!(
        !objects
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| key.as_str() == shard_key)
    );
    assert!(!path.join("abandoned.bbtree").exists());
    recovered.activate().unwrap();
    let view = recovered.read_view().unwrap();
    let actual: Vec<_> = view
        .directories()
        .unwrap()
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect();
    assert_eq!(actual, expected);
    drop(view);
    assert!(recovered.close().await.unwrap().failures.is_empty());
    service.retire_exact(table.identity()).await.unwrap();
    assert!(!path.exists());
    service.wal.close().await.unwrap();
}

#[derive(Clone, Copy, Debug)]
enum ExactRestore {
    Empty,
    Delta,
    Intact,
    Missing,
}

async fn reopen_exact(memory_mib: u64, mode: ExactRestore) -> bool {
    use std::path::Path;

    use crate::directory::bbtree::local;
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.resources.memory_limit = Some(memory_mib << 20);
    config.resolve_resources().unwrap();
    config.validate().unwrap();
    assert_eq!(config.objects.max_object_bytes, 64 << 20);
    let (service, table, objects, reader) = setup(&config).await;
    let mut expected = Vec::new();
    let mut roots = None;
    if !matches!(mode, ExactRestore::Empty) {
        let put = table.put(batch(vec![1, 2, 3])).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        if !matches!(mode, ExactRestore::Delta) {
            let generation = table.read_view().unwrap().directories().unwrap().generation;
            table.request_exact_rewrite(table.identity()).unwrap();
            super::super::tests::until(|| {
                table.read_view().unwrap().directories().unwrap().generation > generation
                    && table.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle
            })
            .await;
        }
        let view = table.read_view().unwrap();
        let mut snapshot = (**view.directories().unwrap()).clone();
        assert!(snapshot.checkpoint > 0);
        let exact = snapshot.exact.take().unwrap();
        for row in exact.scan_prefix(&[], 1 << 20) {
            expected.push(row.unwrap());
        }
        assert_eq!(expected.len(), 3);
        roots = Some(RecoveryFixture {
            reader,
            snapshot: Arc::new(snapshot),
        });
    }
    assert!(table.close().await.unwrap().failures.is_empty());
    if matches!(mode, ExactRestore::Missing | ExactRestore::Intact) {
        let path = local::directory(Path::new(&config.checkpoint.directory), table.identity());
        assert!(path.join("installed.json").exists());
        let shards: Vec<_> = std::fs::read_dir(path)
            .unwrap()
            .map(|file| file.unwrap().path())
            .filter(|file| file.extension().is_some_and(|ext| ext == "bbtree"))
            .collect();
        assert_eq!(shards.len(), 1);
        if matches!(mode, ExactRestore::Missing) {
            std::fs::remove_file(&shards[0]).unwrap();
        }
    }
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = authority::restore(objects.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let recovered = WriteTable::prepared(table.inner.definition.clone(), service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(objects.clone(), lifecycle::remote_bounds(&limits), head);
    objects.reads.lock().unwrap().clear();
    let source: &dyn super::super::recovery::RecoverySource = match &roots {
        Some(source) => source,
        None => &UnavailableRecoverySource,
    };
    let result = recovered.recover_analytics(source, objects.as_ref()).await;
    let gets = objects
        .reads
        .lock()
        .unwrap()
        .iter()
        .filter(|key| key.as_str().contains("/pk-shard-"))
        .count();
    eprintln!(
        "exact_reopen memory_mib={memory_mib} mode={mode:?} M={} O={} shard_gets={gets} result={result:?}",
        service.config.write.maintenance_bytes, config.objects.max_object_bytes
    );
    assert_eq!(service.resources.used("PK recovery workspace"), 0);
    if result.is_ok() {
        if matches!(mode, ExactRestore::Delta) {
            assert!(service.exact_resources.memory_bytes().unwrap() > 0);
        }
        assert_eq!(gets, usize::from(matches!(mode, ExactRestore::Missing)));
        recovered.activate().unwrap();
        if !expected.is_empty() {
            let view = recovered.read_view().unwrap();
            let exact = view.directories().unwrap().exact.as_ref().unwrap();
            for row in expected {
                let hits = exact
                    .lookup_batch(slice::from_ref(&row.key), 1 << 20)
                    .unwrap();
                assert_eq!(hits, vec![Some(row.value)]);
            }
        }
        assert!(recovered.close().await.unwrap().failures.is_empty());
    }
    service.wal.close().await.unwrap();
    result.is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_exact_recovery_managed_reopen() {
    let mut failures = Vec::new();
    for memory in [512, 1024, 2048, 2560] {
        for mode in [ExactRestore::Intact, ExactRestore::Missing] {
            if !reopen_exact(memory, mode).await {
                failures.push((memory, mode));
            }
        }
    }
    for mode in [ExactRestore::Empty, ExactRestore::Delta] {
        if !reopen_exact(512, mode).await {
            failures.push((512, mode));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}
