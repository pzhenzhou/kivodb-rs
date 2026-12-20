use tokio::sync::Semaphore;
use tokio::time;

use super::super::{publication_tests, tests};
use super::*;
use crate::api::{CheckpointPhase, IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::domain::error::EngineError;
use crate::object_store::ObjectError;
use crate::resources::Retained;

#[tokio::test]
async fn analytics_compaction_bounds_dense_deletions_before_materializing_positions() {
    use crate::checkpoint::compaction::catalog::{Catalog, Generation};
    use crate::checkpoint::compaction::{commit, mapping, select};
    use crate::resources::WorkLimit;
    use crate::storage::analytics::{FileState, SelectionMode, SelectionRoot};

    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    let (_, table, _, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let data = files[0].data().clone();
    let root = SelectionRoot::new(
        snapshot.identity.table_id.clone(),
        snapshot.identity.history_id.clone(),
        data.file_id().into(),
        data.row_count(),
        data.row_count(),
        SelectionMode::All,
    )
    .unwrap();
    let file = FileState::new(
        &snapshot.identity.table_id,
        &snapshot.identity.history_id,
        data,
        Arc::new(root),
    )
    .unwrap();
    let inputs = vec![crate::checkpoint::compaction::catalog::entry(file.clone(), None).unwrap()];
    let candidate = select::evaluate(
        inputs.clone(),
        &inputs,
        &config.compaction,
        config.compaction.fan_in,
        false,
    )
    .unwrap()
    .candidate()
    .unwrap();
    let mut catalog = Catalog::empty(
        snapshot.identity.clone(),
        Generation(snapshot.generation),
        None,
    );
    catalog.insert(file.clone(), u64::MAX).unwrap();
    let mapping = Arc::new(mapping::Mapping {
        inputs: vec![file],
        paths: Vec::new(),
        counts: Vec::new(),
        coverage: Vec::new(),
    });
    let mut limits = config.compaction.clone();
    limits.memory_bytes = 1;
    let result = commit::prepare(
        mapping,
        &candidate,
        snapshot.clone(),
        snapshot,
        &catalog,
        Vec::new(),
        reader.as_ref(),
        &limits,
        time::Instant::now() + Duration::from_secs(30),
        Retained::new(()),
        Arc::new(WorkLimit::new("test", u64::MAX)),
    )
    .await;
    assert!(matches!(
        result,
        Err(EngineError::CheckpointCapacity {
            resource: "compaction deletion positions",
            required: 32,
            limit: 1,
        })
    ));
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_latest_head_preserves_unrelated_flush_and_maps_new_deletes() {
    for values in [vec![100], vec![1, 10, 20], vec![5], vec![1, 2]] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.fan_in = 3;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![10, 11]).await;
        compaction_flush_values(&table, vec![20, 21]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let plan = super::fixtures::three_file_plan(&table, &files);
        let input_keys: Vec<_> = files
            .iter()
            .map(|file| FileKey::from_file(file.data()))
            .collect();
        let source = Arc::new(HeldCompactionSource {
            reader: reader.clone(),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture {
                    snapshot: snapshot.clone(),
                    files,
                }),
                rows: source.clone(),
            })
            .await
            .unwrap();
        let build = fixed_compaction(&table, plan);
        tokio::pin!(build);
        // All three opens must overlap before any input can advance.
        tokio::select! {
            entered = source.entered.acquire_many(3) => entered.unwrap().forget(),
            _ = &mut build => panic!("build completed before three concurrent inputs"),
        }
        for value in &values {
            compaction_flush_values(&table, vec![*value]).await;
        }
        let head = table.read_view().unwrap();
        source.release.add_permits(3);
        assert_eq!(build.await.compaction.unwrap().input_files, 3);
        let result = table.publish_checkpoint().unwrap().wait().await;
        if values == vec![5] || values == vec![1, 2] {
            assert!(
                matches!(result, Err(EngineError::CompactionNoBenefit)),
                "new head file protects the crossed gap: {result:?}"
            );
            assert_eq!(
                table.read_view().unwrap().directories().unwrap().generation,
                head.directories().unwrap().generation
            );
        } else {
            result.unwrap();
            let head_files = fixture_files(&reader, head.directories().unwrap().clone()).await;
            let retired = retired_manifest(&table, &reader).await;
            for file in head_files
                .iter()
                .filter(|file| input_keys.contains(&FileKey::from_file(file.data())))
            {
                for identity in retirement_selection(&reader, file).await {
                    assert!(
                        retired.contains(&identity),
                        "retirement must use the concurrent flush head"
                    );
                }
            }
            let after = table.read_view().unwrap();
            assert_eq!(after.checkpoint_csn(), head.checkpoint_csn());
            assert_eq!(after.indexed_csn(), head.indexed_csn());
            let files = fixture_files(&reader, after.directories().unwrap().clone()).await;
            assert!(
                files
                    .iter()
                    .all(|file| !input_keys.contains(&FileKey::from_file(file.data())))
            );
            assert_eq!(files.len(), 1 + values.len());
            assert_eq!(
                files
                    .iter()
                    .map(|file| file.deleted().cardinality())
                    .sum::<u64>(),
                if values.len() == 3 { 3 } else { 0 }
            );
            assert_eq!(
                files
                    .iter()
                    .map(|file| file.data().row_count() - file.deleted().cardinality())
                    .sum::<u64>(),
                if values.len() == 3 { 6 } else { 7 }
            );
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_pre_cas_drop_and_deferred_noop() {
    for dropping in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.fan_in = 2;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot,
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        table.inner.publication_hooks.arm(CheckpointPhase::Publish);
        memory.attempts.lock().unwrap().clear();
        let publication = table.publish_checkpoint().unwrap();
        tests::until(|| {
            table
                .inner
                .publication_hooks
                .entered
                .load(Ordering::Acquire)
        })
        .await;
        let deferred = if dropping {
            table.begin_drop("pre-cas-drop".into()).unwrap();
            None
        } else {
            Some(table.request_checkpoint().unwrap())
        };
        table.inner.publication_hooks.release.notify_one();
        if dropping {
            assert!(matches!(
                publication.wait().await,
                Err(EngineError::DropPending { .. })
            ));
            assert!(
                memory.attempts.lock().unwrap().is_empty(),
                "DROP before dispatch forbids CAS"
            );
        } else {
            publication.wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
            let ready = deferred.unwrap().wait().await.unwrap();
            assert!(
                ready.publication.is_none(),
                "deferred no-op must not build an empty flush"
            );
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_commit_limits_stop_before_cas() {
    for limits in [
        [0, u64::MAX, u64::MAX],
        [u64::MAX, 0, u64::MAX],
        [u64::MAX, u64::MAX, 0],
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.fan_in = 2;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot: snapshot.clone(),
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        super::super::compaction::test_commit_limits(&table.inner, limits);
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            matches!(
                result,
                Err(EngineError::ResourceExhausted { .. })
                    | Err(EngineError::CheckpointCapacity { .. })
            ),
            "{limits:?}: {result:?}"
        );
        assert!(
            memory.attempts.lock().unwrap().is_empty(),
            "exhausted work cannot issue CAS"
        );
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().generation,
            snapshot.generation
        );
        assert!(
            !table
                .inner
                .checkpoint
                .lock()
                .unwrap()
                .cas_may_have_started()
        );
        let put = table.put(batch(vec![100])).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        let flush = table.request_checkpoint().unwrap();
        let ready = time::timeout(Duration::from_secs(5), flush.wait())
            .await
            .expect("compaction failure must release the flush lane")
            .unwrap();
        assert_eq!(ready.target, put.commit_point());
        assert!(table.maintenance_sample().compaction.failure.is_some());
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_definite_cas_rejection_releases_owner() {
    {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.fan_in = 2;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot: snapshot.clone(),
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        memory.mode.store(6, Ordering::Release);
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            matches!(
                result,
                Err(EngineError::Object(ObjectError::ResourceExhausted))
            ),
            "{result:?}"
        );
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        let failed = table.maintenance_sample().compaction.lifecycle;
        assert_eq!((failed.builds_completed, failed.publications), (1, 0));
        assert_eq!(failed.index_pause_count, 1);
        assert_eq!(failed.index_pause_total_us, failed.index_pause_max_us);
        assert_eq!(
            failed.terminal_rejections().collect::<Vec<_>>(),
            [("publication", "capacity", 1)]
        );
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().generation,
            snapshot.generation
        );
        memory.mode.store(0, Ordering::Release);
        let put = table.put(batch(vec![100])).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        let flush = table.request_checkpoint().unwrap();
        let ready = time::timeout(Duration::from_secs(5), flush.wait())
            .await
            .expect("compaction failure must release the flush lane")
            .unwrap();
        assert_eq!(ready.target, put.commit_point());
        assert!(table.maintenance_sample().compaction.failure.is_some());
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_non_d_new_pk_mismatch_is_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_, table, memory, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot: snapshot.clone(),
            }),
            rows: Arc::new(WrongStampSource(reader)),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    memory.attempts.lock().unwrap().clear();
    assert!(matches!(table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Corruption { reason }) if reason.contains("exact PK mismatch outside D_new")));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    tests::until(|| table.checkpoint_sample().phase == CheckpointPhase::Idle).await;
    table.close().await.unwrap();
}
