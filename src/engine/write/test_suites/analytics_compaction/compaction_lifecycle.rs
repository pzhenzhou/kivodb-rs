use std::sync::atomic;
use std::{fs, mem};

use tokio::sync::Semaphore;
use tokio::time;

use super::super::publication_tests::UploadHold;
use super::super::{maintenance, publication_tests, tests};
use super::*;
use crate::api::{CheckpointPhase, IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::common::config::COMPACTION_UPLOADS;
use crate::domain::error::EngineError;
use crate::storage::analytics::{DataFileRef, SelectionMode, SelectionRoot};

// The fixture replaces only the file-directory summary. Put admission must not
// traverse these unrelated ranges or use their count as a resource limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backlog_accepts_put_above_former_file_limit_with_compaction_disabled() {
    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    assert!(!config.compaction.enabled);
    let (_service, table, _objects, _reader) = setup(&config).await;
    let first = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let previous = table.read_view().unwrap();
    let mut snapshot = previous.directories().unwrap().as_ref().clone();
    let source = snapshot.files.as_ref().unwrap();
    let mut entries = Vec::new();
    let mut roots = std::collections::BTreeMap::new();
    for index in 0..65537 {
        let mut entry = source.directory.shards[0]
            .shard
            .entry(&source.layout, 0, usize::MAX)
            .unwrap();
        let file = &entry.file;
        let id = format!("fixture-{index:08}");
        entry.file = Arc::new(
            DataFileRef::new(
                id.clone(),
                fixtures::virtual_object(file.data(), &id),
                file.row_count(),
                *file.schema(),
                file.layout_version(),
                *file.comparator(),
                file.cluster_bounds().0.to_vec(),
                file.cluster_bounds().1.to_vec(),
                file.metadata().clone(),
                usize::MAX,
            )
            .unwrap(),
        );
        roots.insert(
            id.clone(),
            Arc::new(
                SelectionRoot::new(
                    snapshot.identity.table_id.clone(),
                    snapshot.identity.history_id.clone(),
                    id,
                    entry.file.row_count(),
                    0,
                    SelectionMode::None,
                )
                .unwrap(),
            ),
        );
        entries.push(entry);
    }
    snapshot.files = Some(fixtures::virtual_files(source, entries, roots));
    let mut replacement = previous.as_ref().clone();
    replacement.directories = Some(Arc::new(snapshot));
    let replacement = Arc::new(replacement);
    let old = {
        let mut publication = table.inner.publication.lock().unwrap();
        mem::replace(&mut publication.index.view, replacement)
    };
    drop(old);
    assert_eq!(table.maintenance_sample().base_files, 65537);
    let accepted = table.put(batch(vec![2])).await;
    table.close().await.unwrap();
    assert!(accepted.is_ok(), "file count rejected Put: {accepted:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_disable_during_build_abandons_owned_work() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let source = Arc::new(HeldCompactionSource {
        reader,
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
    let observer = table.request_compaction().unwrap();
    source.entered.acquire().await.unwrap().forget();
    compaction_flush_values(&table, vec![100]).await;
    assert!(
        super::super::compaction::lock(&table.inner)
            .unwrap()
            .has_candidate(),
        "flush must retain the active compaction plan"
    );
    table.set_compaction_enabled(false).unwrap();
    source.release.add_permits(config.compaction.max_inputs);
    assert!(matches!(observer.wait().await, Err(EngineError::Closed)));
    let state = table.checkpoint_sample();
    assert_eq!(state.phase, CheckpointPhase::Idle);
    assert_eq!(
        service.compaction_space.available_permits(),
        config.compaction.workers
    );
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation + 1
    );
    table.set_compaction_enabled(true).unwrap();
    assert!(table.maintenance_sample().compaction.enabled);
    compaction_flush_values(&table, vec![5]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_timer_skips_disjoint_full_files() {
    use crate::write::lanes::MaintenanceHost;

    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![10, 11]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    // Own the maintenance turns so the timer cannot race the first check.
    tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader,
        })
        .await
        .unwrap();
    let before = table.checkpoint_sample().builds;
    assert_eq!(table.maintenance_sample().compaction.checks, 0);
    for _ in 0..3 {
        table
            .inner
            .maintenance
            .lock()
            .unwrap()
            .rewind_compaction_timer_for_test(config.compaction.interval);
        maintenance::turn(&table.inner).await;
        tests::until(|| !table.maintenance_sample().compaction_active).await;
        let checked = table.maintenance_sample().compaction;
        assert_eq!(checked.checks, 0);
        assert_eq!(checked.lifecycle.no_candidate, 0);
        assert_eq!(checked.lifecycle.builds, 0);
        assert!(
            checked
                .lifecycle
                .selection_rejections()
                .all(|(_, n)| n == 0)
        );
        assert_eq!(table.checkpoint_sample().phase, CheckpointPhase::Idle);
    }
    table.inner.release_maintenance();
    assert_eq!(table.checkpoint_sample().builds, before);
    table.close().await.unwrap();
}

// A multi-thread runtime runs the close owner while the input remains held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_close_and_drop_join_actual_build() {
    for dropping in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::packing_config(&directory);
        config.compaction.enabled = true;
        config.compaction.fan_in = 2;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let source = Arc::new(HeldCompactionSource {
            reader,
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture { snapshot, files }),
                rows: source.clone(),
            })
            .await
            .unwrap();
        drop(table.request_compaction().unwrap());
        source.entered.acquire().await.unwrap().forget();
        if dropping {
            table.begin_drop("compaction-drop".into()).unwrap();
            table.commit_drop();
        }
        let closing = table.close();
        tokio::pin!(closing);
        assert!(futures_util::poll!(&mut closing).is_pending());
        tests::until(|| table.inner.closing.load(atomic::Ordering::Acquire)).await;
        assert!(table.inner.close_done.borrow().is_none());
        assert_eq!(
            service.compaction_space.available_permits(),
            config.compaction.workers - 1
        );
        source.release.add_permits(config.compaction.max_inputs);
        closing.await.unwrap();
        assert_eq!(
            service.compaction_space.available_permits(),
            config.compaction.workers
        );
        let work = super::super::compaction::work(&table.inner).unwrap();
        let work = work.lock().unwrap();
        assert!(work.is_idle());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_commit_defers_flush_and_queued_close_releases_ticket() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    reader.pk_reads.store(0, Ordering::Relaxed);
    table.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(
        reader.pk_reads.load(Ordering::Relaxed),
        0,
        "build must not read PK"
    );
    table.inner.publication_hooks.arm(CheckpointPhase::Upload);
    let publication = table.publish_checkpoint().unwrap();
    tests::until(|| {
        table
            .inner
            .publication_hooks
            .entered
            .load(atomic::Ordering::Acquire)
    })
    .await;
    let added = table.put(batch(vec![100])).await.unwrap();
    table.await_indexed(added.commit_point()).await.unwrap();
    let flush = table.request_checkpoint().unwrap();
    let waiting = flush.wait();
    tokio::pin!(waiting);
    assert!(
        futures_util::poll!(&mut waiting).is_pending(),
        "flush must not return a previous completion"
    );
    table.inner.publication_hooks.release.notify_one();
    publication.wait().await.unwrap();
    assert_eq!(
        time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("accepted deferred flush must resume without another caller action")
            .unwrap()
            .target,
        added.commit_point()
    );
    // Reserve the slot before publication can start an automatic build.
    let slot = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    assert_eq!(
        table.read_view().unwrap().checkpoint_csn(),
        added.commit_point().csn
    );
    compaction_flush_values(&table, vec![200, 201, 202, 203]).await;
    let queued = table.request_compaction().unwrap();
    tests::until(|| service.compaction_queue.lock().unwrap().ready_count() == 1).await;
    assert!(queued.completion.borrow().is_none());
    table.close().await.unwrap();
    assert!(matches!(queued.wait().await, Err(EngineError::Closed)));
    assert_eq!(service.compaction_space.available_permits(), 0);
    drop(slot);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_close_retains_failed_cleanup_debt() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_, table, _, reader) = setup(&config).await;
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
    let invalid = directory.path().join("not-a-directory");
    fs::write(&invalid, b"fixture").unwrap();
    let work = super::super::compaction::work(&table.inner).unwrap();
    let original = {
        let mut state = work.lock().unwrap();
        let owned = state.directory_mut().unwrap();
        mem::replace(&mut owned.path, invalid)
    };
    assert!(
        super::super::compaction::close_work(&table.inner)
            .await
            .is_err()
    );
    {
        let mut state = work.lock().unwrap();
        assert!(
            state.has_debt(),
            "failed cleanup must retain its reservation"
        );
        state.directory_mut().unwrap().path = original;
    }
    super::super::compaction::close_work(&table.inner)
        .await
        .unwrap();
    assert!(!work.lock().unwrap().has_debt());
    let totals = table.maintenance_sample().compaction.lifecycle;
    assert_eq!(totals.builds_completed, 1);
    assert_eq!(totals.publications, 0);
    assert_eq!(
        totals.terminal_rejections().collect::<Vec<_>>(),
        [("publication", "cancelled", 1)]
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_uploads_overlap_and_disable_drains_tickets() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    // Statistics now live in the shard. Opt in to Bloom so this fixture still
    // has three independent uploads: data, sparse boundaries, and Bloom.
    let (service, table, memory, reader) = fixtures::setup_with_layout(
        &config,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        crate::catalog::PhysicalLayoutSpec {
            bloom_keys: vec![1],
            ..Default::default()
        },
    )
    .await;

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
    let hold = UploadHold::new();
    *memory.upload_hold.lock().unwrap() = Some(hold.clone());
    let build = table.request_compaction().unwrap();
    time::timeout(Duration::from_secs(5), hold.entered.acquire_many(3))
        .await
        .expect("independent uploads must overlap")
        .unwrap()
        .forget();
    assert!(hold.peak.load(Ordering::Relaxed) >= 3);
    assert!(hold.peak.load(Ordering::Relaxed) <= COMPACTION_UPLOADS);
    table.set_compaction_enabled(false).unwrap();
    let waiting = build.wait();
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert_eq!(service.compaction_space.available_permits(), 0);
    *memory.upload_hold.lock().unwrap() = None;
    hold.release.add_permits(COMPACTION_UPLOADS);
    assert!(matches!(waiting.await, Err(EngineError::Closed)));
    assert_eq!(hold.active.load(Ordering::Relaxed), 0);
    assert_eq!(
        service.compaction_space.available_permits(),
        config.compaction.workers
    );
    assert!(
        !super::super::compaction::work(&table.inner)
            .unwrap()
            .lock()
            .unwrap()
            .ready()
    );
    assert_eq!(service.resources.used("file upload"), 0);
    let sample = table.maintenance_sample().compaction;
    assert!(sample.lifecycle.upload_requests >= 3);
    assert!(sample.lifecycle.failed_build_upload_bytes > 0);
    assert_eq!(
        sample.lifecycle.upload_attempt_bytes,
        sample.lifecycle.failed_build_upload_bytes
    );
    assert_eq!(sample.lifecycle.settled_io_bytes, sample.io_window_bytes);
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_prefetch_suspends_after_open_and_expires() {
    use crate::write::lanes::MaintenanceHost;
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::packing_config(&directory);
    cfg.compaction.enabled = true;
    cfg.compaction.fan_in = 2;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&cfg).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let rows = Arc::new(HeldCompactionSource {
        reader,
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: rows.clone(),
        })
        .await
        .unwrap();
    let job = table.request_compaction().unwrap();
    rows.entered.acquire_many(2).await.unwrap().forget();
    let demand = table.inner.service.pressure.waiting();
    rows.release.add_permits(2);
    let work = super::super::compaction::work(&table.inner).unwrap();
    while work.lock().unwrap().pauses() < 2 {
        tokio::task::yield_now().await;
    }
    assert_eq!(service.compaction_space.available_permits(), 0);
    assert_eq!(work.lock().unwrap().prefetches(), 0);
    tokio::time::advance(cfg.checkpoint.retry_round_timeout).await;
    assert!(matches!(
        job.wait().await,
        Err(EngineError::MaintenanceDeadline {
            phase: "compaction retention watchdog"
        })
    ));
    assert_eq!(service.compaction_space.available_permits(), 1);
    let sample = table.maintenance_sample().compaction;
    assert_eq!(sample.lifecycle.retention_watchdog, 1);
    assert_eq!(sample.lifecycle.builds_completed, 0);
    drop(demand);
    table.inner.release_maintenance();
    table.close().await.unwrap();
}
