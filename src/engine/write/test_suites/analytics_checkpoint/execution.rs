//! One occupied background worker must not stop accepted foreground work.
use std::collections::BTreeMap;
use std::sync::mpsc;
use std::thread;

use tokio::sync::oneshot;

use super::super::publication_tests;
use super::fixtures::{self, FilesFixture, compaction_flush_values, fixture_files};
use super::*;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::runtime::RuntimeSet;
use crate::runtime::probe::Hold;
use crate::wal::WalStorage;

// The caller has one worker. Each owned background runtime also has one worker.
#[tokio::test]
async fn owned_runtimes_isolate_compaction_from_put_and_index() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::packing_config(&directory);
    config.threads.total = 5;
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let runtimes = RuntimeSet::new(&config).unwrap();
    let executors = runtimes.clone_executors();
    let mut workers = BTreeMap::new();
    for (job, handle) in [
        ("prepare", &executors.write),
        ("index", &executors.index),
        ("checkpoint", &executors.checkpoint),
        ("compaction", &executors.maintenance),
    ] {
        let worker = handle
            .spawn(async { thread::current().id() })
            .await
            .unwrap();
        workers.insert(job, worker);
    }
    let (service, table, _objects, reader) = fixtures::setup_with_executors(
        &config,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        Default::default(),
        executors.clone(),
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
    let (entered, entry) = oneshot::channel();
    let (release, released) = mpsc::channel();
    *executors.probe.compaction.lock().unwrap() = Some(Hold {
        entered,
        release: released,
    });
    let compaction = table.request_compaction().unwrap();
    entry.await.unwrap();
    let committed = table.put(batch(vec![100])).await.unwrap();
    table.await_indexed(committed.commit_point()).await.unwrap();
    assert!(matches!(release.send(()), Ok(())));
    compaction.wait().await.unwrap();
    for (job, expected) in [
        ("prepare", "kivodb-write"),
        ("index", "kivodb-index"),
        ("checkpoint", "kivodb-checkpoint"),
        ("compaction", "kivodb-maintenance"),
    ] {
        assert_eq!(
            executors.probe.names.lock().unwrap().get(job).unwrap(),
            expected
        );
        assert_ne!(thread::current().name(), Some(expected));
        assert_eq!(
            executors.probe.threads.lock().unwrap().get(job),
            workers.get(job),
            "{job} must run on its async worker, not a same-named blocking thread",
        );
    }
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
    let store = service.store.clone();
    executors
        .write
        .spawn_blocking(move || store.close())
        .await
        .unwrap()
        .unwrap();
    let (finished, finish) = oneshot::channel();
    runtimes
        .shutdown(move || {
            let _ = finished.send(());
        })
        .unwrap();
    finish.await.unwrap();
    assert!(
        executors
            .maintenance
            .spawn(async {})
            .await
            .unwrap_err()
            .is_cancelled()
    );
}
