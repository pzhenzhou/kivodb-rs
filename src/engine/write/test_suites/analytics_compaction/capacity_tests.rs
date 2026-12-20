//! Compaction output capacity against the per-history format caps.
use std::sync::Arc;

use super::measure_tests::LiveFiles;
use super::{FilesFixture, batch, fixture_files, setup};
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::domain::error::EngineError;

/// The compaction writer caps every object at `compaction.target_bytes`,
/// including index packs and control metadata, whose bounds are the format
/// caps of the history (16 MiB packs in the correctness profile). A target
/// below those caps cannot publish, so the check rejects it before any build
/// work, reports a capacity conflict, and uploads nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_target_below_artifact_caps_is_rejected_before_build() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.compaction.target_bytes = 512 << 10;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&config).await;
    for values in [vec![1, 2, 3], vec![2, 3, 4]] {
        let result = table.put(batch(values)).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 2);
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    let objects = memory.objects.lock().unwrap().len();
    let required = snapshot_artifacts(&table);
    match table.request_compaction().unwrap().wait().await {
        Err(EngineError::CheckpointCapacity {
            resource: "compaction target_bytes below format artifact caps",
            required: actual,
            limit,
        }) => assert_eq!((actual, limit), (required, 512 << 10)),
        Err(error) => panic!("unexpected error: {error}"),
        Ok(_) => panic!("a target below the artifact caps must not build"),
    }
    assert!(table.maintenance_sample().compaction.capacity_conflict);
    assert_eq!(memory.objects.lock().unwrap().len(), objects, "no upload");
    table.close().await.unwrap();
}

fn snapshot_artifacts(table: &super::super::WriteTable) -> u64 {
    let view = table.read_view().unwrap();
    view.directories()
        .unwrap()
        .format
        .limits()
        .max_artifact_bytes()
}

/// The rolling I/O window records what a published job read and uploaded,
/// not its worst-case reservation (`target_bytes` per input and attempt).
/// The window here holds one reservation and a half, so the second job is
/// admitted only when the first job settled at its actual bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_io_window_settles_actual_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 3;
    config.compaction.target_rows = 256;
    config.checkpoint.rows_per_file = 64;
    config.checkpoint.max_files = 1024;
    let attempts = config.analytics_write.retry_attempts as u64 + 1;
    let reservation = config.compaction.target_bytes * 3 * attempts;
    config.compaction.io_budget_bytes_per_window = reservation * 3 / 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _memory, reader) = setup(&config).await;
    for job in 0..2i64 {
        // Keep automatic compaction out of fixture construction. Release the
        // work permit before the job that exercises the real I/O budget.
        let fixture = service
            .compaction_space
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        // Three interleaved, equally sized files overlap completely.
        for offset in 0..3 {
            let values = (0..64).map(|row| job * 1000 + row * 3 + offset).collect();
            let result = table.put(batch(values)).await.unwrap();
            table.await_indexed(result.commit_point()).await.unwrap();
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
        if job == 0 {
            table
                .bind_analytics_compaction(Readers {
                    files: Arc::new(LiveFiles {
                        reader: reader.clone(),
                    }),
                    rows: reader.clone(),
                })
                .await
                .unwrap();
        }
        drop(fixture);
        let ready = table.request_compaction().unwrap().wait().await.unwrap();
        assert!(ready.compaction.is_some(), "job {job} must build");
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        let window = table.maintenance_sample().compaction.io_window_bytes;
        assert!(
            window < config.compaction.target_bytes,
            "job {job}: window {window} holds a reservation"
        );
    }
    table.close().await.unwrap();
}

// The current-thread executor cannot start the automatic check between the
// two synchronous requests. Both tickets must see the single explicit build.
#[tokio::test]
async fn explicit_compaction_joins_an_eligible_automatic_check() {
    joined_check(true).await;
}

#[tokio::test]
async fn m9_explicit_no_benefit_and_close() {
    joined_check(false).await;
}

async fn joined_check(eligible: bool) {
    use crate::write::compaction::{self, Request};
    use crate::write::lanes::MaintenanceHost;

    let directory = tempfile::tempdir().unwrap();
    let mut config = super::super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 3;
    config.compaction.deleted_percent = 100;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup(&config).await;
    super::compaction_flush_values(&table, (0..64).collect()).await;
    let update = table
        .update(crate::api::Update::new(batch(vec![1]).records))
        .await
        .unwrap();
    table.await_indexed(update.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();

    if eligible {
        for start in [64, 128] {
            super::compaction_flush_values(&table, (start..start + 64).collect()).await;
        }
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), if eligible { 3 } else { 1 });
    // The small override is below the automatic rewrite threshold.
    assert!(
        files[0]
            .patches()
            .packs()
            .find(|p| !p.dense())
            .unwrap()
            .source()
            .0
            .length()
            < files[0].data().data().length()
    );
    crate::write::tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader,
        })
        .await
        .unwrap();
    let automatic = compaction::request(&table.inner, Request::Automatic).unwrap();
    let explicit = table.request_compaction().unwrap();
    let ready = explicit.wait().await.unwrap();
    let joined = automatic.wait().await.unwrap();
    let sample = table.maintenance_sample().compaction;
    assert_eq!(ready.compaction.is_some(), eligible);
    assert_eq!(joined.publication, ready.publication);
    assert_eq!(sample.checks, 1);
    assert_eq!(sample.lifecycle.builds, u64::from(eligible));
    assert_eq!(sample.lifecycle.no_candidate, u64::from(!eligible));
    table.inner.release_maintenance();
    table.close().await.unwrap();
    assert!(table.request_compaction().is_err());
}
