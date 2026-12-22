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
    let mut config = super::super::publication_tests::packing_config(&directory);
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
    let mut config = super::super::publication_tests::packing_config(&directory);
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

#[tokio::test]
async fn m9_writer_limit_and_premature_flush() {
    use crate::write::lanes::MaintenanceHost;
    for rows in [64, 128] {
        for full in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let mut config = super::super::publication_tests::packing_config(&directory);
            config.compaction.enabled = true;
            config.compaction.target_rows = 2 * rows;
            config.checkpoint.rows_per_file = rows;
            config.checkpoint.max_files = 1024;
            config.write.maintenance_bytes += config.compaction.memory_bytes;
            let (_service, table, _memory, reader) = setup(&config).await;
            let count = if full { rows } else { rows / 2 };
            for i in 0..4 {
                let start = (i * rows) as i64;
                super::compaction_flush_values(&table, (start..start + count as i64).collect())
                    .await;
            }
            crate::write::tests::until(|| table.inner.try_claim_maintenance()).await;
            table.inner.begin_maintenance_turn();
            table
                .bind_analytics_compaction(Readers {
                    files: Arc::new(LiveFiles {
                        reader: reader.clone(),
                    }),
                    rows: reader.clone(),
                })
                .await
                .unwrap();
            let result = table.request_compaction().unwrap().wait().await.unwrap();
            assert_eq!(
                result.compaction.is_some(),
                !full,
                "rows={rows} full={full}"
            );
            if !full {
                table.publish_checkpoint().unwrap().wait().await.unwrap();
                table.discard_local_checkpoint().await.unwrap();
            }
            let snapshot = table.read_view().unwrap().directories().unwrap().clone();
            let files = fixture_files(&reader, snapshot).await;
            assert_eq!(files.len(), if full { 4 } else { 1 });
            assert_eq!(
                files.iter().map(|f| f.data().row_count()).sum::<u64>(),
                4 * count as u64
            );
            let sample = table.maintenance_sample().compaction;
            let mut jobs = sample.lifecycle.jobs();
            assert_eq!(jobs.len(), usize::from(!full));
            if let Some(job) = jobs.next_back() {
                assert_eq!(job.reason, "SmallFiles");
                assert_eq!(job.input_rows, job.output_rows);
                assert!(
                    job.installed
                        && job.upload_attempt_bytes[0] > 0
                        && job.upload_attempt_bytes[5] > 0
                );
                eprintln!("M9 job {job:?}");
            }
            let cost = table.checkpoint_sample();
            assert_eq!(
                cost.attempts_by_class.iter().sum::<u64>(),
                cost.upload_attempt_bytes
            );
            eprintln!(
                "M9 rows={rows} full={full} attempts={:?}",
                cost.attempts_by_class
            );
            table.inner.release_maintenance();
            table.close().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_drain_advances_during_construction_and_revalidates_parked_work() {
    use std::time::Duration;

    use tokio::sync::Semaphore;

    use super::fixtures::HeldCompactionSource;
    use crate::write::lanes::MaintenanceHost;
    use crate::write::maintenance;
    use crate::write::tests::until;
    for patch in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = super::super::publication_tests::packing_config(&dir);
        c.compaction.enabled = true;
        c.compaction.fan_in = 4;
        c.checkpoint.rows_per_file = 128;
        c.checkpoint.max_files = 1024;
        c.compaction.target_rows = 256;
        c.write.maintenance_bytes += c.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&c).await;
        // Keep the one-cell update sparse. A two-row file triggers dense
        // promotion, which needs a range reader absent in this isolated fixture.
        for start in [0, 128, 256, 384] {
            super::compaction_flush_values(&table, (start..start + 64).collect()).await;
        }
        until(|| table.inner.try_claim_maintenance()).await;
        table.inner.begin_maintenance_turn();
        let rows = Arc::new(HeldCompactionSource {
            reader: reader.clone(),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(LiveFiles {
                    reader: reader.clone(),
                }),
                rows: rows.clone(),
            })
            .await
            .unwrap();
        let job = table.request_compaction().unwrap().wait();
        tokio::pin!(job);
        tokio::select! {
            r = tokio::time::timeout(Duration::from_secs(5), rows.entered.acquire_many(4)) => {
                r.unwrap().unwrap().forget();
            }
            result = &mut job => panic!("unexpected completion {result:?}"),
        }
        let committed = if patch {
            table
                .update(crate::api::Update::new(batch(vec![2]).records))
                .await
                .unwrap()
        } else {
            table.put(batch(vec![500])).await.unwrap()
        };
        let point = committed.commit_point();
        table.await_indexed(point.clone()).await.unwrap();
        assert_eq!(table.request_maintenance().unwrap(), point);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                maintenance::turn(&table.inner).await;
                if table.read_view().unwrap().checkpoint_csn() == point.csn
                    && table.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Drain stalled with all inputs held. patch={patch} phase={:?} failure={:?}",
                table.checkpoint_sample().phase,
                table.maintenance_sample().failure
            )
        });
        assert!(table.maintenance_sample().compaction_active);
        memory.attempts.lock().unwrap().clear();
        rows.release.add_permits(4);
        assert!(job.await.unwrap().compaction.is_some());
        tokio::time::timeout(Duration::from_secs(10), async {
            while table.maintenance_sample().compaction_active {
                table.request_maintenance().unwrap();
                maintenance::turn(&table.inner).await;
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "parked work at equal C, Q and I patch={patch} phase={:?} failure={:?}",
                table.checkpoint_sample().phase,
                table.maintenance_sample().failure
            )
        });
        assert_eq!(memory.attempts.lock().unwrap().len(), usize::from(!patch));
        let sample = table.maintenance_sample().compaction;
        assert_eq!(sample.lifecycle.publications, u64::from(!patch));
        table.request_maintenance().unwrap();
        maintenance::turn(&table.inner).await;
        assert_eq!(table.maintenance_sample().compaction.checks, sample.checks);
        if patch {
            // The patch invalidated the parked rewrite. The same four files
            // must still be eligible when the next build reads the new patch.
            rows.release.add_permits(4);
            let retry = table.request_compaction().unwrap().wait().await.unwrap();
            assert!(
                retry.compaction.is_some(),
                "patch-only checkpoint suppressed retry: {:?}",
                table.maintenance_sample().compaction
            );
            assert_eq!(sample.no_benefit_entries, 0);
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(
                table.maintenance_sample().compaction.lifecycle.publications,
                1
            );
        }
        table.inner.release_maintenance();
        table.close().await.unwrap();
    }
}
