//! Compaction output capacity against the per-history format caps.
use std::sync::Arc;

use super::measure_tests::LiveFiles;
use super::{FilesFixture, batch, fixture_files, setup};
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::domain::error::EngineError;
use crate::write::compaction::{self, Request};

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
/// not its worst-case reservation (`target_bytes` per allowed output plus upload attempts).
/// The window here holds one reservation and a half, so the second job is
/// admitted only when the first job settled at its actual bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_io_window_settles_actual_bytes() {
    io_window_jobs(Request::Explicit).await;
}

// On the current-thread executor both requests join before selection starts.
#[tokio::test]
async fn explicit_compaction_joins_recent_automatic_overlap() {
    io_window_jobs(Request::Automatic).await;
}

async fn io_window_jobs(second_check: Request) {
    use crate::write::lanes::MaintenanceHost;

    let directory = tempfile::tempdir().unwrap();
    let mut config = super::super::publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 3;
    config.compaction.target_rows = 256;
    config.checkpoint.rows_per_file = 64;
    config.checkpoint.max_files = 1024;
    let attempts = config.analytics_write.retry_attempts as u64 + 1;
    let reservation = config.compaction.target_bytes * 4 * (1 + attempts);
    config.compaction.io_budget_bytes_per_window = reservation * 3 / 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _memory, reader) = setup(&config).await;
    if second_check == Request::Automatic {
        crate::write::tests::until(|| table.inner.try_claim_maintenance()).await;
        table.inner.begin_maintenance_turn();
    }
    for job in 0..2i64 {
        // The worker permit blocks dispatch, but selection can still run.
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
        let automatic = if job == 1 && second_check == Request::Automatic {
            check_recent_overlap(&table, &config);
            Some(compaction::request(&table.inner, Request::Automatic).unwrap())
        } else {
            None
        };
        let ready = table.request_compaction().unwrap().wait().await.unwrap();
        if let Some(automatic) = automatic {
            assert_eq!(
                automatic.wait().await.unwrap().publication,
                ready.publication
            );
        }
        assert!(ready.compaction.is_some(), "job {job} must build");
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        let window = table.maintenance_sample().compaction.io_window_bytes;
        assert!(
            window < config.compaction.target_bytes,
            "job {job}: window {window} holds a reservation"
        );
    }
    if second_check == Request::Automatic {
        table.inner.release_maintenance();
    }
    table.close().await.unwrap();
}

fn check_recent_overlap(
    table: &super::super::WriteTable,
    config: &crate::common::config::KivoConfig,
) {
    use crate::checkpoint::compaction::select;
    use crate::directory::checkpoint::RelocationCost;

    let view = table.read_view().unwrap();
    let head = view.directories().unwrap();
    let catalog = compaction::lock(&table.inner)
        .unwrap()
        .active_catalog()
        .unwrap();
    assert_eq!(head.generation, catalog.generation.0);
    let used = table.maintenance_sample().compaction.io_window_bytes;
    let remaining = config.compaction.io_budget_bytes_per_window - used;
    let choose = |automatic| {
        let limits = select::Limits {
            automatic,
            io: Some((remaining, config.analytics_write.retry_attempts)),
            exact: RelocationCost::capture(head, false),
            canonical_target: config.compaction_canonical_target(),
            ..select::test_limits(&config.compaction, false)
        };
        select::choose_for_rewrite(
            &catalog,
            limits,
            config.compaction.fan_in,
            false,
            u64::MAX,
            table.inner.service.pressure.last_write().unwrap()
                + config.checkpoint.retry_round_timeout,
            |_| false,
        )
        .unwrap()
    };
    let selected = choose(true);
    let candidate = choose(false).candidate.unwrap();
    let charge = candidate.reservation(&config.compaction, config.analytics_write.retry_attempts);
    assert!(charge <= remaining);
    assert!(selected.deferred && selected.candidate.is_none());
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
                table.maintenance_sample().compaction.lifecycle.builds,
                u64::from(!full)
            );
            if full {
                assert!(result.compaction.is_none() && result.publication.is_none());
            } else {
                assert_eq!(result.compaction.unwrap().output_files, 1);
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
    for patch in [false, true] {
        advance_during_build(patch, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn m9_s1d_sole_encoder_two_outputs_survive_advancing_cut() {
    advance_during_build(true, true).await;
}

async fn advance_during_build(patch: bool, two_outputs: bool) {
    use std::time::Duration;

    use tokio::sync::Semaphore;

    use super::fixtures::HeldCompactionSource;
    use crate::write::lanes::MaintenanceHost;
    use crate::write::maintenance;
    use crate::write::tests::until;
    {
        let dir = tempfile::tempdir().unwrap();
        let mut c = super::super::publication_tests::packing_config(&dir);
        c.compaction.enabled = true;
        c.compaction.fan_in = 4;
        c.checkpoint.rows_per_file = 128;
        c.checkpoint.max_files = 1024;
        c.compaction.target_rows = if two_outputs { 128 } else { 256 };
        assert_eq!(c.analytics_write.jobs, 1);
        c.write.maintenance_bytes += c.compaction.memory_bytes;
        let (service, table, memory, reader) = setup(&c).await;
        // Keep the one-cell update sparse. A two-row file triggers dense
        // promotion, which needs a range reader absent in this isolated fixture.
        for start in [0, 128, 256, 384] {
            let ids = if two_outputs {
                (0..64).map(|i| i * 4 + start / 128).collect()
            } else {
                (start..start + 64).collect()
            };
            super::compaction_flush_values(&table, ids).await;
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
            let mut update = batch(vec![2]).records;
            update = arrow_array::RecordBatch::try_new(
                update.schema(),
                vec![
                    update.column(0).clone(),
                    Arc::new(arrow_array::StringArray::from(vec!["z-new-value"])),
                ],
            )
            .unwrap();
            table.update(crate::api::Update::new(update)).await.unwrap()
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
        // The cut has changed the persisted parent. Keep checkpoint demand
        // active without a FIFO waiter through both output encodes.
        let upload = two_outputs.then(|| service.pressure.checkpoint());
        let load = two_outputs.then(|| service.pressure.waiting());
        rows.release.add_permits(4);
        assert!(job.await.unwrap().compaction.is_some());
        drop((upload, load));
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
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        let sample = table.maintenance_sample().compaction;
        assert_eq!(sample.lifecycle.publications, 1);
        assert_eq!(sample.lifecycle.changed_patch, 0);
        assert_eq!(sample.lifecycle.changed_base, 0);
        table.request_maintenance().unwrap();
        maintenance::turn(&table.inner).await;
        assert_eq!(table.maintenance_sample().compaction.checks, sample.checks);
        assert_eq!(sample.lifecycle.builds_completed, 1);
        assert_eq!(sample.lifecycle.pk_sorts, 1);
        assert_eq!(sample.lifecycle.index_pause_count, 0);
        if two_outputs {
            assert_eq!(sample.lifecycle.output_files, 2);
            assert_eq!(sample.lifecycle.abandoned, 0);
            assert!(sample.lifecycle.pauses > 0);
            assert_eq!(service.resources.used("file encoding jobs"), 0);
        }
        if patch {
            let view = table.read_view().unwrap();
            let files = fixture_files(&reader, view.directories().unwrap().clone()).await;
            assert_eq!(
                files
                    .iter()
                    .filter(|file| file.patches().objects().next().is_some())
                    .count(),
                1
            );
            assert!(sample.lifecycle.rebased_rows > 0);
        }
        table.inner.release_maintenance();
        table.close().await.unwrap();
    }
}

#[tokio::test]
async fn automatic_selection_queues_while_another_table_holds_build_workspace() {
    use crate::write::lanes::MaintenanceHost;
    use crate::write::table_core::reserve_compaction_workspace;
    use crate::write::{WriteTable, tests};

    let directory = tempfile::tempdir().unwrap();
    let mut config = super::super::publication_tests::packing_config(&directory);
    config.compaction.enabled = true;
    config.compaction.workers = 1;
    config.compaction.fan_in = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _memory, reader) = setup(&config).await;
    for values in [vec![1, 2], vec![3, 4]] {
        super::compaction_flush_values(&table, values).await;
    }
    tests::until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(LiveFiles {
                reader: reader.clone(),
            }),
            rows: reader,
        })
        .await
        .unwrap();

    // Hold both resources of a build on the same service until selection settles.
    let builder = WriteTable::prepared(tests::definition("builder"), service.clone());
    let slot = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let workspace = reserve_compaction_workspace(&builder.inner).unwrap();
    let ticket = compaction::request(&table.inner, Request::Automatic).unwrap();
    let queued = || service.compaction_queue.lock().unwrap().ready_count() == 1;
    tests::until(|| queued() || ticket.completion.borrow().is_some()).await;
    let sample = table.maintenance_sample().compaction;
    let rejected = sample.lifecycle.terminal_rejections().collect::<Vec<_>>();
    assert!(
        queued(),
        "selection failed before dispatch: {:?}, rejections={rejected:?}",
        sample.failure
    );
    assert!(rejected.is_empty());
    assert_eq!(sample.checks, 1);
    assert_eq!(sample.lifecycle.builds, 0);
    assert_eq!(sample.lifecycle.workspace_budget, 0);
    drop(workspace);
    drop(slot);
    assert!(ticket.wait().await.unwrap().compaction.is_some());
    assert_eq!(table.maintenance_sample().compaction.lifecycle.builds, 1);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    table.inner.release_maintenance();
    table.close().await.unwrap();
    builder.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_dispatch_recaptures_checkpoint_and_expires_ready() {
    use crate::write::lanes::MaintenanceHost;
    use crate::write::tests::until;
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = super::super::publication_tests::packing_config(&directory);
    cfg.compaction.enabled = true;
    cfg.compaction.fan_in = 2;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (service, table, _memory, reader) = setup(&cfg).await;
    for values in [vec![1, 2], vec![3, 4]] {
        super::compaction_flush_values(&table, values).await;
    }
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(LiveFiles {
                reader: reader.clone(),
            }),
            rows: reader,
        })
        .await
        .unwrap();
    let queued = || {
        table
            .inner
            .service
            .compaction_queue
            .lock()
            .unwrap()
            .ready_count()
            == 1
    };
    let hold = || service.compaction_space.clone().acquire_owned();
    let slot = hold().await.unwrap();
    let ticket = table.request_compaction().unwrap();
    until(queued).await;
    let put = table.put(batch(vec![99])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    let token = table.request_maintenance().unwrap();
    assert_eq!(token, put.commit_point());
    drop(slot);
    assert!(ticket.wait().await.unwrap().compaction.is_none());
    assert_eq!(table.maintenance_sample().compaction.lifecycle.builds, 0);
    table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        table.publish_checkpoint().unwrap().wait().await.unwrap(),
        token
    );
    table.discard_local_checkpoint().await.unwrap();
    let slot = hold().await.unwrap();
    let ticket = table.request_compaction().unwrap();
    until(queued).await;
    super::compaction_flush_values(&table, vec![100]).await;
    let latest = table.read_view().unwrap().checkpoint_csn();
    drop(slot);
    let ready = ticket.wait().await.unwrap();
    assert!(ready.compaction.is_some());
    assert_eq!(ready.target.csn, latest);
    assert_eq!(ready.utilization.result_records, 0);
    let put = table.put(batch(vec![101])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    let drive = table.request_maintenance().unwrap();
    assert!(table.publish_checkpoint().is_err());
    assert!(table.maintenance_sample().compaction_active);
    table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        table.publish_checkpoint().unwrap().wait().await.unwrap(),
        drive
    );
    table.discard_local_checkpoint().await.unwrap();
    assert!(table.maintenance_sample().compaction_active);
    tokio::time::advance(cfg.checkpoint.retry_round_timeout).await;
    until(|| {
        service.compaction_space.available_permits() == 1
            && !table.maintenance_sample().compaction_active
    })
    .await;
    assert_eq!(
        table
            .maintenance_sample()
            .compaction
            .lifecycle
            .retention_watchdog,
        1
    );
    assert!(!table.maintenance_sample().compaction_active);
    table.inner.release_maintenance();
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_s10_same_c_rollover_keeps_waiter_and_rebinds_pk_parent() {
    rollover(None, 3).await;
}

#[tokio::test(start_paused = true)]
async fn m9_s10_global_layer_refusal() {
    rollover(
        Some(crate::directory::checkpoint::Rollover::Layers(None)),
        1,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn m9_s10_other_layer_refusal() {
    let victim = crate::common::identity::TableHistory {
        table_id: "victim".into(),
        history_id: "older".into(),
    };
    rollover(
        Some(crate::directory::checkpoint::Rollover::Layers(Some(victim))),
        1,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn m9_s10_recovery_limit() {
    rollover(Some(crate::directory::checkpoint::Rollover::Recovery), 1).await;
}

async fn rollover(mut fault: Option<crate::directory::checkpoint::Rollover>, rounds: u64) {
    use std::sync::atomic::Ordering;

    use crate::write::lanes::MaintenanceHost;
    use crate::write::tests::until;
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = super::super::publication_tests::packing_config(&directory);
    cfg.compaction.enabled = true;
    cfg.compaction.fan_in = 2;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (_, table, memory, reader) = setup(&cfg).await;
    for values in [vec![1, 2], vec![3, 4]] {
        super::compaction_flush_values(&table, values).await;
    }
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(LiveFiles {
                reader: reader.clone(),
            }),
            rows: reader,
        })
        .await
        .unwrap();
    let build = table.request_compaction().unwrap().wait().await.unwrap();
    let id = build.publication.unwrap();
    let before = table.read_view().unwrap();
    let start = before.directories().unwrap().generation;
    let work = crate::write::compaction::work(&table.inner).unwrap();
    let mut waiters = Vec::new();
    let hooks = &table.inner.publication_hooks;
    let control = work
        .lock()
        .unwrap()
        .directory_mut()
        .unwrap()
        .job()
        .unwrap()
        .clone();
    let deadline = control.deadline();
    let coordinator = &table.inner.service.exact_maintenance;
    let victim = match &fault {
        Some(crate::directory::checkpoint::Rollover::Layers(Some(id))) => {
            // Record both requests without starting a second maintenance loop.
            coordinator.register(id.clone(), &table.inner).unwrap();
            Some(id.clone())
        }
        _ => None,
    };
    for round in 1..=rounds {
        if fault.is_some() {
            *hooks.exact_fault.lock().unwrap() = fault.take();
        } else {
            table.request_exact_rewrite(table.identity()).unwrap();
        }
        let waiter = table.publish_checkpoint().unwrap();
        assert_eq!(waiter.publication_id, id);
        tokio::select! {
            _=async{while !work.lock().unwrap().ready(){tokio::task::yield_now().await;}}=>{},
            result=waiter.clone().wait()=>panic!("premature rollover result {result:?}"),
        }
        waiters.push(waiter);
        if let Some(id) = &victim {
            assert!(coordinator.requested(id).unwrap());
        }
        assert_eq!(hooks.physical_preparations.load(Ordering::Relaxed), 0);
        assert_eq!(hooks.physical_seals.load(Ordering::Relaxed), 0);
        assert!(
            table
                .inner
                .service
                .exact_maintenance
                .requested(table.identity())
                .unwrap()
        );
        assert_eq!(control.deadline(), deadline);
        assert_eq!(
            table.checkpoint_sample().phase,
            crate::api::CheckpointPhase::Idle
        );
        let life = table.maintenance_sample().compaction.lifecycle;
        assert_eq!((life.lane_exits, life.abandoned), (round, 0));
        assert_eq!(life.pk_sorts, 1);
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        let head = table.read_view().unwrap();
        assert_eq!(head.directories().unwrap().generation, start + round);
        assert_eq!(head.checkpoint_csn(), before.checkpoint_csn());
    }
    let final_waiter = table.publish_checkpoint().unwrap();
    let point = final_waiter.wait().await.unwrap();
    assert_eq!(hooks.physical_seals.load(Ordering::Relaxed), 1);
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        start + rounds + 1
    );
    for waiter in waiters {
        assert_eq!(waiter.wait().await.unwrap(), point);
    }
    let life = table.maintenance_sample().compaction.lifecycle;
    assert_eq!(
        (
            life.publications,
            life.index_pause_count,
            life.builds_completed
        ),
        (1, 0, 1)
    );
    {
        let objects = memory.objects.lock().unwrap();
        let deltas = objects
            .iter()
            .filter(|(key, _)| key.as_str().contains(&format!("/{id}/pk-delta-")))
            .collect::<Vec<_>>();
        assert_eq!(deltas.len(), 1);
        let delta = arrow_ipc::reader::FileReader::try_new(
            std::io::Cursor::new(deltas[0].1.bytes.as_slice()),
            None,
        )
        .unwrap();
        assert_eq!(
            delta.schema().metadata()["kivodb.parent_generation"],
            (start + rounds).to_string()
        );
    }
    table.inner.release_maintenance();
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m9_s1c_automatic_installs_under_uninterrupted_load() {
    use crate::write::lanes::MaintenanceHost;
    use crate::write::tests::until;
    let directory = tempfile::tempdir().unwrap();
    let mut cfg = super::super::publication_tests::packing_config(&directory);
    cfg.compaction.enabled = true;
    cfg.compaction.fan_in = 2;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (service, table, _memory, reader) = setup(&cfg).await;
    for values in [vec![1, 2], vec![3, 4]] {
        super::compaction_flush_values(&table, values).await;
    }
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(LiveFiles {
                reader: reader.clone(),
            }),
            rows: reader,
        })
        .await
        .unwrap();
    let load = service.pressure.waiting();
    let request = crate::write::compaction::request(
        &table.inner,
        crate::write::compaction::Request::Automatic,
    )
    .unwrap();
    let ready = request.wait().await.unwrap();
    assert!(
        ready.compaction.is_some(),
        "active foreground suppressed automatic compaction"
    );
    let job = crate::write::compaction::work(&table.inner)
        .unwrap()
        .lock()
        .unwrap()
        .directory_mut()
        .unwrap()
        .job()
        .unwrap()
        .clone();
    crate::write::maintenance::turn(&table.inner).await;
    until(|| table.maintenance_sample().compaction.lifecycle.publications == 1).await;
    let life = table.maintenance_sample().compaction.lifecycle;
    assert!(life.pauses > 0);
    assert_eq!(job.peak_compute(), 1);
    assert_eq!(
        (life.builds, life.abandoned, life.retention_watchdog),
        (1, 0, 0)
    );
    assert!(tokio::time::Instant::now() < job.deadline());
    drop(load);
    table.inner.release_maintenance();
    table.close().await.unwrap();
}
