//! Checkpoint build execution, local cleanup, and build admission.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::OwnedSemaphorePermit;

use super::checkpoint_state::{CheckpointSample, Cleanup, EnqueueBuild, PendingCheckpointBuild};
use super::table_core::{
    Table, check_available, compaction_update, compaction_work, index_metadata_requested,
    mark_service_failed, poisoned,
};
use crate::checkpoint;
use crate::domain::error::EngineError;
use crate::write::failed;

fn capture_build_input(table: &Table) -> Result<checkpoint::build::Input, EngineError> {
    let publication = table.publication.lock().map_err(|_| poisoned(table))?;
    let view = &publication.index.view;
    let c = view.checkpoint_csn();
    let q = view.indexed_csn();
    let cp_cfg = &table.service.config.checkpoint;
    let uncheckpointed_bytes = publication
        .index
        .indexed_raw_bytes
        .saturating_sub(publication.index.checkpoint_raw_bytes);
    let uncheckpointed_rows =
        publication.runs.prefix_mutations(q) - publication.runs.prefix_mutations(c);
    let exceeds_single_batch =
        uncheckpointed_bytes > cp_cfg.batch_bytes || uncheckpointed_rows > cp_cfg.batch_rows;
    let retry = publication
        .index
        .retry_cut
        .map(|(end, _)| end)
        .filter(|&end| end > c);
    let anchor = publication
        .index
        .anchors
        .front()
        .filter(|_| exceeds_single_batch)
        .map(|a| a.indexed_csn);
    if let Some(end) = retry.or(anchor).filter(|&end| end > c && end < q) {
        let tail = publication
            .runs
            .pin(table.definition.identity().clone(), c, end)?;
        let bounded = Arc::new(crate::visibility::ReadView {
            protection: view.protection.clone(),
            reader: None,
            schema: view.schema.clone(),
            history_format: view.history_format.clone(),
            base: view.base.clone(),
            directories: view.directories.clone(),
            view_generation: view.view_generation,
            indexed_csn: end,
            roots: Arc::default(),
            tail,
        });
        return Ok(checkpoint::build::Input::HistoricalCut(bounded));
    }
    Ok(checkpoint::build::Input::IndexedView(view.clone()))
}

pub(super) enum BuildIntent {
    Normal,
    Credit,
}

pub(super) fn request_build(
    table: &Arc<Table>,
    intent: BuildIntent,
) -> Result<PendingCheckpointBuild, EngineError> {
    let gate = table.gate.lock().map_err(|_| poisoned(table))?;
    check_available(table, &gate)?;
    let input = capture_build_input(table)?;
    let metadata_requested = index_metadata_requested(table, input.capture())?;
    let mut state = table.checkpoint.lock().map_err(|_| poisoned(table))?;
    let waiter = match state.enqueue_build(
        input,
        metadata_requested,
        table.service.config.checkpoint.retry_round_timeout,
        &table.checkpoint_idle,
    )? {
        EnqueueBuild::Existing(waiter) | EnqueueBuild::ImmediateNoop(waiter) => return Ok(waiter),
        EnqueueBuild::Queued(waiter) => waiter,
    };
    if matches!(intent, BuildIntent::Credit) {
        state.mark_credit_cut();
    }
    drop(state);
    drop(gate);
    table.service.checkpoint_lane.request(table);
    Ok(waiter)
}

pub(super) fn sample(table: &Table) -> CheckpointSample {
    let unavailable = || {
        let mut sample = super::checkpoint_state::CheckpointState::default().sample();
        sample.failure = Some(poisoned(table));
        sample
    };
    let Ok(publication) = table.publication.lock() else {
        return unavailable();
    };
    let mut sample = match table.checkpoint.lock() {
        Ok(state) => state.sample(),
        Err(_) => return unavailable(),
    };
    sample.pause_age = publication
        .index
        .pause
        .as_ref()
        .map(|p| p.started_at.elapsed());
    drop(publication);
    table.checkpoint_timings.apply(&mut sample);
    sample
}

/// Discard only a completed local proposal. A failed cleanup keeps its
/// reservation and visible debt. This never permits WAL reclamation.
pub(super) async fn discard_local(table: &Arc<Table>) -> Result<(), EngineError> {
    let mut idle = table.checkpoint_idle.subscribe();
    let task = {
        let gate = table.gate.lock().map_err(|_| poisoned(table))?;
        gate.check_lifecycle()?;
        match begin_cleanup(table) {
            Ok(directory) => {
                let owner = table.clone();
                let task = table.checkpoint_task();
                Some(
                    owner
                        .service
                        .executors
                        .checkpoint
                        .clone()
                        .spawn(async move {
                            let _task = task;
                            finish_cleanup(&owner, directory).await
                        }),
                )
            }
            Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup in progress",
            }) => None,
            Err(e) => return Err(e),
        }
    };
    if let Some(task) = task {
        return task.await.map_err(checkpoint::worker_error)?;
    }
    let mut health = table.service.health.subscribe();
    loop {
        idle.borrow_and_update();
        if let Some(result) = table
            .checkpoint
            .lock()
            .map_err(|_| poisoned(table))?
            .cleanup_finished_result()
        {
            return result;
        }
        if table.service.health.is_failed() {
            return Err(failed());
        }
        tokio::select! {
            result = idle.changed() => result.map_err(checkpoint::worker_error)?,
            result = health.changed() => result.map_err(checkpoint::worker_error)?,
        }
    }
}

pub(super) async fn turn(
    table: &Arc<Table>,
    input: checkpoint::build::Input,
    permit: OwnedSemaphorePermit,
) {
    #[cfg(test)]
    table.service.executors.probe.record("checkpoint");
    let config = table.service.config.checkpoint.clone();
    let cpu = table
        .service
        .checkpoint_cpu
        .clone()
        .acquire_owned()
        .await
        .expect("checkpoint CPU pool open");
    let (backend, deadline) = match table.checkpoint.lock() {
        Ok(mut state) => state.record_build_started(),
        Err(_) => return mark_service_failed(&table.service),
    };
    let directory = checkpoint::build::Directory::reserved(
        std::path::PathBuf::from(&config.directory).join(crate::common::identity::fresh_id()),
        permit,
    );
    #[cfg(test)]
    {
        let hooks = table.clone();
        tokio::task::spawn_blocking(move || hooks.checkpoint_hooks.enter())
            .await
            .expect("checkpoint test hook");
    }
    drop(cpu);
    let built = backend.build(input, directory, config, deadline).await;
    let credit_ready = {
        let Ok(mut state) = table.checkpoint.lock() else {
            return mark_service_failed(&table.service);
        };
        state.complete_build(&table.checkpoint_idle, built);
        state.credit_ready()
    };
    if credit_ready {
        table.service.maintenance_lane.request(table);
    }
}

pub(super) async fn cleanup(table: &Arc<Table>) -> Result<(), EngineError> {
    let directory = begin_cleanup(table)?;
    finish_cleanup(table, directory).await
}

fn begin_cleanup(table: &Table) -> Result<Cleanup, EngineError> {
    table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .begin_cleanup(table.definition.identity(), &table.checkpoint_idle)
}

pub(super) async fn finish_cleanup(
    table: &Arc<Table>,
    cleanup: Cleanup,
) -> Result<(), EngineError> {
    let compacting = cleanup.compacting();
    let cleanup_bytes = match &cleanup {
        Cleanup::Empty => 0,
        Cleanup::Directory(d) | Cleanup::Bundle { directory: d, .. } => d.bytes,
    };
    #[cfg(test)]
    let hooks = table.clone();
    let result = tokio::task::spawn_blocking(move || {
        #[cfg(test)]
        hooks.cleanup_hooks.enter();
        let mut directory = match cleanup {
            Cleanup::Empty => None,
            Cleanup::Directory(directory) => Some(directory),
            Cleanup::Bundle {
                directory,
                proposal,
            } => {
                drop(proposal);
                Some(directory)
            }
        };
        let outcome = directory.as_mut().map_or(Ok(()), |d| d.cleanup());
        (outcome, directory)
    })
    .await;
    let recapture = table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .has_deferred();
    let recaptured = if compacting || recapture {
        Some(capture_build_input(table)?)
    } else {
        None
    };
    let mut debt = None;
    let outcome = match result {
        Ok((outcome, directory)) => {
            if outcome.is_err() {
                debt = directory;
            }
            outcome
        }
        Err(e) => {
            mark_service_failed(&table.service);
            Err(checkpoint::worker_error(e))
        }
    };
    let enqueue = table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .complete_cleanup(
            &table.checkpoint_idle,
            &outcome,
            debt,
            cleanup_bytes,
            compacting,
            table.index_stopped.load(Ordering::Acquire),
            recaptured,
            table.service.config.checkpoint.retry_round_timeout,
        );
    if compacting && outcome.is_ok() {
        compaction_update(table, |state| {
            state.settle(&table.service.config.compaction)
        })?;
        let work = compaction_work(table)?;
        work.lock().map_err(|_| poisoned(table))?.settled();
    }
    if enqueue {
        table.service.checkpoint_lane.request(table);
    } else if outcome.is_ok() && !table.index_stopped.load(Ordering::Acquire) {
        let has_remaining = {
            let p = table.publication.lock().map_err(|_| poisoned(table))?;
            p.index.view.checkpoint_csn() < p.index.view.indexed_csn()
        };
        let parked = compaction_work(table)?
            .lock()
            .map_err(|_| poisoned(table))?
            .ready();
        if has_remaining || parked {
            table.service.maintenance_lane.request(table);
        }
    }
    table.service.checkpoint_lane.kick();
    outcome
}
