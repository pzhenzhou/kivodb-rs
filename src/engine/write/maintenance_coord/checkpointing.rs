//! Checkpoint build execution, local cleanup, and build admission.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::OwnedSemaphorePermit;

use super::checkpoint_state::{CheckpointSample, Cleanup, EnqueueBuild, PendingCheckpointBuild};
use super::table_core::{
    Table, check_available, compaction_update, compaction_work, index_metadata_requested,
    mark_service_failed,
};
use crate::checkpoint;
use crate::domain::error::EngineError;
use crate::write::failed;

fn capture_build_input(table: &Table) -> Result<checkpoint::build::Input, EngineError> {
    let publication = table.publication.lock().map_err(|_| failed())?;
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

pub(super) fn request_build(
    table: &Arc<Table>,
    ordinary: bool,
) -> Result<PendingCheckpointBuild, EngineError> {
    let gate = table.gate.lock().map_err(|_| failed())?;
    check_available(table, &gate)?;
    let input = capture_build_input(table)?;
    let metadata_requested = index_metadata_requested(table, input.capture())?;
    let mut state = table.checkpoint.lock().map_err(|_| failed())?;
    let waiter = match state.enqueue_build(
        input,
        metadata_requested,
        table.service.config.checkpoint.retry_round_timeout,
        &table.checkpoint_idle,
    )? {
        EnqueueBuild::Existing(waiter) | EnqueueBuild::ImmediateNoop(waiter) => return Ok(waiter),
        EnqueueBuild::Queued(waiter) => waiter,
    };
    table
        .maintenance
        .lock()
        .map_err(|_| failed())?
        .record_checkpoint_queued(ordinary);
    drop(state);
    drop(gate);
    table.service.checkpoint_lane.request(table);
    Ok(waiter)
}

pub(super) fn sample(table: &Table) -> CheckpointSample {
    let publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let mut sample = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .sample();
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
        let gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        if gate.closed {
            return Err(EngineError::Closed);
        }
        match begin_cleanup(table) {
            Ok(directory) => {
                let owner = table.clone();
                Some(
                    owner
                        .service
                        .executors
                        .checkpoint
                        .clone()
                        .spawn(async move { finish_cleanup(&owner, directory).await }),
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
    loop {
        idle.borrow_and_update();
        if let Some(result) = table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cleanup_finished_result()
        {
            return result;
        }
        idle.changed().await.map_err(checkpoint::worker_error)?;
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
    let (backend, deadline) = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_build_started();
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
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .complete_build(&table.checkpoint_idle, built);
}

pub(super) async fn cleanup(table: &Arc<Table>) -> Result<(), EngineError> {
    let directory = begin_cleanup(table)?;
    finish_cleanup(table, directory).await
}

fn begin_cleanup(table: &Table) -> Result<Cleanup, EngineError> {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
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
        .map_err(|_| failed())?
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
        .unwrap_or_else(|e| e.into_inner())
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
        work.lock().map_err(|_| failed())?.settled();
    }
    if enqueue {
        table.service.checkpoint_lane.request(table);
    } else if outcome.is_ok() && !table.index_stopped.load(Ordering::Acquire) {
        let has_remaining = {
            let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
            p.index.view.checkpoint_csn() < p.index.view.indexed_csn()
        };
        let parked = compaction_work(table)?
            .lock()
            .map_err(|_| failed())?
            .ready();
        if has_remaining || parked {
            table.service.maintenance_lane.request(table);
        }
    }
    table.service.checkpoint_lane.kick();
    outcome
}
