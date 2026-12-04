//! Checkpoint build execution, local cleanup, and build admission.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::OwnedSemaphorePermit;

use super::checkpoint_state::{CheckpointSample, CheckpointTicket, Cleanup, EnqueueBuild};
use super::table_core::{
    Table, check_available, compaction_update, compaction_work, failed, index_metadata_requested,
    mark_service_failed,
};
use crate::checkpoint;
use crate::domain::error::EngineError;

fn capture_build_input(table: &Table) -> Result<checkpoint::build::Input, EngineError> {
    let publication = table.publication.lock().map_err(|_| failed())?;
    let view = &publication.index.view;
    let c = view.checkpoint();
    let q = view.queryable();
    let cp_cfg = &table.service.config.checkpoint;
    let uncheckpointed_bytes = publication
        .index
        .queryable_raw_bytes
        .saturating_sub(publication.index.checkpoint_raw_bytes);
    let uncheckpointed_rows = view.roots.primary().len() as u64;
    let exceeds_single_batch =
        uncheckpointed_bytes > cp_cfg.batch_bytes || uncheckpointed_rows > cp_cfg.batch_rows;
    if exceeds_single_batch
        && let Some(anchor) = publication.index.anchors.front()
        && anchor.queryable > c
        && anchor.queryable < q
    {
        let tail =
            publication
                .runs
                .pin(table.definition.identity().clone(), c, anchor.queryable)?;
        let bounded = Arc::new(crate::visibility::ReadView {
            protection: view.protection.clone(),
            reader: None,
            schema: view.schema.clone(),
            history_format: view.history_format.clone(),
            base: view.base.clone(),
            directories: view.directories.clone(),
            epoch: view.epoch,
            queryable: anchor.queryable,
            roots: anchor.roots.clone(),
            tail,
        });
        let needs_overlay = anchor.overlay_checkpoint != c && view.directories.is_some();
        return Ok(checkpoint::build::Input {
            view: bounded,
            needs_overlay,
        });
    }
    Ok(checkpoint::build::Input::new(view.clone()))
}

pub(super) fn request_build(
    table: &Arc<Table>,
    ordinary: bool,
) -> Result<CheckpointTicket, EngineError> {
    let gate = table.gate.lock().map_err(|_| failed())?;
    check_available(table, &gate)?;
    let input = capture_build_input(table)?;
    let metadata_requested = index_metadata_requested(table, &input.view)?;
    let mut state = table.checkpoint.lock().map_err(|_| failed())?;
    let ticket = match state.enqueue_build(
        input,
        metadata_requested,
        table.service.config.checkpoint.retry_round_timeout,
        &table.checkpoint_idle,
    )? {
        EnqueueBuild::Existing(ticket) | EnqueueBuild::ImmediateNoop(ticket) => return Ok(ticket),
        EnqueueBuild::Queued(ticket) => ticket,
    };
    table
        .maintenance
        .lock()
        .map_err(|_| failed())?
        .record_checkpoint_queued(ordinary);
    drop(state);
    drop(gate);
    table.service.checkpoint_lane.request(table);
    Ok(ticket)
}

pub(super) fn sample(table: &Table) -> CheckpointSample {
    let mut sample = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .sample();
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
    mut input: checkpoint::build::Input,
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
    let mut directory = checkpoint::build::Directory::reserved(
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
    if input.needs_overlay
        && let Some(directories) = input.view.directories().cloned()
    {
        let resolved = {
            let _timer = crate::common::metrics::ElapsedMicros::start(
                &table.checkpoint_timings.overlay_rebase_us,
            );
            async {
                let workspace = Arc::new(
                    tokio::time::timeout_at(
                        deadline,
                        table
                            .service
                            .handoff_workspace
                            .borrow(table.service.config.write.index_workspace_bytes),
                    )
                    .await
                    .map_err(|_| EngineError::MaintenanceDeadline {
                        phase: "checkpoint anchor overlay",
                    })??,
                );
                let prior = crate::visibility::ReadView {
                    protection: input.view.protection.clone(),
                    reader: None,
                    schema: input.view.schema.clone(),
                    history_format: input.view.history_format.clone(),
                    base: input.view.base.clone(),
                    directories: Some(directories.clone()),
                    epoch: input.view.epoch,
                    queryable: input.view.checkpoint(),
                    roots: Arc::new(crate::index::IndexSnapshot::empty(&table.definition)),
                    tail: input.view.tail.clone(),
                };
                let built = crate::index::snapshot::Built::from_rebased(
                    (*input.view.roots).clone(),
                    input.view.queryable(),
                );
                super::indexing::resolve_base(
                    table,
                    &prior,
                    directories,
                    built,
                    workspace,
                    deadline.into_std(),
                )
                .await
            }
            .await
        };
        match resolved {
            Ok(resolved) => {
                let mut view = (*input.view).clone();
                view.roots = Arc::new(resolved.roots);
                input.view = Arc::new(view);
                input.needs_overlay = false;
            }
            Err(error) => {
                let cleanup_failure = directory.blocking(|d| d.cleanup()).await.err();
                let failure = checkpoint::build::Failure {
                    error,
                    debt: cleanup_failure.as_ref().map(|_| directory),
                    cleanup_failure,
                    utilization: checkpoint::Utilization::default(),
                };
                table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .complete_build(&table.checkpoint_idle, Err(failure));
                return;
            }
        }
    }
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
    let Cleanup {
        mut directory,
        proposal,
        compacting,
    } = cleanup;
    let cleanup_bytes = directory.as_ref().map_or(0, |d| d.bytes);
    #[cfg(test)]
    let hooks = table.clone();
    let result = tokio::task::spawn_blocking(move || {
        #[cfg(test)]
        hooks.cleanup_hooks.enter();
        drop(proposal);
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
            p.index.view.checkpoint() < p.index.view.queryable()
        };
        if has_remaining {
            table.service.maintenance_lane.request(table);
        }
    }
    table.service.checkpoint_lane.kick();
    outcome
}
