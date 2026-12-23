//! Per-history compaction build execution, handoff, and Close cleanup.
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;
use tokio::task;

use super::super::checkpoint_state::CheckpointState;
use super::super::table_core::{Table, compaction_work, mark_service_failed};
use super::{finish_check, update};
use crate::checkpoint::compaction::AttemptStage;
use crate::domain::error::EngineError;
use crate::write::failed;
use crate::{checkpoint, common};

pub(super) fn complete_check(table: &Table, result: Result<(), EngineError>) {
    if finish_check(table, result.as_ref().err()).is_err() {
        mark_service_failed(&table.service);
    }
    let Ok(work) = compaction_work(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let Ok(mut state) = work.lock() else {
        mark_service_failed(&table.service);
        return;
    };
    state.finish_check(result);
}

pub(super) async fn turn(
    table: &Arc<Table>,
    input: checkpoint::build::Input,
    permit: OwnedSemaphorePermit,
    queue_us: u64,
) {
    if table
        .index_stopped
        .load(std::sync::atomic::Ordering::Acquire)
    {
        complete_check(table, Err(EngineError::Closed));
        return;
    }
    #[cfg(test)]
    table.service.executors.probe.record("compaction");
    let Ok(work) = compaction_work(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let ordinal = match super::compaction_lock(table) {
        Ok(state) => state.building_ordinal(),
        Err(error) => {
            complete_check(table, Err(error));
            return;
        }
    };
    let readers = {
        let Ok(mut state) = work.lock() else {
            mark_service_failed(&table.service);
            return;
        };
        state.start_build(ordinal)
    };
    let backend = match table.checkpoint.lock() {
        Ok(state) => match state.compaction_backend() {
            Ok(backend) => backend,
            Err(error) => {
                drop(state);
                complete_check(table, Err(error));
                return;
            }
        },
        Err(_) => {
            mark_service_failed(&table.service);
            complete_check(table, Err(failed()));
            return;
        }
    };
    let mut config = table.service.config.checkpoint.clone();
    config.memory_bytes = table.service.config.compaction.memory_bytes;
    config.temp_bytes = table.service.config.compaction.temp_bytes;
    config.max_files = table.service.config.compaction.max_output_files;
    config.rows_per_file = table.service.config.compaction.target_rows;
    config.max_object_bytes = table.service.config.compaction.target_bytes as usize;
    let directory = checkpoint::build::Directory::reserved(
        PathBuf::from(&config.directory).join(common::identity::fresh_id()),
        permit,
    );
    let mut stage = AttemptStage::Admission;
    let built = backend
        .compact(input, directory, config, readers, &mut stage)
        .await;
    if update(table, |state| {
        if let Ok(bundle) = &built {
            state.record_job(&bundle.report, queue_us);
        }
        state.finish_active(
            stage,
            built
                .as_ref()
                .map(|bundle| &bundle.report)
                .map_err(|failure| &failure.error),
            &table.service.config.compaction,
        )
    })
    .is_err()
    {
        mark_service_failed(&table.service);
    }
    if let Ok(mut maintenance) = table.maintenance.lock() {
        maintenance.serviced();
    }
    let Ok(mut state) = work.lock() else {
        mark_service_failed(&table.service);
        return;
    };
    if ordinal
        && built.as_ref().is_err_and(|failure| {
            matches!(failure.error, EngineError::CompactionNoBenefit)
                && failure.cleanup_failure.is_none()
        })
    {
        state.finish_check(Ok(()));
    } else {
        state.complete_build(built);
    }
    drop(state);
}

/// Only an idle publication lane may accept this proposal. A flush already in
/// Build or LocalReady keeps priority. The caller holds the checkpoint lock.
pub(in crate::write) fn handoff(
    table: &Table,
    checkpoint: &mut CheckpointState,
) -> Result<(), EngineError> {
    if !checkpoint.idle() {
        return Ok(());
    }
    let work = compaction_work(table)?;
    let mut state = work.lock().map_err(|_| failed())?;
    state.handoff_to(
        checkpoint,
        table.service.config.checkpoint.retry_round_timeout,
        &table.checkpoint_idle,
    );
    Ok(())
}

pub(in crate::write) async fn close_work(table: &Table) -> Result<(), EngineError> {
    let work = compaction_work(table)?;
    let mut idle = work.lock().map_err(|_| failed())?.subscribe_idle();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(checkpoint::worker_error)?;
    }
    let (bundle, debt) = work.lock().map_err(|_| failed())?.take_for_close();
    if bundle.is_some()
        && update(table, |state| {
            state.abandon_ready();
            Ok(())
        })
        .is_err()
    {
        mark_service_failed(&table.service);
    }
    let (outcome, debt) = task::spawn_blocking(move || {
        let mut directory = if let Some(bundle) = bundle {
            drop(bundle.proposal);
            Some(bundle.directory)
        } else {
            debt
        };
        let outcome = directory
            .as_mut()
            .map_or(Ok(()), |directory| directory.cleanup());
        let debt = if outcome.is_err() { directory } else { None };
        (outcome, debt)
    })
    .await
    .map_err(checkpoint::worker_error)?;
    work.lock().map_err(|_| failed())?.finish_close(debt);
    outcome
}
