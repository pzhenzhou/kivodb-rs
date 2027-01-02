//! Per-history compaction build execution, handoff, and Close cleanup.
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;
use tokio::task;

use super::super::checkpoint_state::CheckpointState;
use super::super::table_core::{Table, compaction_work, mark_service_failed};
use super::{Outcome, finish_check, update};
use crate::checkpoint::compaction::AttemptStage;
use crate::domain::error::EngineError;
use crate::write::failed;
use crate::{checkpoint, common};

pub(in crate::write) fn preempt_compaction(table: &Table) -> Result<bool, EngineError> {
    let cfg = &table.service.config.checkpoint;
    let (c, q, bytes, rows) = super::super::table_core::checkpoint_debt(table)?;
    let pressure = super::super::table_core::checkpoint_pressure(table)?;
    Ok(cfg.publish
        && c < q
        && table
            .maintenance
            .lock()
            .map_err(|_| failed())?
            .checkpoint_priority(c, pressure.backlog || pressure.credit, bytes, rows, cfg))
}

pub(super) fn complete_check(table: &Table, result: Result<Outcome, EngineError>) {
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
    state.finish_selection(result);
}

pub(super) async fn turn(
    table: &Arc<Table>,
    input: checkpoint::build::Input,
    permit: OwnedSemaphorePermit,
    queue_us: u64,
    control: Arc<crate::resources::pressure::Job>,
    automatic: bool,
) {
    if table
        .index_stopped
        .load(std::sync::atomic::Ordering::Acquire)
        || super::super::table_core::check_compaction_enabled(table).is_err()
    {
        complete_check(table, Err(EngineError::Closed));
        return;
    }
    match preempt_compaction(table) {
        Ok(false) => {}
        result => {
            complete_check(table, result.map(|_| Outcome::Deferred));
            table.service.maintenance_lane.request(table);
            return;
        }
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
    let space = match table
        .service
        .maintenance_volume
        .as_ref()
        .map(|v| v.reserve(config.temp_bytes))
        .transpose()
    {
        Ok(space) => space,
        Err(error) => {
            complete_check(table, Err(error));
            return;
        }
    };
    let directory = checkpoint::build::Directory::reserved(
        PathBuf::from(&config.directory).join(common::identity::fresh_id()),
        permit,
    )
    .with_space(space)
    .with_job(control.clone());
    let mut stage = AttemptStage::Admission;
    let built = control
        .run(backend.compact(input, directory, config, readers, &mut stage))
        .await;
    if update(table, |state| {
        state.record_steps(control.counts(), control.encoder_yields());
        if let Ok(bundle) = &built {
            state.record_job(&bundle.report, queue_us);
            if let Some(id) = &bundle.report.publication {
                state.record_uploads(Some(id), &bundle.proposal.stats());
            }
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
    let handoff = control.ready_watcher();
    let ready = {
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
        state.ready()
    };
    if automatic {
        table.service.maintenance_lane.request(table);
    }
    if !ready {
        return;
    }
    watch_ready(table, control, handoff).await;
}
async fn watch_ready(
    table: &Arc<Table>,
    control: Arc<crate::resources::pressure::Job>,
    mut handoff: tokio::sync::watch::Receiver<()>,
) {
    let error = tokio::select! {
        _=handoff.changed()=>return,
        e=control.stopped()=>e,
    };
    let Ok(work) = compaction_work(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let bundle = match work.lock() {
        Ok(mut state) => state.expire(&control),
        Err(_) => {
            mark_service_failed(&table.service);
            return;
        }
    };
    if let Some(bundle) = bundle {
        if let Some(sender) = &bundle.waiter {
            sender.send_replace(Some(Err(error.clone())));
        }
        if update(table, |state| {
            state.finish_active(
                AttemptStage::Publication,
                Err(&error),
                &table.service.config.compaction,
            )
        })
        .is_err()
        {
            mark_service_failed(&table.service);
        }
        if cleanup(table, Some(bundle), None).await.is_err() {
            // The directory still owns its worker slot. Close retries the debt.
            table.service.maintenance_lane.request(table);
        }
    }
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
    let (bundle, debt) = loop {
        {
            let mut state = work.lock().map_err(|_| failed())?;
            if *idle.borrow_and_update() {
                break state.take_for_close();
            }
        }
        idle.changed().await.map_err(checkpoint::worker_error)?;
    };
    if let Some(sender) = bundle.as_ref().and_then(|b| b.waiter.as_ref()) {
        sender.send_replace(Some(Err(EngineError::Closed)));
    }
    if bundle.is_some()
        && update(table, |state| {
            state.settle(&table.service.config.compaction)
        })
        .is_err()
    {
        mark_service_failed(&table.service);
    }
    cleanup(table, bundle, debt).await
}

async fn cleanup(
    table: &Table,
    bundle: Option<crate::write::proposal::Bundle>,
    debt: Option<checkpoint::build::Directory>,
) -> Result<(), EngineError> {
    let work = compaction_work(table)?;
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

/// The publication task joins this work after returning the logical lane.
/// An intervening advancing checkpoint owns a separate result sender.
pub(in crate::write) async fn catch_up(table: &Arc<Table>, tail: bool) -> Result<(), EngineError> {
    let work = compaction_work(table)?;
    let (bundle, control) = {
        let mut checkpoint = table.checkpoint.lock().map_err(|_| failed())?;
        let mut owner = work.lock().map_err(|_| failed())?;
        let bundle = checkpoint
            .return_physical(&table.checkpoint_idle)
            .ok_or_else(failed)?;
        (bundle, owner.begin_catch_up())
    };
    table.service.maintenance_lane.request(table);
    let worker = table.clone();
    table
        .service
        .executors
        .maintenance
        .spawn(async move { requeue(&worker, bundle, control, tail).await })
        .await
        .map_err(checkpoint::worker_error)?
}

async fn requeue(
    table: &Arc<Table>,
    bundle: crate::write::proposal::Bundle,
    control: Arc<crate::resources::pressure::Job>,
    tail: bool,
) -> Result<(), EngineError> {
    let work = compaction_work(table)?;
    let before = control.counts();
    let started = tokio::time::Instant::now();
    let result = async {
        update(table, |state| {
            state.lane_exit(tail);
            Ok(())
        })?;
        if !tail {
            control.check()?;
            return control.run(bundle.proposal.catch_up(None)).await;
        }
        for _ in 0..3 {
            control.step().await?;
            let head = persisted(table)?;
            match control
                .run(bundle.proposal.catch_up(Some(head.capture().clone())))
                .await
            {
                Err(EngineError::ResourceExhausted {
                    resource: "physical parent advanced",
                }) => continue,
                result => result?,
            }
            return control.check();
        }
        Err(EngineError::ResourceExhausted {
            resource: "physical catchup budget",
        })
    }
    .await;
    let stats = bundle.proposal.stats();
    update(table, |state| {
        let after = control.counts();
        state.record_steps((after.0 - before.0, after.1 - before.1), 0);
        state.catchup_elapsed(started.elapsed());
        state.record_uploads(bundle.report.publication.as_deref(), &stats);
        Ok(())
    })?;
    if let Err(error) = result {
        if let Some(sender) = &bundle.waiter {
            sender.send_replace(Some(Err(error.clone())));
        }
        update(table, |state| {
            state.finish_active(
                AttemptStage::Commit,
                Err(&error),
                &table.service.config.compaction,
            )
        })?;
        return cleanup(table, Some(bundle), None).await;
    }
    let handoff = control.ready_watcher();
    work.lock().map_err(|_| failed())?.requeue(bundle);
    table.service.maintenance_lane.request(table);
    watch_ready(table, control, handoff).await;
    Ok(())
}

pub(super) fn persisted(table: &Table) -> Result<checkpoint::build::Input, EngineError> {
    let input = {
        let publication = table.publication.lock().map_err(|_| failed())?;
        let mut view = (*publication.index.view).clone();
        if view.history_format().is_none() || view.checkpoint_csn() == 0 {
            return Err(EngineError::Unsupported {
                operation: "compaction requires analytics base",
            });
        }
        view.indexed_csn = view.checkpoint_csn();
        view.tail = publication.runs.pin(
            view.identity().clone(),
            view.checkpoint_csn(),
            view.checkpoint_csn(),
        )?;
        view.roots = Arc::new(crate::index::IndexSnapshot::empty(&table.definition));
        checkpoint::build::Input::IndexedView(Arc::new(view))
    };
    Ok(input)
}
