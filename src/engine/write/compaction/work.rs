//! Per-history compaction build ownership, handoff, and Close.
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time;

use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task;
use tokio::time::Instant;

use super::super::checkpointing::{CheckpointTicket, State};
use super::schedule::{check_and_queue, complete_check};
use super::{finished, lock};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
use crate::checkpoint::compaction::Readers;
use crate::index::IndexSnapshot;
use crate::write::{Table, WriteTable};
use crate::{checkpoint, common};

/// Build ownership is independent of flush. The gate serializes admission with
/// close. Publication takes checkpoint then work when handing off a ready bundle.
pub(crate) struct Work {
    pub readers: Option<Readers>,
    pub active: bool,
    pub phase: CheckpointPhase,
    pub target: Option<RevisionToken>,
    pub completion: watch::Sender<Option<Result<checkpoint::LocalReady, EngineError>>>,
    pub idle: watch::Sender<bool>,
    pub bundle: Option<checkpoint::analytics::Bundle>,
    pub debt: Option<checkpoint::build::Directory>,
    pub failure: Option<EngineError>,
    pub builds: u64,
}
impl Default for Work {
    fn default() -> Self {
        Self {
            readers: None,
            active: false,
            phase: CheckpointPhase::Idle,
            target: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            bundle: None,
            debt: None,
            failure: None,
            builds: 0,
        }
    }
}
pub(in crate::write) fn work(table: &Table) -> Result<Arc<Mutex<Work>>, EngineError> {
    Ok(lock(table)?.work.clone())
}
pub(in crate::write) fn request(writer: &WriteTable) -> Result<CheckpointTicket, EngineError> {
    if writer.check_compaction_enabled().is_err() {
        return Err(EngineError::Unsupported {
            operation: "compaction disabled",
        });
    }
    let table = &writer.inner;
    let gate = table.gate.lock().map_err(|_| super::super::failed())?;
    super::super::check_available(table, &gate)?;
    let input = {
        let publication = table
            .publication
            .lock()
            .map_err(|_| super::super::failed())?;
        let mut view = (*publication.index.view).clone();
        if view.history_format().is_none() || view.checkpoint() == 0 {
            return Err(EngineError::Unsupported {
                operation: "compaction requires analytics base",
            });
        }
        view.queryable = view.checkpoint();
        view.tail = publication.runs.pin(
            view.identity().clone(),
            view.checkpoint(),
            view.checkpoint(),
        )?;
        view.roots = Arc::new(IndexSnapshot::empty(&table.definition));
        checkpoint::build::Input {
            records: view.tail.clone(),
            view: Arc::new(view),
        }
    };
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::super::failed())?;
    if state.active || state.phase != CheckpointPhase::Idle {
        return Ok(CheckpointTicket {
            completion: state.completion.subscribe(),
        });
    }
    if state.debt.is_some() {
        return Err(EngineError::ResourceExhausted {
            resource: "compaction cleanup debt",
        });
    }
    state.target = Some(RevisionToken {
        identity: input.view.identity().clone(),
        revision: input.view.checkpoint(),
    });
    state.failure = None;
    state.completion = watch::channel(None).0;
    state.phase = CheckpointPhase::Checking;
    state.active = true;
    state.idle.send_replace(false);
    let ticket = CheckpointTicket {
        completion: state.completion.subscribe(),
    };
    table
        .maintenance
        .lock()
        .map_err(|_| super::super::failed())?
        .last_compaction = time::Instant::now();
    let table = table.clone();
    tokio::spawn(async move {
        let owner = table.clone();
        if let Err(error) = tokio::spawn(check_and_queue(owner, input)).await {
            table.service.mark_failed();
            complete_check(&table, Err(checkpoint::worker_error(error)));
        }
    });
    Ok(ticket)
}
pub(super) async fn turn(
    table: &Arc<Table>,
    input: checkpoint::build::Input,
    permit: OwnedSemaphorePermit,
) {
    let Ok(work) = work(table) else {
        table.service.mark_failed();
        return;
    };
    let readers = {
        let Ok(mut state) = work.lock() else {
            table.service.mark_failed();
            return;
        };
        state.builds += 1;
        state.readers.clone()
    };
    let backend = match table.checkpoint.lock() {
        Ok(state) => state.analytics_backend.clone(),
        Err(_) => {
            table.service.mark_failed();
            complete_check(table, Err(super::super::failed()));
            return;
        }
    };
    let Some(backend) = backend else {
        complete_check(
            table,
            Err(EngineError::Unsupported {
                operation: "analytics compaction writer",
            }),
        );
        return;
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
    let built = backend.compact(input, directory, config, readers).await;
    if let Ok(policy) = lock(table)
        && let Some(candidate) = &policy.candidate
        && finished(
            table,
            candidate,
            built.as_ref().err().map(|failure| &failure.error),
        )
        .is_err()
    {
        table.service.mark_failed();
    }
    let Ok(mut state) = work.lock() else {
        table.service.mark_failed();
        return;
    };
    state.active = false;
    match built {
        Ok(bundle) => {
            state.phase = CheckpointPhase::LocalReady;
            state
                .completion
                .send_replace(Some(Ok(bundle.report.clone())));
            state.bundle = Some(bundle);
        }
        Err(failure) => {
            state.phase = CheckpointPhase::Idle;
            state.failure = Some(failure.error.clone());
            state.debt = failure.debt;
            state.completion.send_replace(Some(Err(failure.error)));
        }
    }
    state.idle.send_replace(true);
}

/// Only an idle publication lane may accept this proposal. A flush already in
/// Build or LocalReady keeps priority. The caller holds the checkpoint lock.
pub(in crate::write) fn handoff(table: &Table, checkpoint: &mut State) -> Result<(), EngineError> {
    if checkpoint.phase != CheckpointPhase::Idle
        || checkpoint.active
        || checkpoint.cleaning
        || checkpoint.debt.is_some()
    {
        return Ok(());
    }
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::super::failed())?;
    if let Some(bundle) = state.bundle.take() {
        checkpoint.target = Some(bundle.report.target.clone());
        checkpoint.utilization = bundle.report.utilization.clone();
        checkpoint.analytics_bundle = Some(bundle);
        checkpoint.phase = CheckpointPhase::LocalReady;
        checkpoint.used = false;
        checkpoint.failure = None;
        checkpoint.round_deadline =
            Some(Instant::now() + table.service.config.checkpoint.retry_round_timeout);
        state.phase = CheckpointPhase::Upload;
    }
    Ok(())
}

pub(in crate::write) async fn close_work(table: &Table) -> Result<(), EngineError> {
    let work = work(table)?;
    let mut idle = work
        .lock()
        .map_err(|_| super::super::failed())?
        .idle
        .subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(checkpoint::worker_error)?;
    }
    let (bundle, debt) = {
        let mut state = work.lock().map_err(|_| super::super::failed())?;
        (state.bundle.take(), state.debt.take())
    };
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
    let mut state = work.lock().map_err(|_| super::super::failed())?;
    state.debt = debt;
    state.phase = CheckpointPhase::Idle;
    outcome
}
