//! Per-history compaction build ownership, handoff, and Close.
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time;

use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task;

use super::super::checkpointing::{CheckpointTicket, State};
use super::schedule::{check_and_queue, complete_check};
use super::{finished, lock};
use crate::checkpoint::compaction::Readers;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;
use crate::index::IndexSnapshot;
use crate::write::{Table, WriteTable};
use crate::{checkpoint, common};

/// One compaction build. The handoff moves a ready bundle to the checkpoint
/// round; the stage then waits until that round settles.
// One stage exists per table, inline as the former `Option<Bundle>` field was;
// a box would add one allocation per build and save no memory.
#[allow(clippy::large_enum_variant)]
enum Stage {
    Idle,
    /// A task checks the candidate before a build is authorized.
    Checking,
    /// The job waits for a compaction worker, or a worker builds it.
    Building,
    /// The bundle waits for handoff to the checkpoint round.
    Ready {
        bundle: crate::write::checkpoint_build::Bundle,
    },
    /// The checkpoint round owns the bundle.
    HandedOff,
    /// The directory of a failed build or a failed Close cleanup. It keeps its
    /// reservation.
    Debt {
        directory: checkpoint::build::Directory,
    },
}

/// Build ownership is independent of flush. The gate serializes admission with
/// close. Publication takes checkpoint then work when handing off a ready bundle.
pub(crate) struct Work {
    pub readers: Option<Readers>,
    stage: Stage,
    pub target: Option<RevisionToken>,
    pub completion: watch::Sender<Option<Result<checkpoint::LocalReady, EngineError>>>,
    pub idle: watch::Sender<bool>,
    pub failure: Option<EngineError>,
    pub builds: u64,
}
impl Default for Work {
    fn default() -> Self {
        Self {
            readers: None,
            stage: Stage::Idle,
            target: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            failure: None,
            builds: 0,
        }
    }
}
impl Work {
    /// A check, a build, a ready bundle or a handed-off bundle exists.
    pub(in crate::write) fn busy(&self) -> bool {
        !matches!(self.stage, Stage::Idle | Stage::Debt { .. })
    }

    /// A built bundle waits for handoff.
    pub(in crate::write) fn ready(&self) -> bool {
        matches!(self.stage, Stage::Ready { .. })
    }

    /// Replace the stage and publish the derived idle signal: no task runs.
    fn enter(&mut self, stage: Stage) {
        self.stage = stage;
        self.idle
            .send_replace(!matches!(self.stage, Stage::Checking | Stage::Building));
    }

    /// Checking -> Building: the check queued a build.
    pub(super) fn queued(&mut self) {
        if matches!(self.stage, Stage::Checking) {
            self.enter(Stage::Building);
        }
    }

    /// A check or a build ended without a bundle.
    pub(super) fn checked(&mut self) {
        if matches!(self.stage, Stage::Checking | Stage::Building) {
            self.enter(Stage::Idle);
        }
    }

    /// The checkpoint round that owned the handed-off bundle settled.
    pub(super) fn settled(&mut self) {
        if matches!(self.stage, Stage::HandedOff) {
            self.enter(Stage::Idle);
        }
    }

    #[cfg(test)]
    pub(in crate::write) fn is_idle(&self) -> bool {
        matches!(self.stage, Stage::Idle)
    }

    #[cfg(test)]
    pub(in crate::write) fn has_debt(&self) -> bool {
        matches!(self.stage, Stage::Debt { .. })
    }

    /// The directory of a ready bundle or of a debt.
    #[cfg(test)]
    pub(in crate::write) fn directory_mut(&mut self) -> Option<&mut checkpoint::build::Directory> {
        match &mut self.stage {
            Stage::Ready { bundle } => Some(&mut bundle.directory),
            Stage::Debt { directory } => Some(directory),
            _ => None,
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
            view: Arc::new(view),
        }
    };
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::super::failed())?;
    match state.stage {
        Stage::Idle => {}
        Stage::Debt { .. } => {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction cleanup debt",
            });
        }
        Stage::Checking | Stage::Building | Stage::Ready { .. } | Stage::HandedOff => {
            return Ok(CheckpointTicket {
                completion: state.completion.subscribe(),
            });
        }
    }
    state.target = Some(RevisionToken {
        identity: input.view.identity().clone(),
        revision: input.view.checkpoint(),
    });
    state.failure = None;
    state.completion = watch::channel(None).0;
    state.enter(Stage::Checking);
    let ticket = CheckpointTicket {
        completion: state.completion.subscribe(),
    };
    {
        let mut maintenance = table
            .maintenance
            .lock()
            .map_err(|_| super::super::failed())?;
        maintenance.last_compaction = time::Instant::now();
        maintenance.selection_turn = crate::write::maintenance::SelectionTurn::Checkpoint;
    }
    let table = table.clone();
    table
        .service
        .executors
        .maintenance
        .clone()
        .spawn(async move {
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
    #[cfg(test)]
    table.service.executors.probe.record("compaction");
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
    let stage = match built {
        Ok(bundle) => {
            state
                .completion
                .send_replace(Some(Ok(bundle.report.clone())));
            Stage::Ready { bundle }
        }
        Err(failure) => {
            state.failure = Some(failure.error.clone());
            state.completion.send_replace(Some(Err(failure.error)));
            failure
                .debt
                .map_or(Stage::Idle, |directory| Stage::Debt { directory })
        }
    };
    state.enter(stage);
}

/// Only an idle publication lane may accept this proposal. A flush already in
/// Build or LocalReady keeps priority. The caller holds the checkpoint lock.
pub(in crate::write) fn handoff(table: &Table, checkpoint: &mut State) -> Result<(), EngineError> {
    if !checkpoint.idle() {
        return Ok(());
    }
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::super::failed())?;
    match std::mem::replace(&mut state.stage, Stage::HandedOff) {
        Stage::Ready { bundle } => {
            checkpoint.accept_proposal(table, bundle);
            state.enter(Stage::HandedOff);
        }
        stage => state.stage = stage,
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
        match std::mem::replace(&mut state.stage, Stage::Idle) {
            Stage::Ready { bundle } => (Some(bundle), None),
            Stage::Debt { directory } => (None, Some(directory)),
            stage => {
                state.stage = stage;
                (None, None)
            }
        }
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
    state.enter(debt.map_or(Stage::Idle, |directory| Stage::Debt { directory }));
    outcome
}
