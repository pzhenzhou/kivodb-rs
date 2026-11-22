//! Checkpoint lane of the shared maintenance scheduler. CPU and local ownership
//! have distinct lifetimes; LocalReady retains a temporary-space reservation.
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::{OwnedSemaphorePermit, watch};

use super::indexing::Scheduler;
use super::{Table, WriteTable};
use crate::api::CheckpointPhase;
use crate::checkpoint::{self, LocalReady, Utilization};
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;

#[derive(Clone, Debug)]
pub struct CheckpointSample {
    pub phase: CheckpointPhase,
    pub last_remote_error: Option<EngineError>,
    pub builds: u64,
    pub local_read_bytes: u64,
    pub cleaned_bytes: u64,
    pub upload_attempt_bytes: u64,
    pub build_queue: std::time::Duration,
    pub upload_cpu_queue: std::time::Duration,
    pub prepare_install_cpu_queue: std::time::Duration,
    pub publication_id: Option<String>,
    pub publication_age: Option<std::time::Duration>,
    pub attempts: u64,
    pub pause_age: Option<std::time::Duration>,
    pub target: Option<RevisionToken>,
    pub waiting_for_workspace: bool,
    pub utilization: Utilization,
    pub failure: Option<EngineError>,
    pub local_directory: Option<std::path::PathBuf>,
    pub cleanup_debt_bytes: u64,
    pub cleanup_failure: Option<EngineError>,
}
/// Cancellation drops only observation. Build and cleanup remain service-owned.
#[derive(Clone)]
pub struct CheckpointTicket {
    pub(super) completion: watch::Receiver<Option<Result<LocalReady, EngineError>>>,
}
impl CheckpointTicket {
    pub async fn wait(mut self) -> Result<LocalReady, EngineError> {
        loop {
            if let Some(result) = self.completion.borrow_and_update().clone() {
                return result;
            }
            self.completion
                .changed()
                .await
                .map_err(|_| super::failed())?;
        }
    }
}
pub(super) struct Deferred {
    input: checkpoint::build::Input,
    completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
}
/// Cumulative checkpoint counters and the last orphan diagnostic. Samples and
/// logs read them; no protocol decision does.
#[derive(Default)]
pub(super) struct Stats {
    #[cfg(test)]
    pub(super) install_window: Option<super::install_window::InstallWindow>,
    pub(super) builds: u64,
    pub(super) local_read_bytes: u64,
    pub(super) cleaned_bytes: u64,
    pub(super) upload_attempt_bytes: u64,
    pub(super) build_queue: std::time::Duration,
    pub(super) upload_cpu_queue: std::time::Duration,
    pub(super) prepare_install_cpu_queue: std::time::Duration,
    pub(super) orphan_rounds: u64,
    pub(super) possible_orphan_bytes: u64,
    pub(super) last_orphan: Option<super::publication::OrphanDiagnostic>,
}
/// Last outcome of each checkpoint activity. A new build round clears `failure`;
/// a new cleanup replaces `cleanup_failure`.
#[derive(Default)]
pub(super) struct Outcome {
    pub(super) failure: Option<EngineError>,
    pub(super) cleanup_failure: Option<EngineError>,
    pub(super) last_remote_error: Option<EngineError>,
}
/// Publication step of a retained local proposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Upload,
    PrepareInstall,
    Publish,
    Install,
    Resolve,
}
impl Step {
    fn phase(self) -> CheckpointPhase {
        match self {
            Step::Upload => CheckpointPhase::Upload,
            Step::PrepareInstall => CheckpointPhase::PrepareInstall,
            Step::Publish => CheckpointPhase::Publish,
            Step::Install => CheckpointPhase::Install,
            Step::Resolve => CheckpointPhase::Resolve,
        }
    }
}
/// One checkpoint round. A variant owns the local bundle or the directory of a
/// failed cleanup, so no state holds both, and no task owns a finished round.
/// Only the transition methods of `State` change it.
enum Round {
    Idle,
    /// The input waits for a checkpoint worker and workspace.
    Queued {
        input: checkpoint::build::Input,
    },
    /// A checkpoint worker owns the input.
    Building,
    /// LocalReady. After a failed publication without a pending outcome,
    /// `attempted` is true and only cleanup can follow.
    Ready {
        bundle: crate::write::checkpoint_build::Bundle,
        attempted: bool,
    },
    /// A publication task owns the round.
    Publishing {
        bundle: crate::write::checkpoint_build::Bundle,
        step: Step,
    },
    /// A publication ended with a retained pending outcome. Resume or recover
    /// can follow.
    Unresolved {
        bundle: crate::write::checkpoint_build::Bundle,
        step: Step,
    },
    /// The publication installed; local cleanup is due.
    Installed {
        bundle: crate::write::checkpoint_build::Bundle,
    },
    /// A cleanup task owns the local directory.
    Cleaning {
        compacting: bool,
    },
    /// The directory of a failed cleanup or a failed build. It keeps its
    /// reservation.
    Debt {
        directory: checkpoint::build::Directory,
    },
}
impl Round {
    fn bundle(&self) -> Option<&crate::write::checkpoint_build::Bundle> {
        match self {
            Round::Ready { bundle, .. }
            | Round::Publishing { bundle, .. }
            | Round::Unresolved { bundle, .. }
            | Round::Installed { bundle } => Some(bundle),
            Round::Idle
            | Round::Queued { .. }
            | Round::Building
            | Round::Cleaning { .. }
            | Round::Debt { .. } => None,
        }
    }

    /// A worker or a publication task runs.
    fn active(&self) -> bool {
        matches!(self, Round::Building | Round::Publishing { .. })
    }

    /// A build is queued or a task owns the round.
    fn working(&self) -> bool {
        matches!(
            self,
            Round::Queued { .. }
                | Round::Building
                | Round::Publishing { .. }
                | Round::Cleaning { .. }
        )
    }

    fn take(&mut self) -> Round {
        std::mem::replace(self, Round::Idle)
    }
}
/// One capture of the round for a maintenance decision.
#[derive(Clone, Copy, Debug)]
pub(super) struct RoundSnapshot {
    pub(super) phase: CheckpointPhase,
    /// A build is queued or a task owns the round.
    pub(super) working: bool,
    /// LocalReady and not yet attempted: a publication can start.
    pub(super) publishable: bool,
    pub(super) compacting: bool,
}
pub(super) struct State {
    deferred: Option<Deferred>,
    round: Round,
    pub(super) stats: Stats,
    pub(super) outcome: Outcome,
    pub(super) round_deadline: Option<tokio::time::Instant>,
    pub(super) queued_at: Option<std::time::Instant>,
    pub(super) upload_diagnostic: Option<super::publication::OrphanDiagnostic>,
    pub(super) cas_may_have_started: bool,
    pub(super) paused_at: Option<std::time::Instant>,
    started: Option<std::time::Instant>,
    pub(super) attempts: u64,
    pub(super) remote: Option<Arc<super::publication::Remote>>,
    pub(super) head: Option<crate::authority::Head>,
    pub(super) pending: Option<Arc<super::publication::Pending>>,
    pub(super) blocked: Option<EngineError>,
    pub(super) published: watch::Sender<Option<Result<RevisionToken, EngineError>>>,
    target: Option<RevisionToken>,
    pub(super) completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
    pub(super) analytics_backend: Arc<dyn crate::write::checkpoint_build::Backend>,
    utilization: Utilization,
}
impl Default for State {
    fn default() -> Self {
        Self {
            deferred: None,
            round: Round::Idle,
            stats: Stats::default(),
            outcome: Outcome::default(),
            round_deadline: None,
            queued_at: None,
            upload_diagnostic: None,
            cas_may_have_started: false,
            started: None,
            paused_at: None,
            attempts: 0,
            remote: None,
            head: None,
            pending: None,
            blocked: None,
            published: watch::channel(None).0,
            target: None,
            completion: watch::channel(None).0,
            analytics_backend: Arc::new(crate::write::checkpoint_build::UnavailableBackend),
            utilization: Utilization::default(),
        }
    }
}
impl State {
    pub(super) fn compacting(&self) -> bool {
        match &self.round {
            Round::Cleaning { compacting } => *compacting,
            round => round
                .bundle()
                .is_some_and(|bundle| bundle.proposal.physical_rewrite()),
        }
    }

    pub fn publication_failure(&self) -> Option<EngineError> {
        self.blocked.clone()
    }

    /// Public projection of the round.
    pub fn phase(&self) -> CheckpointPhase {
        match &self.round {
            Round::Idle => CheckpointPhase::Idle,
            Round::Queued { .. } | Round::Building => CheckpointPhase::Build,
            Round::Ready { .. } => CheckpointPhase::LocalReady,
            Round::Publishing { step, .. } | Round::Unresolved { step, .. } => step.phase(),
            Round::Installed { .. } => CheckpointPhase::Install,
            Round::Cleaning { .. } => CheckpointPhase::Cleaning,
            Round::Debt { .. } => CheckpointPhase::CleanupDebt,
        }
    }

    pub fn failure(&self) -> Option<EngineError> {
        self.blocked
            .clone()
            .or_else(|| self.outcome.failure.clone())
            .or_else(|| self.outcome.cleanup_failure.clone())
    }

    pub(super) fn bundle(&self) -> Option<&crate::write::checkpoint_build::Bundle> {
        self.round.bundle()
    }

    /// A worker or a publication task runs.
    pub(super) fn active(&self) -> bool {
        self.round.active()
    }

    /// No round exists: a new build or a handed-off proposal can start.
    pub(super) fn idle(&self) -> bool {
        matches!(self.round, Round::Idle)
    }

    /// Step of the running publication task.
    pub(super) fn step(&self) -> Option<Step> {
        match self.round {
            Round::Publishing { step, .. } => Some(step),
            _ => None,
        }
    }

    pub(super) fn snapshot(&self) -> RoundSnapshot {
        RoundSnapshot {
            phase: self.phase(),
            working: self.round.working(),
            publishable: matches!(
                self.round,
                Round::Ready {
                    attempted: false,
                    ..
                }
            ),
            compacting: self.compacting(),
        }
    }

    /// Replace the round and publish the derived idle signal. Each operation
    /// calls this once with its final round, so Close never sees a transient
    /// idle value.
    fn enter(&mut self, table: &Table, round: Round) {
        self.round = round;
        table.checkpoint_idle.send_replace(!self.round.working());
    }

    /// Idle -> LocalReady with a proposal built by the compaction owner.
    pub(super) fn accept_proposal(
        &mut self,
        table: &Table,
        bundle: crate::write::checkpoint_build::Bundle,
    ) {
        debug_assert!(self.idle(), "proposal handoff needs an idle round");
        self.target = Some(bundle.report.target.clone());
        self.utilization = bundle.report.utilization.clone();
        self.outcome.failure = None;
        self.round_deadline =
            Some(tokio::time::Instant::now() + table.service.config.checkpoint.retry_round_timeout);
        self.enter(
            table,
            Round::Ready {
                bundle,
                attempted: false,
            },
        );
    }

    /// Check that an explicit publication can start from this round.
    pub(super) fn check_publishable(&self) -> Result<(), EngineError> {
        let owner = EngineError::ResourceExhausted {
            resource: "checkpoint publication owner",
        };
        if self.pending.is_some() {
            return Err(owner);
        }
        match self.round {
            Round::Ready {
                attempted: false, ..
            } => Ok(()),
            Round::Idle | Round::Queued { .. } => Err(EngineError::InvalidInput {
                reason: "checkpoint is not LocalReady".into(),
            }),
            Round::Debt { .. } => Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup debt",
            }),
            Round::Ready {
                attempted: true, ..
            }
            | Round::Building
            | Round::Publishing { .. }
            | Round::Unresolved { .. }
            | Round::Installed { .. }
            | Round::Cleaning { .. } => Err(owner),
        }
    }

    /// Unattempted LocalReady -> Upload. The caller checked `check_publishable`
    /// under the same guard.
    pub(super) fn begin_publication(&mut self, table: &Table) -> Result<(), EngineError> {
        match self.round.take() {
            Round::Ready {
                bundle,
                attempted: false,
            } => {
                self.started = Some(std::time::Instant::now());
                self.enter(
                    table,
                    Round::Publishing {
                        bundle,
                        step: Step::Upload,
                    },
                );
                Ok(())
            }
            round => {
                self.round = round;
                Err(super::failed())
            }
        }
    }

    /// Unresolved -> Resolve. Only a publication task sets `pending`, and it
    /// leaves the round Unresolved.
    pub(super) fn begin_resolution(&mut self, table: &Table) -> Result<(), EngineError> {
        match self.round.take() {
            Round::Unresolved { bundle, .. } => {
                self.enter(
                    table,
                    Round::Publishing {
                        bundle,
                        step: Step::Resolve,
                    },
                );
                Ok(())
            }
            round => {
                self.round = round;
                Err(super::failed())
            }
        }
    }

    /// Record the step of the running publication task.
    pub(super) fn set_step(&mut self, step: Step) {
        if let Round::Publishing { step: current, .. } = &mut self.round {
            *current = step;
        }
    }

    /// End the publication task. A retained pending outcome leaves the round
    /// Unresolved; a failure without it leaves an attempted LocalReady; success
    /// leaves Installed. With `cleanup`, the round goes on to Cleaning and the
    /// caller runs the returned cleanup.
    pub(super) fn end_publication(
        &mut self,
        table: &Table,
        failed: bool,
        cleanup: bool,
    ) -> Option<Cleanup> {
        let round = match self.round.take() {
            Round::Publishing { bundle, step } if self.pending.is_some() => {
                Round::Unresolved { bundle, step }
            }
            Round::Publishing { bundle, .. } if failed => Round::Ready {
                bundle,
                attempted: true,
            },
            Round::Publishing { bundle, .. } => Round::Installed { bundle },
            round => round,
        };
        if cleanup {
            self.round = round;
            Some(self.take_cleanup(table))
        } else {
            self.enter(table, round);
            None
        }
    }

    /// Move the local directory to a cleanup task: Cleaning.
    fn take_cleanup(&mut self, table: &Table) -> Cleanup {
        let compacting = self.compacting();
        let (directory, proposal) = match self.round.take() {
            Round::Ready { bundle, .. }
            | Round::Publishing { bundle, .. }
            | Round::Unresolved { bundle, .. }
            | Round::Installed { bundle } => (Some(bundle.directory), Some(bundle.proposal)),
            Round::Debt { directory } => (Some(directory), None),
            Round::Idle | Round::Queued { .. } | Round::Building | Round::Cleaning { .. } => {
                (None, None)
            }
        };
        self.enter(table, Round::Cleaning { compacting });
        Cleanup {
            directory,
            proposal,
            compacting,
        }
    }
}
#[derive(Default)]
pub(super) struct Queue {
    ready: VecDeque<Arc<Table>>,
    workers: usize,
}
impl WriteTable {
    /// Capture T=Q once. Repeated requests coalesce through LocalReady. This
    /// method neither waits for I nor publishes remote checkpoint authority.
    pub fn request_checkpoint(&self) -> Result<CheckpointTicket, EngineError> {
        self.request_build(false)
    }

    /// Build a physical rewrite at fixed C. Publication uses the same owner as
    /// flush. Disabling compaction leaves logical visibility unchanged.
    pub fn request_compaction(&self) -> Result<CheckpointTicket, EngineError> {
        super::compaction::request(self)
    }

    pub(super) fn request_build(&self, ordinary: bool) -> Result<CheckpointTicket, EngineError> {
        let gate = self.inner.gate.lock().map_err(|_| super::failed())?;
        super::check_available(&self.inner, &gate)?;
        let input = {
            let publication = self.inner.publication.lock().map_err(|_| super::failed())?;
            let view = publication.index.view.clone();
            checkpoint::build::Input { view }
        };
        let view = &input.view;
        let mut state = self.inner.checkpoint.lock().map_err(|_| super::failed())?;
        if let Some(error) = state.publication_failure() {
            return Err(error);
        }
        if matches!(state.round, Round::Debt { .. }) {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup debt",
            });
        }
        if state.compacting() {
            let deferred = state.deferred.get_or_insert_with(|| Deferred {
                input,
                completion: watch::channel(None).0,
            });
            return Ok(CheckpointTicket {
                completion: deferred.completion.subscribe(),
            });
        }
        if matches!(state.round, Round::Cleaning { .. }) {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup in progress",
            });
        }
        if !matches!(state.round, Round::Idle) {
            return Ok(CheckpointTicket {
                completion: state.completion.subscribe(),
            });
        }
        let target = RevisionToken {
            identity: view.identity().clone(),
            revision: view.queryable(),
        };
        state.target = Some(target.clone());
        state.outcome.failure = None;
        state.utilization = Utilization::default();
        state.completion = watch::channel(None).0;
        let ticket = CheckpointTicket {
            completion: state.completion.subscribe(),
        };
        if target.revision == view.checkpoint() && !self.index_metadata_requested(view)? {
            state.completion.send_replace(Some(Ok(LocalReady {
                compaction: None,
                target,
                publication: None,
                utilization: Utilization::default(),
            })));
            return Ok(ticket);
        }
        state.round_deadline = Some(
            tokio::time::Instant::now() + self.inner.service.config.checkpoint.retry_round_timeout,
        );
        self.inner
            .maintenance
            .lock()
            .map_err(|_| super::failed())?
            .selection_turn = if ordinary {
            super::maintenance::SelectionTurn::AwaitingInstall
        } else {
            super::maintenance::SelectionTurn::Checkpoint
        };
        state.queued_at = Some(std::time::Instant::now());
        state.enter(&self.inner, Round::Queued { input });
        drop(state);
        drop(gate);
        self.inner.service.scheduler.request_checkpoint(&self.inner);
        Ok(ticket)
    }

    pub fn checkpoint_sample(&self) -> CheckpointSample {
        let state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        CheckpointSample {
            last_remote_error: state.outcome.last_remote_error.clone(),
            builds: state.stats.builds,
            local_read_bytes: state.stats.local_read_bytes,
            cleaned_bytes: state.stats.cleaned_bytes,
            upload_attempt_bytes: state.stats.upload_attempt_bytes,
            phase: state.phase(),
            build_queue: state.stats.build_queue,
            upload_cpu_queue: state.stats.upload_cpu_queue,
            prepare_install_cpu_queue: state.stats.prepare_install_cpu_queue,
            publication_id: state
                .round
                .bundle()
                .and_then(|b| b.report.publication.clone()),
            publication_age: state.started.map(|s| s.elapsed()),
            pause_age: state.paused_at.map(|s| s.elapsed()),
            attempts: state.attempts,
            target: state.target.clone(),
            waiting_for_workspace: matches!(state.round, Round::Queued { .. }),
            utilization: state.utilization.clone(),
            failure: state.failure(),
            local_directory: match &state.round {
                Round::Debt { directory } => Some(directory.path.clone()),
                round => round.bundle().map(|b| b.directory.path.clone()),
            },
            cleanup_failure: state.outcome.cleanup_failure.clone(),
            cleanup_debt_bytes: match &state.round {
                Round::Debt { directory } => directory.bytes,
                _ => 0,
            },
        }
    }

    /// Discard only a completed local proposal. A failed cleanup keeps its
    /// reservation and visible debt. This never permits WAL reclamation.
    pub async fn discard_local_checkpoint(&self) -> Result<(), EngineError> {
        let mut idle = self.inner.checkpoint_idle.subscribe();
        let task = {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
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
            match begin_cleanup(&self.inner) {
                Ok(directory) => {
                    let owner = self.inner.clone();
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
            {
                let s = self
                    .inner
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !matches!(s.round, Round::Cleaning { .. }) {
                    return s.outcome.cleanup_failure.clone().map_or(Ok(()), Err);
                }
            }
            idle.changed().await.map_err(checkpoint::worker_error)?;
        }
    }
}
impl Scheduler {
    pub(super) fn request_checkpoint(self: &Arc<Self>, table: &Arc<Table>) {
        let mut queue = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire) {
            cancel_queued(table);
            return;
        }
        queue.ready.push_back(table.clone());
        drop(queue);
        self.kick_checkpoint();
    }

    fn kick_checkpoint(self: &Arc<Self>) {
        let mut queue = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let Some(table) = queue.ready.front() else {
                return;
            };
            if queue.workers >= table.service.config.checkpoint.workers {
                return;
            }
            let Ok(permit) = table.service.checkpoint_space.clone().try_acquire_owned() else {
                return;
            };
            let table = queue.ready.pop_front().expect("queue front");
            let input = {
                let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
                let Round::Queued { input } = state.round.take() else {
                    panic!("queued input");
                };
                state.enter(&table, Round::Building);
                input
            };
            queue.workers += 1;
            let scheduler = self.clone();
            table
                .service
                .executors
                .checkpoint
                .clone()
                .spawn(async move {
                    turn(&table, input, permit).await;
                    let mut q = scheduler
                        .checkpoints
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    q.workers -= 1;
                    drop(q);
                    scheduler.kick_checkpoint();
                });
        }
    }

    pub(super) fn stop_checkpoint(self: &Arc<Self>, table: &Arc<Table>) {
        let mut q = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        q.ready.retain(|t| !Arc::ptr_eq(t, table));
        cancel_queued(table);
    }
}
fn cancel_queued(table: &Table) {
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(deferred) = state.deferred.take() {
        deferred
            .completion
            .send_replace(Some(Err(EngineError::Closed)));
    }
    if matches!(state.round, Round::Queued { .. }) {
        state.enter(table, Round::Idle);
        state
            .completion
            .send_replace(Some(Err(EngineError::Closed)));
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
    {
        let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.stats.builds += 1;
        if let Some(queued) = state.queued_at.take() {
            state.stats.build_queue += queued.elapsed();
        }
    }
    let (backend, deadline) = {
        let state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        (
            state.analytics_backend.clone(),
            state
                .round_deadline
                .expect("scheduled checkpoint has a deadline"),
        )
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
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    let round = match built {
        Ok(bundle) => {
            state.utilization = bundle.report.utilization.clone();
            state
                .completion
                .send_replace(Some(Ok(bundle.report.clone())));
            Round::Ready {
                bundle,
                attempted: false,
            }
        }
        Err(failure) => {
            state.utilization = failure.utilization;
            state.outcome.failure = Some(failure.error.clone());
            state.outcome.cleanup_failure = failure.cleanup_failure;
            state.completion.send_replace(Some(Err(failure.error)));
            failure
                .debt
                .map_or(Round::Idle, |directory| Round::Debt { directory })
        }
    };
    state.enter(table, round);
}
pub(super) async fn cleanup(table: &Arc<Table>) -> Result<(), EngineError> {
    let directory = begin_cleanup(table)?;
    finish_cleanup(table, directory).await
}
pub(super) struct Cleanup {
    directory: Option<checkpoint::build::Directory>,
    proposal: Option<Arc<dyn crate::write::checkpoint_build::Proposal>>,
    compacting: bool,
}
fn begin_cleanup(table: &Table) -> Result<Cleanup, EngineError> {
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(pending) = &state.pending {
        return Err(EngineError::PublicationUnknown {
            identity: table.definition.identity().clone(),
            publication_id: pending.id.clone(),
        });
    }
    match state.round {
        Round::Cleaning { .. } => {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup in progress",
            });
        }
        Round::Queued { .. } | Round::Building | Round::Publishing { .. } => {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint work in progress",
            });
        }
        _ => {}
    }
    Ok(state.take_cleanup(table))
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
        .map_err(|_| super::failed())?
        .deferred
        .is_some();
    let recaptured = if compacting || recapture {
        let publication = table.publication.lock().map_err(|_| super::failed())?;
        let view = publication.index.view.clone();
        Some(checkpoint::build::Input { view })
    } else {
        None
    };
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    let mut debt = None;
    let outcome = match result {
        Ok((outcome, directory)) => {
            if outcome.is_err() {
                debt = directory;
            }
            outcome
        }
        Err(e) => {
            table.service.mark_failed();
            Err(checkpoint::worker_error(e))
        }
    };
    let mut round = debt.map_or(Round::Idle, |directory| Round::Debt { directory });
    state.outcome.cleanup_failure = outcome.as_ref().err().cloned();
    if outcome.is_ok() {
        state.stats.cleaned_bytes = state.stats.cleaned_bytes.saturating_add(cleanup_bytes);
        state.started = None;
        state.paused_at = None;
        if compacting {
            state.outcome.failure = None;
        }
    }
    let deferred = if outcome.is_ok() {
        state.deferred.take()
    } else {
        None
    };
    let enqueue = if let Some(deferred) = deferred {
        if table.index_stopped.load(Ordering::Acquire) {
            deferred
                .completion
                .send_replace(Some(Err(EngineError::Closed)));
            false
        } else {
            let captured = recaptured.expect("deferred flush captured after install");
            let input = if deferred.input.view.queryable() > captured.view.queryable()
                && deferred.input.view.base_manifest() == captured.view.base_manifest()
            {
                deferred.input
            } else {
                captured
            };
            state.target = Some(RevisionToken {
                identity: input.view.identity().clone(),
                revision: input.view.queryable(),
            });
            let noop = input.view.queryable() == input.view.checkpoint();
            state.completion = deferred.completion;
            if noop {
                state.completion.send_replace(Some(Ok(LocalReady {
                    compaction: None,
                    target: state.target.clone().expect("deferred target"),
                    publication: None,
                    utilization: Utilization::default(),
                })));
                false
            } else {
                round = Round::Queued { input };
                state.outcome.failure = None;
                state.round_deadline = Some(
                    tokio::time::Instant::now()
                        + table.service.config.checkpoint.retry_round_timeout,
                );
                state.queued_at = Some(std::time::Instant::now());
                true
            }
        }
    } else {
        false
    };
    state.enter(table, round);
    drop(state);
    if compacting && outcome.is_ok() {
        super::compaction::settled(table)?;
    }
    if enqueue {
        table.service.scheduler.request_checkpoint(table);
    }
    table.service.scheduler.kick_checkpoint();
    outcome
}
