//! Checkpoint state transitions. The table lock serializes builds and publication.
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;

pub use super::checkpoint_local::LocalSample;
pub(super) use super::checkpoint_local::{CatchUp, CatchUpCursor, ConfirmedLocal, InProgress};
pub(crate) use super::checkpoint_remote::RemoteBounds;
pub(super) use super::checkpoint_remote::{Remote, remote_error};
pub use super::checkpoint_round::{
    CheckpointSample, OrphanDiagnostic, PendingCheckpointBuild, PublicationWaiter,
};
pub(super) use super::checkpoint_round::{
    Cleanup, EnqueueBuild, FenceAttempt, FinishPublication, InstallMode, MaintenanceCapture,
    OrphanSummary, PendingPublication, PreparedPublish, ResolutionStart, Round, RoundSnapshot,
    Step,
};
use super::lanes::ServiceHealth;
use super::proposal::{Backend, Bundle, Proposal, UnavailableBackend};
use crate::api::CheckpointPhase;
use crate::authority::Head;
use crate::checkpoint::{self, LocalReady, Utilization};
use crate::common::identity::{CommitPoint, TableHistory};
use crate::domain::error::{EngineError, RemotePhase};
use crate::object_store::{MetadataObjects, ObjectError, ObjectKey};
#[cfg(test)]
use crate::visibility::ReadView;
struct Deferred {
    input: checkpoint::build::Input,
    completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
}

use super::checkpoint_dispatch::{Dispatch, PublicationBarrier};
use super::checkpoint_round::DirectoryCleanup;
use super::checkpoint_stats::Stats;
use crate::storage::analytics::file_write::UploadStats;

pub(super) enum UploadEvent<'a> {
    Frozen(&'a UploadStats, &'a TableHistory, &'a str),
    Object(&'a str, u64),
    Attempt(u64),
}

/// Last outcome of each checkpoint activity. A new build round clears `failure`;
/// a new cleanup replaces `cleanup_failure`.
#[derive(Default)]
struct Outcome {
    failure: Option<EngineError>,
    cleanup_failure: Option<EngineError>,
    last_remote_error: Option<EngineError>,
}
pub(in crate::write) struct CheckpointState {
    health: Arc<ServiceHealth>,
    #[cfg(test)]
    install_window: Option<super::install_window::InstallWindow>,
    pressure: super::checkpoint_round::Activity,
    deferred: Option<Deferred>,
    // Publication belongs to the accepted cut even if its waiter leaves.
    credit_cut: bool,
    round: Round,
    stats: Stats,
    dispatch: Dispatch,
    outcome: Outcome,
    round_deadline: Option<tokio::time::Instant>,
    queued_at: Option<Instant>,

    started: Option<Instant>,
    remote: Option<Arc<Remote>>,
    cleanup: DirectoryCleanup,
    local: LocalSample,
    published: watch::Sender<Option<Result<CommitPoint, EngineError>>>,
    target: Option<CommitPoint>,
    completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
    analytics_backend: Arc<dyn Backend>,
    utilization: Utilization,
}

impl Default for CheckpointState {
    fn default() -> Self {
        Self::initial(Arc::default())
    }
}

impl CheckpointState {
    fn initial(health: Arc<ServiceHealth>) -> Self {
        Self {
            #[cfg(test)]
            install_window: None,
            health,
            pressure: Default::default(),
            deferred: None,
            credit_cut: false,
            round: Round::Idle,
            stats: Stats::default(),
            dispatch: Default::default(),
            outcome: Outcome::default(),
            round_deadline: None,
            queued_at: None,

            started: None,
            remote: None,
            cleanup: DirectoryCleanup::Clear,
            local: LocalSample::default(),
            published: watch::channel(None).0,
            target: None,
            completion: watch::channel(None).0,
            analytics_backend: Arc::new(UnavailableBackend),
            utilization: Utilization::default(),
        }
    }
}

use super::failed;

impl CheckpointState {
    pub(in crate::write) fn new(
        pressure: crate::resources::pressure::Pressure,
        health: Arc<ServiceHealth>,
    ) -> Self {
        Self {
            pressure: super::checkpoint_round::Activity::new(pressure),
            ..Self::initial(health)
        }
    }

    pub(in crate::write) fn cas_may_have_started(&self) -> bool {
        self.dispatch.cas_may_have_started
    }

    pub(in crate::write) fn admit_cas_attempt(
        &mut self,
        dropped: bool,
        drop_pending: Option<&str>,
    ) -> Result<(), (EngineError, Option<Arc<PendingPublication>>)> {
        if !self.dispatch.cas_may_have_started && dropped {
            Err((EngineError::Dropped, self.dispatch.pending.take()))
        } else if !self.dispatch.cas_may_have_started
            && let Some(operation) = drop_pending
        {
            Err((
                EngineError::DropPending {
                    operation: operation.into(),
                },
                self.dispatch.pending.take(),
            ))
        } else {
            self.dispatch.attempts += 1;
            self.dispatch.cas_may_have_started = true;
            Ok(())
        }
    }

    pub(in crate::write) fn record_remote_attempt(&mut self) {
        self.dispatch.attempts += 1;
    }

    pub(in crate::write) fn abort_pre_uncertain_cas(
        &mut self,
        divergent_failure: Option<EngineError>,
        index_changed: &watch::Sender<u64>,
    ) -> Option<Arc<PendingPublication>> {
        if let Some(error) = divergent_failure {
            self.block_publication(error, index_changed);
        }
        self.dispatch.pending.take()
    }

    pub(in crate::write) fn discard_if_never_dispatched(
        &mut self,
        uncertain: bool,
    ) -> Option<Option<Arc<PendingPublication>>> {
        if !uncertain && !self.dispatch.cas_may_have_started {
            Some(self.dispatch.pending.take())
        } else {
            None
        }
    }

    pub(in crate::write) fn record_excluded(&mut self, head: Head) {
        self.dispatch.head = Some(head);
        self.dispatch.pending = None;
        self.dispatch.barrier = None;
    }

    pub(in crate::write) fn mark_unknown(&mut self, index_changed: &watch::Sender<u64>) {
        debug_assert!(self.dispatch.pending.is_some());
        self.set_step(Step::Resolve);
        if self.dispatch.barrier.is_none() {
            self.dispatch.barrier = Some(PublicationBarrier::Unknown);
            index_changed.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    pub(in crate::write) fn block_publication(
        &mut self,
        error: EngineError,
        index_changed: &watch::Sender<u64>,
    ) {
        self.dispatch.barrier = Some(PublicationBarrier::Terminal(error));
        index_changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(in crate::write) fn local_id(&self) -> Option<String> {
        self.dispatch
            .pending
            .as_ref()
            .filter(|p| p.confirmed.get().is_some())
            .map(|p| p.current.publication.clone())
    }

    pub(super) fn record_upload(&mut self, event: UploadEvent<'_>) {
        match event {
            UploadEvent::Frozen(stats, history, id) => {
                self.stats.record_freeze_stats(stats, history, id)
            }
            UploadEvent::Object(key, bytes) => self.stats.record_upload_object(key, bytes),
            UploadEvent::Attempt(bytes) => self.stats.record_upload_attempt_bytes(bytes),
        }
    }

    pub(in crate::write) fn compacting(&self) -> bool {
        self.round.compacting()
    }

    pub fn publication_failure(&self) -> Option<EngineError> {
        self.dispatch.publication_failure()
    }

    /// Public projection of the round.
    pub fn phase(&self) -> CheckpointPhase {
        self.round.phase()
    }

    pub fn failure(&self) -> Option<EngineError> {
        self.publication_failure()
            .or_else(|| self.outcome.failure.clone())
            .or_else(|| self.outcome.cleanup_failure.clone())
    }

    pub(in crate::write) fn close_failure(&self) -> Option<EngineError> {
        self.publication_failure()
            .or_else(|| {
                self.outcome
                    .failure
                    .as_ref()
                    .filter(|error| error.retry_class() != crate::api::RetryClass::Capacity)
                    .cloned()
            })
            .or_else(|| self.outcome.cleanup_failure.clone())
    }

    /// No round exists: a new build or a handed-off proposal can start.
    pub(in crate::write) fn idle(&self) -> bool {
        matches!(self.round, Round::Idle) && self.dispatch.pending.is_none()
    }

    pub(in crate::write) fn cleanup_finished_result(&self) -> Option<Result<(), EngineError>> {
        if matches!(self.round, Round::Cleaning { .. }) {
            None
        } else {
            Some(self.outcome.cleanup_failure.clone().map_or(Ok(()), Err))
        }
    }

    pub(in crate::write) fn has_deferred(&self) -> bool {
        self.deferred.is_some()
    }

    pub(in crate::write) fn bind_remote<O: MetadataObjects>(
        &mut self,
        objects: Arc<O>,
        bounds: RemoteBounds,
        head: Head,
    ) -> u64 {
        let generation = head.current.generation;
        self.remote = Some(Arc::new(Remote::new(objects, bounds)));
        self.dispatch.head = Some(head);
        generation
    }

    pub(in crate::write) fn check_backend_bindable(&self) -> Result<(), EngineError> {
        if self.analytics_backend.available() || !self.idle() {
            return Err(EngineError::Conflict {
                reason: "checkpoint dependencies already bound or active".into(),
            });
        }
        Ok(())
    }

    pub(in crate::write) fn install_backend(
        &mut self,
        backend: Arc<dyn Backend>,
    ) -> Result<(), EngineError> {
        self.check_backend_bindable()?;
        self.analytics_backend = backend;
        Ok(())
    }

    pub(in crate::write) fn check_compaction_bindable(
        &self,
        has_history_format: bool,
    ) -> Result<(), EngineError> {
        if !has_history_format || !self.analytics_backend.available() {
            return Err(EngineError::Unsupported {
                operation: "analytics compaction writer",
            });
        }
        if !self.idle() || self.dispatch.pending.is_some() {
            return Err(EngineError::Conflict {
                reason: "compaction dependencies active".into(),
            });
        }
        Ok(())
    }

    pub(in crate::write) fn compaction_backend(&self) -> Result<Arc<dyn Backend>, EngineError> {
        if !self.analytics_backend.available() {
            return Err(EngineError::Unsupported {
                operation: "analytics checkpoint dependencies",
            });
        }
        Ok(self.analytics_backend.clone())
    }

    pub(in crate::write) fn record_build_started(
        &mut self,
    ) -> (Arc<dyn Backend>, tokio::time::Instant) {
        self.stats.build_started(self.queued_at.take());
        (
            self.analytics_backend.clone(),
            self.round_deadline
                .expect("scheduled checkpoint has a deadline"),
        )
    }

    pub(in crate::write) fn recovery_head_and_bounds(
        &self,
    ) -> Result<(Head, RemoteBounds), EngineError> {
        let head = self.dispatch.head.clone().ok_or_else(failed)?;
        let remote = self.remote.clone().ok_or_else(failed)?;
        Ok((head, remote.bounds))
    }

    pub(in crate::write) fn snapshot(&self) -> RoundSnapshot {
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

    pub(in crate::write) fn mark_credit_cut(&mut self) {
        debug_assert!(matches!(self.round, Round::Queued { .. }));
        self.credit_cut = true;
    }

    pub(in crate::write) fn credit_ready(&self) -> bool {
        self.credit_cut
            && matches!(
                self.round,
                Round::Ready {
                    attempted: false,
                    ..
                }
            )
    }

    pub(in crate::write) fn maintenance_capture(&self) -> MaintenanceCapture {
        MaintenanceCapture {
            credit_ready: self.credit_ready(),
            round: self.snapshot(),
            target: self.target.as_ref().map(|t| t.csn),
            pending: self.dispatch.pending.is_some(),
            blocked: self.dispatch.barrier.is_some(),
            bound: self.remote.is_some(),
            attempts: self.dispatch.attempts as usize,
            failure: self
                .outcome
                .cleanup_failure
                .clone()
                .or_else(|| self.outcome.failure.clone()),
        }
    }

    pub(in crate::write) fn pending_id_and_active(&self) -> Option<(String, bool)> {
        self.dispatch
            .pending
            .as_ref()
            .map(|p| (p.current.publication.clone(), self.round.active()))
    }

    pub(in crate::write) fn publication_task_flags(&self) -> (bool, bool) {
        (self.compacting(), self.dispatch.pending.is_some())
    }

    pub(in crate::write) fn clear_round_failure(&mut self) {
        self.outcome.failure = None;
    }

    pub(super) fn orphan_summary(&self) -> OrphanSummary {
        self.stats.orphan_summary(self.compacting())
    }

    pub(in crate::write) fn sample(&self) -> CheckpointSample {
        let (local_directory, cleanup_debt_bytes) = self.cleanup.project(&self.round);
        CheckpointSample {
            local: self.local.clone(),
            last_remote_error: self.outcome.last_remote_error.clone(),
            publication_id: self
                .round
                .bundle()
                .and_then(|b| b.report.publication.clone())
                .or_else(|| {
                    self.dispatch
                        .pending
                        .as_ref()
                        .map(|p| p.current.publication.clone())
                }),
            publication_age: self.started.map(|s| s.elapsed()),
            attempts: self.dispatch.attempts,
            target: self.target.clone(),
            waiting_for_workspace: matches!(self.round, Round::Queued { .. }),
            utilization: self.utilization.clone(),
            failure: self.failure(),
            local_directory,
            cleanup_debt_bytes,
            cleanup_failure: self.outcome.cleanup_failure.clone(),
            ..self.stats.totals(self.phase())
        }
    }

    /// Replace the round and publish the derived idle signal. Each operation
    /// calls this once with its final round, so Close never sees a transient
    /// idle value.
    fn enter(&mut self, idle: &watch::Sender<bool>, round: Round) {
        if !matches!(round, Round::Building | Round::Ready { .. }) {
            self.credit_cut = false;
        }
        self.pressure.observe(&round);
        self.round = round;
        idle.send_replace(!self.round.working());
    }

    /// Idle -> LocalReady with a proposal built by the compaction owner.
    pub(in crate::write) fn accept_proposal(
        &mut self,
        retry_round_timeout: Duration,
        idle: &watch::Sender<bool>,
        bundle: Bundle,
    ) {
        debug_assert!(self.idle(), "proposal handoff needs an idle round");
        // A rewrite can cross a flush. Freeze relocates against the current
        // parent C. The original build ticket still describes its captured Q.
        self.target = self.dispatch.head.as_ref().map(|head| CommitPoint {
            history: head.current.history.clone(),
            csn: head.current.checkpoint,
        });
        self.utilization = bundle.report.utilization.clone();
        self.outcome.failure = None;
        self.round_deadline = Some(bundle.directory.deadline(retry_round_timeout));
        self.enter(
            idle,
            Round::Ready {
                bundle,
                attempted: false,
            },
        );
    }

    /// Queue a build, coalesce onto an existing round, or complete an empty round.
    pub(in crate::write) fn enqueue_build(
        &mut self,
        input: checkpoint::build::Input,
        index_metadata_requested: bool,
        retry_round_timeout: Duration,
        idle: &watch::Sender<bool>,
    ) -> Result<EnqueueBuild, EngineError> {
        if let Some(error) = self.publication_failure() {
            return Err(error);
        }
        if matches!(self.round, Round::Debt { .. }) {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup debt",
            });
        }
        if self.compacting() {
            let deferred = self.deferred.get_or_insert_with(|| Deferred {
                input,
                completion: watch::channel(None).0,
            });
            return Ok(EnqueueBuild::Existing(PendingCheckpointBuild {
                health: self.health.clone(),
                completion: deferred.completion.subscribe(),
            }));
        }
        if matches!(self.round, Round::Cleaning { .. }) {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup in progress",
            });
        }
        if !matches!(self.round, Round::Idle) {
            return Ok(EnqueueBuild::Existing(PendingCheckpointBuild {
                health: self.health.clone(),
                completion: self.completion.subscribe(),
            }));
        }
        Ok(self.queue(
            input,
            index_metadata_requested,
            retry_round_timeout,
            idle,
            watch::channel(None).0,
        ))
    }

    fn queue(
        &mut self,
        input: checkpoint::build::Input,
        index_metadata_requested: bool,
        retry_round_timeout: Duration,
        idle: &watch::Sender<bool>,
        completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
    ) -> EnqueueBuild {
        let target = CommitPoint {
            history: input.capture().identity().clone(),
            csn: input.capture().indexed_csn(),
        };
        let checkpoint = input.capture().checkpoint_csn();
        self.target = Some(target.clone());
        self.outcome.failure = None;
        self.utilization = Utilization::default();
        self.completion = completion;
        let waiter = PendingCheckpointBuild {
            health: self.health.clone(),
            completion: self.completion.subscribe(),
        };
        if target.csn == checkpoint && !index_metadata_requested {
            self.completion.send_replace(Some(Ok(LocalReady {
                compaction: None,
                target,
                publication: None,
                utilization: Utilization::default(),
            })));
            return EnqueueBuild::ImmediateNoop(waiter);
        }
        self.round_deadline = Some(tokio::time::Instant::now() + retry_round_timeout);
        self.queued_at = Some(Instant::now());
        self.enter(idle, Round::Queued { input });
        EnqueueBuild::Queued(waiter)
    }

    /// Queued -> Building, returning the queued build input.
    pub(in crate::write) fn take_queued_build(
        &mut self,
        idle: &watch::Sender<bool>,
    ) -> checkpoint::build::Input {
        let Round::Queued { input } = self.round.take() else {
            panic!("queued input");
        };
        self.enter(idle, Round::Building);
        input
    }

    /// Cancel any queued or deferred checkpoint build upon stop/close.
    pub(in crate::write) fn cancel_queued(&mut self, idle: &watch::Sender<bool>) {
        if let Some(deferred) = self.deferred.take() {
            deferred
                .completion
                .send_replace(Some(Err(EngineError::Closed)));
        }
        if matches!(self.round, Round::Queued { .. }) {
            self.enter(idle, Round::Idle);
            self.completion.send_replace(Some(Err(EngineError::Closed)));
        }
    }

    /// Finish a build round into LocalReady, Idle, or CleanupDebt.
    pub(in crate::write) fn complete_build(
        &mut self,
        idle: &watch::Sender<bool>,
        built: Result<Bundle, checkpoint::build::Failure<checkpoint::build::BuildExit>>,
    ) {
        let round = match built {
            Ok(bundle) => {
                self.utilization = bundle.report.utilization.clone();
                self.completion
                    .send_replace(Some(Ok(bundle.report.clone())));
                Round::Ready {
                    bundle,
                    attempted: false,
                }
            }
            Err(failure) => {
                self.utilization = failure.utilization;
                use checkpoint::build::BuildExit;
                let error = match failure.error {
                    BuildExit::Failed(error) => {
                        self.outcome.failure = Some(error.clone());
                        error
                    }
                    BuildExit::Interrupted(error) => error,
                };
                if let Some(cleanup) = failure.cleanup_failure {
                    self.outcome.cleanup_failure = Some(cleanup);
                }
                self.completion.send_replace(Some(Err(error)));
                failure
                    .debt
                    .map_or(Round::Idle, |directory| Round::Debt { directory })
            }
        };
        self.enter(idle, round);
    }

    /// Begin cleanup of a non-active local checkpoint round.
    pub(in crate::write) fn begin_cleanup(
        &mut self,
        identity: &TableHistory,
        idle: &watch::Sender<bool>,
    ) -> Result<Cleanup, EngineError> {
        self.dispatch.check_cleanup(identity, self.failure())?;
        self.round.can_clean()?;
        Ok(self.take_cleanup(idle))
    }

    /// Complete a cleanup task, transitioning to Idle, Debt, or a deferred Queued build.
    /// Returns whether a deferred build was queued and needs checkpoint lane scheduling.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::write) fn complete_cleanup(
        &mut self,
        idle: &watch::Sender<bool>,
        outcome: &Result<(), EngineError>,
        debt: Option<checkpoint::build::Directory>,
        cleanup_bytes: u64,
        compacting: bool,
        stopped: bool,
        recaptured: Option<checkpoint::build::Input>,
        retry_round_timeout: Duration,
    ) -> bool {
        let round = debt.map_or(Round::Idle, |directory| Round::Debt { directory });
        self.outcome.cleanup_failure = outcome.as_ref().err().cloned();
        if outcome.is_ok() {
            self.stats.cleaned(cleanup_bytes);
            self.started = None;

            // Exclusion tells maintenance to discard the rejected proposal.
            // Once cleanup succeeds, Close has no remaining authority failure.
            if compacting
                || matches!(
                    self.outcome.failure,
                    Some(EngineError::PublicationExcluded { .. })
                )
            {
                self.outcome.failure = None;
            }
        }
        if outcome.is_ok()
            && let Some(deferred) = self.deferred.take()
        {
            if stopped {
                deferred
                    .completion
                    .send_replace(Some(Err(EngineError::Closed)));
            } else {
                let captured = recaptured.expect("deferred flush captured after install");
                let input = if deferred.input.capture().indexed_csn()
                    > captured.capture().indexed_csn()
                    && deferred.input.capture().base_manifest()
                        == captured.capture().base_manifest()
                {
                    deferred.input
                } else {
                    captured
                };
                if matches!(
                    self.queue(input, false, retry_round_timeout, idle, deferred.completion),
                    EnqueueBuild::Queued(_)
                ) {
                    return true;
                }
            }
        }
        self.enter(idle, round);
        false
    }

    /// Move the local directory to a cleanup task.
    fn take_cleanup(&mut self, idle: &watch::Sender<bool>) -> Cleanup {
        let cleanup = self.round.take_cleanup();
        idle.send_replace(false);
        cleanup
    }
}
impl CheckpointState {
    /// Release only the unsealed physical owner. Preserve its waiter across cuts.
    pub(in crate::write) fn return_physical(
        &mut self,
        idle: &watch::Sender<bool>,
    ) -> Option<Bundle> {
        if self.dispatch.pending.is_some() || self.cas_may_have_started() {
            return None;
        }
        let mut bundle = self.round.return_physical()?;
        bundle.waiter = Some(std::mem::replace(
            &mut self.published,
            watch::channel(None).0,
        ));
        self.round_deadline = None;
        self.started = None;
        self.enter(idle, Round::Idle);
        Some(bundle)
    }

    pub(in crate::write) fn prepare_publish(
        &mut self,
        publish_enabled: bool,
        idle: &watch::Sender<bool>,
    ) -> Result<PreparedPublish, EngineError> {
        if !publish_enabled {
            return Err(EngineError::Unsupported {
                operation: "checkpoint publication disabled",
            });
        }
        if let Some(error) = self.publication_failure() {
            return Err(error);
        }
        self.round
            .check_publishable(self.dispatch.pending.is_some())?;
        let remote = self.remote.clone().ok_or(EngineError::Unsupported {
            operation: "unbound checkpoint objects",
        })?;
        let head = self.dispatch.head.clone().ok_or_else(failed)?;
        let proposal = self.round.bundle().ok_or_else(failed)?.proposal.clone();
        let id = self
            .round
            .bundle()
            .and_then(|b| b.report.publication.clone())
            .ok_or_else(failed)?;
        if self
            .round_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            let e = EngineError::MaintenanceDeadline { phase: "upload" };
            self.outcome.failure = Some(e.clone());
            return Err(e);
        }
        self.round.start_upload()?;
        self.started = Some(Instant::now());
        self.local = LocalSample::default();
        idle.send_replace(false);
        self.dispatch.start();
        self.outcome.failure = None;
        let waiter =
            if let Some(sender) = self.round.bundle().and_then(|bundle| bundle.waiter.clone()) {
                self.published = sender;
                self.join(&id)
            } else {
                self.publication_waiter(&id)
            };
        Ok(PreparedPublish {
            remote,
            head,
            id,
            proposal,
            waiter,
        })
    }

    fn publication_waiter(&mut self, id: &str) -> PublicationWaiter {
        self.dispatch.attempts = 0;
        self.published = watch::channel(None).0;
        self.join(id)
    }

    fn join(&self, id: &str) -> PublicationWaiter {
        PublicationWaiter {
            health: self.health.clone(),
            publication_id: id.into(),
            completion: self.published.subscribe(),
        }
    }

    /// Join an active publication or transition an unresolved round into Resolve.
    pub(in crate::write) fn prepare_resolution(
        &mut self,
        id: &str,
        idle: &watch::Sender<bool>,
    ) -> Result<ResolutionStart, EngineError> {
        let pending = self.dispatch.resolve_owner(id, self.round.active())?;
        if self.round.active() {
            return Ok(ResolutionStart::AlreadyActive(self.join(id)));
        }
        let remote = if pending.confirmed.get().is_none() {
            Some(self.remote.clone().ok_or_else(failed)?)
        } else {
            None
        };
        self.round.resume(remote.is_none())?;
        self.outcome.failure = None;
        idle.send_replace(false);
        let waiter = self.publication_waiter(id);
        Ok(match remote {
            Some(remote) => ResolutionStart::Remote {
                remote,
                pending,
                waiter,
            },
            None => ResolutionStart::Local { pending, waiter },
        })
    }

    /// Record the step of the running publication task.
    pub(in crate::write) fn set_step(&mut self, step: Step) {
        if let Round::Publishing { step: current, .. } = &mut self.round {
            *current = step;
        }
    }

    pub(in crate::write) fn require_round_deadline(
        &self,
    ) -> Result<tokio::time::Instant, EngineError> {
        self.round_deadline.ok_or_else(failed)
    }

    pub(in crate::write) fn verify_freeze_owner(
        &self,
        proposal: &Arc<dyn Proposal>,
        id: &str,
    ) -> Result<(), EngineError> {
        if self.phase() != CheckpointPhase::Upload
            || !self.round.bundle().is_some_and(|bundle| {
                Arc::ptr_eq(&bundle.proposal, proposal)
                    && bundle.report.publication.as_deref() == Some(id)
            })
        {
            return Err(checkpoint::corrupt("freeze lost publication ownership"));
        }
        Ok(())
    }

    pub(in crate::write) fn compaction_uploaded_bytes(&self) -> Option<u64> {
        self.round.compaction_uploaded_bytes()
    }

    pub(in crate::write) fn set_pending_and_publish(&mut self, pending: Arc<PendingPublication>) {
        self.dispatch.pending = Some(pending);
        self.set_step(Step::Publish);
    }

    pub(in crate::write) fn record_cpu_wait(&mut self, elapsed: Duration) {
        if let Round::Publishing { step, .. } = self.round {
            self.stats.cpu_wait(step, elapsed);
        }
    }

    pub(in crate::write) fn record_current_error(
        &mut self,
        pending: &PendingPublication,
        key: &ObjectKey,
        source: ObjectError,
    ) {
        self.outcome.last_remote_error = Some(EngineError::RemotePublication {
            identity: Arc::new(pending.current.history.clone()),
            publication_id: pending.current.publication.clone(),
            phase: RemotePhase::CurrentCas,
            key: key.as_str().into(),
            cas_may_have_started: true,
            source,
        });
    }

    pub(super) fn owns(&self, p: &PendingPublication) -> bool {
        self.round.active() && self.dispatch.owns(p, self.target.as_ref())
    }

    pub(in crate::write) fn confirm(
        &mut self,
        p: &PendingPublication,
        head: Head,
    ) -> Result<Option<Bundle>, EngineError> {
        if !self.owns(p)
            || head.current != p.current
            || !matches!(self.round, Round::Publishing { .. })
        {
            return Err(checkpoint::corrupt("lost publication confirmation owner"));
        }
        p.confirmed
            .set(ConfirmedLocal {
                head,
                confirmed_at: tokio::time::Instant::now(),
                continuation: Default::default(),
            })
            .map_err(|_| failed())?;
        self.dispatch.barrier = None;
        self.outcome.failure = None;
        self.set_step(Step::Install);
        if matches!(p.mode, InstallMode::Advancing(_))
            && let Round::Publishing { bundle, .. } = self.round.take()
        {
            self.round = Round::Local { active: true };
            self.cleanup = DirectoryCleanup::running(&bundle.directory, 0);
            return Ok(Some(bundle));
        }
        Ok(None)
    }

    pub(super) fn record_local(&mut self, sample: LocalSample) {
        debug_assert!(
            self.dispatch
                .pending
                .as_ref()
                .is_some_and(|p| p.confirmed.get().is_some())
        );
        self.local = sample;
    }

    pub(in crate::write) fn record_advisory_failure(&mut self, failure: EngineError) {
        self.local.advisory_failure = Some(failure);
    }

    pub(in crate::write) fn claim_debt(
        &mut self,
        limit: usize,
    ) -> Option<checkpoint::build::Directory> {
        self.cleanup.claim(limit)
    }

    pub(in crate::write) fn early_cleanup(
        &mut self,
        directory: checkpoint::build::Directory,
        bytes: u64,
        result: Result<(), EngineError>,
        retry_interval: Duration,
        idle: &watch::Sender<bool>,
    ) {
        let DirectoryCleanup::Running { attempts, .. } = self.cleanup else {
            unreachable!("cleanup owner")
        };
        self.outcome.cleanup_failure = result.err();
        self.cleanup = if self.outcome.cleanup_failure.is_some() {
            DirectoryCleanup::Waiting {
                directory,
                attempts: attempts + 1,
                retry: Instant::now() + retry_interval,
            }
        } else {
            self.stats.cleaned(bytes);
            DirectoryCleanup::Clear
        };
        if matches!(self.round, Round::Cleaning { .. }) {
            let round = self.cleanup.finish_round();
            self.enter(idle, round);
        }
    }

    pub(in crate::write) fn complete_install(
        &mut self,
        head: Head,
        #[cfg(test)] uploaded: Option<u64>,
        #[cfg(test)] pending: &PendingPublication,
        #[cfg(test)] old: &ReadView,
    ) -> Option<Head> {
        #[cfg(test)]
        if uploaded.is_some()
            && let Some(window) = &mut self.install_window
        {
            window.record(
                &pending.original.current,
                old,
                &pending.current,
                &pending.prepared,
            );
        }

        self.dispatch.pending = None;
        self.outcome.failure = None;
        self.dispatch.head.replace(head)
    }

    pub(in crate::write) fn finish_publication(
        &mut self,
        idle: &watch::Sender<bool>,
        result: &Result<CommitPoint, EngineError>,
    ) -> FinishPublication {
        let diagnostic = self
            .stats
            .finish_upload(self.cas_may_have_started(), result);
        let pending = self.dispatch.pending.is_some();
        let attempts = self.dispatch.attempts as usize;
        let failure = result.as_ref().err().cloned();
        let disposition = failure
            .as_ref()
            .and_then(|error| self.dispatch.disposition(error));
        self.outcome.failure = failure
            .as_ref()
            .filter(|error| pending || error.retry_class() != crate::api::RetryClass::Lifecycle)
            .cloned();
        // A failed compaction proposal is cleaned at once; the bundle decides
        // `compacting` before and after the round ends.
        let compaction_failure = if self.compacting() && !pending && self.dispatch.barrier.is_none()
        {
            failure.clone()
        } else {
            None
        };
        let undispatched = self.dispatch.undispatched_capacity(failure.as_ref());
        let cleanup = self.end_publication(
            idle,
            result.is_err(),
            compaction_failure.is_some() || undispatched,
        );
        let published = self.published.clone();
        FinishPublication {
            disposition,
            attempts,
            failure,
            compaction_failure,
            cleanup,
            published,
            diagnostic,
        }
    }

    fn end_publication(
        &mut self,
        idle: &watch::Sender<bool>,
        failed: bool,
        cleanup: bool,
    ) -> Option<Cleanup> {
        let round = match self.round.take() {
            Round::Local { .. } if self.dispatch.pending.is_some() => {
                Round::Local { active: false }
            }
            Round::Local { .. } => {
                self.started = None;
                self.cleanup.finish_round()
            }
            Round::Publishing { bundle, step } if self.dispatch.pending.is_some() => {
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
            Some(self.take_cleanup(idle))
        } else {
            self.enter(idle, round);
            None
        }
    }
}

#[cfg(test)]
impl CheckpointState {
    pub(in crate::write) fn install_test_window(
        &mut self,
        window: super::install_window::InstallWindow,
    ) {
        assert!(self.install_window.is_none());
        self.install_window = Some(window);
    }

    pub(in crate::write) fn take_test_window(
        &mut self,
    ) -> Option<super::install_window::InstallWindow> {
        self.install_window.take()
    }

    pub(in crate::write) fn test_head(&self) -> Option<Head> {
        self.dispatch.head.clone()
    }

    pub(in crate::write) fn test_has_pending(&self) -> bool {
        self.dispatch.pending.is_some()
    }
}

#[test]
fn close_failure_keeps_cleanup_after_capacity_and_prefers_authority() {
    let mut state = CheckpointState::default();
    state.outcome.failure = Some(EngineError::Object(ObjectError::ResourceExhausted));
    assert!(state.close_failure().is_none());
    state.outcome.cleanup_failure = Some(EngineError::LocalIo(
        std::io::Error::other("cleanup").into(),
    ));
    assert!(matches!(
        state.close_failure(),
        Some(EngineError::LocalIo(_))
    ));
    state.outcome.failure = Some(EngineError::Object(ObjectError::Authorization(
        "publish".into(),
    )));
    assert!(matches!(
        state.close_failure(),
        Some(EngineError::Object(ObjectError::Authorization(_)))
    ));
    state.block_publication(checkpoint::corrupt("authority"), &watch::channel(0).0);
    assert!(matches!(
        state.close_failure(),
        Some(EngineError::Corruption { .. })
    ));
}

#[tokio::test]
async fn interrupted_cut_preserves_cleanup_debt_and_unrelated_failures() {
    use crate::checkpoint::build::{BuildExit, Directory, Failure};
    let mut state = CheckpointState::default();
    let idle = watch::channel(false).0;
    let dir = tempfile::tempdir().unwrap();
    let permit = Arc::new(tokio::sync::Semaphore::new(1))
        .acquire_owned()
        .await
        .unwrap();
    state.complete_build(
        &idle,
        Err(Failure {
            error: BuildExit::Interrupted(EngineError::Closed),
            cleanup_failure: Some(EngineError::LocalIo(
                std::io::Error::other("cleanup").into(),
            )),
            debt: Some(Directory::reserved(dir.path().join("cut"), permit)),
            utilization: Default::default(),
        }),
    );
    assert!(matches!(state.round, Round::Debt { .. }));
    assert!(state.outcome.failure.is_none());
    assert!(matches!(
        state.close_failure(),
        Some(EngineError::LocalIo(_))
    ));
    let mut state = CheckpointState::default();
    state.complete_build(
        &idle,
        Err(Failure {
            error: BuildExit::Failed(EngineError::Closed),
            cleanup_failure: None,
            debt: None,
            utilization: Default::default(),
        }),
    );
    assert!(matches!(state.close_failure(), Some(EngineError::Closed)));
}
