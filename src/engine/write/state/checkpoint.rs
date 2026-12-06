//! Pure checkpoint round, publication metadata, and remote control-object state.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::proposal::{Backend, Bundle, Proposal, UnavailableBackend};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::{self, LocalReady, Utilization};
use crate::common::identity::{LogIdentity, RevisionToken};
use crate::domain::error::{EngineError, RemotePhase, RetryClass};
use crate::object_store::control::{self, ControlBounds, ControlError};
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion,
    ReadTarget, WriteCondition,
};
use crate::storage::analytics::file_write::UploadStats;
use crate::visibility::ReadView;

type IoFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, ObjectError>> + Send + 'a>>;

/// Erased checkpoint consumer boundary. Composition supplies the concrete store.
pub(in crate::write) trait Objects: Send + Sync {
    fn read(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, Object>;
    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity>;
}

impl<O: MetadataObjects> Objects for O {
    fn read(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, Object> {
        Box::pin(MetadataObjects::read(self, target, limit))
    }

    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity> {
        Box::pin(MetadataObjects::put(self, key, bytes, condition))
    }
}

/// Control-object bounds of checkpoint publication. Composition derives them
/// once from configuration; publication code never reads Catalog limits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RemoteBounds {
    pub control: ControlBounds,
    pub operation_timeout: Duration,
}

impl RemoteBounds {
    /// Deadline of one remote operation that starts now.
    pub fn deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.operation_timeout
    }

    /// The same bounds with one request per resolution round. The caller owns
    /// the retry loop and its shared allowance.
    pub fn single_attempt(&self) -> ControlBounds {
        ControlBounds {
            attempts: 1,
            ..self.control
        }
    }
}

pub(in crate::write) struct Remote {
    objects: Arc<dyn Objects>,
    bounds: RemoteBounds,
}

impl Remote {
    pub(in crate::write) fn new<O: MetadataObjects>(objects: Arc<O>, bounds: RemoteBounds) -> Self {
        Self { objects, bounds }
    }

    pub(in crate::write) async fn put_immutable(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        deadline: tokio::time::Instant,
    ) -> Result<ObjectIdentity, ControlError> {
        let bounds = self.bounds.single_attempt();
        control::immutable(self, key, bytes, &bounds, deadline).await
    }

    pub(in crate::write) async fn put_conditional(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
        deadline: tokio::time::Instant,
    ) -> Result<ObjectIdentity, ObjectError> {
        let bounds = self.bounds.single_attempt();
        control::put(self, key, bytes, condition, &bounds, deadline).await
    }

    pub(in crate::write) async fn read_latest(
        &self,
        key: ObjectKey,
        limit: usize,
        deadline: tokio::time::Instant,
    ) -> Result<Object, ObjectError> {
        let bounds = self.bounds.single_attempt();
        control::read(self, ReadTarget::Latest(key), limit, &bounds, deadline).await
    }
}

impl MetadataObjects for Remote {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.objects.read(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.objects.put(key, bytes, condition).await
    }

    async fn close(&self) {} // Composition closes the shared adapter after all owners drain.
}

/// Map a control-object outcome of checkpoint publication to `EngineError`.
pub(in crate::write) fn remote_error(e: ControlError) -> EngineError {
    match e {
        ControlError::Object(e) => EngineError::Object(e),
        ControlError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "checkpoint remote metadata",
        },
        ControlError::InvalidInput(reason) => EngineError::InvalidInput { reason },
        ControlError::Corruption(reason) => EngineError::Corruption { reason },
        ControlError::Conflict(reason) => EngineError::Conflict { reason },
        ControlError::OutcomeUnknown { key } => {
            EngineError::Object(ObjectError::OutcomeUnknown(key))
        }
    }
}

/// Bounded latest completed pre-CAS round; these objects are possible orphans.
#[derive(Clone, Debug)]
pub struct OrphanDiagnostic {
    pub identity: LogIdentity,
    pub publication_id: String,
    pub prefix: String,
    pub attempted_objects: usize,
    pub possible_bytes: u64,
    pub last_key: String,
    pub outcome_unknown: bool,
}

#[derive(Clone)]
pub(in crate::write) struct FenceAttempt {
    pub(in crate::write) current: Current,
    pub(in crate::write) bytes: ObjectBytes,
    pub(in crate::write) version: ObjectVersion,
}

pub(in crate::write) struct Pending {
    pub retired_data: Vec<([u8; 32], u64)>,
    pub id: String,
    pub(in crate::write) original: Head,
    pub(in crate::write) current: Current,
    pub(in crate::write) bytes: ObjectBytes,
    pub(in crate::write) prepared: Arc<ReadView>,
    pub(in crate::write) catalog: Option<Result<Arc<Catalog>, EngineError>>,
    pub(in crate::write) pause: String,
    pub(in crate::write) fence: Mutex<Option<FenceAttempt>>,
}

/// Dropping this observer cannot stop upload, resolution, or installation.
#[must_use]
#[derive(Clone)]
pub struct PublicationTicket {
    /// Identity of the publication. Tickets that join it report the same value.
    pub publication_id: String,
    pub(in crate::write) completion: watch::Receiver<Option<Result<RevisionToken, EngineError>>>,
}

impl PublicationTicket {
    /// Wait for the publication result: the checkpoint revision or its error.
    /// Returns the component failure error when the owner ends without a result.
    pub async fn wait(mut self) -> Result<RevisionToken, EngineError> {
        loop {
            if let Some(result) = self.completion.borrow_and_update().clone() {
                return result;
            }
            self.completion
                .changed()
                .await
                .map_err(|_| EngineError::ComponentFailed {
                    component: "write",
                    reason: "service requires recovery".into(),
                })?;
        }
    }
}

#[derive(Clone, Debug)]
pub struct CheckpointSample {
    pub phase: CheckpointPhase,
    pub last_remote_error: Option<EngineError>,
    pub builds: u64,
    pub local_read_bytes: u64,
    pub cleaned_bytes: u64,
    pub upload_attempt_bytes: u64,
    pub data_files: u64,
    pub shredded_data_files: u64,
    pub shred_workspace_skips: u64,
    pub build_queue: Duration,
    pub upload_cpu_queue: Duration,
    pub upload_admission_wait: Duration,
    pub prepare_install_cpu_queue: Duration,
    pub sort_winners: Duration,
    pub data_encode: Duration,
    pub upload_files: Duration,
    pub freeze: Duration,
    pub overlay_rebase: Duration,
    pub exact_prepare: Duration,
    pub exact_shard_upload: Duration,
    pub exact_install: Duration,
    pub exact_shards_rewritten: u64,
    pub exact_shard_max_upload: Duration,
    pub exact_shard_max_bytes: u64,
    pub exact_shard_total_bytes: u64,
    pub publication_id: Option<String>,
    pub publication_age: Option<Duration>,
    pub attempts: u64,
    pub pause_age: Option<Duration>,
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
    pub(in crate::write) completion: watch::Receiver<Option<Result<LocalReady, EngineError>>>,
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
                .map_err(|_| EngineError::ComponentFailed {
                    component: "write",
                    reason: "service requires recovery".into(),
                })?;
        }
    }
}

struct Deferred {
    input: checkpoint::build::Input,
    completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
}

/// Cumulative checkpoint counters and the last orphan diagnostic. Samples and
/// logs read them; no protocol decision does.
#[derive(Default)]
struct Stats {
    #[cfg(test)]
    install_window: Option<super::install_window::InstallWindow>,
    builds: u64,
    local_read_bytes: u64,
    cleaned_bytes: u64,
    upload_attempt_bytes: u64,
    data_files: u64,
    shredded_data_files: u64,
    shred_workspace_skips: u64,
    build_queue: Duration,
    upload_cpu_queue: Duration,
    upload_admission_wait: Duration,
    prepare_install_cpu_queue: Duration,
    orphan_rounds: u64,
    possible_orphan_bytes: u64,
    last_orphan: Option<OrphanDiagnostic>,
}

/// Last outcome of each checkpoint activity. A new build round clears `failure`;
/// a new cleanup replaces `cleanup_failure`.
#[derive(Default)]
struct Outcome {
    failure: Option<EngineError>,
    cleanup_failure: Option<EngineError>,
    last_remote_error: Option<EngineError>,
}

/// Publication step of a retained local proposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::write) enum Step {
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
/// Only the transition methods of `CheckpointState` change it.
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
        bundle: Bundle,
        attempted: bool,
    },
    /// A publication task owns the round.
    Publishing {
        bundle: Bundle,
        step: Step,
    },
    /// A publication ended with a retained pending outcome. Resume or recover
    /// can follow.
    Unresolved {
        bundle: Bundle,
        step: Step,
    },
    /// The publication installed; local cleanup is due.
    Installed {
        bundle: Bundle,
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
    fn bundle(&self) -> Option<&Bundle> {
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
pub(in crate::write) struct RoundSnapshot {
    pub(in crate::write) phase: CheckpointPhase,
    /// A build is queued or a task owns the round.
    pub(in crate::write) working: bool,
    /// LocalReady and not yet attempted: a publication can start.
    pub(in crate::write) publishable: bool,
    pub(in crate::write) compacting: bool,
}

/// One capture of the checkpoint owner for automatic maintenance decisions.
pub(in crate::write) struct MaintenanceCapture {
    pub(in crate::write) round: RoundSnapshot,
    pub(in crate::write) pending: bool,
    pub(in crate::write) blocked: bool,
    /// Checkpoint objects are bound.
    pub(in crate::write) bound: bool,
    pub(in crate::write) attempts: usize,
    /// The cleanup failure first, then the last round failure.
    pub(in crate::write) failure: Option<EngineError>,
}

/// Orphan counters and compaction flag projected for a maintenance sample.
pub(in crate::write) struct OrphanSummary {
    pub(in crate::write) compacting: bool,
    pub(in crate::write) last_orphan: Option<OrphanDiagnostic>,
    pub(in crate::write) orphan_rounds: u64,
    pub(in crate::write) possible_orphan_bytes: u64,
}

pub(in crate::write) struct Cleanup {
    pub(in crate::write) directory: Option<checkpoint::build::Directory>,
    pub(in crate::write) proposal: Option<Arc<dyn Proposal>>,
    pub(in crate::write) compacting: bool,
}

pub(in crate::write) struct PreparedPublish {
    pub(in crate::write) remote: Arc<Remote>,
    pub(in crate::write) head: Head,
    pub(in crate::write) id: String,
    pub(in crate::write) proposal: Option<Arc<dyn Proposal>>,
    pub(in crate::write) ticket: PublicationTicket,
}

pub(in crate::write) enum ResolutionStart {
    AlreadyActive(PublicationTicket),
    Started {
        remote: Arc<Remote>,
        pending: Arc<Pending>,
        ticket: PublicationTicket,
    },
}

pub(in crate::write) struct FinishPublication {
    pub(in crate::write) pending: bool,
    pub(in crate::write) attempts: usize,
    pub(in crate::write) failure: Option<EngineError>,
    pub(in crate::write) compaction_failure: Option<EngineError>,
    pub(in crate::write) cleanup: Option<Cleanup>,
    pub(in crate::write) published: watch::Sender<Option<Result<RevisionToken, EngineError>>>,
    pub(in crate::write) diagnostic: Option<(OrphanDiagnostic, bool)>,
}

pub(in crate::write) struct CheckpointState {
    deferred: Option<Deferred>,
    round: Round,
    stats: Stats,
    outcome: Outcome,
    round_deadline: Option<tokio::time::Instant>,
    queued_at: Option<Instant>,
    upload_diagnostic: Option<OrphanDiagnostic>,
    cas_may_have_started: bool,
    paused_at: Option<Instant>,
    started: Option<Instant>,
    attempts: u64,
    remote: Option<Arc<Remote>>,
    head: Option<Head>,
    pending: Option<Arc<Pending>>,
    blocked: Option<EngineError>,
    published: watch::Sender<Option<Result<RevisionToken, EngineError>>>,
    target: Option<RevisionToken>,
    completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
    analytics_backend: Arc<dyn Backend>,
    utilization: Utilization,
}

impl Default for CheckpointState {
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
            analytics_backend: Arc::new(UnavailableBackend),
            utilization: Utilization::default(),
        }
    }
}

pub(in crate::write) enum EnqueueBuild {
    Existing(CheckpointTicket),
    ImmediateNoop(CheckpointTicket),
    Queued(CheckpointTicket),
}

fn component_failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "write",
        reason: "service requires recovery".into(),
    }
}

impl CheckpointState {
    pub(in crate::write) fn compacting(&self) -> bool {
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

    pub(in crate::write) fn close_failure(&self) -> Option<EngineError> {
        self.publication_failure().or_else(|| {
            self.failure()
                .filter(|error| error.retry_class() != crate::api::RetryClass::Capacity)
        })
    }

    /// No round exists: a new build or a handed-off proposal can start.
    pub(in crate::write) fn idle(&self) -> bool {
        matches!(self.round, Round::Idle)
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
        self.head = Some(head);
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
        if !self.idle() || self.pending.is_some() {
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
        self.stats.builds += 1;
        if let Some(queued) = self.queued_at.take() {
            self.stats.build_queue += queued.elapsed();
        }
        (
            self.analytics_backend.clone(),
            self.round_deadline
                .expect("scheduled checkpoint has a deadline"),
        )
    }

    pub(in crate::write) fn recovery_head_and_bounds(
        &self,
    ) -> Result<(Head, RemoteBounds), EngineError> {
        let head = self.head.clone().ok_or_else(component_failed)?;
        let remote = self.remote.clone().ok_or_else(component_failed)?;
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

    pub(in crate::write) fn maintenance_capture(&self) -> MaintenanceCapture {
        MaintenanceCapture {
            round: self.snapshot(),
            pending: self.pending.is_some(),
            blocked: self.blocked.is_some(),
            bound: self.remote.is_some(),
            attempts: self.attempts as usize,
            failure: self
                .outcome
                .cleanup_failure
                .clone()
                .or_else(|| self.outcome.failure.clone()),
        }
    }

    pub(in crate::write) fn pending_id_and_active(&self) -> Option<(String, bool)> {
        self.pending
            .as_ref()
            .map(|p| (p.id.clone(), self.round.active()))
    }

    pub(in crate::write) fn publication_task_flags(&self) -> (bool, bool) {
        (self.compacting(), self.pending.is_some())
    }

    pub(in crate::write) fn clear_round_failure(&mut self) {
        self.outcome.failure = None;
    }

    pub(in crate::write) fn orphan_summary(&self) -> OrphanSummary {
        OrphanSummary {
            compacting: self.compacting(),
            last_orphan: self.stats.last_orphan.clone(),
            orphan_rounds: self.stats.orphan_rounds,
            possible_orphan_bytes: self.stats.possible_orphan_bytes,
        }
    }

    pub(in crate::write) fn sample(&self) -> CheckpointSample {
        CheckpointSample {
            last_remote_error: self.outcome.last_remote_error.clone(),
            builds: self.stats.builds,
            local_read_bytes: self.stats.local_read_bytes,
            cleaned_bytes: self.stats.cleaned_bytes,
            upload_attempt_bytes: self.stats.upload_attempt_bytes,
            data_files: self.stats.data_files,
            shredded_data_files: self.stats.shredded_data_files,
            shred_workspace_skips: self.stats.shred_workspace_skips,
            phase: self.phase(),
            build_queue: self.stats.build_queue,
            upload_cpu_queue: self.stats.upload_cpu_queue,
            upload_admission_wait: self.stats.upload_admission_wait,
            prepare_install_cpu_queue: self.stats.prepare_install_cpu_queue,
            sort_winners: Duration::ZERO,
            data_encode: Duration::ZERO,
            upload_files: Duration::ZERO,
            freeze: Duration::ZERO,
            overlay_rebase: Duration::ZERO,
            exact_prepare: Duration::ZERO,
            exact_shard_upload: Duration::ZERO,
            exact_install: Duration::ZERO,
            exact_shards_rewritten: 0,
            exact_shard_max_upload: Duration::ZERO,
            exact_shard_max_bytes: 0,
            exact_shard_total_bytes: 0,
            publication_id: self
                .round
                .bundle()
                .and_then(|b| b.report.publication.clone()),
            publication_age: self.started.map(|s| s.elapsed()),
            pause_age: self.paused_at.map(|s| s.elapsed()),
            attempts: self.attempts,
            target: self.target.clone(),
            waiting_for_workspace: matches!(self.round, Round::Queued { .. }),
            utilization: self.utilization.clone(),
            failure: self.failure(),
            local_directory: match &self.round {
                Round::Debt { directory } => Some(directory.path.clone()),
                round => round.bundle().map(|b| b.directory.path.clone()),
            },
            cleanup_failure: self.outcome.cleanup_failure.clone(),
            cleanup_debt_bytes: match &self.round {
                Round::Debt { directory } => directory.bytes,
                _ => 0,
            },
        }
    }

    /// Replace the round and publish the derived idle signal. Each operation
    /// calls this once with its final round, so Close never sees a transient
    /// idle value.
    fn enter(&mut self, idle: &watch::Sender<bool>, round: Round) {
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
        self.target = Some(bundle.report.target.clone());
        self.utilization = bundle.report.utilization.clone();
        self.outcome.failure = None;
        self.round_deadline = Some(tokio::time::Instant::now() + retry_round_timeout);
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
            return Ok(EnqueueBuild::Existing(CheckpointTicket {
                completion: deferred.completion.subscribe(),
            }));
        }
        if matches!(self.round, Round::Cleaning { .. }) {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup in progress",
            });
        }
        if !matches!(self.round, Round::Idle) {
            return Ok(EnqueueBuild::Existing(CheckpointTicket {
                completion: self.completion.subscribe(),
            }));
        }
        let target = RevisionToken {
            identity: input.view.identity().clone(),
            revision: input.view.queryable(),
        };
        let checkpoint = input.view.checkpoint();
        self.target = Some(target.clone());
        self.outcome.failure = None;
        self.utilization = Utilization::default();
        self.completion = watch::channel(None).0;
        let ticket = CheckpointTicket {
            completion: self.completion.subscribe(),
        };
        if target.revision == checkpoint && !index_metadata_requested {
            self.completion.send_replace(Some(Ok(LocalReady {
                compaction: None,
                target,
                publication: None,
                utilization: Utilization::default(),
            })));
            return Ok(EnqueueBuild::ImmediateNoop(ticket));
        }
        self.round_deadline = Some(tokio::time::Instant::now() + retry_round_timeout);
        self.queued_at = Some(Instant::now());
        self.enter(idle, Round::Queued { input });
        Ok(EnqueueBuild::Queued(ticket))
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
        built: Result<Bundle, checkpoint::build::Failure>,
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
                self.outcome.failure = Some(failure.error.clone());
                self.outcome.cleanup_failure = failure.cleanup_failure;
                self.completion.send_replace(Some(Err(failure.error)));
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
        identity: &LogIdentity,
        idle: &watch::Sender<bool>,
    ) -> Result<Cleanup, EngineError> {
        if let Some(pending) = &self.pending {
            return Err(EngineError::PublicationUnknown {
                identity: identity.clone(),
                publication_id: pending.id.clone(),
            });
        }
        match self.round {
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
        let mut round = debt.map_or(Round::Idle, |directory| Round::Debt { directory });
        self.outcome.cleanup_failure = outcome.as_ref().err().cloned();
        if outcome.is_ok() {
            self.stats.cleaned_bytes = self.stats.cleaned_bytes.saturating_add(cleanup_bytes);
            self.started = None;
            self.paused_at = None;
            if compacting {
                self.outcome.failure = None;
            }
        }
        let deferred = if outcome.is_ok() {
            self.deferred.take()
        } else {
            None
        };
        let enqueue = if let Some(deferred) = deferred {
            if stopped {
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
                self.target = Some(RevisionToken {
                    identity: input.view.identity().clone(),
                    revision: input.view.queryable(),
                });
                let noop = input.view.queryable() == input.view.checkpoint();
                self.completion = deferred.completion;
                if noop {
                    self.completion.send_replace(Some(Ok(LocalReady {
                        compaction: None,
                        target: self.target.clone().expect("deferred target"),
                        publication: None,
                        utilization: Utilization::default(),
                    })));
                    false
                } else {
                    round = Round::Queued { input };
                    self.outcome.failure = None;
                    self.round_deadline = Some(tokio::time::Instant::now() + retry_round_timeout);
                    self.queued_at = Some(Instant::now());
                    true
                }
            }
        } else {
            false
        };
        self.enter(idle, round);
        enqueue
    }

    /// Check that an explicit publication can start from this round.
    fn check_publishable(&self) -> Result<(), EngineError> {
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

    /// Validate and transition an unattempted LocalReady round into Upload.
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
        if let Some(error) = &self.blocked {
            return Err(error.clone());
        }
        self.check_publishable()?;
        let remote = self.remote.clone().ok_or(EngineError::Unsupported {
            operation: "unbound checkpoint objects",
        })?;
        let head = self.head.clone().ok_or_else(component_failed)?;
        let proposal = self.round.bundle().map(|b| b.proposal.clone());
        let id = self
            .round
            .bundle()
            .and_then(|b| b.report.publication.clone())
            .ok_or_else(component_failed)?;
        if self
            .round_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            let e = EngineError::MaintenanceDeadline { phase: "upload" };
            self.outcome.failure = Some(e.clone());
            return Err(e);
        }
        match self.round.take() {
            Round::Ready {
                bundle,
                attempted: false,
            } => {
                self.started = Some(Instant::now());
                self.enter(
                    idle,
                    Round::Publishing {
                        bundle,
                        step: Step::Upload,
                    },
                );
            }
            round => {
                self.round = round;
                return Err(component_failed());
            }
        }
        self.cas_may_have_started = false;
        self.attempts = 0;
        self.outcome.failure = None;
        self.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.clone(),
            completion: self.published.subscribe(),
        };
        Ok(PreparedPublish {
            remote,
            head,
            id,
            proposal,
            ticket,
        })
    }

    /// Join an active publication or transition an unresolved round into Resolve.
    pub(in crate::write) fn prepare_resolution(
        &mut self,
        id: &str,
        idle: &watch::Sender<bool>,
    ) -> Result<ResolutionStart, EngineError> {
        let pending =
            self.pending
                .clone()
                .filter(|p| p.id == id)
                .ok_or_else(|| EngineError::Conflict {
                    reason: "no exact pending publication".into(),
                })?;
        if self.round.active() {
            return Ok(ResolutionStart::AlreadyActive(PublicationTicket {
                publication_id: id.into(),
                completion: self.published.subscribe(),
            }));
        }
        if let Some(e) = &self.blocked
            && !matches!(e, EngineError::PublicationUnknown { .. })
        {
            return Err(e.clone());
        }
        let remote = self.remote.clone().ok_or_else(component_failed)?;
        match self.round.take() {
            Round::Unresolved { bundle, .. } => {
                self.enter(
                    idle,
                    Round::Publishing {
                        bundle,
                        step: Step::Resolve,
                    },
                );
            }
            round => {
                self.round = round;
                return Err(component_failed());
            }
        }
        self.attempts = 0;
        self.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.into(),
            completion: self.published.subscribe(),
        };
        Ok(ResolutionStart::Started {
            remote,
            pending,
            ticket,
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
        self.round_deadline.ok_or_else(component_failed)
    }

    pub(in crate::write) fn record_freeze_stats(
        &mut self,
        stats: &UploadStats,
        history: &LogIdentity,
        id: &str,
    ) {
        self.stats.local_read_bytes += stats.read_bytes;
        self.stats.upload_attempt_bytes += stats.attempt_bytes;
        self.stats.upload_admission_wait += Duration::from_micros(stats.admission_wait_us);
        self.stats.data_files += stats.data_files;
        self.stats.shredded_data_files += stats.shredded_data_files;
        self.stats.shred_workspace_skips += stats.shred_workspace_skips;
        self.upload_diagnostic = Some(OrphanDiagnostic {
            identity: history.clone(),
            publication_id: id.into(),
            prefix: format!("rust-analytics-1/checkpoint/{id}"),
            attempted_objects: stats.objects,
            possible_bytes: stats.bytes,
            last_key: stats.last_key.clone(),
            outcome_unknown: false,
        });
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

    pub(in crate::write) fn mark_paused(&mut self) {
        self.paused_at = Some(Instant::now());
        self.set_step(Step::PrepareInstall);
    }

    pub(in crate::write) fn clear_paused(&mut self) {
        self.paused_at = None;
    }

    pub(in crate::write) fn set_pending_and_publish(&mut self, pending: Arc<Pending>) {
        self.pending = Some(pending);
        self.set_step(Step::Publish);
    }

    pub(in crate::write) fn record_cpu_wait(&mut self, elapsed: Duration) {
        if let Round::Publishing { step, .. } = self.round {
            match step {
                Step::Upload => self.stats.upload_cpu_queue += elapsed,
                Step::PrepareInstall => self.stats.prepare_install_cpu_queue += elapsed,
                _ => {}
            }
        }
    }

    pub(in crate::write) fn record_upload_object(&mut self, key: &str, bytes: u64) {
        if let Some(d) = &mut self.upload_diagnostic {
            d.attempted_objects += 1;
            d.possible_bytes = d.possible_bytes.saturating_add(bytes);
            d.last_key = key.into();
        }
    }

    pub(in crate::write) fn record_upload_attempt_bytes(&mut self, bytes: u64) {
        self.stats.upload_attempt_bytes += bytes;
    }

    pub(in crate::write) fn record_failed_upload_attempt(&mut self) -> bool {
        self.attempts += 1;
        self.cas_may_have_started
    }

    pub(in crate::write) fn cas_may_have_started(&self) -> bool {
        self.cas_may_have_started
    }

    pub(in crate::write) fn admit_cas_attempt(
        &mut self,
        dropped: bool,
        drop_pending: Option<&str>,
    ) -> Result<(), (EngineError, Option<Arc<Pending>>)> {
        if !self.cas_may_have_started && dropped {
            Err((EngineError::Dropped, self.pending.take()))
        } else if !self.cas_may_have_started
            && let Some(operation) = drop_pending
        {
            Err((
                EngineError::DropPending {
                    operation: operation.into(),
                },
                self.pending.take(),
            ))
        } else {
            self.attempts += 1;
            self.cas_may_have_started = true;
            Ok(())
        }
    }

    pub(in crate::write) fn record_fence_attempt(&mut self) {
        self.attempts += 1;
    }

    pub(in crate::write) fn abort_pre_uncertain_cas(
        &mut self,
        divergent_failure: Option<EngineError>,
        index_changed: &watch::Sender<u64>,
    ) -> Option<Arc<Pending>> {
        if let Some(error) = divergent_failure {
            self.blocked = Some(error);
            index_changed.send_modify(|n| *n = n.wrapping_add(1));
        }
        self.pending.take()
    }

    pub(in crate::write) fn discard_if_never_dispatched(
        &mut self,
        uncertain: bool,
    ) -> Option<Option<Arc<Pending>>> {
        if !uncertain && !self.cas_may_have_started {
            Some(self.pending.take())
        } else {
            None
        }
    }

    pub(in crate::write) fn record_current_error(
        &mut self,
        pending: &Pending,
        key: &ObjectKey,
        source: ObjectError,
    ) {
        self.outcome.last_remote_error = Some(EngineError::RemotePublication {
            identity: Arc::new(pending.current.history.clone()),
            publication_id: pending.id.clone(),
            phase: RemotePhase::CurrentCas,
            key: key.as_str().into(),
            cas_may_have_started: true,
            source,
        });
    }

    pub(in crate::write) fn record_excluded(&mut self, head: Head) {
        self.head = Some(head);
        self.pending = None;
        self.blocked = None;
    }

    pub(in crate::write) fn block_publication(
        &mut self,
        error: EngineError,
        index_changed: &watch::Sender<u64>,
    ) {
        self.blocked = Some(error);
        index_changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(in crate::write) fn compaction_uploaded_bytes(&self) -> Option<u64> {
        self.round
            .bundle()
            .filter(|bundle| bundle.proposal.physical_rewrite())
            .map(|bundle| bundle.proposal.stats().attempt_bytes)
    }

    pub(in crate::write) fn complete_install(
        &mut self,
        head: Head,
        #[cfg(test)] uploaded: Option<u64>,
        #[cfg(test)] pending: &Pending,
        #[cfg(test)] old: &ReadView,
    ) {
        #[cfg(test)]
        if uploaded.is_some()
            && let Some(window) = &mut self.stats.install_window
        {
            window.record(
                &pending.original.current,
                old,
                &pending.current,
                &pending.prepared,
            );
        }
        self.head = Some(head);
        self.paused_at = None;
        self.pending = None;
        self.blocked = None;
    }

    /// Finalize a completed publication task and collect diagnostics / cleanup work.
    pub(in crate::write) fn finish_publication(
        &mut self,
        identity: &LogIdentity,
        idle: &watch::Sender<bool>,
        result: &Result<RevisionToken, EngineError>,
    ) -> FinishPublication {
        let mut diagnostic = None;
        if result.is_err() && !self.cas_may_have_started {
            if let Some(mut orphan) = self.upload_diagnostic.take() {
                orphan.outcome_unknown = matches!(
                    result,
                    Err(EngineError::RemotePublication {
                        source: ObjectError::OutcomeUnknown(_)
                            | ObjectError::Unclassified { writing: true, .. },
                        ..
                    })
                );
                self.stats.orphan_rounds = self.stats.orphan_rounds.saturating_add(1);
                self.stats.possible_orphan_bytes = self
                    .stats
                    .possible_orphan_bytes
                    .saturating_add(orphan.possible_bytes);
                diagnostic = Some((orphan.clone(), self.stats.last_orphan.is_some()));
                self.stats.last_orphan = Some(orphan);
            }
        } else {
            self.upload_diagnostic = None;
        }
        let pending = self.pending.is_some();
        let attempts = self.attempts as usize;
        let failure = result.as_ref().err().cloned();
        self.outcome.failure = if failure
            .as_ref()
            .is_some_and(|e| e.retry_class() == RetryClass::Lifecycle)
        {
            self.pending
                .as_ref()
                .map(|p| EngineError::PublicationUnknown {
                    identity: identity.clone(),
                    publication_id: p.id.clone(),
                })
        } else {
            failure.clone()
        };
        // A failed compaction proposal is cleaned at once; the bundle decides
        // `compacting` before and after the round ends.
        let compaction_failure = if self.compacting() && !pending && self.blocked.is_none() {
            failure.clone()
        } else {
            None
        };
        let cleanup = self.end_publication(idle, result.is_err(), compaction_failure.is_some());
        let published = self.published.clone();
        FinishPublication {
            pending,
            attempts,
            failure,
            compaction_failure,
            cleanup,
            published,
            diagnostic,
        }
    }

    #[cfg(test)]
    pub(in crate::write) fn install_test_window(
        &mut self,
        window: super::install_window::InstallWindow,
    ) {
        assert!(self.stats.install_window.is_none());
        self.stats.install_window = Some(window);
    }

    #[cfg(test)]
    pub(in crate::write) fn take_test_window(
        &mut self,
    ) -> Option<super::install_window::InstallWindow> {
        self.stats.install_window.take()
    }

    #[cfg(test)]
    pub(in crate::write) fn test_head(&self) -> Option<Head> {
        self.head.clone()
    }

    #[cfg(test)]
    pub(in crate::write) fn test_has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// End the publication task. A retained pending outcome leaves the round
    /// Unresolved; a failure without it leaves an attempted LocalReady; success
    /// leaves Installed. With `cleanup`, the round goes on to Cleaning and the
    /// caller runs the returned cleanup.
    fn end_publication(
        &mut self,
        idle: &watch::Sender<bool>,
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
            Some(self.take_cleanup(idle))
        } else {
            self.enter(idle, round);
            None
        }
    }

    /// Move the local directory to a cleanup task: Cleaning.
    fn take_cleanup(&mut self, idle: &watch::Sender<bool>) -> Cleanup {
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
        self.enter(idle, Round::Cleaning { compacting });
        Cleanup {
            directory,
            proposal,
            compacting,
        }
    }
}
