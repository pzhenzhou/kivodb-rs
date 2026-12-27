//! Round resources, publication capabilities and observers.
//! Only the checkpoint owner may move a bundle between stages.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::checkpoint_local::{CatchUp, ConfirmedLocal, LocalSample};
use super::checkpoint_remote::Remote;
use super::proposal::{Bundle, Proposal};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::checkpoint::build::Directory;
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::{self, LocalReady, Utilization};
use crate::common::identity::{CommitPoint, TableHistory};
use crate::domain::error::EngineError;
use crate::object_store::{ObjectBytes, ObjectVersion};
use crate::visibility::ReadView;
/// Bounded latest completed pre-CAS round; these objects are possible orphans.
#[derive(Clone, Debug)]
pub struct OrphanDiagnostic {
    pub identity: TableHistory,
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

#[must_use]
pub(in crate::write) struct PhysicalCompletionBudget {
    pub(in crate::write) relocation: super::proposal::Relocation,
    pub(in crate::write) lease: Arc<crate::resources::Lease>,
    pub(in crate::write) suffix: Arc<crate::write::lanes::PhysicalSuffix>,
    pub(in crate::write) limit: u64,
}

pub(in crate::write) enum InstallMode {
    Paused(String),
    Physical(Box<PhysicalCompletionBudget>),
    Carry,
    Advancing(Box<Mutex<Option<CatchUp>>>),
}
impl InstallMode {
    pub(in crate::write) fn pause(&self) -> Option<&str> {
        match self {
            Self::Paused(token) => Some(token),
            Self::Advancing(_) | Self::Physical(_) | Self::Carry => None,
        }
    }
}

/// Current owns the publication identity. Its immutable wire bytes are the
/// exact CAS proposal. An empty confirmation cell means AwaitingRemote.
/// Only CheckpointState::confirm can advance it to ConfirmedLocal.
pub(in crate::write) struct PendingPublication {
    pub(in crate::write) manifest_attempt_bytes: u64,
    pub(in crate::write) original: Head,
    pub(in crate::write) current: Current,
    pub(in crate::write) bytes: ObjectBytes,
    pub(in crate::write) prepared: Arc<ReadView>,
    pub(in crate::write) catalog: Option<Result<Arc<Catalog>, EngineError>>,
    pub(in crate::write) mode: InstallMode,
    pub(in crate::write) confirmed: std::sync::OnceLock<ConfirmedLocal>,
    pub(in crate::write) authority: crate::protection::PreparedAuthority,
    pub(in crate::write) fence: Mutex<Option<FenceAttempt>>,
}

async fn wait_for_completion<T: Clone>(
    mut receiver: watch::Receiver<Option<Result<T, EngineError>>>,
) -> Result<T, EngineError> {
    loop {
        if let Some(result) = receiver.borrow_and_update().clone() {
            return result;
        }
        receiver
            .changed()
            .await
            .map_err(|_| crate::write::failed())?;
    }
}

/// Dropping this observer cannot stop upload, resolution, or installation.
#[must_use]
#[derive(Clone)]
pub struct PublicationWaiter {
    /// Identity of the publication. Waiters that join it report the same value.
    pub publication_id: String,
    pub(in crate::write) completion: watch::Receiver<Option<Result<CommitPoint, EngineError>>>,
}

impl PublicationWaiter {
    /// Wait for the publication result: the checkpoint CSN or its error.
    /// Returns the component failure error when the owner ends without a result.
    pub async fn wait(self) -> Result<CommitPoint, EngineError> {
        wait_for_completion(self.completion).await
    }
}

#[derive(Clone, Debug)]
pub struct CheckpointSample {
    pub local: LocalSample,
    pub phase: CheckpointPhase,
    pub last_remote_error: Option<EngineError>,
    pub builds: u64,
    pub local_read_bytes: u64,
    pub cleaned_bytes: u64,
    pub upload_attempt_bytes: u64,
    /// Attempt bytes by class in order of Base, patch, PK delta, PK shard,
    /// other metadata and manifest. Includes repeated immutable PUTs.
    pub attempts_by_class: [u64; 6],
    pub data_files: u64,
    pub shredded_data_files: u64,
    pub shred_workspace_skips: u64,
    pub build_queue: Duration,
    pub upload_cpu_queue: Duration,
    pub upload_admission_wait: Duration,
    pub prepare_install_cpu_queue: Duration,
    /// Sub-stages included in sort_winners.
    pub cut_endpoint: Duration,
    pub prepare_columns: Duration,
    /// Attempted advancing preparation only. Rejected work overlaps the other
    /// counters. Encode time includes mandatory FIFO wait.
    pub prepare_columns_files: u64,
    pub prepare_columns_blocks: u64,
    pub prepare_columns_new_rows: u64,
    pub prepare_columns_carried_rows: u64,
    pub prepare_columns_read_decode_us: u64,
    pub prepare_columns_encode_us: u64,
    pub prepare_columns_jobs_wait_us: u64,
    pub prepare_columns_rejected_files: u64,
    pub prepare_columns_rejected_us: u64,
    pub prepare_columns_dense_rejections: u64,
    pub prepare_columns_density_rejections: u64,
    pub sort_winners: Duration,
    pub data_encode: Duration,
    pub upload_files: Duration,
    pub freeze: Duration,
    pub compaction_queue: Duration,
    pub physical_remap: Duration,
    pub current_cas: Duration,
    pub local_switch: Duration,
    /// Advancing priority pauses released by a switch or a failed attempt.
    pub advancing_index_pause_count: u64,
    /// Cumulative time with Q paused for advancing priority.
    pub advancing_index_pause_total_us: u64,
    /// Longest advancing priority pause over the table lifetime.
    pub advancing_index_pause_max_us: u64,
    /// Advancing attempts that lost the equal-Q switch.
    pub catch_up_switch_races: u64,
    /// Priority acquisitions due to pool pressure before the retry limit.
    pub priority_pool_pressure_count: u64,
    /// Sum of live Q minus the completed endpoint at priority acquisition.
    pub priority_delta_revisions_total: u64,
    /// Largest priority suffix over the table lifetime, in revisions.
    pub priority_delta_revisions_max: u64,
    /// Priority predecessor lookup time, including lookup waits.
    pub priority_lookup_us: u64,
    /// Time executing priority rebinds on blocking workers.
    pub priority_rebind_us: u64,
    /// Priority rebind queue time through permit acquisition and worker dispatch.
    pub priority_cpu_queue_us: u64,
    /// Time retiring completed priority work after releasing the pause.
    pub priority_release_roots_us: u64,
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
    pub target: Option<CommitPoint>,
    pub waiting_for_workspace: bool,
    pub utilization: Utilization,
    pub failure: Option<EngineError>,
    pub local_directory: Option<std::path::PathBuf>,
    pub cleanup_debt_bytes: u64,
    pub cleanup_failure: Option<EngineError>,
}

/// Cancellation drops only observation. Build and cleanup remain service-owned.
#[derive(Clone)]
pub struct PendingCheckpointBuild {
    pub(in crate::write) completion: watch::Receiver<Option<Result<LocalReady, EngineError>>>,
}

impl PendingCheckpointBuild {
    pub async fn wait(self) -> Result<LocalReady, EngineError> {
        wait_for_completion(self.completion).await
    }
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
    pub(super) fn phase(self) -> CheckpointPhase {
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
pub(super) enum Round {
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
    /// An advancing CAS is confirmed. No build permit is needed.
    Local {
        active: bool,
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

/// Demand follows an advancing round through local readiness and resolution.
#[derive(Default)]
pub(super) struct Activity {
    service: Option<crate::resources::pressure::Pressure>,
    advancing: Option<crate::resources::pressure::Demand>,
}

impl Activity {
    pub(super) fn new(service: crate::resources::pressure::Pressure) -> Self {
        Self {
            service: Some(service),
            advancing: None,
        }
    }

    pub(super) fn observe(&mut self, round: &Round) {
        match round {
            Round::Queued { input }
                if input.capture().indexed_csn() > input.capture().checkpoint_csn() =>
            {
                self.advancing = self.service.as_ref().map(|s| s.checkpoint());
            }
            Round::Idle | Round::Installed { .. } | Round::Debt { .. } | Round::Cleaning { .. } => {
                self.advancing = None
            }
            _ => {}
        }
    }
}

impl Round {
    pub(in crate::write) fn compaction_uploaded_bytes(&self) -> Option<u64> {
        self.bundle()
            .filter(|bundle| bundle.proposal.compacting())
            .map(|bundle| bundle.proposal.stats().charged_bytes())
    }

    pub(super) fn bundle(&self) -> Option<&Bundle> {
        match self {
            Round::Ready { bundle, .. }
            | Round::Publishing { bundle, .. }
            | Round::Unresolved { bundle, .. }
            | Round::Installed { bundle } => Some(bundle),
            Round::Idle
            | Round::Local { .. }
            | Round::Queued { .. }
            | Round::Building
            | Round::Cleaning { .. }
            | Round::Debt { .. } => None,
        }
    }

    /// A worker or a publication task runs.
    pub(super) fn active(&self) -> bool {
        matches!(
            self,
            Round::Building | Round::Publishing { .. } | Round::Local { active: true }
        )
    }

    /// A build is queued or a task owns the round.
    pub(super) fn working(&self) -> bool {
        matches!(
            self,
            Round::Queued { .. }
                | Round::Building
                | Round::Publishing { .. }
                | Round::Local { active: true }
                | Round::Cleaning { .. }
        )
    }

    pub(super) fn take(&mut self) -> Round {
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
    pub(in crate::write) target: Option<u64>,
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

pub(in crate::write) enum Cleanup {
    Empty,
    Directory(checkpoint::build::Directory),
    Bundle {
        directory: checkpoint::build::Directory,
        proposal: Arc<dyn Proposal>,
    },
}

impl Cleanup {
    pub(in crate::write) fn compacting(&self) -> bool {
        matches!(self,Self::Bundle{proposal,..} if proposal.compacting())
    }
}

pub(in crate::write) struct PreparedPublish {
    pub(in crate::write) remote: Arc<Remote>,
    pub(in crate::write) head: Head,
    pub(in crate::write) id: String,
    pub(in crate::write) proposal: Arc<dyn Proposal>,
    pub(in crate::write) waiter: PublicationWaiter,
}

pub(in crate::write) enum ResolutionStart {
    AlreadyActive(PublicationWaiter),
    Local {
        pending: Arc<PendingPublication>,
        waiter: PublicationWaiter,
    },
    Remote {
        remote: Arc<Remote>,
        pending: Arc<PendingPublication>,
        waiter: PublicationWaiter,
    },
}

pub(in crate::write) struct FinishPublication {
    pub(in crate::write) pending: bool,
    pub(in crate::write) attempts: usize,
    pub(in crate::write) failure: Option<EngineError>,
    pub(in crate::write) compaction_failure: Option<EngineError>,
    pub(in crate::write) cleanup: Option<Cleanup>,
    pub(in crate::write) published: watch::Sender<Option<Result<CommitPoint, EngineError>>>,
    pub(in crate::write) diagnostic: Option<(OrphanDiagnostic, bool)>,
}

pub(in crate::write) enum EnqueueBuild {
    Existing(PendingCheckpointBuild),
    ImmediateNoop(PendingCheckpointBuild),
    Queued(PendingCheckpointBuild),
}

impl Round {
    pub(in crate::write) fn compacting(&self) -> bool {
        match self {
            Round::Cleaning { compacting } => *compacting,
            round => round
                .bundle()
                .is_some_and(|bundle| bundle.proposal.compacting()),
        }
    }

    pub fn phase(&self) -> CheckpointPhase {
        match self {
            Round::Idle => CheckpointPhase::Idle,
            Round::Queued { .. } | Round::Building => CheckpointPhase::Build,
            Round::Ready { .. } => CheckpointPhase::LocalReady,
            Round::Publishing { step, .. } | Round::Unresolved { step, .. } => step.phase(),
            Round::Installed { .. } | Round::Local { .. } => CheckpointPhase::Install,
            Round::Cleaning { .. } => CheckpointPhase::Cleaning,
            Round::Debt { .. } => CheckpointPhase::CleanupDebt,
        }
    }

    /// Check that an explicit publication can start from this round.
    pub(super) fn check_publishable(&self, pending: bool) -> Result<(), EngineError> {
        let owner = EngineError::ResourceExhausted {
            resource: "checkpoint publication owner",
        };
        if pending {
            return Err(owner);
        }
        match self {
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
            | Round::Local { .. }
            | Round::Unresolved { .. }
            | Round::Installed { .. }
            | Round::Cleaning { .. } => Err(owner),
        }
    }

    pub(super) fn take_cleanup(&mut self) -> Cleanup {
        let compacting = self.compacting();
        let cleanup = match self.take() {
            Round::Ready { bundle, .. }
            | Round::Publishing { bundle, .. }
            | Round::Unresolved { bundle, .. }
            | Round::Installed { bundle } => Cleanup::Bundle {
                directory: bundle.directory,
                proposal: bundle.proposal,
            },
            Round::Debt { directory } => Cleanup::Directory(directory),
            Round::Idle
            | Round::Local { .. }
            | Round::Queued { .. }
            | Round::Building
            | Round::Cleaning { .. } => Cleanup::Empty,
        };
        *self = Round::Cleaning { compacting };
        cleanup
    }
}
impl Round {
    pub(super) fn return_physical(&mut self) -> Option<Bundle> {
        if !matches!(self,Round::Publishing{bundle,step:Step::Upload} if bundle.proposal.mode()==crate::write::proposal::ProposalMode::PhysicalRewrite)
        {
            return None;
        }
        let Round::Publishing { bundle, .. } = self.take() else {
            unreachable!()
        };
        Some(bundle)
    }

    pub(super) fn start_upload(&mut self) -> Result<(), EngineError> {
        *self = match self.take() {
            Round::Ready {
                bundle,
                attempted: false,
            } => Round::Publishing {
                bundle,
                step: Step::Upload,
            },
            prior => {
                *self = prior;
                return Err(checkpoint::corrupt("upload lost ready owner"));
            }
        };
        Ok(())
    }

    pub(super) fn resume(&mut self, confirmed: bool) -> Result<(), EngineError> {
        *self = match self.take() {
            Round::Local { active: false } if confirmed => Round::Local { active: true },
            Round::Unresolved { bundle, .. } => Round::Publishing {
                bundle,
                step: if confirmed {
                    Step::Install
                } else {
                    Step::Resolve
                },
            },
            prior => {
                *self = prior;
                return Err(checkpoint::corrupt("resume lost owner"));
            }
        };
        Ok(())
    }

    pub(super) fn can_clean(&self) -> Result<(), EngineError> {
        match self {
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
        Ok(())
    }
}

#[derive(Default)]
pub(super) enum DirectoryCleanup {
    #[default]
    Clear,
    Waiting {
        directory: Directory,
        retry: Instant,
        attempts: usize,
    },
    // The blocking owner holds the permit until cleanup finishes.
    Running {
        path: std::path::PathBuf,
        bytes: u64,
        attempts: usize,
    },
}

impl DirectoryCleanup {
    pub(super) fn project(&self, round: &Round) -> (Option<std::path::PathBuf>, u64) {
        match self {
            Self::Waiting { directory, .. } => (Some(directory.path.clone()), directory.bytes),
            Self::Running {
                path,
                bytes,
                attempts,
            } => (Some(path.clone()), if *attempts == 0 { 0 } else { *bytes }),
            Self::Clear => match round {
                Round::Debt { directory } => (Some(directory.path.clone()), directory.bytes),
                _ => (round.bundle().map(|b| b.directory.path.clone()), 0),
            },
        }
    }

    pub(super) fn running(directory: &Directory, attempts: usize) -> Self {
        Self::Running {
            path: directory.path.clone(),
            bytes: directory.bytes,
            attempts,
        }
    }

    pub(super) fn claim(&mut self, limit: usize) -> Option<Directory> {
        let Self::Waiting {
            directory,
            retry,
            attempts,
        } = self
        else {
            return None;
        };
        if *attempts >= limit || *retry > Instant::now() {
            return None;
        }
        let running = Self::running(directory, *attempts);
        let Self::Waiting { directory, .. } = std::mem::replace(self, running) else {
            unreachable!()
        };
        Some(directory)
    }

    pub(super) fn finish_round(&mut self) -> Round {
        match self {
            Self::Clear => Round::Idle,
            Self::Running { .. } => Round::Cleaning { compacting: false },
            Self::Waiting { .. } => {
                let Self::Waiting { directory, .. } = std::mem::take(self) else {
                    unreachable!()
                };
                Round::Debt { directory }
            }
        }
    }
}
