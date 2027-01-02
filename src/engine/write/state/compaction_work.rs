//! Compaction ownership from queue admission through publication.
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, watch};

use super::{
    Bundle, CheckpointState, CommitPoint, EngineError, Outcome, PendingCheckpointBuild, Readers,
    checkpoint,
};
use crate::resources::pressure::Job;

struct AutomaticCheck {
    result: oneshot::Sender<Result<Outcome, EngineError>>,
    explicit_joined: bool,
}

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
        bundle: Bundle,
    },
    /// The checkpoint round owns the bundle.
    HandedOff,
    CatchUp,
    /// The directory of a failed build or a failed Close cleanup. It keeps its
    /// reservation.
    Debt {
        directory: checkpoint::build::Directory,
    },
}

/// Build ownership is independent of flush. The gate serializes admission with
/// close. Publication takes checkpoint then work when handing off a ready bundle.
pub(crate) struct Work {
    readers: Option<Readers>,
    stage: Stage,
    control: Option<Arc<Job>>,
    target: Option<CommitPoint>,
    automatic: Option<AutomaticCheck>,
    completion: watch::Sender<Option<Result<checkpoint::LocalReady, EngineError>>>,
    idle: watch::Sender<bool>,
    failure: Option<EngineError>,
    builds: u64,
}

impl Default for Work {
    fn default() -> Self {
        Self {
            readers: None,
            stage: Stage::Idle,
            control: None,
            target: None,
            automatic: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            failure: None,
            builds: 0,
        }
    }
}

pub(in crate::write) enum BeginCheck {
    Started(
        PendingCheckpointBuild,
        Option<oneshot::Receiver<Result<Outcome, EngineError>>>,
    ),
    Existing(PendingCheckpointBuild),
}

impl Work {
    /// A check, a build, a ready bundle or a handed-off bundle exists.
    pub(in crate::write) fn busy(&self) -> bool {
        !matches!(self.stage, Stage::Idle | Stage::Debt { .. })
    }

    /// Sample active work and starts from the same owner.
    pub(super) fn activity(&self) -> (bool, u64) {
        (self.busy(), self.builds)
    }

    /// A built bundle waits for handoff.
    pub(in crate::write) fn ready(&self) -> bool {
        matches!(self.stage, Stage::Ready { .. })
    }

    /// Capture `(busy, ready, has_readers)` for one maintenance decision.
    pub(in crate::write) fn status(&self) -> (bool, bool, bool) {
        (self.busy(), self.ready(), self.readers.is_some())
    }

    /// Bind compaction readers while no compaction work is active.
    pub(in crate::write) fn bind_readers(&mut self, readers: Readers) -> Result<(), EngineError> {
        if self.busy() {
            return Err(EngineError::Conflict {
                reason: "compaction dependencies active".into(),
            });
        }
        self.readers = Some(readers);
        Ok(())
    }

    /// Readers for an in-flight check.
    pub(in crate::write) fn readers_for_check(&self) -> Option<Readers> {
        self.busy().then(|| self.readers.clone()).flatten()
    }

    /// Record a compaction build start and capture the bound readers.
    pub(in crate::write) fn start_build(&mut self, ordinal: bool) -> Option<Readers> {
        self.automatic = None;
        self.builds += u64::from(!ordinal);
        self.readers.clone()
    }

    /// Subscribe to the work-idle watch channel for Close drain.
    pub(in crate::write) fn subscribe_idle(&self) -> watch::Receiver<bool> {
        self.idle.subscribe()
    }

    /// Start a new check or join an in-flight check/build/handoff.
    pub(in crate::write) fn begin_check(
        &mut self,
        target: CommitPoint,
        automatic: bool,
        health: &Arc<crate::write::lanes::ServiceHealth>,
    ) -> Result<BeginCheck, EngineError> {
        match self.stage {
            Stage::Idle => {}
            Stage::Debt { .. } => {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction cleanup debt",
                });
            }
            Stage::Checking
            | Stage::Building
            | Stage::Ready { .. }
            | Stage::HandedOff
            | Stage::CatchUp => {
                if !automatic && let Some(check) = &mut self.automatic {
                    check.explicit_joined = true;
                }
                return Ok(BeginCheck::Existing(PendingCheckpointBuild {
                    health: health.clone(),
                    completion: self.completion.subscribe(),
                }));
            }
        }
        self.target = Some(target);
        let joined = automatic.then(|| {
            let (result, receiver) = oneshot::channel();
            self.automatic = Some(AutomaticCheck {
                result,
                explicit_joined: false,
            });
            receiver
        });
        self.failure = None;
        self.completion = watch::channel(None).0;
        self.enter(Stage::Checking);
        Ok(BeginCheck::Started(
            PendingCheckpointBuild {
                health: health.clone(),
                completion: self.completion.subscribe(),
            },
            joined,
        ))
    }

    /// Only the original scheduling task can continue a joined check.
    /// Keep its tickets and drain ownership until the decision is final.
    pub(in crate::write) fn finish_selection(&mut self, result: Result<Outcome, EngineError>) {
        if let Some(check) = self.automatic.take()
            && check.explicit_joined
            && matches!(result, Ok(_) | Err(EngineError::Conflict { .. }))
        {
            if check.result.send(result).is_err() {
                self.finish_check(Err(crate::write::failed()));
            }
            return;
        }
        self.finish_check(result.map(|_| ()));
    }

    pub(in crate::write) fn resume_check(&mut self, target: CommitPoint) {
        self.target = Some(target);
        self.enter(Stage::Checking);
    }

    /// Replace the stage and publish the derived idle signal: no task runs.
    fn enter(&mut self, stage: Stage) {
        if !matches!(
            stage,
            Stage::Ready { .. } | Stage::Building | Stage::HandedOff | Stage::CatchUp
        ) && let Some(job) = self.control.take()
        {
            job.cancel();
        }
        self.stage = stage;
        self.idle.send_replace(!matches!(
            self.stage,
            Stage::Checking | Stage::Building | Stage::CatchUp
        ));
    }

    /// Checking -> Building: the check queued a build.
    pub(in crate::write) fn queued(&mut self, control: Arc<Job>) {
        self.control = Some(control);
        if matches!(self.stage, Stage::Checking) {
            self.enter(Stage::Building);
        }
    }

    pub(in crate::write) fn cancel(&self) {
        if let Some(job) = &self.control {
            job.cancel();
        }
    }

    pub(in crate::write) fn expire(&mut self, control: &Arc<Job>) -> Option<Bundle> {
        if !self.ready()
            || !self
                .control
                .as_ref()
                .is_some_and(|job| Arc::ptr_eq(job, control))
        {
            return None;
        }
        let (bundle, _) = self.take_for_close();
        self.enter(Stage::Building);
        bundle
    }

    /// Complete a check or aborted build without a bundle and notify waiters.
    pub(in crate::write) fn finish_check(&mut self, result: Result<(), EngineError>) {
        if matches!(self.stage, Stage::Checking | Stage::Building) {
            self.enter(Stage::Idle);
        }
        self.failure = result.as_ref().err().cloned();
        let completed = result.map(|()| checkpoint::LocalReady {
            target: self.target.clone().expect("accepted compaction check"),
            publication: None,
            utilization: checkpoint::Utilization::default(),
            compaction: None,
        });
        self.completion.send_replace(Some(completed));
    }

    /// The checkpoint round that owned the handed-off bundle settled.
    pub(in crate::write) fn settled(&mut self) {
        if matches!(self.stage, Stage::HandedOff) {
            self.enter(Stage::Idle);
        }
    }

    /// Finish a compaction build into Ready, Idle, or Debt.
    pub(in crate::write) fn complete_build(
        &mut self,
        built: Result<Bundle, checkpoint::build::Failure>,
    ) {
        let stage = match built {
            Ok(bundle) => {
                self.completion
                    .send_replace(Some(Ok(bundle.report.clone())));
                Stage::Ready { bundle }
            }
            Err(failure) => {
                self.failure = Some(failure.error.clone());
                self.completion.send_replace(Some(Err(failure.error)));
                failure
                    .debt
                    .map_or(Stage::Idle, |directory| Stage::Debt { directory })
            }
        };
        self.enter(stage);
    }

    pub(in crate::write) fn begin_catch_up(&mut self) -> Arc<Job> {
        debug_assert!(matches!(self.stage, Stage::HandedOff));
        self.enter(Stage::CatchUp);
        self.control.clone().expect("handed off job")
    }

    pub(in crate::write) fn requeue(&mut self, bundle: Bundle) {
        debug_assert!(matches!(self.stage, Stage::CatchUp));
        self.enter(Stage::Ready { bundle });
    }

    /// Hand off a ready bundle into an idle checkpoint round.
    pub(in crate::write) fn handoff_to(
        &mut self,
        checkpoint: &mut CheckpointState,
        retry_round_timeout: Duration,
        checkpoint_idle: &watch::Sender<bool>,
    ) {
        if self
            .control
            .as_ref()
            .is_some_and(|job| job.check().is_err())
        {
            return;
        }
        match mem::replace(&mut self.stage, Stage::HandedOff) {
            Stage::Ready { bundle } => {
                checkpoint.accept_proposal(retry_round_timeout, checkpoint_idle, bundle);
                if let Some(control) = &self.control {
                    control.handoff();
                }
                self.enter(Stage::HandedOff);
            }
            stage => self.stage = stage,
        }
    }

    /// Extract any unhanded bundle or debt directory for close cleanup.
    pub(in crate::write) fn take_for_close(
        &mut self,
    ) -> (Option<Bundle>, Option<checkpoint::build::Directory>) {
        match mem::replace(&mut self.stage, Stage::Idle) {
            Stage::Ready { bundle } => (Some(bundle), None),
            Stage::Debt { directory } => (None, Some(directory)),
            stage => {
                self.stage = stage;
                (None, None)
            }
        }
    }

    /// Record close cleanup result.
    pub(in crate::write) fn finish_close(&mut self, debt: Option<checkpoint::build::Directory>) {
        self.enter(debt.map_or(Stage::Idle, |directory| Stage::Debt { directory }));
    }

    #[cfg(test)]
    pub(in crate::write) fn prefetches(&self) -> u64 {
        self.control.as_ref().unwrap().prefetches()
    }

    #[cfg(test)]
    pub(in crate::write) fn pauses(&self) -> u64 {
        self.control.as_ref().map_or(0, |job| job.counts().1)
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

pub(in crate::write) struct Queue<T> {
    pub(in crate::write) ready: Vec<Queued<T>>,
    pub(in crate::write) running: bool,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            ready: Vec::new(),
            running: false,
        }
    }
}

impl<T> Queue<T> {
    pub(in crate::write) fn take_highest(&mut self) -> Option<Queued<T>> {
        let index = self
            .ready
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                a.eligible_since
                    .cmp(&b.eligible_since)
                    .then_with(|| b.score.total_cmp(&a.score))
            })
            .map(|(index, _)| index)?;
        Some(self.ready.remove(index))
    }

    #[cfg(test)]
    pub(in crate::write) fn ready_count(&self) -> usize {
        self.ready.len()
    }
}

pub(in crate::write) struct Queued<T> {
    pub(in crate::write) table: Arc<T>,
    pub(in crate::write) automatic: bool,
    pub(in crate::write) score: f64,
    pub(in crate::write) eligible_since: std::time::Instant,
}
