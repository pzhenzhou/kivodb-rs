//! Compaction ownership from queue admission through publication.
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use super::{
    Bundle, CheckpointState, CommitPoint, EngineError, PendingCheckpointBuild, Readers, checkpoint,
};

/// One compaction build. The handoff moves a ready bundle to the checkpoint
/// round; the stage then waits until that round settles.
// One stage exists per table, inline as the former `Option<Bundle>` field was;
// a box would add one allocation per build and save no memory.
#[allow(clippy::large_enum_variant)]
enum Stage {
    Idle,
    /// A task checks the candidate before a build is authorized.
    Checking {
        explicit: bool,
    },
    /// The job waits for a compaction worker, or a worker builds it.
    Building,
    /// The bundle waits for handoff to the checkpoint round.
    Ready {
        bundle: Bundle,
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
    readers: Option<Readers>,
    stage: Stage,
    target: Option<CommitPoint>,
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
            target: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            failure: None,
            builds: 0,
        }
    }
}

pub(in crate::write) enum BeginCheck {
    Started(PendingCheckpointBuild),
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
    pub(in crate::write) fn start_build(&mut self) -> Option<Readers> {
        self.builds += 1;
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
        explicit: bool,
    ) -> Result<BeginCheck, EngineError> {
        match self.stage {
            Stage::Idle => {}
            Stage::Debt { .. } => {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction cleanup debt",
                });
            }
            Stage::Checking { .. } | Stage::Building | Stage::Ready { .. } | Stage::HandedOff => {
                if let Stage::Checking { explicit: pending } = &mut self.stage {
                    *pending |= explicit;
                }
                return Ok(BeginCheck::Existing(PendingCheckpointBuild {
                    completion: self.completion.subscribe(),
                }));
            }
        }
        self.target = Some(target);
        self.failure = None;
        self.completion = watch::channel(None).0;
        self.enter(Stage::Checking { explicit });
        Ok(BeginCheck::Started(PendingCheckpointBuild {
            completion: self.completion.subscribe(),
        }))
    }

    /// Replace the stage and publish the derived idle signal: no task runs.
    fn enter(&mut self, stage: Stage) {
        self.stage = stage;
        self.idle.send_replace(!matches!(
            self.stage,
            Stage::Checking { .. } | Stage::Building
        ));
    }

    /// Checking -> Building: the check queued a build.
    pub(in crate::write) fn queued(&mut self) {
        if matches!(self.stage, Stage::Checking { .. }) {
            self.enter(Stage::Building);
        }
    }

    /// Decide under the same lock as begin_check. An explicit caller
    /// either joins this check before completion or starts a new one.
    pub(in crate::write) fn finish_automatic_or_escalate(&mut self) -> bool {
        if matches!(self.stage, Stage::Checking { explicit: true }) {
            return true;
        }
        self.finish_check(Ok(()));
        false
    }

    /// Complete a check or aborted build without a bundle and notify waiters.
    pub(in crate::write) fn finish_check(&mut self, result: Result<(), EngineError>) {
        if matches!(self.stage, Stage::Checking { .. } | Stage::Building) {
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

    /// Hand off a ready bundle into an idle checkpoint round.
    pub(in crate::write) fn handoff_to(
        &mut self,
        checkpoint: &mut CheckpointState,
        retry_round_timeout: Duration,
        checkpoint_idle: &watch::Sender<bool>,
    ) {
        match mem::replace(&mut self.stage, Stage::HandedOff) {
            Stage::Ready { bundle } => {
                checkpoint.accept_proposal(retry_round_timeout, checkpoint_idle, bundle);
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
            .max_by(|(_, a), (_, b)| a.score.total_cmp(&b.score))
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
    pub(in crate::write) input: checkpoint::build::Input,
    pub(in crate::write) score: f64,
}
