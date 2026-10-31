//! Observation and shutdown contracts. No runtime or query execution is provided.

use std::future::Future;

use super::{CommitResult, EngineError, LogIdentity, OperationId, RevisionToken};

/// One coherent publication snapshot. Watermarks are from one history and obey
/// C <= Q <= I. Component health does not change an original successful result.
#[derive(Clone, Debug)]
pub struct Progress {
    identity: LogIdentity,
    ingested: u64,
    queryable: u64,
    checkpoint: u64,
    pub health: HealthSnapshot,
    pub checkpoint_phase: CheckpointPhase,
}
impl Progress {
    /// Build a snapshot from values captured under one publication authority.
    /// Ordering validation cannot itself prove that the caller captured atomically.
    pub fn new(
        identity: LogIdentity,
        ingested: u64,
        queryable: u64,
        checkpoint: u64,
        health: HealthSnapshot,
        checkpoint_phase: CheckpointPhase,
    ) -> Result<Self, EngineError> {
        if identity.table_id.is_empty()
            || identity.history_epoch.is_empty()
            || checkpoint > queryable
            || queryable > ingested
        {
            return Err(EngineError::InvalidInput {
                reason: "invalid publication watermarks".into(),
            });
        }
        Ok(Self {
            identity,
            ingested,
            queryable,
            checkpoint,
            health,
            checkpoint_phase,
        })
    }

    pub fn ingested(&self) -> RevisionToken {
        self.token(self.ingested)
    }

    pub fn queryable(&self) -> RevisionToken {
        self.token(self.queryable)
    }

    pub fn checkpoint(&self) -> RevisionToken {
        self.token(self.checkpoint)
    }

    fn token(&self, revision: u64) -> RevisionToken {
        RevisionToken {
            identity: self.identity.clone(),
            revision,
        }
    }
}

/// Independent failures. Index/checkpoint failure does not revoke durable I.
#[derive(Clone, Debug, Default)]
pub struct HealthSnapshot {
    pub write: Option<EngineError>,
    pub index: Option<EngineError>,
    pub checkpoint: Option<EngineError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CheckpointPhase {
    /// Candidate inspection has not authorized a build.
    Checking,
    Idle,
    Build,
    LocalReady,
    Upload,
    PrepareInstall,
    Publish,
    Resolve,
    Install,
    /// A cleanup task removes the local directory of the round.
    Cleaning,
    /// A cleanup failed, or a failed build left its directory. The directory
    /// keeps its reservation until a later cleanup succeeds.
    CleanupDebt,
}

/// Original decision and digest; the result never substitutes today's C.
#[derive(Clone, Debug)]
pub struct RetainedResult {
    pub result: CommitResult,
    pub request_digest: [u8; 32],
}
#[derive(Clone, Debug)]
pub enum OperationState {
    Pending,
    Committed(RetainedResult),
    /// Only valid with complete coverage, healthy WAL, and no pending decider.
    NotCommitted,
}

/// Complete active-history coverage is [1, I], or [0, 0] for an empty history.
/// Failure/incomplete recovery returns an error, never a negative commit verdict.
#[derive(Clone, Debug)]
pub struct OperationResolution {
    pub identity: LogIdentity,
    pub operation: OperationId,
    pub retained_from: u64,
    pub retained_through: u64,
    pub state: OperationState,
}

pub trait OperationTracker: Send + Sync {
    /// Resolve the original operation. Dropping observation never resubmits it.
    fn resolve_operation(
        &self,
        id: OperationId,
    ) -> impl Future<Output = Result<OperationResolution, EngineError>> + Send;
}
pub trait QueryableTracker: Send + Sync {
    /// Capture one coherent snapshot, including failures while runtime exists.
    fn progress(&self) -> Result<Progress, EngineError>;
    /// Require same history. Covered healthy prefixes precede later failures.
    /// Dropping the future cancels only this observation, not index work.
    fn await_queryable(
        &self,
        target: RevisionToken,
    ) -> impl Future<Output = Result<RevisionToken, EngineError>> + Send;
}
pub trait CheckpointTracker: Send + Sync {
    /// Require confirmed remote publication and local installation covering target.
    /// Reject wrong history. Close fails outstanding waits; cancellation observes only.
    fn await_checkpoint(
        &self,
        target: RevisionToken,
    ) -> impl Future<Output = Result<RevisionToken, EngineError>> + Send;
}

/// Exact publication identity retained after unresolved remote completion.
#[derive(Clone, Debug)]
pub struct UnresolvedPublication {
    pub identity: LogIdentity,
    pub publication_id: String,
}
#[derive(Clone, Debug, Default)]
pub struct CloseReport {
    pub unresolved_publications: Vec<UnresolvedPublication>,
    pub failures: Vec<EngineError>,
}
pub trait ServiceLifecycle: Send + Sync {
    /// Start or join one service-owned close. Completion joins actual accepted
    /// calls and cleanup before WAL close. Dropping a waiter cannot abort close.
    /// Repeat callers receive the same report. Drop cannot replace this method.
    fn close(&self) -> impl Future<Output = Result<CloseReport, EngineError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publication_snapshot_rejects_inconsistent_prefixes() {
        let id = LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        };
        assert!(
            Progress::new(
                id.clone(),
                2,
                3,
                1,
                HealthSnapshot::default(),
                CheckpointPhase::Idle
            )
            .is_err()
        );
        assert!(
            Progress::new(
                id.clone(),
                3,
                1,
                2,
                HealthSnapshot::default(),
                CheckpointPhase::Idle
            )
            .is_err()
        );
        let p = Progress::new(
            id.clone(),
            3,
            2,
            1,
            HealthSnapshot::default(),
            CheckpointPhase::Build,
        )
        .unwrap();
        assert_eq!(
            p.queryable(),
            RevisionToken {
                identity: id,
                revision: 2
            }
        );
    }
}
