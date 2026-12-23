//! Observation and shutdown contracts. No runtime or query execution is provided.

use std::future::Future;

use super::{CommitPoint, CommitResult, EngineError, OperationId, TableHistory};
use crate::common::identity::CommitSeq;

/// One coherent publication snapshot. Watermarks are from one history and obey
/// C <= Q <= I. Component health does not change an original successful result.
#[derive(Clone, Debug)]
pub struct Watermarks {
    identity: TableHistory,
    committed: CommitSeq,
    indexed: CommitSeq,
    checkpointed: CommitSeq,
    pub health: HealthSnapshot,
    pub checkpoint_phase: CheckpointPhase,
}
impl Watermarks {
    /// Build a snapshot from values captured under one publication authority.
    /// Ordering validation cannot itself prove that the caller captured atomically.
    pub fn new(
        identity: TableHistory,
        committed: CommitSeq,
        indexed: CommitSeq,
        checkpointed: CommitSeq,
        health: HealthSnapshot,
        checkpoint_phase: CheckpointPhase,
    ) -> Result<Self, EngineError> {
        if identity.table_id.is_empty()
            || identity.history_id.is_empty()
            || checkpointed > indexed
            || indexed > committed
        {
            return Err(EngineError::InvalidInput {
                reason: "invalid publication watermarks".into(),
            });
        }
        Ok(Self {
            identity,
            committed,
            indexed,
            checkpointed,
            health,
            checkpoint_phase,
        })
    }

    pub fn committed(&self) -> CommitPoint {
        self.point(self.committed)
    }

    pub fn indexed(&self) -> CommitPoint {
        self.point(self.indexed)
    }

    pub fn checkpointed(&self) -> CommitPoint {
        self.point(self.checkpointed)
    }

    fn point(&self, csn: CommitSeq) -> CommitPoint {
        CommitPoint {
            history: self.identity.clone(),
            csn,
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
    pub identity: TableHistory,
    pub operation: OperationId,
    pub retained_from: CommitSeq,
    pub retained_through: CommitSeq,
    pub state: OperationState,
}

pub trait OperationTracker: Send + Sync {
    /// Resolve the original operation. Dropping observation never resubmits it.
    fn resolve_operation(
        &self,
        id: OperationId,
    ) -> impl Future<Output = Result<OperationResolution, EngineError>> + Send;
}
pub trait IndexTracker: Send + Sync {
    /// Capture one coherent snapshot, including failures while runtime exists.
    fn watermarks(&self) -> Result<Watermarks, EngineError>;
    /// Require same history. Covered healthy prefixes precede later failures.
    /// Dropping the future cancels only this observation, not index work.
    fn await_indexed(
        &self,
        target: CommitPoint,
    ) -> impl Future<Output = Result<CommitPoint, EngineError>> + Send;
}
pub trait CheckpointTracker: Send + Sync {
    /// Require confirmed remote publication and local installation covering target.
    /// Reject wrong history. Close fails outstanding waits; cancellation observes only.
    fn await_checkpointed(
        &self,
        target: CommitPoint,
    ) -> impl Future<Output = Result<CommitPoint, EngineError>> + Send;
}

/// Exact publication identity retained after unresolved remote completion.
#[derive(Clone, Debug)]
pub struct UnresolvedPublication {
    pub identity: TableHistory,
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
        let id = TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        };
        assert!(
            Watermarks::new(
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
            Watermarks::new(
                id.clone(),
                3,
                1,
                2,
                HealthSnapshot::default(),
                CheckpointPhase::Idle
            )
            .is_err()
        );
        let p = Watermarks::new(
            id.clone(),
            3,
            2,
            1,
            HealthSnapshot::default(),
            CheckpointPhase::Build,
        )
        .unwrap();
        assert_eq!(
            p.indexed(),
            CommitPoint {
                history: id,
                csn: 2
            }
        );
    }
}
