use std::sync::Arc;

use thiserror::Error;

use super::wal_error::WalError;
use crate::common::identity::{OperationId, TableHistory};

/// Matchable errors shared by admission and accepted-write observation.
///
/// Clones preserve source errors so repeated ticket waits report the original
/// outcome. Classification of WAL failures depends on the call phase; there is
/// deliberately no blanket conversion from WalError to rejection or uncertainty.
#[derive(Clone, Debug, Error)]
pub enum EngineError {
    #[error("confirmed publication {publication_id} stalled during local installation")]
    LocalInstallStalled { publication_id: String },
    /// The immutable identity remains Retiring until DELETE or absence is confirmed.
    #[error("object retirement for {key} is unresolved: {source}")]
    GcRetirementUnknown {
        key: String,
        #[source]
        source: crate::object_store::ObjectError,
    },
    /// Atomic resource admission failed before ownership was published.
    #[error("resource reservation rejected: {0:?}")]
    ReservationRejected(Arc<ResourceRejection>),
    /// Write admission timed out waiting for memory credits before WAL or ID assignment.
    #[error(
        "write admission timed out for {identity:?} after {waited:?} (needed {needed_bytes} B, available {available_bytes} B)"
    )]
    AdmissionTimeout {
        identity: TableHistory,
        waited: std::time::Duration,
        needed_bytes: u64,
        available_bytes: u64,
    },
    #[error("maintenance round deadline before {phase}")]
    MaintenanceDeadline { phase: &'static str },
    /// Source and authority-side-effect evidence retained by the publication owner.
    #[error("{phase:?} failed for {identity:?}/{publication_id}, object {key}: {source}")]
    RemotePublication {
        identity: Arc<TableHistory>,
        publication_id: String,
        phase: RemotePhase,
        key: String,
        cas_may_have_started: bool,
        #[source]
        source: crate::object_store::ObjectError,
    },
    #[error("checkpoint local I/O: {0}")]
    LocalIo(#[source] Arc<std::io::Error>),
    #[error("WAL maintenance: {0}")]
    WalMaintenance(#[source] Arc<WalError>),
    /// Confirmed exclusion is a recovery result, never an uncertain rejection.
    #[error("publication {publication_id} excluded by confirmed fence")]
    PublicationExcluded { publication_id: String },
    #[error("table history was dropped")]
    Dropped,
    #[error("DROP {operation} is pending")]
    DropPending { operation: String },
    #[error("backlog admission paused: {reason}")]
    Backlog { reason: &'static str },
    /// Object I/O classification is preserved across checkpoint boundaries.
    #[error("checkpoint object error: {0}")]
    Object(#[from] crate::object_store::ObjectError),
    /// Fixed checkpoint input cannot fit; new table admission is blocked.
    #[error("checkpoint capacity blocked: {resource} requires {required}, limit {limit}")]
    CheckpointCapacity {
        resource: &'static str,
        required: u64,
        limit: u64,
    },
    /// Request validation failed without a business decision.
    #[error("invalid engine input: {reason}")]
    InvalidInput { reason: String },
    /// Existing authority or a stale precondition conflicts with the request.
    #[error("engine conflict: {reason}")]
    Conflict { reason: String },
    /// Persisted state failed integrity or protocol validation.
    #[error("engine corruption: {reason}")]
    Corruption { reason: String },
    /// A terminal component failure blocks uncovered work or barriers.
    #[error("{component} failed: {reason}")]
    ComponentFailed {
        component: &'static str,
        reason: String,
    },
    /// The requested name/history is unavailable. Old handles never rebind.
    #[error("table not found")]
    NotFound,
    /// The capability is declared but performs no work.
    #[error("unsupported engine operation: {operation}")]
    Unsupported { operation: &'static str },
    /// The instance-wide batch limiter rejected admission without an ID.
    #[error("Put rate limited")]
    RateLimited,
    /// A project-owned queue, counter, or retained resource reached its limit.
    #[error("engine resource exhausted: {resource}")]
    ResourceExhausted { resource: &'static str },
    /// Actual output has no admissible progress under this exact plan.
    #[error("compaction output has no admissible progress")]
    CompactionNoBenefit,
    /// Shutdown prevents new admission. Accepted operations retain their outcome.
    #[error("engine is closed")]
    Closed,
    /// The caller or an operator cancelled this query. Its result is incomplete.
    #[error("query cancelled")]
    Cancelled,
    /// Remote checkpoint completion is unresolved. This blocks uncovered
    /// barriers, but cannot replace an already successful Put result.
    #[error("checkpoint publication {publication_id} is unresolved for {identity:?}")]
    PublicationUnknown {
        identity: TableHistory,
        publication_id: String,
    },
    /// Observation cannot establish the accepted operation's original outcome.
    /// This variant never authorizes automatic submission of a replacement Put.
    #[error("outcome unknown for {identity:?}, operation {operation}: {cause}")]
    OutcomeUnknown {
        identity: TableHistory,
        operation: OperationId,
        #[source]
        cause: UnknownCause,
    },
}

/// The reason an observer cannot establish a completed write result.
#[derive(Clone, Debug, Error)]
pub enum UnknownCause {
    /// The observation deadline expired; accepted work is not canceled.
    #[error("observation deadline expired")]
    Deadline,
    /// The completion owner disappeared before publishing a result.
    #[error("completion owner ended without an outcome")]
    CompletionLost,
    /// A started WAL append could have reached durable storage.
    #[error("WAL completion is uncertain: {0}")]
    Wal(#[source] Arc<WalError>),
}

/// Remote operation phase, independent of the mutable scheduler phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemotePhase {
    Artifact,
    RemoteManifest,
    CurrentCas,
}

/// Shared policy for Q and maintenance. Unknown sources stop automatic work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryClass {
    Transient,
    PublicationUnknown,
    Capacity,
    Terminal,
    Lifecycle,
}

impl EngineError {
    pub fn retry_class(&self) -> RetryClass {
        use RetryClass as R;

        use crate::object_store::ObjectError as O;
        match self {
            Self::MaintenanceDeadline { .. } | Self::Object(O::Transient(_)) => R::Transient,
            Self::RemotePublication {
                source: O::OutcomeUnknown(_),
                phase: RemotePhase::Artifact | RemotePhase::RemoteManifest,
                cas_may_have_started: false,
                ..
            } => R::Transient,
            Self::RemotePublication {
                source: O::Transient(_),
                cas_may_have_started: false,
                ..
            } => R::Transient,
            Self::PublicationUnknown { .. } | Self::GcRetirementUnknown { .. } => {
                R::PublicationUnknown
            }
            Self::CompactionNoBenefit
            | Self::CheckpointCapacity { .. }
            | Self::ResourceExhausted { .. }
            | Self::ReservationRejected(_)
            | Self::AdmissionTimeout { .. }
            | Self::Object(O::ResourceExhausted) => R::Capacity,
            Self::Closed | Self::Dropped | Self::DropPending { .. } | Self::Object(O::Closed) => {
                R::Lifecycle
            }
            _ => R::Terminal,
        }
    }
}

/// A structured capacity refusal. `history = None` denotes instance scope.
#[derive(Clone, Debug)]
pub struct ResourceRejection {
    pub dimension: &'static str,
    pub history: Option<TableHistory>,
    pub required: u64,
    pub available: u64,
    pub limit: u64,
    pub phase: &'static str,
}
