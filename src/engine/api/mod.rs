//! Write service contracts and completion observation.
//!
//! Query capabilities declare interfaces only. Service implementations must
//! check availability, then reject SQL with Unsupported before write admission.

use crate::domain::error;
mod ticket;
mod tracking;

use std::future::Future;

use arrow_array::RecordBatch;

pub use self::error::{EngineError, RemotePhase, ResourceRejection, RetryClass, UnknownCause};
pub use self::ticket::PutTicket;
pub use self::tracking::{
    CheckpointPhase, CheckpointTracker, CloseReport, HealthSnapshot, OperationResolution,
    OperationState, OperationTracker, Progress, QueryableTracker, RetainedResult, ServiceLifecycle,
    UnresolvedPublication,
};
pub use crate::common::identity::{LogIdentity, OperationId, RevisionToken};
pub use crate::domain::record::OperationResult;

/// One complete atomic batch. Input order includes repeated primary keys.
#[derive(Debug)]
pub struct Put {
    /// Owned Arrow references. Acceptance transfers their lifetime to the service.
    pub records: RecordBatch,
}

/// The original result, observable only after durable WAL and publication at I.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitResult {
    /// Immutable table/history that accepted the operation.
    pub identity: LogIdentity,
    /// Original identity; retries resolve it instead of submitting another Put.
    pub operation: OperationId,
    /// Original revision, status, affected rows, and observed checkpoint.
    pub original: OperationResult,
}

impl CommitResult {
    /// Same-history target for a queryability or checkpoint barrier.
    pub fn revision(&self) -> RevisionToken {
        RevisionToken {
            identity: self.identity.clone(),
            revision: self.original.revision,
        }
    }
}

/// Static write capability. Constructors and task ownership belong to composition.
pub trait Writer: Send + Sync {
    /// Accept synchronously and return the ID without a cancellation point.
    ///
    /// Failure rejects this call. Success means acceptance only, not durability.
    /// The service retains accepted buffers and work until actual completion.
    fn submit_put(&self, input: Put) -> Result<PutTicket, EngineError>;

    /// Submit when first polled, then await durable WAL and publication at I.
    ///
    /// An unpolled future has not accepted work. After acceptance, dropping it
    /// stops observation only and can lose the caller's local operation ID.
    /// Use submit_put and retain its ticket for cancelable or retryable calls.
    fn put(&self, input: Put) -> impl Future<Output = Result<CommitResult, EngineError>> + Send {
        async move { self.submit_put(input)?.wait().await }
    }

    /// Reserved SQL write interface. Reject as Unsupported before admission.
    /// Closed or removed table status takes precedence over Unsupported.
    fn exec(&self, sql: String) -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
}

/// Reserved query capability. No query execution is provided by this module.
pub trait Reader: Send + Sync {
    /// Future query output with its retained snapshot ownership.
    type Output: Send;

    /// Reject as Unsupported after checking table availability.
    fn query(&self, sql: String) -> impl Future<Output = Result<Self::Output, EngineError>> + Send;
}

/// Reserved exclusive query cursor. Failure must never become successful EOF.
pub trait RecordCursor: Send {
    /// Return the next complete batch, or None only after successful exhaustion.
    fn next(&mut self) -> impl Future<Output = Result<Option<RecordBatch>, EngineError>> + Send;
}

/// One immutable table history. Implementations must never rebind after DROP.
/// This composes capabilities without prescribing Catalog construction.
pub trait TableHandle:
    Writer + Reader + OperationTracker + QueryableTracker + CheckpointTracker
{
    fn identity(&self) -> &LogIdentity;
}
