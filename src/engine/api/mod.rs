//! Write and query service contracts and completion observation.
//!
//! The SQL write capability (`Writer::exec`) is reserved: implementations check
//! availability, then reject it with Unsupported before write admission.

use crate::domain::error;
#[path = "pending_write.rs"]
mod ticket;
mod tracking;

use std::future::Future;
use std::num::NonZeroUsize;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};

pub use self::error::{EngineError, RemotePhase, ResourceRejection, RetryClass, UnknownCause};
pub use self::ticket::PendingWrite;
pub use self::tracking::{
    CheckpointPhase, CheckpointTracker, CloseReport, HealthSnapshot, IndexTracker,
    OperationResolution, OperationState, OperationTracker, RetainedResult, ServiceLifecycle,
    UnresolvedPublication, Watermarks,
};
pub use crate::common::identity::{CommitPoint, CommitSeq, OperationId, TableHistory};
pub use crate::domain::record::OperationResult;
pub use crate::query::{QueryCursor, QueryErrorCounts, QueryId, QueryInfo, QueryState, ReadSample};

/// The visibility boundary of one query. One query has one mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Visibility {
    /// Data through Q. Use `await_indexed` to wait for a required commit point.
    Indexed,
    /// Data through I at capture time, including the unindexed (Q, I] delta.
    #[default]
    RealTime,
}

/// A SQL query against one table. `threads` and `memory_bytes` can only lower
/// the configured defaults.
#[derive(Clone, Debug)]
pub struct QueryRequest {
    pub sql: String,
    /// One-row parameter arrays, in `$1`, `$2`, ... order.
    pub params: Vec<ArrayRef>,
    pub visibility: Visibility,
    /// Upper bound on this query's read workers. `None` uses all read workers.
    pub threads: Option<NonZeroUsize>,
    /// Upper bound on this query's memory. `None` uses `query.max_query_memory_bytes`.
    pub memory_bytes: Option<u64>,
}

impl QueryRequest {
    /// A real-time query with the configured bounds.
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
            visibility: Visibility::default(),
            threads: None,
            memory_bytes: None,
        }
    }
}

/// One complete atomic batch. Input order includes repeated primary keys.
#[derive(Debug)]
pub struct Put {
    /// The writer takes its own copy of the input buffers at admission.
    pub records: RecordBatch,
    /// Maximum time to wait for write memory credits before returning
    /// `EngineError::AdmissionTimeout`. `None` uses `write.admission_timeout`.
    pub timeout: Option<Duration>,
}

impl Put {
    pub fn new(records: RecordBatch) -> Self {
        Self {
            records,
            timeout: None,
        }
    }

    pub fn with_timeout(records: RecordBatch, timeout: Duration) -> Self {
        Self {
            records,
            timeout: Some(timeout),
        }
    }
}

/// A batch of complete primary keys. Missing rows are skipped.
#[derive(Debug)]
pub struct Delete {
    /// Supply the declared top-level columns containing the primary key.
    pub keys: RecordBatch,
    /// Maximum time to wait for write memory credits before returning
    /// `EngineError::AdmissionTimeout`. `None` uses `write.admission_timeout`.
    pub timeout: Option<Duration>,
}

impl Delete {
    pub fn new(keys: RecordBatch) -> Self {
        Self {
            keys,
            timeout: None,
        }
    }

    pub fn with_timeout(keys: RecordBatch, timeout: Duration) -> Self {
        Self {
            keys,
            timeout: Some(timeout),
        }
    }
}

/// Atomic edits to one Dynamic field on existing primary keys.
#[derive(Debug)]
pub struct UpdatePaths {
    pub keys: RecordBatch,
    pub field: String,
    pub edits: Vec<PathEdit>,
    pub timeout: Option<Duration>,
}

/// Each path is a nonempty sequence of literal object keys. Arrays are atomic.
#[derive(Debug)]
pub enum PathEdit {
    /// Create missing object ancestors. Reject outer SQL NULL values.
    SetPath {
        path: Vec<String>,
        values: arrow_array::ArrayRef,
    },
    /// Remove the member if reachable. Keep empty parents.
    UnsetPath { path: Vec<String> },
}

/// Full primary keys and the top-level columns to replace on existing rows.
#[derive(Debug)]
pub struct Update {
    /// Key columns identify the row. Omitted top-level columns keep their value.
    /// For a nested key, the containing struct serves as the locator.
    pub records: RecordBatch,
    /// Maximum time to wait for write memory credits before returning
    /// `EngineError::AdmissionTimeout`. `None` uses `write.admission_timeout`.
    pub timeout: Option<Duration>,
}

impl Update {
    pub fn new(records: RecordBatch) -> Self {
        Self {
            records,
            timeout: None,
        }
    }

    pub fn with_timeout(records: RecordBatch, timeout: Duration) -> Self {
        Self {
            records,
            timeout: Some(timeout),
        }
    }
}

/// The original result, observable only after durable WAL and publication at I.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitResult {
    /// Immutable table/history that accepted the operation.
    pub identity: TableHistory,
    /// Original identity; retries resolve it instead of submitting another Put.
    pub operation: OperationId,
    /// Original CSN, status, affected rows, and observed checkpoint.
    pub original: OperationResult,
}

impl CommitResult {
    /// Target for `await_indexed` and `await_checkpointed` in this history.
    pub fn commit_point(&self) -> CommitPoint {
        CommitPoint {
            history: self.identity.clone(),
            csn: self.original.csn,
        }
    }
}

/// Static write capability. Constructors and task ownership belong to composition.
pub trait Writer: Send + Sync {
    /// Accept synchronously without waiting for write credits.
    ///
    /// Failure rejects this call immediately. Success means acceptance only,
    /// not durability. The service retains accepted buffers and work until actual completion.
    fn try_submit_put(&self, input: Put) -> Result<PendingWrite, EngineError>;

    /// Wait up to `input.timeout` (or `write.admission_timeout`) for write memory
    /// credits, then accept atomically and return a `PendingWrite`.
    ///
    /// Timing out returns `EngineError::AdmissionTimeout` with zero WAL writes
    /// and no assigned operation identity.
    fn submit_put(
        &self,
        input: Put,
    ) -> impl Future<Output = Result<PendingWrite, EngineError>> + Send;

    /// Submit when first polled, then await durable WAL and publication at I.
    ///
    /// An unpolled future has not accepted work. After acceptance, dropping it
    /// stops observation only and can lose the caller's local operation ID.
    /// Use `submit_put` and retain the returned `PendingWrite` for cancelable or retryable calls.
    fn put(&self, input: Put) -> impl Future<Output = Result<CommitResult, EngineError>> + Send {
        async move { self.submit_put(input).await?.wait().await }
    }

    /// Accept one keyed delete synchronously without waiting for write credits.
    fn try_submit_delete(&self, input: Delete) -> Result<PendingWrite, EngineError>;
    /// Wait for write memory credits, then accept one keyed delete.
    fn submit_delete(
        &self,
        input: Delete,
    ) -> impl Future<Output = Result<PendingWrite, EngineError>> + Send;
    /// Wait for the original result of this keyed delete.
    fn delete(
        &self,
        input: Delete,
    ) -> impl Future<Output = Result<CommitResult, EngineError>> + Send {
        async move { self.submit_delete(input).await?.wait().await }
    }
    /// Accept an atomic batch of Dynamic edits without waiting for credits.
    fn try_submit_update_paths(&self, input: UpdatePaths) -> Result<PendingWrite, EngineError>;
    /// Wait for credits and return the ticket for this request.
    fn submit_update_paths(
        &self,
        input: UpdatePaths,
    ) -> impl Future<Output = Result<PendingWrite, EngineError>> + Send;
    /// Wait for the durable result of the member edits.
    fn update_paths(
        &self,
        input: UpdatePaths,
    ) -> impl Future<Output = Result<CommitResult, EngineError>> + Send {
        async move { self.submit_update_paths(input).await?.wait().await }
    }
    /// Accept one partial update synchronously without waiting for write credits.
    fn try_submit_update(&self, input: Update) -> Result<PendingWrite, EngineError>;
    /// Wait for write memory credits, then accept one atomic batch of replacements.
    fn submit_update(
        &self,
        input: Update,
    ) -> impl Future<Output = Result<PendingWrite, EngineError>> + Send;
    /// Wait for the original result of this partial update.
    fn update(
        &self,
        input: Update,
    ) -> impl Future<Output = Result<CommitResult, EngineError>> + Send {
        async move { self.submit_update(input).await?.wait().await }
    }

    /// Reserved SQL write interface. Reject as Unsupported before admission.
    /// Closed or removed table status takes precedence over Unsupported.
    fn exec(&self, sql: String) -> impl Future<Output = Result<CommitResult, EngineError>> + Send;
}

/// Query capability. Query work runs on kivodb's read runtime, not on the
/// caller's runtime.
pub trait Reader: Send + Sync {
    /// The result stream. It retains the query's snapshot ownership.
    type Output: Send;

    /// Register, admit and plan one query. Admission and planning errors
    /// return here; execution errors return from the result stream.
    fn query(
        &self,
        request: QueryRequest,
    ) -> impl Future<Output = Result<Self::Output, EngineError>> + Send;
}

/// Exclusive query cursor. Failure must never become successful EOF.
pub trait RecordCursor: Send {
    /// Return the next complete batch, or None only after successful exhaustion.
    fn next(&mut self) -> impl Future<Output = Result<Option<RecordBatch>, EngineError>> + Send;
}

/// One immutable table history. Implementations must never rebind after DROP.
/// This composes capabilities without prescribing Catalog construction.
pub trait TableHandle:
    Writer + Reader + OperationTracker + IndexTracker + CheckpointTracker
{
    fn identity(&self) -> &TableHistory;
}
