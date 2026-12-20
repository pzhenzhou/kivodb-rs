use std::error::Error;
use std::io;
use std::path::PathBuf;

use thiserror::Error;

use crate::common::identity::{CommitSeq, TableHistory};

/// Matchable WAL errors. Messages provide diagnostics, not classification.
///
/// Keep user payloads out of diagnostic reasons. Backend failures retain their
/// source so callers can inspect the underlying error.
#[derive(Debug, Error)]
pub enum WalError {
    /// A supplied value violates a structural or API precondition.
    #[error("invalid WAL input: {reason}")]
    InvalidInput { reason: String },
    /// Open requires existing initialized storage.
    #[error("WAL directory is not initialized: {path}")]
    NotInitialized { path: PathBuf },
    /// Initialize must not overwrite existing content, including partial initialization.
    #[error("WAL directory is not empty: {path}")]
    AlreadyInitialized { path: PathBuf },
    /// Another owner holds exclusive access to the directory.
    #[error("WAL directory is locked: {path}")]
    Locked { path: PathBuf },
    /// The directory belongs to another database.
    #[error("WAL database identity mismatch: expected {expected:?}, found {actual:?}")]
    DatabaseIdentityMismatch { expected: String, actual: String },
    /// A record or commit point belongs to another table/history.
    #[error("WAL history identity mismatch: expected {expected:?}, found {actual:?}")]
    IdentityMismatch {
        expected: TableHistory,
        actual: TableHistory,
    },
    /// No mapping exists for the requested history.
    #[error("WAL history does not exist: {identity:?}")]
    HistoryNotFound { identity: TableHistory },
    /// An operation conflicts with stored content or current history state.
    #[error("WAL conflict: {reason}")]
    Conflict { reason: String },
    /// A supplied or recovered CSN breaks the required sequence.
    #[error("WAL revision mismatch for {identity:?}: expected {expected}, found {actual}")]
    RevisionMismatch {
        identity: TableHistory,
        expected: u64,
        actual: u64,
    },
    /// A record, group, or decode request exceeds an enforced component limit.
    #[error("WAL {resource} limit exceeded: requested {requested}, limit {limit}")]
    ResourceExhausted {
        resource: &'static str,
        requested: u64,
        limit: u64,
    },
    /// A stored or supplied format version is unsupported.
    #[error("unsupported WAL {format} version: {version}")]
    UnsupportedVersion { format: &'static str, version: u64 },
    /// The requested operation is unsupported and performs no work.
    #[error("unsupported WAL operation: {operation}")]
    Unsupported { operation: &'static str },
    /// Persisted content is invalid. Physical damage can have no known identity.
    #[error("WAL corruption at history {identity:?}, revision {csn:?}: {reason}")]
    Corruption {
        identity: Option<TableHistory>,
        csn: Option<CommitSeq>,
        reason: String,
    },
    /// Append requires successful recovery of this existing history.
    #[error("WAL history requires recovery: {identity:?}")]
    RecoveryRequired { identity: TableHistory },
    /// A reader failed. Its history cannot resume writes in this store instance.
    #[error("WAL history recovery failed: {identity:?}")]
    RecoveryFailed { identity: TableHistory },
    /// An earlier uncertain mutation or shared backend failure stopped the store.
    #[error("WAL store failed; close and reopen before further operations")]
    Failed,
    /// Close has started or completed.
    #[error("WAL store is closed")]
    Closed,
    /// A filesystem operation failed. The source retains its I/O error kind.
    #[error("WAL I/O failed during {operation}: {source}")]
    Io {
        operation: &'static str,
        #[source]
        source: io::Error,
    },
    /// A backend operation failed. The source preserves its concrete error type.
    #[error("WAL backend failed during {operation}: {source}")]
    Backend {
        operation: &'static str,
        #[source]
        source: Box<dyn Error + Send + Sync + 'static>,
    },
}

/// The outcome of an unsuccessful synchronous append.
///
/// Conversion from a storage error is deliberately explicit. The call phase
/// determines whether the write was rejected or can have reached storage.
/// Neither variant authorizes an automatic retry of a business operation.
/// Backend fsync panics are fatal durability failures, not returned variants.
#[derive(Debug, Error)]
pub enum AppendError {
    /// This call did not write any records from its group.
    #[error("WAL append rejected: {source}")]
    Rejected {
        #[source]
        source: Box<WalError>,
    },
    /// Backend write started, but the call cannot establish durable completion.
    /// The caller retains the operation identities to resolve the result later.
    #[error(
        "WAL append outcome unknown for {identity:?}, revisions {first_csn}..={last_csn}: {source}"
    )]
    OutcomeUnknown {
        identity: TableHistory,
        first_csn: CommitSeq,
        last_csn: CommitSeq,
        #[source]
        source: Box<WalError>,
    },
}
