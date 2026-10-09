use super::{
    AppendError, AppendGroup, DecidedRecord, DurableReceipt, LogIdentity, PurgeReport,
    ReclaimBoundary, ReclaimReport, RecoveryBaseline, RecoverySummary, SchemaDefinition, WalError,
};
use crate::common::config::WalConfig;

/// Synchronous persistence and recovery for independent table histories.
///
/// Each method runs on the calling thread. The caller owns scheduling,
/// backpressure, and business request cancellation. Implementations protect
/// directory ownership, history ordering, and lifecycle state internally.
///
/// The caller assigns revisions and operation identities. A successful append
/// proves WAL durability only. It does not publish Engine state or authorize
/// checkpoint reclamation.
///
/// The raft-engine implementation preserves upstream panic behavior on fsync
/// failure. Such failure requires stopping service and restarting recovery;
/// it is not converted to an ordinary returned append error.
///
/// Constructors require a concrete implementation. Consumers can otherwise use
/// a generic storage type or `dyn WalStorage<Reader = R>`.
///
/// # Caller flows
///
/// These functions use the storage contract without an Engine or async runtime.
/// The recovery caller supplies an already validated checkpoint baseline.
///
/// ```no_run
/// use kivodb::common::config::WalConfig;
/// use kivodb::wal::{
///     AppendGroup, DurableReceipt, RecoveryBaseline, RecoveryReader, RecoverySummary,
///     SchemaDefinition, WalStorage,
/// };
///
/// fn create_and_write<S: WalStorage>(
///     config: WalConfig,
///     database_id: String,
///     schema: SchemaDefinition,
///     group: AppendGroup,
/// ) -> Result<DurableReceipt, Box<dyn std::error::Error>> {
///     let store = S::initialize(config, database_id)?;
///     let outcome = (|| {
///         store.create_history(group.identity.clone(), schema)?;
///         Ok::<_, Box<dyn std::error::Error>>(store.append_group(group)?)
///     })();
///     let closed = store.close(); // Also close after a failed operation.
///     let receipt = outcome?;
///     closed?;
///     Ok(receipt)
/// }
///
/// fn recover<S: WalStorage>(
///     store: &S,
///     baseline: RecoveryBaseline,
/// ) -> Result<RecoverySummary, Box<dyn std::error::Error>> {
///     let mut reader = store.recover(baseline)?;
///     while let Some(record) = reader.next()? {
///         // A caller can retain owned records or apply them to private state.
///         drop(record);
///     }
///     Ok(reader.summary().ok_or("recovery did not finish")?.clone())
/// }
/// ```
pub trait WalStorage: Send + Sync {
    /// Reader that owns its recovery state without borrowing a store guard.
    type Reader: RecoveryReader;

    /// Create a store in an absent or empty directory and synchronize its identity.
    ///
    /// Takes ownership of configuration and the nonempty database ID. Success
    /// returns an open store with exclusive directory access. Existing content,
    /// including partial initialization, must not be overwritten.
    ///
    /// # Errors
    ///
    /// Returns InvalidInput, AlreadyInitialized, Locked, or an I/O/backend error.
    /// On failure, release acquired resources without deleting partial data.
    fn initialize(config: WalConfig, database_id: String) -> Result<Self, WalError>
    where
        Self: Sized;

    /// Open initialized storage and verify its database identity.
    ///
    /// Takes ownership of configuration and the expected database ID. Existing
    /// histories require complete recovery before append. Never initialize a
    /// missing directory implicitly.
    ///
    /// # Errors
    ///
    /// Returns NotInitialized, DatabaseIdentityMismatch, Locked, invalid-format
    /// errors, or an I/O/backend error. Failure releases acquired resources.
    fn open(config: WalConfig, expected_database_id: String) -> Result<Self, WalError>
    where
        Self: Sized;

    /// Persist a new history with revision zero and initial schema version one.
    ///
    /// The store must be open. A new history is ready for append. Retrying the
    /// same identity and schema succeeds without changing existing history state.
    /// Never reuse a group or bypass recovery for an existing history.
    ///
    /// # Errors
    ///
    /// Returns Conflict for different existing content, InvalidInput for invalid
    /// values, or ResourceExhausted for enforced limits. Closed/Failed reject the
    /// call. An uncertain backend mutation fails the store. Close and reopen to
    /// inspect the creation outcome after a storage error.
    fn create_history(
        &self,
        identity: LogIdentity,
        initial_schema: SchemaDefinition,
    ) -> Result<(), WalError>;

    /// Append a nonempty group and wait for synchronization before returning.
    ///
    /// The history must be ready. The call owns the group's data until return.
    /// Revisions must continue the durable prefix without duplicates or gaps.
    /// Serialize validation, write, and durable-position updates per history.
    /// Concurrent callers receive no automatic revision reordering.
    ///
    /// # Errors
    ///
    /// Returns Rejected when this call wrote no records. An uncertain backend
    /// write error returns OutcomeUnknown and fails the store.
    /// Do not retry automatically. Preserve the original backend error source.
    ///
    /// # Panics
    ///
    /// The raft-engine implementation does not catch its backend fsync panic.
    /// Stop service after this fatal durability failure.
    fn append_group(&self, group: AppendGroup) -> Result<DurableReceipt, AppendError>;

    /// Start sequential recovery after a caller-validated checkpoint.
    ///
    /// Takes ownership of the baseline and fixes the readable end for the
    /// history. Only one reader can exist for a history in NeedsRecovery.
    /// Successful EOF makes that history ready for append. WAL does not load S3
    /// objects or publish Engine state.
    ///
    /// # Errors
    ///
    /// Returns HistoryNotFound or a baseline validation error when inputs do not
    /// match storage. Returns Conflict for an active reader or a ready history.
    /// RecoveryFailed, Failed, and Closed reject the call in their respective states.
    fn recover(&self, baseline: RecoveryBaseline) -> Result<Self::Reader, WalError>;

    /// Stop new operations and release backend resources and the directory lock.
    ///
    /// Wait for active synchronous calls under their ordinary result contracts.
    /// Do not wait for idle reader handles to be dropped. Concurrent close calls
    /// observe the same completion outcome. Close remains available after failure.
    /// Delivered Arrow buffers remain valid after close.
    ///
    /// # Errors
    ///
    /// Report directory-lock release failures. A failed close must not reopen
    /// admission. raft-engine exposes backend destruction only through Drop;
    /// it logs preallocation-truncation errors and panics on fsync failure.
    fn close(&self) -> Result<(), WalError>;

    /// Request logical reclamation within an installed checkpoint and consumer floor.
    ///
    /// The caller owns authorization. Both tokens must identify the same history.
    /// The default returns Unsupported without reading or changing storage.
    fn reclaim(&self, _boundary: ReclaimBoundary) -> Result<ReclaimReport, WalError> {
        Err(WalError::Unsupported {
            operation: "reclaim",
        })
    }

    /// Request retirement after the caller satisfies lifecycle and retention rules.
    ///
    /// A DROP request alone does not authorize removal. Retired identities must
    /// never be reused. The default returns Unsupported without changing storage.
    fn retire_history(&self, _identity: LogIdentity) -> Result<(), WalError> {
        Err(WalError::Unsupported {
            operation: "retire_history",
        })
    }

    /// Request physical reclamation of files no longer needed by live histories.
    ///
    /// Logical compaction alone does not establish physical space release.
    /// The default returns Unsupported without reading or changing storage.
    fn purge(&self) -> Result<PurgeReport, WalError> {
        Err(WalError::Unsupported { operation: "purge" })
    }
}

/// An owned cursor over a fixed recovery range `(checkpoint, readable_end]`.
///
/// The cursor can move between threads, but reading requires exclusive access.
/// Dropping an unfinished reader returns its history to NeedsRecovery. A failed
/// reader leaves the history in RecoveryFailed until the store is reopened.
/// An idle cursor must not keep the backend or directory lock alive after close.
pub trait RecoveryReader: Send {
    /// Read and validate the next complete record in revision order.
    ///
    /// Each output owns its metadata and Arrow references. The caller can retain
    /// records across calls. Return None only after successful complete recovery.
    /// Subsequent calls return None while the store remains open.
    ///
    /// # Errors
    ///
    /// Report the original read or validation error, never successful EOF.
    /// Subsequent calls return RecoveryFailed. Calls after store close return Closed.
    fn next(&mut self) -> Result<Option<DecidedRecord>, WalError>;

    /// Borrow the completed recovery summary without performing I/O.
    ///
    /// Return None before successful EOF, including after failure. A completed
    /// summary remains available after store close. This method does not advance
    /// recovery or release the caller's records.
    fn summary(&self) -> Option<&RecoverySummary>;
}
