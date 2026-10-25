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
///     AppendGroup, DecidedRecord, DurableReceipt, RecoveryBaseline, RecoveryReader,
///     RecoverySummary, SchemaDefinition, WalStorage,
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
/// fn recover<S: WalStorage, T>(
///     store: &S,
///     baseline: RecoveryBaseline,
///     state: &mut T,
///     mut apply: impl FnMut(&mut T, DecidedRecord) -> Result<(), Box<dyn std::error::Error>>,
///     finish_replay: impl FnOnce(&mut T) -> Result<(), Box<dyn std::error::Error>>,
/// ) -> Result<RecoverySummary, Box<dyn std::error::Error>> {
///     let mut reader = store.recover(baseline)?;
///     while let Some(record) = reader.next()? {
///         apply(state, record)?;
///     }
///     finish_replay(state)?;
///     Ok(store.finish_recovery(reader)?)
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
    /// histories require complete replay and explicit confirmation before append.
    /// Never initialize a missing directory implicitly.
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
    /// New records use envelope v2 and preserve repeated PK mutations in order.
    /// Encoding precedes the exclusive write lease. Close drains calls that
    /// entered before it sealed admission, including their encoding work.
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

    /// Start logical record replay after a caller-validated checkpoint.
    ///
    /// Backend physical recovery already ran during open.
    ///
    /// Takes ownership of the baseline and fixes the readable end for the
    /// history. Only one reader can exist for a history in NeedsRecovery.
    /// Successful EOF completes WAL reading only. Append remains disabled until
    /// finish_recovery confirms the caller's replay. WAL does not load S3 objects
    /// or publish Engine state.
    ///
    /// # Errors
    ///
    /// Returns HistoryNotFound or a baseline validation error when inputs do not
    /// match storage. Returns Conflict for an active reader or a ready history.
    /// RecoveryFailed, Failed, and Closed reject the call in their respective states.
    fn recover(&self, baseline: RecoveryBaseline) -> Result<Self::Reader, WalError>;

    /// Confirm the caller's completed replay and enable append for that history.
    ///
    /// Consumes the reader on success or failure. It must belong to this store
    /// instance and its active recovery session, and must have reached successful
    /// EOF. Success installs the recovered schema references and returns the WAL
    /// read statistics. It performs no persistent write.
    ///
    /// The caller confirms that it applied all delivered records and completed
    /// replay. WAL cannot verify Engine state. This is not an atomic transaction
    /// with Engine publication; Engine still owns service admission.
    ///
    /// # Errors
    ///
    /// Returns Conflict for a foreign instance, an inactive session, or missing
    /// EOF. Returns RecoveryFailed for a failed reader, or Failed/Closed for store
    /// state. Dropping a rejected, unconfirmed reader abandons only its own active
    /// session and permits replay again. A failed history remains RecoveryFailed.
    fn finish_recovery(&self, reader: Self::Reader) -> Result<RecoverySummary, WalError>;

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

    /// Request logical reclamation through a caller-authorized safe revision.
    ///
    /// Engine computes the boundary from installed checkpoint coverage and all
    /// required consumers. An implementation must validate local identity, durable
    /// coverage, monotonic reclamation, and exclusion from recovery sessions.
    /// Repeated or older boundaries must be idempotent when implemented.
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

    /// Request physical reclamation of files no longer needed by this history.
    ///
    /// Logical compaction alone does not establish physical space release.
    /// The default returns Unsupported without reading or changing storage.
    fn purge(&self, _identity: &LogIdentity) -> Result<PurgeReport, WalError> {
        Err(WalError::Unsupported { operation: "purge" })
    }
}

/// An owned cursor over a fixed recovery range `(checkpoint, readable_end]`.
///
/// The cursor can move between threads, but reading requires exclusive access.
/// Dropping an unconfirmed reader returns its active session to NeedsRecovery,
/// even after EOF. A failed reader leaves the history in RecoveryFailed until
/// the store is reopened.
/// An idle cursor must not keep the backend or directory lock alive after close.
pub trait RecoveryReader: Send {
    /// Read and validate the next complete record in revision order.
    ///
    /// Each output owns its metadata and Arrow references. The caller can retain
    /// records across calls. Return None only after validating the complete WAL
    /// range. EOF does not confirm Engine replay or enable append. Subsequent
    /// calls return None while the store and recovery session remain active.
    ///
    /// # Errors
    ///
    /// Report the original read or validation error, never successful EOF.
    /// Subsequent calls return RecoveryFailed. Calls after store close return Closed.
    fn next(&mut self) -> Result<Option<DecidedRecord>, WalError>;

    /// Borrow successful WAL read statistics without performing I/O.
    ///
    /// Return None before successful EOF, including after failure. A completed
    /// summary remains available after store close. This method does not advance
    /// recovery, confirm Engine replay, enable append, or release caller records.
    fn summary(&self) -> Option<&RecoverySummary>;
}
