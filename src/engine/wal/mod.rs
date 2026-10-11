//! Synchronous storage contracts, records, and errors for an independent WAL component.
//!
//! Records preserve decided operations, original results, and owned Arrow data.
//! Receipts describe WAL durability. Recovery baselines identify the checkpoint
//! prefix that replay must skip. [`WalExecutor`] provides bounded CPU work and
//! parallel history write slots. The caller retains business commit and I ownership.
//!
//! Public fields carry decided values. Construction does not validate them.
//! Append and recovery must check the documented invariants.
//! Validation of business schemas and key encoding belongs to the caller.
//! [`WalStorage`] defines storage operations. [`RecoveryReader`] defines ordered
//! replay from a caller-supplied checkpoint baseline.
//!
//! # Prepare an owned append group
//!
//! The caller assigns the revision and preserves the original operation result.
//! Keep a clone of the batch when ingestion publication also needs its buffers.
//!
//! ```no_run
//! use arrow_array::RecordBatch;
//! use kivodb::wal::{
//!     AppendGroup, DecidedRecord, LogIdentity, Mutation, MutationKind, OperationResult,
//!     OperationStatus, RecordBody,
//! };
//!
//! fn prepare_group(identity: LogIdentity, one_row_batch: RecordBatch) -> AppendGroup {
//!     AppendGroup {
//!         identity,
//!         records: vec![DecidedRecord {
//!             revision: 1,
//!             schema_version: 1,
//!             body: RecordBody::Data {
//!                 operation_id: "operation-1".into(),
//!                 request_digest: [1; 32], // Supplied by the commit owner.
//!                 result: OperationResult {
//!                     status: OperationStatus::Succeeded,
//!                     revision: 1,
//!                     observed_checkpoint: 0,
//!                     affected_rows: 1,
//!                 },
//!                 mutations: vec![Mutation {
//!                     primary_key: vec![1], // Supplied by the key encoder.
//!                     kind: MutationKind::Put,
//!                     payload_row: Some(0),
//!                 }],
//!                 payload: Some(one_row_batch),
//!             },
//!         }],
//!     }
//! }
//! ```

mod backend;
mod codec;
mod error;
mod executor;
pub(crate) use executor::MaintenanceAdmission;
mod filesystem;
mod history;
mod measure;
mod storage;
mod store;
pub use executor::{AppendTicket, ExecutionError, MeasuredReceipt, WalExecutor};
pub use measure::AppendTimings;

#[cfg(test)]
mod ordered_tests;
#[cfg(test)]
mod tests;

use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use self::error::{AppendError, WalError};
pub use self::storage::{RecoveryReader, WalStorage};
pub use self::store::{WalRecoveryReader, WalStore};
pub use crate::common::identity::{LogIdentity, RevisionToken};

/// A nonempty group of consecutive decided records for one history.
///
/// Append takes ownership of this value for the synchronous call. A group does
/// not create a business transaction across its separate operations.
#[derive(Clone, Debug, PartialEq)]
pub struct AppendGroup {
    /// Identity shared by every record in the group.
    pub identity: LogIdentity,
    /// Records in strictly increasing, consecutive revision order.
    pub records: Vec<DecidedRecord>,
}

/// A decided fact. Recovery must not evaluate the original request again.
#[derive(Clone, Debug, PartialEq)]
pub struct DecidedRecord {
    /// Nonzero revision assigned by the commit owner.
    pub revision: u64,
    /// Nonzero business schema version used or introduced by this record.
    pub schema_version: u64,
    /// Operation data or a complete schema definition.
    pub body: RecordBody,
}

/// Record content. Schema and Data share the same revision sequence.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordBody {
    /// An original operation result, with optional data changes.
    Data {
        /// Nonempty identity used by the caller to resolve retries.
        operation_id: String,
        /// Original request digest. WAL does not recompute it from metadata.
        request_digest: [u8; 32],
        /// Original result. Its identity comes from the containing group.
        result: OperationResult,
        /// Changes in mutation order. Repeated full primary keys are allowed.
        ///
        /// The vector position is the mutation ordinal within this revision.
        /// Recovery preserves every mutation and never selects winning rows.
        /// Historical envelope v1 records require distinct full primary keys.
        mutations: Vec<Mutation>,
        /// Owned Arrow references. Cloning a batch shares its immutable buffers.
        ///
        /// Each row must have exactly one Put mutation. A result-only record
        /// has no mutations and no payload. WAL preserves schema metadata,
        /// dictionaries, and NULL distinctions when it encodes the batch.
        payload: Option<RecordBatch>,
    },
    /// A complete business schema. No operation result or Arrow payload exists.
    Schema {
        /// Complete definition for the record's schema version.
        definition: SchemaDefinition,
    },
}

/// The result fixed by the commit owner before WAL append.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationResult {
    /// Original decision. WAL does not evaluate conditions again.
    pub status: OperationStatus,
    /// Must equal the containing record's nonzero revision.
    pub revision: u64,
    /// Original observed checkpoint in the same history, at most `revision`.
    /// This value does not authorize reclamation.
    pub observed_checkpoint: u64,
    /// Original affected-row count. Must be zero for ConditionNotMet.
    pub affected_rows: u64,
}

/// A decided operation status, not a transport or persistence outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationStatus {
    /// The business operation succeeded.
    Succeeded,
    /// The condition failed. The record must have no mutations or payload.
    ConditionNotMet,
}

/// A logical row change. Physical memory and file locations are not stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mutation {
    /// Nonempty encoded full key. UTF-8 is not required.
    pub primary_key: Vec<u8>,
    /// Put or Delete; never a request that requires later evaluation.
    pub kind: MutationKind,
    /// Zero-based payload row for Put; absent for Delete.
    pub payload_row: Option<u64>,
}

/// The effect of a decided mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MutationKind {
    /// Store the complete row referenced by `payload_row`.
    Put,
    /// Remove the key without an Arrow payload row.
    Delete,
}

/// A versioned transport value for a complete business schema.
///
/// WAL checks shape, format version, and size. The caller checks field identities,
/// key rules, and valid schema changes. This is not a mutable catalog reference.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaDefinition {
    /// Schema transport format version, independent of the business version.
    pub format_version: u32,
    /// Complete schema as a JSON object. Other JSON value kinds are invalid.
    pub definition: Value,
}

/// Completion of a synchronized WAL group, not Engine ingestion publication.
///
/// A receipt does not advance I or authorize checkpoint reclamation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableReceipt {
    /// History whose group completed.
    pub identity: LogIdentity,
    /// First revision in the group, inclusive.
    pub first_revision: u64,
    /// Last revision in the group, inclusive.
    pub last_revision: u64,
    /// Number of records in the completed group.
    pub record_count: usize,
    /// Sum of logical envelope sizes, including their checksums.
    /// Excludes protobuf wrapping, backend framing, rewrites, and preallocation.
    pub encoded_bytes: u64,
}

/// A checkpoint baseline already validated by the caller.
///
/// WAL does not load remote objects or install Engine state. For checkpoint zero,
/// the stored initial schema is available. A nonzero baseline must supply the
/// schema snapshots needed by its tail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryBaseline {
    /// Confirmed checkpoint identity and inclusive revision C.
    pub checkpoint: RevisionToken,
    /// Remote manifest generation supplied for recovery context.
    pub manifest_generation: u64,
    /// Known schema versions. Conflicting definitions for one version are invalid.
    pub schemas: Vec<SchemaSnapshot>,
}

/// A known business schema version and its complete definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaSnapshot {
    /// Nonzero business schema version.
    pub version: u64,
    /// Complete definition for this version.
    pub definition: SchemaDefinition,
}

/// Evidence that the reader reached successful EOF for its fixed recovery range.
///
/// No summary is available before successful WAL EOF. These statistics do not
/// confirm Engine replay or permit append. [`WalStorage::finish_recovery`] returns
/// them after the caller explicitly confirms replay. An empty tail has
/// `recovered_revision == checkpoint_revision` and zero replayed records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoverySummary {
    /// Recovered history.
    pub identity: LogIdentity,
    /// Baseline C supplied by the caller.
    pub checkpoint_revision: u64,
    /// End of the validated range. This is not proof of arbitrary suffix loss detection.
    pub recovered_revision: u64,
    /// Number of delivered records after C, including Schema and result-only Data.
    pub replayed_records: u64,
}

/// Caller authorization for a safe inclusive WAL truncation boundary.
///
/// Engine computes this boundary from the confirmed, locally installed checkpoint
/// and all required consumer retention floors. WAL cannot verify those external
/// facts. Every later recovery must have a valid checkpoint covering this prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimBoundary {
    /// History and inclusive revision that the caller authorizes WAL to release.
    /// Future reclamation must validate local durable coverage and preserve a
    /// monotonic reclaimed prefix. Repeating an older boundary is a no-op.
    pub safe_through: RevisionToken,
}

/// Logical reclamation result. It does not report physical disk space release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimReport {
    /// Last revision removed from the logical history, inclusive.
    pub reclaimed_through: RevisionToken,
}

/// Physical storage observations for a purge operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeReport {
    /// Observed physical byte count before purge.
    pub observed_bytes_before: u64,
    /// Observed physical byte count after purge. It is not a quota refund receipt.
    pub observed_bytes_after: u64,
}

/// Read-only durable mapping metadata for startup authority checks.
#[derive(Clone, Debug)]
pub struct WalHistory {
    pub identity: LogIdentity,
    pub initial_schema: SchemaDefinition,
    pub last_revision: u64,
    pub reclaimed_through: u64,
    /// Permanent identity tombstone; new histories cannot reuse it.
    pub retired: bool,
}

mod prepared;
pub(crate) use prepared::{EncodedPut, PutPayload};

#[cfg(test)]
mod concurrency_tests;
