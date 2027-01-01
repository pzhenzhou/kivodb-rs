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
//! The caller assigns the CSN and preserves the original operation result.
//! Keep a clone of the batch when ingestion publication also needs its buffers.
//!
//! ```no_run
//! use arrow_array::RecordBatch;
//! use kivodb::wal::{
//!     AppendGroup, CommitBody, CommitRecord, Mutation, MutationKind, OperationResult,
//!     OperationStatus, TableHistory,
//! };
//!
//! fn prepare_group(identity: TableHistory, one_row_batch: RecordBatch) -> AppendGroup {
//!     AppendGroup {
//!         identity,
//!         records: vec![CommitRecord {
//!             csn: 1,
//!             schema_version: 1,
//!             body: CommitBody::Data {
//!                 path_effect: None,
//!                 operation_id: "operation-1".into(),
//!                 effect_digest: None,
//!                 request_digest: [1; 32], // Supplied by the commit owner.
//!                 result: OperationResult {
//!                     status: OperationStatus::Succeeded,
//!                     csn: 1,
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
pub(crate) use codec::DataInput;

/// The standalone WAL microbenchmark uses the checked preparation boundary.
/// Trusted payload construction and append admission remain private.
#[doc(hidden)]
pub mod measurement {
    pub use super::codec::{DataInput, PreparedData};
}

pub(crate) use crate::domain::wal_error as error;
mod executor;
pub(crate) use executor::MaintenanceAdmission;
mod filesystem;
mod history;
mod measure;
mod storage;
mod store;
pub use executor::{ExecutionError, MeasuredReceipt, PendingAppend, WalExecutor};
pub use measure::AppendTimings;

#[cfg(test)]
mod ordered_tests;
#[cfg(test)]
mod tests;

pub use self::error::{AppendError, WalError};
pub use self::storage::{RecoveryReader, WalStorage};
pub(crate) use self::store::NewHistory;
pub use self::store::{WalRecoveryReader, WalStore};
pub use crate::common::identity::{CommitPoint, CommitSeq, ManifestGeneration, TableHistory};

/// A nonempty group of consecutive decided records for one history.
///
/// Append takes ownership of this value for the synchronous call. A group does
/// not create a business transaction across its separate operations.
#[derive(Clone, Debug, PartialEq)]
pub struct AppendGroup {
    /// Identity shared by every record in the group.
    pub identity: TableHistory,
    /// Records in strictly increasing, consecutive CSN order.
    pub records: Vec<CommitRecord>,
}

pub use crate::domain::record::{
    CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    SchemaDefinition,
};

/// Completion of a synchronized WAL group, not Engine ingestion publication.
///
/// A receipt does not advance I or authorize checkpoint reclamation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableReceipt {
    /// History whose group completed.
    pub identity: TableHistory,
    /// First CSN in the group, inclusive.
    pub first_csn: CommitSeq,
    /// Last CSN in the group, inclusive.
    pub last_csn: CommitSeq,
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
    /// Confirmed checkpoint identity and inclusive CSN C.
    pub checkpoint: CommitPoint,
    /// Remote manifest generation supplied for recovery context.
    pub manifest_generation: ManifestGeneration,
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
/// `recovered_csn == checkpoint_csn` and zero replayed records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoverySummary {
    /// Recovered history.
    pub identity: TableHistory,
    /// Baseline C supplied by the caller.
    pub checkpoint_csn: CommitSeq,
    /// End of the validated range. This is not proof of arbitrary suffix loss detection.
    pub recovered_csn: CommitSeq,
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
    /// History and inclusive CSN that the caller authorizes WAL to release.
    /// Future reclamation must validate local durable coverage and preserve a
    /// monotonic reclaimed prefix. Repeating an older boundary is a no-op.
    pub safe_through: CommitPoint,
}

/// Logical reclamation result. It does not report physical disk space release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimReport {
    /// Last CSN removed from the logical history, inclusive.
    pub reclaimed_through: CommitPoint,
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
    pub identity: TableHistory,
    pub initial_schema: SchemaDefinition,
    pub last_csn: CommitSeq,
    pub reclaimed_through: u64,
    /// Permanent identity tombstone; new histories cannot reuse it.
    pub retired: bool,
}

mod prepared;
pub(crate) use prepared::{EncodedPut, PutPayload};

#[cfg(test)]
mod concurrency_tests;
