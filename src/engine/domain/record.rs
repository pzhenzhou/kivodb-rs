//! Decided business records shared by ingestion, persistence, and recovery.
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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

impl DecidedRecord {
    pub(crate) fn is_assignment(&self) -> bool {
        matches!(&self.body,RecordBody::Data{mutations,..} if mutations.first().is_some_and(|m|m.kind==MutationKind::Assign))
    }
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
        /// Digest of the materialized effect for partial mutations (WAL v3).
        effect_digest: Option<[u8; 32]>,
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
        /// Each row belongs to one Put or one Assign. A result-only record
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
    /// Put, Assign or Delete, never a request that requires later evaluation.
    pub kind: MutationKind,
    /// Zero-based payload row for Put or Assign, absent for Delete.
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
    /// Replace the supplied columns of an existing row.
    Assign,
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
