//! History identities and revision domains shared by storage and the engine.

use serde::{Deserialize, Serialize};

/// An opaque operation identity, meaningful only within its table history.
///
/// Parsing an ID does not submit or retry an operation. Native Put allocates its
/// own ID after admission; callers retain that ID to resolve uncertain outcomes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OperationId(String);

/// An operation ID must not be empty.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("operation ID must not be empty")]
pub struct InvalidOperationId;

impl OperationId {
    /// Read an existing opaque ID without changing its spelling.
    pub fn new(value: String) -> Result<Self, InvalidOperationId> {
        if value.is_empty() {
            return Err(InvalidOperationId);
        }
        Ok(Self(value))
    }

    /// The exact ID used in durable operation records.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for OperationId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A table history that must never be reused.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogIdentity {
    /// Nonempty table identity assigned by the caller.
    pub table_id: String,
    /// Nonempty history identity. This is not an ordering counter.
    pub history_epoch: String,
}

/// A revision bound to one history. Cross-history ordering is undefined.
///
/// Check the complete identity before comparing revision numbers. Zero denotes
/// the empty prefix. Tokens deliberately do not implement ordering.
///
/// ```compile_fail
/// use kivodb::common::identity::RevisionToken;
/// fn compare(a: RevisionToken, b: RevisionToken) -> bool { a < b }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevisionToken {
    /// Table and history that own the revision.
    pub identity: LogIdentity,
    /// Last revision in the prefix, including this revision.
    pub revision: u64,
}

/// The position of a row mutation within one history.
///
/// Compare stamps only after checking the containing history. Revision ordering
/// takes precedence over mutation ordering. The ordinal is the zero-based WAL
/// mutation-vector position, not an Arrow payload row or checkpoint file row.
/// Schema and result-only records have no row stamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VersionStamp {
    /// Nonzero revision of the complete atomic operation.
    pub revision: u64,
    /// Zero-based mutation position within that operation.
    pub mutation_ordinal: u64,
}

/// Fresh publication/history nonce. Never derived from a reused name or counter.
pub(crate) fn fresh_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Identity of one in-memory raw run. Recovery creates fresh identities.
/// This value is never a persisted FileID or a business revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunId(u128);
impl RunId {
    pub(crate) fn fresh() -> Self {
        Self(uuid::Uuid::new_v4().as_u128())
    }
}
