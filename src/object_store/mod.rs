//! Bounded object values and concrete adapters. Publication policy belongs to
//! Catalog or the checkpoint owner, never to this module.
pub(crate) mod control;
mod retry_quota;
mod s3;

#[cfg(test)]
pub(crate) mod hash_probe;

#[cfg(test)]
pub(crate) use retry_quota::RETRY_QUOTA_TOKENS;
pub use retry_quota::RetryQuota;
#[cfg(test)]
pub(crate) use s3::version_tag_bound;
pub use s3::{S3Credentials, S3Store, TransportSample};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ObjectKey(String);
impl ObjectKey {
    pub fn new(key: impl Into<String>) -> Result<Self, ObjectError> {
        let key = key.into();
        if key.is_empty()
            || key.len() > 1024
            || key.starts_with('/')
            || key.contains('\\')
            || key.chars().any(char::is_control)
            || key
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == "..")
        {
            return Err(ObjectError::InvalidInput(
                "invalid relative object key".into(),
            ));
        }
        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for ObjectKey {
    type Error = ObjectError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}
impl From<ObjectKey> for String {
    fn from(value: ObjectKey) -> Self {
        value.0
    }
}

/// Adapter-owned opaque condition tag, not an ordering counter or digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObjectVersion(pub(crate) String);
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectIdentity {
    pub key: ObjectKey,
    pub version: ObjectVersion,
    pub length: u64,
    pub sha256: [u8; 32],
}
#[derive(Clone, Debug)]
pub enum ReadTarget {
    Latest(ObjectKey),
    Pinned(ObjectIdentity),
}
impl ReadTarget {
    pub fn key(&self) -> &ObjectKey {
        match self {
            Self::Latest(k) => k,
            Self::Pinned(p) => &p.key,
        }
    }
}
#[derive(Clone, Debug)]
pub enum WriteCondition {
    IfAbsent,
    IfVersion(ObjectVersion),
}

/// Immutable bounded bytes. Clones share the original allocation.
#[derive(Clone, Debug)]
pub struct ObjectBytes(bytes::Bytes);
impl ObjectBytes {
    /// Preserve an existing immutable allocation and its resource owner.
    pub fn from_bytes(bytes: bytes::Bytes, limit: usize) -> Result<Self, ObjectError> {
        if bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        Ok(Self(bytes))
    }

    pub fn new(bytes: Vec<u8>, limit: usize) -> Result<Self, ObjectError> {
        if bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        Ok(Self(bytes.into()))
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
/// Immutable bytes and the SHA-256 of exactly those bytes. Only `hash`
/// constructs this value, so a consumer uses the digest without rehashing.
#[derive(Clone, Debug)]
pub struct VerifiedBytes {
    bytes: ObjectBytes,
    sha256: [u8; 32],
}
impl VerifiedBytes {
    /// CPU-bound for large bodies; callers run it off async workers.
    pub fn hash(bytes: ObjectBytes) -> Self {
        let sha256 = digest(bytes.as_slice());
        Self { bytes, sha256 }
    }

    pub fn bytes(&self) -> &ObjectBytes {
        &self.bytes
    }

    pub fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
}
#[derive(Clone, Debug)]
pub struct Object {
    pub identity: ObjectIdentity,
    pub bytes: ObjectBytes,
}

pub fn digest(bytes: &[u8]) -> [u8; 32] {
    #[cfg(test)]
    let _span = hash_probe::measure(bytes.len() as u64);
    Sha256::digest(bytes).into()
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum ObjectError {
    #[error("object not found")]
    NotFound,
    #[error("object condition failed")]
    PreconditionFailed,
    #[error("object conflict: {0}")]
    Conflict(String),
    #[error("invalid object input: {0}")]
    InvalidInput(String),
    #[error("invalid object configuration: {0}")]
    Configuration(String),
    #[error("object authorization failed: {0}")]
    Authorization(String),
    #[error("unsupported object capability: {0}")]
    Unsupported(String),
    #[error("object resource limit exceeded")]
    ResourceExhausted,
    #[error("corrupt object: {0}")]
    Corruption(String),
    #[error("temporary object read failure: {0}")]
    Transient(String),
    #[error("object write outcome unknown: {0}")]
    OutcomeUnknown(String),
    /// An unrecognized transport failure. A dispatched write can have effects;
    /// this is neither a retry whitelist entry nor a definite rejection.
    #[error("unclassified object failure (writing={writing}): {reason}")]
    Unclassified { writing: bool, reason: String },
    #[error("object adapter is closed")]
    Closed,
}

/// Listing discovers candidates only. It supplies no authority or reachability proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    pub key: ObjectKey,
    pub version: ObjectVersion,
    pub length: u64,
}
pub struct ObjectPage {
    pub objects: Vec<ListedObject>,
    /// Exclusive lexical continuation within the same immutable prefix.
    pub after: Option<ObjectKey>,
}
/// Result of a probe of one immutable identity. A different version is an
/// error, never absence. LIST cannot produce this evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}
pub trait MaintenanceObjects: Send + Sync + 'static {
    /// Verify physical reclamation support. Unknown bucket versioning and
    /// versioned or suspended key-only backends must reject this operation.
    fn check_delete_capability(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<(), ObjectError>> {
        Box::pin(async {
            Err(ObjectError::Unsupported(
                "physical deletion capability".into(),
            ))
        })
    }
    fn probe(
        &self,
        _object: ListedObject,
        _deadline: tokio::time::Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<Presence, ObjectError>> {
        Box::pin(async { Err(ObjectError::Unsupported("exact deletion probe".into())) })
    }
    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> futures_util::future::BoxFuture<'_, Result<ObjectPage, ObjectError>>;
    /// Caller must retain retirement ownership. Keys are immutable and never
    /// reused; a version check alone does not authorize deletion. The deadline
    /// includes admission. A dispatched timeout is unknown, not a rejection.
    /// The adapter retains accepted work and buffers until actual completion.
    fn delete(
        self: std::sync::Arc<Self>,
        object: ListedObject,
        deadline: tokio::time::Instant,
    ) -> futures_util::future::BoxFuture<'static, Result<(), ObjectError>>;
}

mod metadata;
pub use metadata::{BoundedRead, MetadataObjects};
