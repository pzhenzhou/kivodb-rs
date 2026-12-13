//! Immutable object and file identities. IPC codecs live in `format`.
mod coverage;
pub mod refs;
pub use coverage::Coverage;
use refs::{DataFileRef, IDENTITY_CAP};
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    #[error("analytics authority conflict: {0}")]
    Conflict(&'static str),
    #[error("unsupported analytics format: {0}")]
    Unsupported(&'static str),
    #[error("invalid analytics format: {0}")]
    Corruption(&'static str),
    #[error("analytics resource limit: {0}")]
    ResourceExhausted(&'static str),
}

pub(crate) fn checked_sum(a: u64, b: u64) -> Result<u64, FormatError> {
    a.checked_add(b)
        .ok_or(FormatError::Corruption("integer overflow"))
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DirectoryKind {
    Operation = 3,
    Revision = 4,
    /// Durable GC work; this schema does not change analytics leaves.
    GcWork = 6,
    /// Durable retirement-source progress.
    GcSource = 7,
    /// Durable authenticated graph nodes and child edges.
    GcGraph = 8,
    /// Durable graph transition cursors and applied chunk markers.
    GcGraphJob = 9,
    /// Durable lexical discovery progress.
    GcSweep = 10,
}

/// File-directory identity without an object descriptor or deletion state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileKey(std::sync::Arc<FileIdentity>);

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FileIdentity {
    cluster_min: Vec<u8>,
    file_id: String,
}
impl FileKey {
    pub fn new(cluster_min: Vec<u8>, file_id: String) -> Result<Self, FormatError> {
        if cluster_min.is_empty() || file_id.is_empty() || file_id.len() > IDENTITY_CAP {
            return Err(FormatError::Corruption("file key"));
        }
        Ok(Self(std::sync::Arc::new(FileIdentity {
            cluster_min,
            file_id,
        })))
    }

    pub fn from_file(file: &DataFileRef) -> Self {
        Self(std::sync::Arc::new(FileIdentity {
            cluster_min: file.cluster_bounds().0.to_vec(),
            file_id: file.file_id().into(),
        }))
    }

    pub fn cluster_min(&self) -> &[u8] {
        &self.0.cluster_min
    }

    pub fn file_id(&self) -> &str {
        &self.0.file_id
    }

    pub fn encoded(&self) -> Vec<u8> {
        let mut key = self.0.cluster_min.clone();
        key.extend_from_slice(self.0.file_id.as_bytes());
        key
    }
}
