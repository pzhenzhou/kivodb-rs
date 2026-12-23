//! Immutable exact PK directory contract. Publication owns the returned version.
use std::any::Any;
use std::sync::Arc;

use crate::common::identity::{MutationStamp, TableHistory};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;
use crate::format::page::FileKey;

/// Manifest generation, distinct from a WAL revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation(pub crate::common::identity::ManifestGeneration);

/// Persistent location without duplicated file metadata or business columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactLocation {
    pub stamp: MutationStamp,
    pub file: FileKey,
    pub ordinal: u64,
}

/// A missing value removes a PK. Repeated keys retain input order.
#[derive(Clone)]
pub struct ExactMutation {
    pub key: EncodedKey,
    pub value: Option<ExactLocation>,
}

/// One live entry exported from a fixed directory version.
pub struct ExactEntry {
    pub key: EncodedKey,
    pub value: ExactLocation,
}

/// Streaming output. Decoding errors are errors, never successful end-of-stream.
pub type ExactEntries<'a> = Box<dyn Iterator<Item = Result<ExactEntry, EngineError>> + Send + 'a>;

/// One immutable version. An `Arc<dyn ExactDirectory>` pins its resources.
///
/// Callers run lookup and construction under bounded blocking work. No method
/// installs a version or publishes a manifest. Failed construction leaves the
/// input version unchanged. Implementations must bound construction allocations.
pub trait ExactDirectory: Any + Send + Sync {
    fn identity(&self) -> &TableHistory;
    fn generation(&self) -> Generation;

    /// Return one value per key in input order, including repeated keys.
    /// Reserve/check `output_bytes` before allocating owned results.
    /// `None` proves absence in this version, not in uncovered data files.
    fn lookup_batch(
        &self,
        keys: &[EncodedKey],
        output_bytes: u64,
    ) -> Result<Vec<Option<ExactLocation>>, EngineError>;

    /// Byte-prefix order uses the physical PK comparator. Empty prefix exports all entries.
    /// Each item is bounded by `entry_bytes`; consumers budget retained items separately.
    /// This permits mmap implementations to decode one entry without materializing a shard.
    fn scan_prefix<'a>(&'a self, prefix: &'a [u8], entry_bytes: u64) -> ExactEntries<'a>;

    /// Construct the next generation atomically. The last mutation of a key wins.
    /// Tombstones must hide values in older layers. Reject non-successor generations.
    fn batch_upsert(
        &self,
        generation: Generation,
        mutations: &[ExactMutation],
    ) -> Result<Arc<dyn ExactDirectory>, EngineError>;
}
