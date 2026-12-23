//! Fixed-root lookup inputs for Q. A remote reader is deliberately unavailable.
use std::sync::Arc;

use futures_util::future::BoxFuture;

use super::EncodedKey;
use crate::common::identity::MutationStamp;
pub use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::resources::Retained;
use crate::storage::analytics::FileState;
/// A live result includes the same-manifest FileState needed for domain checks.
#[derive(Clone)]
pub struct BaseLocation {
    pub stamp: MutationStamp,
    pub file_key: FileKey,
    pub state: FileState,
    pub ordinal: u64,
}
/// A position is meaningful only in the immutable directory that returned it.
#[derive(Clone, Copy)]
pub(crate) struct CutHit {
    pub position: crate::format::zonemap::FilePosition,
    pub ordinal: u64,
}

/// Derived evidence for a historical subset of this indexed prefix.
/// The exact directory remains authoritative. Only a complete set of
/// positive results proves that an omitted key in that prefix was absent.
#[derive(Clone)]
pub(crate) struct Predecessors {
    directory: std::sync::Weak<DirectorySnapshot>,
    hits: imbl::OrdMap<EncodedKey, CutHit>,
    pub(super) bytes: u64,
}
impl Predecessors {
    pub(super) fn new(directory: &Arc<DirectorySnapshot>) -> Self {
        Self {
            directory: Arc::downgrade(directory),
            hits: imbl::OrdMap::new(),
            bytes: 0,
        }
    }

    pub(super) fn matches(&self, directory: &Arc<DirectorySnapshot>) -> bool {
        std::ptr::eq(self.directory.as_ptr(), Arc::as_ptr(directory))
    }

    pub(crate) fn hit(&self, key: &EncodedKey) -> Option<CutHit> {
        self.hits.get(key).copied()
    }

    pub(super) fn record(
        &mut self,
        directory: &DirectorySnapshot,
        key: EncodedKey,
        location: &BaseLocation,
        room: u64,
    ) -> Option<u64> {
        let position = *directory
            .files
            .as_ref()?
            .directory
            .position(location.file_key.file_id())?;
        // Include the physical tuple and its Arc header plus persistent nodes.
        let cost = 128 + (key.as_bytes().len() as u64).next_multiple_of(16);
        if cost > room {
            return None;
        }
        self.hits.insert(
            key,
            CutHit {
                position,
                ordinal: location.ordinal,
            },
        );
        self.bytes += cost;
        Some(cost)
    }
}

pub struct PkRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub keys: Vec<EncodedKey>,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
/// Results associate exactly one live/absent value with each requested key.
/// Implementations validate the persistent deletion set and same-manifest file
/// membership. Missing referenced objects are errors, never negative evidence.
pub type PkResults = Vec<(EncodedKey, Option<BaseLocation>)>;
pub trait PkSnapshot: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>>;
}
pub struct UnavailablePkSnapshot;
impl PkSnapshot for UnavailablePkSnapshot {
    fn available(&self) -> bool {
        false
    }

    fn lookup_batch(&self, _: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics PK reader",
            })
        })
    }
}

/// File enumeration always retains one directory capture. The caller supplies
/// both a descriptor count and a byte bound before the reader starts work.
pub struct DescriptorRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub max_files: usize,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
pub struct DescriptorBatch {
    pub snapshot: Arc<DirectorySnapshot>,
    pub files: Vec<FileState>,
    pub lease: Retained,
}
/// None means authenticated end of the pinned directory. Errors never mean EOF.
/// The cursor and every returned batch retain their input and allocation leases.
pub trait DescriptorStream: Send {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<DescriptorBatch>, EngineError>>;
}
pub trait DescriptorSource: Send + Sync {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>>;
}
pub struct UnavailableDescriptorSource;
impl DescriptorSource for UnavailableDescriptorSource {
    fn open(
        &self,
        _: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics descriptor stream",
            })
        })
    }
}

/// One authenticated deletion page at a fixed file-directory capture. The
/// returned selection uses the full file domain and contains only this page.
pub struct DeletionRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub file: FileState,
    pub number: u64,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
pub trait DeletionSource: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn page(
        &self,
        request: DeletionRequest,
    ) -> BoxFuture<'_, Result<crate::format::row_selection::RowSelection, EngineError>>;
}
pub struct UnavailableDeletionSource;
impl DeletionSource for UnavailableDeletionSource {
    fn available(&self) -> bool {
        false
    }

    fn page(
        &self,
        _: DeletionRequest,
    ) -> BoxFuture<'_, Result<crate::format::row_selection::RowSelection, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics deletion reader",
            })
        })
    }
}
/// Exact operation lookup includes the original result segment. Implementations
/// verify its revision-directory association before returning a Data record.
pub struct OperationRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub operation: String,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
pub trait OperationSource: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn lookup(
        &self,
        request: OperationRequest,
    ) -> BoxFuture<'_, Result<Option<crate::storage::analytics::RevisionRecord>, EngineError>>;
}
pub struct UnavailableOperationSource;
impl OperationSource for UnavailableOperationSource {
    fn available(&self) -> bool {
        false
    }

    fn lookup(
        &self,
        _: OperationRequest,
    ) -> BoxFuture<'_, Result<Option<crate::storage::analytics::RevisionRecord>, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics operation reader",
            })
        })
    }
}
