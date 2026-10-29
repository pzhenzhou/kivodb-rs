//! Fixed-root lookup inputs for Q. A remote reader is deliberately unavailable.
use std::sync::Arc;

use futures_util::future::BoxFuture;

use super::EncodedKey;
use crate::api::{EngineError, LogIdentity};
use crate::common::identity::VersionStamp;
use crate::common::schema::TableDef;
use crate::storage::analytics::page::FileKey;
use crate::storage::analytics::{FileState, HistoryFormat, ObjectRef, PageRef};

/// Directory roots are one capture. No consumer can substitute a newer root.
#[derive(Clone)]
pub struct DirectorySnapshot {
    pub identity: LogIdentity,
    pub manifest: Option<Arc<ObjectRef>>,
    pub generation: u64,
    pub checkpoint: u64,
    pub primary: Option<Arc<PageRef>>,
    /// Pins the complete local PK version associated with this manifest.
    pub exact: Option<Arc<dyn super::exact::ExactDirectory>>,
    pub files: Option<Arc<crate::storage::analytics::zonemap::Snapshot>>,
    pub operations: Option<Arc<PageRef>>,
    pub revisions: Option<Arc<PageRef>>,
    pub format: Arc<HistoryFormat>,
    /// The snapshot retains its root-reference allocation charge.
    pub lease: Option<Arc<dyn Send + Sync>>,
}
impl DirectorySnapshot {
    pub fn validate(&self, schema: &TableDef) -> Result<(), EngineError> {
        if self.identity != *schema.identity()
            || !self.format.layout().matches(schema)
            || (self.checkpoint > 0 && self.manifest.is_none())
        {
            return Err(EngineError::Corruption {
                reason: "directory capture identity".into(),
            });
        }
        Ok(())
    }
}
/// A live result includes the same-manifest FileState needed for domain checks.
#[derive(Clone)]
pub struct BaseLocation {
    pub stamp: VersionStamp,
    pub file_key: FileKey,
    pub state: FileState,
    pub ordinal: u64,
}
pub struct PkRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub keys: Vec<EncodedKey>,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Arc<dyn Send + Sync>,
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
    pub lease: Arc<dyn Send + Sync>,
}
pub struct DescriptorBatch {
    pub snapshot: Arc<DirectorySnapshot>,
    pub files: Vec<FileState>,
    pub lease: Arc<dyn Send + Sync>,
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
    pub lease: Arc<dyn Send + Sync>,
}
pub trait DeletionSource: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn page(
        &self,
        request: DeletionRequest,
    ) -> BoxFuture<'_, Result<crate::storage::analytics::row_selection::RowSelection, EngineError>>;
}
pub struct UnavailableDeletionSource;
impl DeletionSource for UnavailableDeletionSource {
    fn available(&self) -> bool {
        false
    }

    fn page(
        &self,
        _: DeletionRequest,
    ) -> BoxFuture<'_, Result<crate::storage::analytics::row_selection::RowSelection, EngineError>>
    {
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
    pub lease: Arc<dyn Send + Sync>,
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
