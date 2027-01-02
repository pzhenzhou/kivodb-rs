//! Catalog-owned I/O and table lifecycle boundaries.
use std::future::Future;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
pub use crate::object_store::MetadataObjects;
use crate::object_store::control::ControlError;
use crate::object_store::*;

/// Version of the catalog namespace published by DDL.
pub type CatalogGeneration = u64;

/// The caller knows this ID before awaiting CREATE. While publication is pending
/// or the receipt is live, reuse requires the same normalized request.
#[derive(Clone, Debug)]
pub struct CreateOptions {
    pub operation_id: String,
    pub if_not_exists: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DdlReceipt {
    pub operation_id: String,
    pub identity: TableHistory,
    pub generation: CatalogGeneration,
    pub publication_id: String,
    pub created: bool,
    pub request_digest: [u8; 32],
    pub expires_at_ms: u64,
}
/// DROP retries retain the caller-known ID and normalized name/options while
/// publication is pending or the receipt is live.
#[derive(Clone, Debug)]
pub struct DropOptions {
    pub operation_id: String,
    pub if_exists: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropReceipt {
    pub operation_id: String,
    pub identity: Option<TableHistory>,
    pub generation: CatalogGeneration,
    pub publication_id: String,
    pub request_digest: [u8; 32],
    pub expires_at_ms: u64,
}
/// Durable Catalog authority for one history. Tombstones never expire with receipts.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredHistory {
    pub(crate) definition: crate::common::schema::Definition,
    pub(crate) retire_after_ms: u64,
    pub(crate) operation: String,
    pub(crate) publication: String,
}
/// Only Catalog constructs activation evidence after exact CURRENT confirmation.
#[derive(Clone, Debug)]
pub struct ActivationProof {
    pub(super) operation: String,
    pub(super) identity: TableHistory,
    pub(super) generation: CatalogGeneration,
    pub(super) publication: String,
}
impl ActivationProof {
    pub fn operation(&self) -> &str {
        &self.operation
    }

    pub fn identity(&self) -> &TableHistory {
        &self.identity
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn publication(&self) -> &str {
        &self.publication
    }
}
#[derive(Clone, Debug)]
pub struct RejectedDdl {
    pub(super) operation: String,
    pub(super) identity: TableHistory,
}
impl RejectedDdl {
    pub fn operation(&self) -> &str {
        &self.operation
    }

    pub fn identity(&self) -> &TableHistory {
        &self.identity
    }
}
/// Calls run under a service-owned DDL/startup task. Implementations must retain
/// real blocking calls until joined, even if the external observer disappears.
pub trait TableLifecycle: Send + Sync + 'static {
    type Prepared: Send + Sync + 'static;
    fn prepare(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> impl Future<Output = Result<Self::Prepared, CatalogError>> + Send;
    fn restore(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> impl Future<Output = Result<Self::Prepared, CatalogError>> + Send;
    fn activate(
        &self,
        prepared: &Self::Prepared,
        proof: ActivationProof,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send;
    fn abort(
        &self,
        prepared: &Self::Prepared,
        proof: RejectedDdl,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send;
    /// Reject nonempty or unprovable local orphan histories before activation.
    fn check_histories(
        &self,
        active: Vec<TableHistory>,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send;
    /// Seal new calls while Catalog publishes a DROP. Accepted work keeps its owner.
    fn begin_drop(
        &self,
        _identity: TableHistory,
        _operation: String,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send {
        async { Err(CatalogError::Unsupported("DROP lifecycle".into())) }
    }
    /// Undo only this rejected DROP barrier; never reopen a closed runtime.
    fn abort_drop(
        &self,
        _identity: TableHistory,
        _operation: String,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send {
        async { Err(CatalogError::Unsupported("DROP lifecycle".into())) }
    }
    /// Consume confirmed Catalog authority and start service-owned retirement.
    fn commit_drop(
        &self,
        _retired: RetiredHistory,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send {
        async { Err(CatalogError::Unsupported("DROP lifecycle".into())) }
    }
    /// Restore tombstones before checking WAL authority or activating names.
    fn restore_retired(
        &self,
        retired: Vec<RetiredHistory>,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send {
        async move {
            if retired.is_empty() {
                Ok(())
            } else {
                Err(CatalogError::Unsupported("retired histories".into()))
            }
        }
    }
    fn close(&self) -> impl Future<Output = Result<(), CatalogError>> + Send;
}
#[derive(Clone, Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("local storage authority error: {0}")]
    LocalStorage(#[source] Arc<dyn std::error::Error + Send + Sync>),
    #[error("catalog object error: {0}")]
    Object(#[from] ObjectError),
    #[error("invalid catalog input: {0}")]
    InvalidInput(String),
    #[error("table not found")]
    NotFound,
    #[error("catalog conflict: {0}")]
    Conflict(String),
    #[error("catalog corruption: {0}")]
    Corruption(String),
    #[error("unsupported catalog state: {0}")]
    Unsupported(String),
    #[error("catalog capacity exhausted")]
    ResourceExhausted,
    #[error("DDL {operation} outcome unknown; fenced recovery may be required")]
    OutcomeUnknown { operation: String },
    /// Catalog CURRENT was never submitted. An unreferenced preparation object
    /// may still appear, but the CREATE itself did not commit.
    #[error("CREATE rejected before Catalog publication; preparation outcome unknown: {0}")]
    PreparationUncertain(String),
    #[error("committed authority requires recovery: {0}")]
    RecoveryRequired(String),
    #[error("catalog writer was fenced")]
    Fenced,
    #[error("catalog is closed")]
    Closed,
    #[error("table lifecycle failed: {0}")]
    Lifecycle(String),
}
impl CatalogError {
    /// An authority object that must exist is missing or was replaced.
    pub(crate) fn required(self) -> Self {
        match self {
            Self::Object(ObjectError::NotFound | ObjectError::PreconditionFailed) => {
                Self::Corruption("required authority missing or replaced".into())
            }
            error => error,
        }
    }
}
/// Control-object codec outcomes keep the Catalog variants they always had;
/// object-store outcomes stay wrapped in `Object`.
impl From<ControlError> for CatalogError {
    fn from(error: ControlError) -> Self {
        match error {
            ControlError::Object(error) => Self::Object(error),
            ControlError::ResourceExhausted => Self::ResourceExhausted,
            ControlError::InvalidInput(reason) => Self::InvalidInput(reason),
            ControlError::Corruption(reason) => Self::Corruption(reason),
            ControlError::Conflict(reason) => Self::Conflict(reason),
            ControlError::OutcomeUnknown { key } => Self::OutcomeUnknown { operation: key },
        }
    }
}
