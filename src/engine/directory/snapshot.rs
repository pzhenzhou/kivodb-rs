//! One immutable capture of persisted directory roots.
use std::sync::Arc;

use crate::common::identity::LogIdentity;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::format::{HistoryFormat, ObjectRef, PageRef};
use crate::resources::Retained;
/// Directory roots are one capture. No consumer can substitute a newer root.
#[derive(Clone)]
pub struct DirectorySnapshot {
    pub identity: LogIdentity,
    pub manifest: Option<Arc<ObjectRef>>,
    pub generation: u64,
    pub checkpoint: u64,
    /// Pins the complete local PK version associated with this manifest.
    pub exact: Option<Arc<dyn super::ExactDirectory>>,
    pub files: Option<Arc<crate::format::zonemap::Snapshot>>,
    pub operations: Option<Arc<PageRef>>,
    pub revisions: Option<Arc<PageRef>>,
    pub format: Arc<HistoryFormat>,
    /// The snapshot retains its root-reference allocation charge.
    pub lease: Option<Retained>,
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
