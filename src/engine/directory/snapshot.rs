//! One immutable capture of persisted directory roots.
use std::sync::Arc;

use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::format::{HistoryFormat, ObjectRef, PageRef};
use crate::resources::Retained;
/// Directory roots are one capture. No consumer can substitute a newer root.
#[derive(Clone)]
pub struct DirectorySnapshot {
    pub identity: TableHistory,
    pub manifest: Option<Arc<ObjectRef>>,
    pub generation: crate::common::identity::ManifestGeneration,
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
    /// Check the published file set against the exact version before CURRENT
    /// publication or admission of a recovered history.
    pub(crate) fn validate_pk_coverage(&self) -> Result<(), EngineError> {
        let files = self
            .files
            .as_ref()
            .ok_or_else(|| crate::domain::failure::corrupt("missing file directory"))?;
        let exact = self
            .exact
            .as_ref()
            .ok_or_else(|| crate::domain::failure::corrupt("missing exact PK directory"))?;
        if exact.identity() != &self.identity
            || exact.generation().0 != self.generation
            || files
                .has_uncovered_files()
                .map_err(crate::domain::failure::corrupt)?
        {
            return Err(crate::domain::failure::corrupt(
                "incomplete exact PK directory coverage",
            ));
        }
        Ok(())
    }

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
