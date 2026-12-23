//! Immutable query-visible ownership at Q. Publication belongs to write.
use std::sync::Arc;

use crate::common::identity::{CommitSeq, MutationStamp, TableHistory};
use crate::common::schema::TableDef;
use crate::directory::DirectorySnapshot;
use crate::index::{EncodedKey, IndexSnapshot, MemRef};
use crate::object_store::ObjectIdentity;
use crate::storage::runs::RunPin;

/// Process-local generation of a published read view.
pub(crate) type ViewGeneration = u64;

/// Fixed relation ownership at Q. Accessors expose contracts, not query execution.
#[derive(Clone)]
pub struct ReadView {
    pub(crate) reader: Option<Arc<crate::storage::runs::ReaderLease>>,
    pub(crate) schema: Arc<TableDef>,
    pub(crate) history_format: Option<Arc<crate::storage::analytics::HistoryFormat>>,
    pub(crate) base: Option<ObjectIdentity>,
    pub(crate) protection: Option<Arc<crate::protection::Root>>,
    pub(crate) directories: Option<Arc<DirectorySnapshot>>,
    pub(crate) view_generation: ViewGeneration,
    pub(crate) indexed_csn: CommitSeq,
    pub(crate) roots: Arc<IndexSnapshot>,
    pub(crate) tail: RunPin,
}
impl ReadView {
    pub fn identity(&self) -> &TableHistory {
        self.schema.identity()
    }

    pub fn directories(&self) -> Option<&Arc<DirectorySnapshot>> {
        self.directories.as_ref()
    }

    pub fn history_format(&self) -> Option<&Arc<crate::storage::analytics::HistoryFormat>> {
        self.history_format.as_ref()
    }

    pub fn schema(&self) -> &Arc<TableDef> {
        &self.schema
    }

    /// The confirmed installed manifest. None only for a private, unbound runtime.
    pub fn base_manifest(&self) -> Option<&ObjectIdentity> {
        self.base.as_ref()
    }

    pub fn checkpoint_csn(&self) -> CommitSeq {
        self.directories
            .as_ref()
            .map_or(0, |directory| directory.checkpoint)
    }

    pub fn indexed_csn(&self) -> CommitSeq {
        self.indexed_csn
    }

    pub fn roots(&self) -> &IndexSnapshot {
        &self.roots
    }

    pub fn tail(&self) -> &RunPin {
        &self.tail
    }

    /// A base candidate is hidden by any tail mutation, including a tombstone.
    pub fn screens_base(&self, primary: &EncodedKey) -> bool {
        self.roots.winner(primary.as_bytes()).is_some()
    }

    /// Candidate screening uses this view only. Raw ingestion after Q is ineligible.
    pub fn contains_tail(
        &self,
        primary: &EncodedKey,
        stamp: MutationStamp,
        location: MemRef,
    ) -> bool {
        self.roots.winner(primary.as_bytes()).is_some_and(|v| {
            v.stamp == stamp
                && v.location == Some(location)
                && v.kind == crate::domain::record::MutationKind::Put
        })
    }
}
