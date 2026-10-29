//! Same-manifest file descriptors and deletion roots.
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::BooleanArray;

use super::{Directory, Layout};
use crate::storage::analytics::page::FileKey;
use crate::storage::analytics::{FileState, FormatError, ObjectRef, SelectionRoot};

pub struct Snapshot {
    pub index: Arc<ObjectRef>,
    pub deletions: Arc<ObjectRef>,
    pub directory: Directory,
    pub layout: Layout,
    pub roots: BTreeMap<String, Arc<SelectionRoot>>,
    pub retention: Arc<dyn Send + Sync>,
}
impl Snapshot {
    /// Missing exact-directory coverage requires reading the file's PK columns.
    pub fn has_uncovered_files(&self) -> Result<bool, FormatError> {
        for stored in &self.directory.shards {
            let covered = stored
                .shard
                .batch()
                .column_by_name("pk_covered")
                .and_then(|array| array.as_any().downcast_ref::<BooleanArray>())
                .ok_or_else(super::bad)?;
            if covered.true_count() != covered.len() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn file(&self, key: &FileKey) -> Result<Option<FileState>, FormatError> {
        let Some(position) = self.directory.position(key.file_id()) else {
            return Ok(None);
        };
        let entry = self.directory.shards[position.shard].shard.entry(
            &self.layout,
            position.row,
            usize::MAX,
        )?;
        if FileKey::from_file(&entry.file) != *key {
            return Err(super::bad());
        }
        let root = self.roots.get(key.file_id()).ok_or_else(super::bad)?;
        FileState::new(root.domain().0, root.domain().1, entry.file, root.clone()).map(Some)
    }

    pub fn files(&self) -> Result<Vec<FileState>, FormatError> {
        let mut files = Vec::new();
        for stored in &self.directory.shards {
            for row in 0..stored.shard.len() {
                let entry = stored.shard.entry(&self.layout, row, usize::MAX)?;
                let root = self
                    .roots
                    .get(entry.file.file_id())
                    .ok_or_else(super::bad)?;
                files.push(FileState::new(
                    root.domain().0,
                    root.domain().1,
                    entry.file,
                    root.clone(),
                )?);
            }
        }
        if files.len() != self.roots.len() {
            return Err(super::bad());
        }
        Ok(files)
    }
}
impl PartialEq for Snapshot {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index && self.deletions == other.deletions
    }
}
impl Eq for Snapshot {}
impl fmt::Debug for Snapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Snapshot")
            .field("index", &self.index)
            .field("deletions", &self.deletions)
            .finish()
    }
}
