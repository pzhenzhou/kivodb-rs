//! Same-manifest file descriptors and deletion roots.
use std::fmt;
use std::sync::Arc;

use arrow_array::UInt64Array;

use super::{Directory, FilePosition, Layout};
use crate::format::page::FileKey;
use crate::format::{FileState, FormatError, ObjectRef, SelectionRoot};
use crate::resources::Retained;

/// Borrowed directory columns used by pruning before descriptor decoding.
#[derive(Clone, Copy)]
pub(crate) struct FileRow<'a> {
    pub id: &'a str,
    pub rows: u64,
    pub position: FilePosition,
}

pub struct Snapshot {
    pub index: Arc<ObjectRef>,
    pub deletions: Arc<ObjectRef>,
    pub directory: Directory,
    pub layout: Layout,
    pub roots: imbl::OrdMap<String, Arc<SelectionRoot>>,
    pub retention: Retained,
}
impl Snapshot {
    pub(crate) fn root(&self, id: &str, rows: u64) -> Result<Arc<SelectionRoot>, FormatError> {
        let position = self.directory.position(id).ok_or_else(super::bad)?;
        if self.directory.shards[position.shard]
            .shard
            .row_count(position.row)?
            != rows
        {
            return Err(super::bad());
        }
        if let Some(root) = self.roots.get(id) {
            if root.domain().3 != rows {
                return Err(super::bad());
            }
            return Ok(root.clone());
        }
        self.layout
            .selection(id, rows, 0, crate::format::SelectionMode::None)
    }

    pub fn counts(&self) -> Result<super::Counts, FormatError> {
        self.directory.trees.counts()
    }

    /// Missing exact-directory coverage requires reading the file's PK columns.
    pub fn has_uncovered_files(&self) -> Result<bool, FormatError> {
        Ok(self.directory.stats.covered != self.directory.stats.files)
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
        let root = self.root(key.file_id(), entry.file.row_count())?;
        FileState::new(root.domain().0, root.domain().1, entry.file, root.clone())
            .map(|file| file.with_patches(entry.patches))
            .map(Some)
    }

    pub(crate) fn rows(&self) -> Result<Vec<FileRow<'_>>, FormatError> {
        let mut rows = Vec::with_capacity(self.directory.len());
        for (shard, stored) in self.directory.shards.iter().enumerate() {
            let ids = stored.shard.ids()?;
            let counts = stored
                .shard
                .batch()
                .column_by_name("row_count")
                .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(super::bad)?;
            for row in 0..stored.shard.len() {
                rows.push(FileRow {
                    id: ids.value(row),
                    rows: counts.value(row),
                    position: FilePosition { shard, row },
                });
            }
        }
        Ok(rows)
    }

    pub(crate) fn materialize(&self, row: FileRow<'_>) -> Result<FileState, FormatError> {
        #[cfg(test)]
        self.directory.record_materialized();
        let entry = self.directory.shards[row.position.shard].shard.entry(
            &self.layout,
            row.position.row,
            usize::MAX,
        )?;
        let root = self.root(row.id, row.rows)?;
        FileState::new(root.domain().0, root.domain().1, entry.file, root.clone())
            .map(|file| file.with_patches(entry.patches))
    }

    pub fn files(&self) -> Result<Vec<FileState>, FormatError> {
        self.rows()?
            .into_iter()
            .map(|row| self.materialize(row))
            .collect()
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
