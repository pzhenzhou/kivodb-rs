//! Same-manifest file descriptors and deletion roots.
use std::fmt;
use std::sync::Arc;

use arrow_array::UInt64Array;

use super::projection::number;
use super::{Directory, FilePosition, Layout, bad};
use crate::format::page::FileKey;
use crate::format::{FileState, FormatError, ObjectRef, SelectionMode, SelectionRoot};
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
        let actual = if let Some(index) = &self.directory.shards.projected {
            super::projection::number(index.record(id).ok_or_else(super::bad)?, 3)
        } else {
            let pos = self.directory.position(id).ok_or_else(super::bad)?;
            self.directory.shards.resident[pos.shard]
                .shard
                .row_count(pos.row)?
        };
        if actual != rows {
            return Err(super::bad());
        }
        if let Some(root) = self.override_root(id)? {
            if root.domain().3 != rows {
                return Err(super::bad());
            }
            return Ok(root);
        }
        self.layout
            .selection(id, rows, 0, crate::format::SelectionMode::None)
    }

    pub fn counts(&self) -> Result<super::Counts, FormatError> {
        self.directory.counts(&self.roots)
    }

    /// Missing exact-directory coverage requires reading the file's PK columns.
    pub fn has_uncovered_files(&self) -> Result<bool, FormatError> {
        let counts = self.counts()?;
        Ok(counts.covered_files != counts.files)
    }

    pub fn file(&self, key: &FileKey) -> Result<Option<FileState>, FormatError> {
        let Some(position) = self.directory.position(key.file_id()) else {
            return Ok(None);
        };
        let entry = self.directory.stored(position.shard)?.shard.entry(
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

    pub(crate) fn scan_row(
        &self,
        position: FilePosition,
        shard: &super::Shard,
    ) -> Result<FileRow<'_>, FormatError> {
        Ok(FileRow {
            id: self.directory.row_id(position)?,
            rows: shard.row_count(position.row)?,
            position,
        })
    }

    pub(crate) fn rows(&self) -> Result<Vec<FileRow<'_>>, FormatError> {
        let mut rows = Vec::with_capacity(self.directory.len());
        for shard in 0..self.directory.shard_count() {
            let stored = self.directory.stored(shard)?;
            let counts = stored
                .shard
                .batch()
                .column_by_name("row_count")
                .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(super::bad)?;
            for row in 0..stored.shard.len() {
                rows.push(FileRow {
                    id: self.directory.row_id(FilePosition { shard, row })?,
                    rows: counts.value(row),
                    position: FilePosition { shard, row },
                });
            }
        }
        Ok(rows)
    }

    pub(crate) fn materialize(&self, row: FileRow<'_>) -> Result<FileState, FormatError> {
        self.scan_file(row, &self.directory.stored(row.position.shard)?.shard)
    }

    pub(crate) fn scan_root(&self, row: FileRow<'_>) -> Result<Arc<SelectionRoot>, FormatError> {
        let Some(index) = &self.directory.shards.projected else {
            return self.root(row.id, row.rows);
        };
        let record = index.at(row.position)?;
        if number(record, 3) != row.rows {
            return Err(bad());
        }
        match index.projected_root(&self.layout, record, row.id)? {
            Some(root) => Ok(root),
            None => self
                .layout
                .selection(row.id, row.rows, 0, SelectionMode::None),
        }
    }

    pub(crate) fn scan_file(
        &self,
        row: FileRow<'_>,
        shard: &super::Shard,
    ) -> Result<FileState, FormatError> {
        #[cfg(test)]
        self.directory.record_materialized();
        let (file, patches) = shard.descriptor(&self.layout, row.position.row, usize::MAX)?;
        let root = self.scan_root(row)?;
        FileState::new(root.domain().0, root.domain().1, file, root.clone())
            .map(|f| f.with_patches(patches))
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

impl Snapshot {
    pub(crate) fn override_root(
        &self,
        id: &str,
    ) -> Result<Option<Arc<SelectionRoot>>, FormatError> {
        let Some(p) = &self.directory.shards.projected else {
            return Ok(self.roots.get(id).cloned());
        };
        let Some(row) = p.record(id) else {
            return Ok(None);
        };
        p.projected_root(&self.layout, row, id)
    }

    pub(crate) fn domain_root(&self, key: &FileKey) -> Result<Arc<SelectionRoot>, FormatError> {
        let id = key.file_id();
        if let Some(p) = &self.directory.shards.projected {
            let record = p.record(id).ok_or_else(bad)?;
            if &p.data[number(record, 5) as usize..number(record, 6) as usize] != key.cluster_min()
            {
                return Err(bad());
            }
            return self.root(id, number(record, 3));
        }
        self.file(key)?
            .map(|state| state.deleted().clone())
            .ok_or_else(bad)
    }
}

#[cfg(test)]
impl Snapshot {
    pub(crate) fn test_roots(&self) -> imbl::OrdMap<String, Arc<SelectionRoot>> {
        self.files()
            .unwrap()
            .into_iter()
            .filter(|f| f.deleted().cardinality() > 0)
            .map(|file| (file.data().file_id().to_owned(), file.deleted().clone()))
            .collect()
    }
}

impl Directory {
    /// A single shard already has a complete generation-bound local route.
    /// Verify the aggregate before skipping the redundant pack read.
    pub(crate) fn scan_roots(&self) -> Result<Option<&super::Roots>, FormatError> {
        if self.trees.generation == 0 {
            return Ok(None);
        }
        let root = self.trees.files.as_ref().ok_or_else(bad)?;
        if self.shard_count() == 1 {
            if root.entries() != 1
                || root.summary() != &crate::format::SubtreeSummary::Files(self.stats)
            {
                return Err(bad());
            }
            return Ok(None);
        }
        Ok(Some(&self.trees))
    }

    pub(crate) fn scan_shard_bytes(&self, index: usize) -> Result<usize, FormatError> {
        if let Some(p) = &self.shards.projected {
            return Ok(p.raw(index)?.len());
        }
        Ok(self.stored(index)?.shard.memory_bytes())
    }

    fn counts(
        &self,
        roots: &imbl::OrdMap<String, Arc<SelectionRoot>>,
    ) -> Result<super::Counts, FormatError> {
        if self.trees.generation == 0 {
            let mut stats = super::Overrides::default();
            for root in roots.values() {
                stats.change(None, Some(root))?;
            }
            return super::Counts::new(self.stats, stats.summary);
        }
        self.trees.counts()
    }
}
