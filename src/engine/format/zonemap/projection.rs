//! A private, reconstructible projection of one authenticated file generation.
//! Record offsets address immutable byte slices. Only one decoded Arrow
//! header is cached. All indexes are built before publishing the snapshot.
use std::sync::Mutex;

use super::*;
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::format::page::FileKey;
use crate::format::{FileSummary, SubtreeSummary, format_error};
use crate::object_store::digest;
use crate::resources::projection::Writer;

pub(crate) struct Builder {
    data: Writer,
    shards: Writer,
    rows: Writer,
    ids: Writer,
    owners: Writer,
    previous: Option<FileKey>,
    stats: FileSummary,
    maxima: HashMap<u64, u64>,
    overrides: Overrides,
    peak: usize,
    count: usize,
}

const SHARD: usize = 32;
const ROW: usize = 72;
const ID: usize = 40;

pub(super) struct Index {
    pub(super) data: Bytes,
    shards: Bytes,
    rows: Bytes,
    ids: Bytes,
    schema: SchemaRef,
    caps: ArtifactCaps,
    cache: Mutex<Option<(usize, StoredShard)>>,
    #[cfg(test)]
    fixture: std::sync::OnceLock<Vec<StoredShard>>,
}

pub(super) fn number(record: &[u8], index: usize) -> u64 {
    u64::from_le_bytes(
        record[index * 8..][..8]
            .try_into()
            .expect("fixed projection field"),
    )
}
fn fields<const N: usize>(writer: &mut Writer, values: [u64; N]) -> Result<(), EngineError> {
    for value in values {
        writer.push(&value.to_le_bytes())?;
    }
    Ok(())
}

impl Builder {
    pub(crate) fn new(
        create: &dyn Fn() -> Result<Writer, EngineError>,
    ) -> Result<Self, EngineError> {
        Ok(Self {
            data: create()?,
            shards: create()?,
            rows: create()?,
            ids: create()?,
            owners: create()?,
            previous: None,
            stats: Default::default(),
            maxima: Default::default(),
            overrides: Default::default(),
            peak: 0,
            count: 0,
        })
    }

    pub(crate) fn append(
        &mut self,
        stored: &StoredShard,
        raw: &[u8],
        mut deletion: impl FnMut(&str) -> Result<Option<Arc<SelectionRoot>>, EngineError>,
    ) -> Result<FileSummary, EngineError> {
        let shard = &stored.shard;
        if digest(raw) != *stored.object.digest() {
            return Err(corrupt("local projection shard identity"));
        }
        let first = shard.key(0).map_err(format_error)?;
        if self.previous.as_ref().is_some_and(|key| key >= &first) {
            return Err(corrupt("local projection key order"));
        }
        self.previous = Some(shard.key(shard.len() - 1).map_err(format_error)?);
        let summary = shard.summary().map_err(format_error)?;
        let mut offset = self.stats.rows;
        let start = self.data.len;
        self.data
            .push(&serde_json::to_vec(&stored.object).map_err(corrupt)?)?;
        let ipc = self.data.len.next_multiple_of(64);
        self.data.push(&[0; 64][..(ipc - self.data.len) as usize])?;
        self.data.push(raw)?;
        let end = self.data.len;
        let first_row = self.rows.len / ROW as u64;
        fields(&mut self.shards, [start, ipc, end, first_row])?;
        let batch = shard.batch();
        for (field, a) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            if let Some(id) = field.name().strip_prefix("max_bytes_") {
                let values = a
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| corrupt("file maxima"))?;
                let max = self.maxima.entry(id.parse().map_err(corrupt)?).or_default();
                *max = (*max).max(values.values().iter().copied().max().unwrap_or_default());
            }
        }
        let dynamic = batch
            .column_by_name("dynamic_paths")
            .and_then(|a| a.as_any().downcast_ref::<BinaryArray>());
        let ids = shard.ids().map_err(format_error)?;
        let lower = shard.lower().map_err(format_error)?;
        for row in 0..shard.len() {
            let id = ids.value(row);
            let rows = shard.row_count(row).map_err(format_error)?;
            let data = shard
                .object(row, 1)
                .map_err(format_error)?
                .ok_or_else(|| corrupt("file data"))?;
            let patches = shard.patch_bindings(row, rows).map_err(format_error)?;
            for object in std::iter::once(&data).chain(patches.objects()) {
                self.owners.push(&digest(object.key().as_bytes()))?;
            }
            self.ids.push(&digest(id.as_bytes()))?;
            self.ids.push(&self.rows.len.to_le_bytes())?;
            let name = self.data.len;
            self.data.push(id.as_bytes())?;
            let cluster = self.data.len;
            self.data.push(lower.value(row))?;
            let stats = self.data.len;
            if let Some(a) = dynamic.filter(|a| a.is_valid(row)) {
                self.data.push(a.value(row))?;
            }
            let selection = self.data.len;
            if let Some(root) = deletion(id)? {
                let metadata = batch.schema_ref().metadata();
                if root.domain()
                    != (
                        metadata["kivodb.table"].as_str(),
                        metadata["kivodb.history"].as_str(),
                        id,
                        rows,
                    )
                {
                    return Err(corrupt("projection deletion domain"));
                }
                self.overrides
                    .change(None, Some(&root))
                    .map_err(format_error)?;
                self.count += 1;
                self.data.push(&root.cardinality().to_le_bytes())?;
                if let SelectionMode::Flat(o) = root.mode() {
                    self.data.push(&serde_json::to_vec(o).map_err(corrupt)?)?;
                }
            }
            fields(
                &mut self.rows,
                [
                    self.shards.len / SHARD as u64 - 1,
                    row as u64,
                    offset,
                    rows,
                    name,
                    cluster,
                    stats,
                    selection,
                    self.data.len,
                ],
            )?;
            offset = offset
                .checked_add(rows)
                .ok_or_else(|| corrupt("projection rows"))?;
        }
        self.stats = if self.stats.files == 0 {
            summary
        } else {
            self.stats.append(summary).map_err(format_error)?
        };
        self.peak = self.peak.max(shard.header_bytes());
        Ok(summary)
    }

    pub(crate) fn finish(
        self,
        trees: Roots,
        layout: &Layout,
        caps: ArtifactCaps,
    ) -> Result<Directory, EngineError> {
        self.owners.seal(|data| {
            let keys = data.as_chunks_mut::<32>().0;
            keys.sort_unstable();
            if keys.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(corrupt("duplicate physical file owner"));
            }
            Ok(())
        })?;
        let ids = self.ids.seal(|data| {
            let ids = data.as_chunks_mut::<ID>().0;
            ids.sort_unstable();
            if ids.windows(2).any(|p| p[0][..32] == p[1][..32]) {
                return Err(corrupt("duplicate file identifier"));
            }
            Ok(())
        })?;
        let index = Index {
            data: self.data.seal(|_| Ok(()))?,
            shards: self.shards.seal(|_| Ok(()))?,
            rows: self.rows.seal(|_| Ok(()))?,
            ids,
            schema: layout.shard.clone(),
            caps,
            cache: Mutex::new(None),
            #[cfg(test)]
            fixture: Default::default(),
        };
        let directory = Directory {
            route_bytes: self.peak + self.maxima.capacity() * 24 + std::mem::size_of::<Index>(),
            maxima: self.maxima,
            stats: self.stats,
            physical_rows: self.stats.rows,
            trees,
            overrides: self.overrides,
            shards: Shards {
                resident: Vec::new(),
                projected: Some(index),
            },
            ..Default::default()
        };
        directory.verify(self.count).map_err(format_error)?;
        Ok(directory)
    }
}

impl Index {
    pub(super) fn len(&self) -> usize {
        self.shards.len() / SHARD
    }

    fn shard(&self, index: usize) -> Result<&[u8], FormatError> {
        self.shards
            .as_chunks::<SHARD>()
            .0
            .get(index)
            .map(|a| a.as_slice())
            .ok_or_else(bad)
    }

    pub(super) fn record(&self, id: &str) -> Option<&[u8]> {
        let ids = self.ids.as_chunks::<ID>().0;
        let digest = digest(id.as_bytes());
        let i = ids.binary_search_by(|key| key[..32].cmp(&digest)).ok()?;
        let offset = number(&ids[i], 4) as usize;
        let row = &self.rows[offset..offset + ROW];
        (self.data[number(row, 4) as usize..number(row, 5) as usize] == *id.as_bytes())
            .then_some(row)
    }

    pub(super) fn locate(&self, id: &str) -> Option<(FilePosition, u64)> {
        let row = self.record(id)?;
        Some((
            FilePosition {
                shard: number(row, 0) as usize,
                row: number(row, 1) as usize,
            },
            number(row, 2),
        ))
    }

    fn raw(&self, index: usize) -> Result<Bytes, FormatError> {
        let s = self.shard(index)?;
        Ok(self
            .data
            .slice(number(s, 1) as usize..number(s, 2) as usize))
    }

    fn stored(&self, index: usize) -> Result<StoredShard, FormatError> {
        if let Some((_, stored)) = self
            .cache
            .lock()
            .map_err(|_| bad())?
            .as_ref()
            .filter(|(i, _)| *i == index)
        {
            return Ok(stored.clone());
        }
        let s = self.shard(index)?;
        let mut reader = serde_json::Deserializer::from_slice(
            &self.data[number(s, 0) as usize..number(s, 1) as usize],
        );
        let object: ObjectRef = serde::Deserialize::deserialize(&mut reader).map_err(|_| bad())?;
        let batch = codec::decode(
            self.raw(index)?,
            object.digest(),
            self.schema.clone(),
            self.caps,
            65536,
        )?;
        let stored = StoredShard {
            object: Arc::new(object),
            shard: Arc::new(Shard::checked(batch)?),
        };
        *self.cache.lock().map_err(|_| bad())? = Some((index, stored.clone()));
        Ok(stored)
    }
}

impl Directory {
    pub(super) fn shard_rows(&self, index: usize) -> Result<usize, FormatError> {
        let Some(p) = &self.shards.projected else {
            return Ok(self.shards.resident[index].shard.len());
        };
        let start = number(p.shard(index)?, 3);
        let end = if index + 1 == self.shard_count() {
            self.stats.files
        } else {
            number(p.shard(index + 1)?, 3)
        };
        Ok((end - start) as usize)
    }

    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub(crate) fn stored(&self, index: usize) -> Result<StoredShard, FormatError> {
        match &self.shards.projected {
            Some(p) => p.stored(index),
            None => self.shards.resident.get(index).cloned().ok_or_else(bad),
        }
    }

    pub(crate) fn raw(&self, index: usize) -> Result<Bytes, FormatError> {
        self.shards.projected.as_ref().ok_or_else(bad)?.raw(index)
    }

    pub(super) fn row_id(&self, position: FilePosition) -> Result<&str, FormatError> {
        let Some(p) = &self.shards.projected else {
            return Ok(self.shards.resident[position.shard]
                .shard
                .ids()?
                .value(position.row));
        };
        let n = number(p.shard(position.shard)?, 3) as usize + position.row;
        let row = &p.rows.as_chunks::<ROW>().0[n];
        std::str::from_utf8(&p.data[number(row, 4) as usize..number(row, 5) as usize])
            .map_err(|_| bad())
    }
}

// Fixture indexing borrows descriptors across assertions. Production
// readers take an owned handle to one shard with Directory::stored.
#[cfg(test)]
impl std::ops::Index<usize> for Shards {
    type Output = StoredShard;

    fn index(&self, index: usize) -> &StoredShard {
        let Some(p) = &self.projected else {
            return &self.resident[index];
        };
        &p.fixture
            .get_or_init(|| (0..p.len()).map(|i| p.stored(i).unwrap()).collect())[index]
    }
}

#[cfg(test)]
impl Directory {
    pub(crate) fn resident_shards(&self) -> usize {
        self.shards.resident.len()
            + self
                .shards
                .projected
                .as_ref()
                .and_then(|p| p.fixture.get())
                .map_or(0, Vec::len)
    }

    pub(crate) fn test_shards(&self) -> Vec<StoredShard> {
        (0..self.shard_count())
            .map(|i| self.stored(i).unwrap())
            .collect()
    }
}

/// Reconcile the checked change set with the authenticated sparse tree.
/// Keep resident byte accounting incremental as well.
#[derive(Default, Clone, Copy)]
pub(crate) struct Overrides {
    pub(super) summary: FileSummary,
    pub bytes: u64,
}
impl Overrides {
    fn cost(root: &SelectionRoot) -> u64 {
        let (table, history, id, _) = root.domain();
        let extra = match root.mode() {
            SelectionMode::Flat(o) => o.key().len() + o.version().len() + 128,
            _ => 0,
        };
        (384 + table.len() + history.len() + id.len() * 2 + extra) as u64
    }

    pub(crate) fn change(
        &mut self,
        prior: Option<&SelectionRoot>,
        next: Option<&SelectionRoot>,
    ) -> Result<(), FormatError> {
        let s = &mut self.summary;
        if let Some(root) = prior {
            let rows = root.domain().3;
            s.files = s.files.checked_sub(1).ok_or_else(bad)?;
            s.rows = s.rows.checked_sub(rows).ok_or_else(bad)?;
            s.deleted = s.deleted.checked_sub(root.cardinality()).ok_or_else(bad)?;
            s.empty = s
                .empty
                .checked_sub(u64::from(root.cardinality() == rows))
                .ok_or_else(bad)?;
            self.bytes = self.bytes.checked_sub(Self::cost(root)).ok_or_else(bad)?;
        }
        if let Some(root) = next {
            let rows = root.domain().3;
            if root.cardinality() == 0 {
                return Err(bad());
            }
            *s = s.append(FileSummary {
                files: 1,
                rows,
                deleted: root.cardinality(),
                empty: u64::from(rows == root.cardinality()),
                ..Default::default()
            })?;
            self.bytes = self.bytes.checked_add(Self::cost(root)).ok_or_else(bad)?;
        }
        Ok(())
    }
}

impl Directory {
    pub(crate) fn publication_roots(
        &self,
        generation: u64,
        schema: &[u8; 32],
    ) -> Result<&Roots, FormatError> {
        if self.trees.generation != 0
            && (self.trees.generation != generation || self.trees.schema != *schema)
        {
            return Err(FormatError::Corruption(
                "local projection generation or schema",
            ));
        }
        Ok(&self.trees)
    }

    pub(crate) fn verify(&self, overrides: usize) -> Result<(), FormatError> {
        let removed = self.overrides.summary;
        if removed.files != overrides as u64 {
            return Err(bad());
        }
        for (expected, tree) in [
            (self.stats, &self.trees.files),
            (removed, &self.trees.deletions),
        ] {
            match tree {
                Some(page) if page.summary() == &SubtreeSummary::Files(expected) => {}
                None if expected == FileSummary::default() => {}
                _ => return Err(FormatError::Corruption("directory aggregate counts")),
            }
        }
        self.trees.counts()?;
        Ok(())
    }
}
