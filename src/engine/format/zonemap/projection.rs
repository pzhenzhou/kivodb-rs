//! A private, reconstructible projection of one authenticated file generation.
//! Each shard retains its verified IPC, row routes, ownership hashes and
//! aggregates. Only the generation-wide sorted indexes need sealing again.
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
    catalog: Writer,
    previous: Option<FileKey>,
    stats: FileSummary,
    maxima: HashMap<u64, u64>,
    overrides: Overrides,
    peak: usize,
    count: usize,
}

// Object start, aligned IPC, IPC end, first row, data end, catalog
// start, owners end, catalog end, old data start, old row base.
const SHARD: usize = 80;
// Nine routes, identifier digest, upper key length and the row with the
// greatest live upper key through this row. This is a private local format.
const ROW: usize = 120;
const ID: usize = 40;

#[derive(serde::Serialize, serde::Deserialize)]
struct Aggregate {
    files: FileSummary,
    maxima: BTreeMap<u64, u64>,
    deletions: Overrides,
    header: usize,
}

const CACHE_SLOTS: usize = 4;

impl StoredShard {
    // IPC buffers remain in the leased read-only mapping.
    fn cache_bytes(&self) -> usize {
        self.shard.header_bytes()
            + size_of::<ObjectRef>()
            + self.object.key().len()
            + self.object.version().len()
            + 4 * size_of::<usize>()
    }
}

struct ShardCache {
    slots: std::collections::VecDeque<(usize, StoredShard)>,
    used: usize,
    limit: usize,
}

impl ShardCache {
    fn get(&self, index: usize) -> Option<StoredShard> {
        self.slots
            .iter()
            .find(|(i, _)| *i == index)
            .map(|(_, s)| s.clone())
    }

    fn admit(&mut self, index: usize, stored: StoredShard) -> StoredShard {
        if let Some(hit) = self.get(index) {
            return hit;
        }
        let bytes = stored.cache_bytes();
        if bytes <= self.limit {
            while self.slots.len() == CACHE_SLOTS || self.used > self.limit - bytes {
                let Some((_, old)) = self.slots.pop_front() else {
                    break;
                };
                self.used -= old.cache_bytes();
            }
            self.used += bytes;
            self.slots.push_back((index, stored.clone()));
        }
        stored
    }
}

pub(super) struct Index {
    pub(super) data: Bytes,
    shards: Bytes,
    rows: Bytes,
    ids: Bytes,
    schema: SchemaRef,
    caps: ArtifactCaps,
    catalog: Bytes,
    /// Serializes cache admission and tracks the total retained Arrow headers.
    cache: Mutex<ShardCache>,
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
            catalog: create()?,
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
        let mut aggregate = Aggregate {
            files: summary,
            maxima: Default::default(),
            deletions: Default::default(),
            header: stored.cache_bytes(),
        };
        let catalog = self.catalog.len;
        let start = self.align()?;
        self.data
            .push(&serde_json::to_vec(&stored.object).map_err(corrupt)?)?;
        let ipc = self.align()?;
        self.data.push(raw)?;
        let end = self.data.len;
        let first_row = self.rows.len / ROW as u64;

        let batch = shard.batch();
        for (field, a) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            if let Some(id) = field.name().strip_prefix("max_bytes_") {
                let values = a
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| corrupt("file maxima"))?;
                let max = aggregate
                    .maxima
                    .entry(id.parse().map_err(corrupt)?)
                    .or_default();
                *max = (*max).max(values.values().iter().copied().max().unwrap_or_default());
            }
        }
        let dynamic = batch
            .column_by_name("dynamic_paths")
            .and_then(|a| a.as_any().downcast_ref::<BinaryArray>());
        let ids = shard.ids().map_err(format_error)?;
        let lower = shard.lower().map_err(format_error)?;
        let upper = shard.upper().map_err(format_error)?;
        for row in 0..shard.len() {
            let id = ids.value(row);
            let rows = shard.row_count(row).map_err(format_error)?;
            let data = shard
                .object(row, 1)
                .map_err(format_error)?
                .ok_or_else(|| corrupt("file data"))?;
            let patches = shard.patch_bindings(row, rows).map_err(format_error)?;
            for object in std::iter::once(&data).chain(patches.objects()) {
                let hash = digest(object.key().as_bytes());
                self.owners.push(&hash)?;
                self.catalog.push(&hash)?;
            }

            self.data.push(upper.value(row))?;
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
                self.write_selection(&mut aggregate, &root)?;
            }
            fields(
                &mut self.rows,
                [
                    self.shards.len / SHARD as u64,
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
            self.rows.push(&digest(id.as_bytes()))?;
            fields(&mut self.rows, [upper.value(row).len() as u64, 0])?;
            offset = offset
                .checked_add(rows)
                .ok_or_else(|| corrupt("projection rows"))?;
        }
        self.complete(
            [
                start,
                ipc,
                end,
                first_row,
                self.data.len,
                catalog,
                self.catalog.len,
            ],
            end,
            self.stats.rows,
            &aggregate,
        )?;
        Ok(summary)
    }

    fn write_selection(
        &mut self,
        aggregate: &mut Aggregate,
        root: &SelectionRoot,
    ) -> Result<(), EngineError> {
        aggregate
            .deletions
            .change(None, Some(root))
            .map_err(format_error)?;
        self.data.push(&root.cardinality().to_le_bytes())?;
        if let SelectionMode::Flat(o) = root.mode() {
            self.data.push(&serde_json::to_vec(o).map_err(corrupt)?)?;
        }
        Ok(())
    }

    fn align(&mut self) -> Result<u64, EngineError> {
        let next = self.data.len.next_multiple_of(64);
        self.data
            .push(&[0; 64][..(next - self.data.len) as usize])?;
        Ok(next)
    }

    fn complete(
        &mut self,
        route: [u64; 7],
        old_start: u64,
        old_base: u64,
        aggregate: &Aggregate,
    ) -> Result<(), EngineError> {
        self.catalog
            .push(&serde_json::to_vec(aggregate).map_err(corrupt)?)?;
        fields(&mut self.shards, route)?;
        fields(&mut self.shards, [self.catalog.len, old_start, old_base])?;
        for (&id, &value) in &aggregate.maxima {
            let max = self.maxima.entry(id).or_default();
            *max = (*max).max(value);
        }
        self.peak = self.peak.max(aggregate.header);
        self.stats = if self.stats.files == 0 {
            aggregate.files
        } else {
            self.stats.append(aggregate.files).map_err(format_error)?
        };
        let changes = aggregate.deletions;
        self.count += changes.summary.files as usize;
        self.overrides.bytes = self
            .overrides
            .bytes
            .checked_add(changes.bytes)
            .ok_or_else(|| corrupt("projection override bytes"))?;
        self.overrides.summary = self
            .overrides
            .summary
            .append(changes.summary)
            .map_err(format_error)?;
        Ok(())
    }

    /// Only the private, sealed projection can supply reused slices. A
    /// deletion edit is independent of the immutable file shard.
    pub(crate) fn reuse(
        &mut self,
        directory: &Directory,
        layout: &Layout,
        index: usize,
        edits: Option<&BTreeMap<usize, Option<Arc<SelectionRoot>>>>,
    ) -> Result<(), EngineError> {
        let old = directory
            .shards
            .projected
            .as_ref()
            .ok_or_else(|| corrupt("missing sealed projection"))?;
        let s = old.shard(index).map_err(format_error)?;
        let at = |i| number(s, i) as usize;
        let mut aggregate: Aggregate =
            serde_json::from_slice(&old.catalog[at(6)..at(7)]).map_err(corrupt)?;
        let rows = &old.rows[at(3) * ROW..(at(3) + aggregate.files.files as usize) * ROW];
        let key = |row: &[u8]| {
            let (cluster, id) = old.key(row).map_err(format_error)?;
            FileKey::new(cluster.to_vec(), id.to_owned()).map_err(format_error)
        };
        let first = key(rows)?;
        if self.previous.as_ref().is_some_and(|k| k >= &first) {
            return Err(corrupt("local projection key order"));
        }
        self.previous = Some(key(&rows[rows.len() - ROW..])?);
        let catalog = self.catalog.len;
        let owners = &old.catalog[at(5)..at(6)];
        self.owners.push(owners)?;
        self.catalog.push(owners)?;
        let first_row = self.rows.len / ROW as u64;
        let start = self.align()?;
        self.data.push(&old.data[at(0)..at(1)])?;
        // Retain the original IPC alignment even after prefix insertions.
        let ipc = self.data.len;
        let end = ipc + number(s, 2) - number(s, 1);
        let old_start = number(s, 2);
        let old_base = number(rows, 2);
        if let Some(edits) = edits {
            self.data.push(&old.data[at(1)..at(2)])?;
            aggregate.deletions = Overrides::default();
            for (i, row) in rows.chunks_exact(ROW).enumerate() {
                let name = number(row, 4) - number(row, 13);
                let selection = number(row, 7);
                let field = |j| self.data.len + (number(row, j) - name);
                let offsets = [field(4), field(5), field(6), field(7)];
                self.data
                    .push(&old.data[name as usize..selection as usize])?;
                let id = old.key(row).map_err(format_error)?.1;
                if let Some(edit) = edits.get(&i) {
                    if let Some(root) = edit {
                        let m = layout.shard.metadata();
                        if root.domain()
                            != (
                                m["kivodb.table"].as_str(),
                                m["kivodb.history"].as_str(),
                                id,
                                number(row, 3),
                            )
                        {
                            return Err(corrupt("projection deletion domain"));
                        }
                        self.write_selection(&mut aggregate, root)?;
                    }
                } else if let Some(root) =
                    old.projected_root(layout, row, id).map_err(format_error)?
                {
                    self.write_selection(&mut aggregate, &root)?;
                }
                fields(
                    &mut self.rows,
                    [
                        number(row, 0),
                        number(row, 1),
                        number(row, 2),
                        number(row, 3),
                    ],
                )?;
                fields(&mut self.rows, offsets)?;
                fields(&mut self.rows, [self.data.len])?;
                self.rows.push(&row[72..])?;
            }
        } else {
            self.data.push(&old.data[at(1)..at(4)])?;
            self.rows.push(rows)?;
        }
        self.complete(
            [
                start,
                ipc,
                end,
                first_row,
                self.data.len,
                catalog,
                self.catalog.len,
            ],
            if edits.is_some() { end } else { old_start },
            old_base,
            &aggregate,
        )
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
        let shards = self.shards.seal(|_| Ok(()))?;
        let mut ids = self.ids;
        let payload = self.data.seal(|_| Ok(()))?;
        let rows = self.rows.seal(|data| {
            let mut maximum = None;
            let mut offset = 0u64;
            let mut routes = shards.chunks_exact(SHARD).enumerate().peekable();
            let mut base = 0u64;
            while let Some((i, s)) = routes.next() {
                let start = number(s, 3) as usize * ROW;
                let end = routes
                    .peek()
                    .map_or(data.len(), |(_, next)| number(next, 3) as usize * ROW);
                let old_base = number(s, 9);
                for row in data[start..end].chunks_exact_mut(ROW) {
                    ids.push(&row[72..104])?;
                    ids.push(&offset.to_le_bytes())?;
                    offset += ROW as u64;
                    let put = |r: &mut [u8], i: usize, n: u64| {
                        r[i * 8..i * 8 + 8].copy_from_slice(&n.to_le_bytes())
                    };
                    put(row, 0, i as u64);
                    put(row, 2, base + (number(row, 2) - old_base));
                    for j in 4..9 {
                        put(row, j, number(s, 2) + (number(row, j) - number(s, 8)));
                    }
                    let (_, upper, live) = interval(&payload, row);
                    if live && maximum.is_none_or(|(_, old)| upper > old) {
                        maximum = Some((offset, upper));
                    }
                    put(row, 14, maximum.map_or(0, |(end, _)| end));
                }
                let last = &data[end - ROW..end];
                base = number(last, 2) + number(last, 3);
            }
            Ok(())
        })?;
        let ids = ids.seal(|data| {
            let ids = data.as_chunks_mut::<ID>().0;
            ids.sort_unstable();
            if ids.windows(2).any(|p| p[0][..32] == p[1][..32]) {
                return Err(corrupt("duplicate file identifier"));
            }
            Ok(())
        })?;
        // A cached shard is unique by index. A short directory cannot hold
        // four distinct headers, even when the deque allocates four slots.
        let header_bytes = self.peak * CACHE_SLOTS.min(shards.len() / SHARD);
        let index = Index {
            data: payload,
            shards,
            rows,
            catalog: self.catalog.seal(|_| Ok(()))?,
            ids,
            schema: layout.shard.clone(),
            caps,
            cache: Mutex::new(ShardCache {
                slots: Default::default(),
                used: 0,
                limit: header_bytes,
            }),
            #[cfg(test)]
            fixture: Default::default(),
        };
        let directory = Directory {
            route_bytes: header_bytes
                + CACHE_SLOTS * size_of::<(usize, StoredShard)>()
                + self.maxima.capacity() * 24
                + std::mem::size_of::<Index>(),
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
    pub(super) fn projected_root(
        &self,
        layout: &Layout,
        row: &[u8],
        id: &str,
    ) -> Result<Option<Arc<SelectionRoot>>, FormatError> {
        let bytes = &self.data[number(row, 7) as usize..number(row, 8) as usize];
        if bytes.is_empty() {
            return Ok(None);
        }
        let mode = if bytes.len() == 8 {
            SelectionMode::All
        } else {
            SelectionMode::Flat(Arc::new(
                serde_json::from_slice(&bytes[8..]).map_err(|_| bad())?,
            ))
        };
        layout
            .selection(id, number(row, 3), number(bytes, 0), mode)
            .map(Some)
    }

    #[cfg(test)]
    pub(super) fn poison_cache(&self) {
        std::thread::scope(|scope| {
            assert!(
                scope
                    .spawn(|| {
                        let _lock = self.cache.lock().unwrap();
                        panic!("poison shard cache");
                    })
                    .join()
                    .is_err()
            );
        });
    }

    pub(super) fn key<'a>(&'a self, row: &[u8]) -> Result<(&'a [u8], &'a str), FormatError> {
        let cluster = number(row, 5) as usize;
        Ok((
            &self.data[cluster..number(row, 6) as usize],
            std::str::from_utf8(&self.data[number(row, 4) as usize..cluster]).map_err(|_| bad())?,
        ))
    }

    pub(super) fn at(&self, position: FilePosition) -> Result<&[u8], FormatError> {
        let n = number(self.shard(position.shard)?, 3) as usize + position.row;
        let row = self.rows.as_chunks::<ROW>().0.get(n).ok_or_else(bad)?;
        if number(row, 0) as usize != position.shard {
            return Err(bad());
        }
        Ok(row)
    }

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

    pub(super) fn raw(&self, index: usize) -> Result<Bytes, FormatError> {
        let s = self.shard(index)?;
        Ok(self
            .data
            .slice(number(s, 1) as usize..number(s, 2) as usize))
    }

    fn stored(&self, index: usize) -> Result<StoredShard, FormatError> {
        let lock = || {
            self.cache
                .lock()
                .map_err(|_| FormatError::ComponentFailed("projection shard cache"))
        };
        if let Some(hit) = lock()?.get(index) {
            return Ok(hit);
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
        Ok(lock()?.admit(index, stored))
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

    pub(super) fn row_id(&self, position: FilePosition) -> Result<&str, FormatError> {
        let Some(p) = &self.shards.projected else {
            return Ok(self.shards.resident[position.shard]
                .shard
                .ids()?
                .value(position.row));
        };
        let row = p.at(position)?;
        Ok(p.key(row)?.1)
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
#[derive(Default, Clone, Copy, serde::Serialize, serde::Deserialize)]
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

fn interval<'a>(data: &'a [u8], row: &[u8]) -> (&'a [u8], &'a [u8], bool) {
    let name = number(row, 4) as usize;
    let lower = &data[number(row, 5) as usize..number(row, 6) as usize];
    let upper = &data[name - number(row, 13) as usize..name];
    let live = number(row, 7) == number(row, 8)
        || number(&data[number(row, 7) as usize..], 0) < number(row, 3);
    (lower, upper, live)
}
impl Directory {
    pub(crate) fn file_position(&self, index: usize) -> Result<FilePosition, FormatError> {
        let projection = self.shards.projected.as_ref().ok_or_else(bad)?;
        let row = projection
            .rows
            .as_chunks::<ROW>()
            .0
            .get(index)
            .ok_or_else(bad)?;
        Ok(FilePosition {
            shard: number(row, 0) as usize,
            row: number(row, 1) as usize,
        })
    }

    /// Enumerate live intersections in cluster order without opening shards.
    /// Prefix maxima include intervals that started before the search window.
    pub(crate) fn intersections<'a>(
        &'a self,
        lower: &'a [u8],
        upper: &[u8],
    ) -> Result<impl Iterator<Item = (&'a [u8], &'a [u8])> + 'a, FormatError> {
        let projection = self.shards.projected.as_ref().ok_or_else(bad)?;
        let rows = projection.rows.as_chunks::<ROW>().0;
        let data = &projection.data;
        let end = rows.partition_point(|row| interval(data, row).0 <= upper);
        let start = rows[..end].partition_point(|row| {
            let offset = number(row, 14) as usize;
            offset == 0 || interval(data, &projection.rows[offset - ROW..offset]).1 < lower
        });
        Ok(rows[start..end].iter().filter_map(move |row| {
            let (min, max, live) = interval(data, row);
            (live && max >= lower).then_some((min, max))
        }))
    }
}
