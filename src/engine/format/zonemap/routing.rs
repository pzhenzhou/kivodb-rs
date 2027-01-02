//! Local routing for synchronous readers. Row positions and object ownership
//! survive shard splits elsewhere in the directory. Only the shard rank and
//! physical prefix are generation-relative.
use super::*;
use crate::format::page::FileKey;
use crate::format::{FileSummary, SubtreeSummary};

#[derive(Clone, Default)]
pub(super) struct Routing {
    rows: imbl::HashMap<Arc<str>, Slot>,
    owners: imbl::HashSet<[u8; 32]>,
    uncovered: imbl::HashMap<Arc<str>, FileKey>,
    strings: usize,
}
#[derive(Clone)]
struct Slot {
    shard: Arc<str>,
    row: usize,
    offset: u64,
}

pub(super) struct Route {
    index: usize,
    offset: u64,
    stats: Arc<Stats>,
}
struct Stats {
    summary: FileSummary,
    maxima: HashMap<u64, u64>,
}

impl Routing {
    fn update(&mut self, stored: &StoredShard, insert: bool) -> Result<u64, FormatError> {
        let shard = &stored.shard;
        let name: Arc<str> = stored.object.key().into();
        let mut offset = 0u64;
        for row in 0..shard.len() {
            let id = shard.ids()?.value(row);
            let rows = shard.row_count(row)?;
            let data = shard.object(row, 1)?.ok_or_else(bad)?;
            let patches = shard.patch_bindings(row, rows)?;
            for object in std::iter::once(&data).chain(patches.objects()) {
                let key = crate::object_store::digest(object.key().as_bytes());
                if insert {
                    if self.owners.insert(key).is_some() {
                        return Err(FormatError::Corruption("duplicate physical file owner"));
                    }
                } else if self.owners.remove(&key).is_none() {
                    return Err(bad());
                }
            }
            if insert {
                let key: Arc<str> = id.into();
                self.strings += id.len();
                if self
                    .rows
                    .insert(
                        key.clone(),
                        Slot {
                            shard: name.clone(),
                            row,
                            offset,
                        },
                    )
                    .is_some()
                {
                    return Err(bad());
                }
                if !shard.pk_covered(row)? {
                    let file = shard.key(row)?;
                    self.strings += file.cluster_min().len() + id.len();
                    self.uncovered.insert(key, file);
                }
            } else {
                self.rows.remove(id).ok_or_else(bad)?;
                self.strings -= id.len();
                if let Some(file) = self.uncovered.remove(id) {
                    self.strings -= file.cluster_min().len() + id.len();
                }
            }
            offset = offset.checked_add(rows).ok_or_else(bad)?;
        }
        Ok(offset)
    }
}

impl Directory {
    pub fn new(shards: Vec<StoredShard>) -> Result<Self, FormatError> {
        Self::assemble(shards, None)
    }

    pub(crate) fn transition(&self, shards: Vec<StoredShard>) -> Result<Self, FormatError> {
        Self::assemble(shards, Some(self))
    }

    fn assemble(shards: Vec<StoredShard>, old: Option<&Directory>) -> Result<Self, FormatError> {
        let mut directory = Self {
            routing: old.map(|d| d.routing.clone()).unwrap_or_default(),
            overrides: old.map(|d| d.overrides).unwrap_or_default(),
            routes: HashMap::with_capacity(shards.len()),
            shards: Vec::with_capacity(shards.len()),
            ..Self::default()
        };
        if let Some(old) = old {
            let retained = shards
                .iter()
                .map(|s| s.object.key())
                .collect::<HashSet<_>>();
            for shard in &old.shards {
                if !retained.contains(shard.object.key()) {
                    directory.routing.update(shard, false)?;
                }
            }
        }
        for stored in shards {
            directory.append(stored, old)?;
        }
        Ok(directory)
    }

    pub(crate) fn append(
        &mut self,
        stored: StoredShard,
        old: Option<&Self>,
    ) -> Result<FileSummary, FormatError> {
        let index = self.shards.len();
        let shard = &stored.shard;
        let key = stored.object.key();
        let stats = if let Some((old, route)) = old.and_then(|d| Some((d, d.routes.get(key)?))) {
            let prior = &old.shards[route.index];
            if prior.object != stored.object || !Arc::ptr_eq(&prior.shard, shard) {
                return Err(bad());
            }
            route.stats.clone()
        } else {
            let mut values = HashMap::new();
            let batch = shard.batch();
            for (field, a) in batch.schema_ref().fields().iter().zip(batch.columns()) {
                if let Some(id) = field.name().strip_prefix("max_bytes_") {
                    let a = a.as_any().downcast_ref::<UInt64Array>().ok_or_else(bad)?;
                    values.insert(
                        id.parse().map_err(|_| bad())?,
                        a.values().iter().copied().max().unwrap_or_default(),
                    );
                }
            }
            self.routing.update(&stored, true)?;
            Arc::new(Stats {
                summary: shard.summary()?,
                maxima: values,
            })
        };
        for (&id, &value) in &stats.maxima {
            let max = self.maxima.entry(id).or_default();
            *max = (*max).max(value);
        }
        if let Some(prev) = self.shards.last()
            && prev.shard.key(prev.shard.len() - 1)? >= shard.key(0)?
        {
            return Err(bad());
        }
        let summary = stats.summary;
        self.stats = if index == 0 {
            summary
        } else {
            self.stats.append(summary)?
        };
        self.route_bytes += key.len() * 2 + 256 + stats.maxima.capacity() * 24;
        if self
            .routes
            .insert(
                key.to_owned(),
                Route {
                    index,
                    offset: self.physical_rows,
                    stats,
                },
            )
            .is_some()
        {
            return Err(bad());
        }
        self.physical_rows = self.stats.rows;
        self.shards.push(stored);
        Ok(summary)
    }

    pub fn len(&self) -> usize {
        self.routing.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routing.rows.is_empty()
    }

    pub fn lookup_bytes(&self) -> usize {
        let r = &self.routing;
        // Include trie nodes, key storage, and the per-shard offset array.
        r.strings
            + r.rows.len() * 128
            + r.owners.len() * 80
            + r.uncovered.len() * 128
            + self.route_bytes
    }

    pub(crate) fn uncovered_key(&self, file: &str) -> Option<&FileKey> {
        self.routing.uncovered.get(file)
    }

    fn locate(&self, file: &str) -> Option<(FilePosition, u64)> {
        let slot = self.routing.rows.get(file)?;
        let route = self.routes.get(slot.shard.as_ref())?;
        Some((
            FilePosition {
                shard: route.index,
                row: slot.row,
            },
            route.offset.checked_add(slot.offset)?,
        ))
    }

    pub fn position(&self, file: &str) -> Option<FilePosition> {
        self.locate(file).map(|(p, _)| p)
    }

    pub(crate) fn recovery_ordinal(
        &self,
        file: &FileKey,
        ordinal: u64,
    ) -> Result<u64, FormatError> {
        let (position, offset) = self.locate(file.file_id()).ok_or_else(bad)?;
        let shard = &self.shards[position.shard].shard;
        if shard.lower()?.value(position.row) != file.cluster_min()
            || ordinal >= shard.row_count(position.row)?
        {
            return Err(bad());
        }
        offset.checked_add(ordinal).ok_or_else(bad)
    }
}

/// Reconcile the checked change set with the authenticated sparse tree.
/// Keep resident byte accounting incremental as well.
#[derive(Default, Clone, Copy)]
pub(crate) struct Overrides {
    summary: FileSummary,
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
    pub(crate) fn check_domain(
        &self,
        key: &FileKey,
        layout: &Layout,
        root: &SelectionRoot,
    ) -> Result<(), FormatError> {
        let meta = layout.shard.metadata();
        let pos = self.position(key.file_id()).ok_or_else(bad)?;
        let shard = &self.shards[pos.shard].shard;
        if key != &shard.key(pos.row)?
            || root.domain()
                != (
                    meta["kivodb.table"].as_str(),
                    meta["kivodb.history"].as_str(),
                    key.file_id(),
                    shard.row_count(pos.row)?,
                )
        {
            return Err(bad());
        }
        Ok(())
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
