//! Local routing for synchronous readers. Row positions and object ownership
//! survive shard splits elsewhere in the directory. Only the shard rank and
//! physical prefix are generation-relative.
use super::projection::number;
use super::*;
use crate::format::FileSummary;
use crate::format::page::FileKey;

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

    #[cfg(test)]
    pub(crate) fn transition(&self, shards: Vec<StoredShard>) -> Result<Self, FormatError> {
        Self::assemble(shards, Some(self))
    }

    fn assemble(shards: Vec<StoredShard>, old: Option<&Directory>) -> Result<Self, FormatError> {
        let mut directory = Self {
            routing: old.map(|d| d.routing.clone()).unwrap_or_default(),
            overrides: old.map(|d| d.overrides).unwrap_or_default(),
            routes: HashMap::with_capacity(shards.len()),
            shards: Shards {
                resident: Vec::with_capacity(shards.len()),
                projected: None,
            },
            ..Self::default()
        };
        if let Some(old) = old {
            let retained = shards
                .iter()
                .map(|s| s.object.key())
                .collect::<HashSet<_>>();
            for shard in &old.shards.resident {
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
            let prior = &old.shards.resident[route.index];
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
        if let Some(prev) = self.shards.resident.last()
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
        self.shards.resident.push(stored);
        Ok(summary)
    }

    pub fn len(&self) -> usize {
        self.stats.files as usize
    }

    pub fn is_empty(&self) -> bool {
        self.stats.files == 0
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

    fn locate(&self, file: &str) -> Option<(FilePosition, u64)> {
        if let Some(p) = &self.shards.projected {
            return p.locate(file);
        }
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
        if let Some(index) = &self.shards.projected {
            let record = index.record(file.file_id()).ok_or_else(bad)?;
            if &index.data[number(record, 5) as usize..number(record, 6) as usize]
                != file.cluster_min()
                || ordinal >= number(record, 3)
            {
                return Err(bad());
            }
            return number(record, 2).checked_add(ordinal).ok_or_else(bad);
        }
        let (position, offset) = self.locate(file.file_id()).ok_or_else(bad)?;
        let shard = &self.stored(position.shard)?.shard;
        if shard.lower()?.value(position.row) != file.cluster_min()
            || ordinal >= shard.row_count(position.row)?
        {
            return Err(bad());
        }
        offset.checked_add(ordinal).ok_or_else(bad)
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
        let shard = &self.stored(pos.shard)?.shard;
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

    pub(crate) fn dynamic(&self, id: &str) -> Option<Bytes> {
        if let Some(p) = &self.shards.projected {
            return Self::dynamic_bytes(p, p.record(id)?);
        }
        self.dynamic_at(self.position(id)?)
    }

    fn dynamic_bytes(p: &super::projection::Index, row: &[u8]) -> Option<Bytes> {
        let data = p
            .data
            .slice(number(row, 6) as usize..number(row, 7) as usize);
        (!data.is_empty()).then_some(data)
    }

    pub(crate) fn dynamic_at(&self, pos: FilePosition) -> Option<Bytes> {
        if let Some(p) = &self.shards.projected {
            return Self::dynamic_bytes(p, p.at(pos).ok()?);
        }
        let a = self.shards.resident[pos.shard]
            .shard
            .batch()
            .column_by_name("dynamic_paths")?
            .as_any()
            .downcast_ref::<BinaryArray>()?;
        a.is_valid(pos.row)
            .then(|| Bytes::copy_from_slice(a.value(pos.row)))
    }
}
