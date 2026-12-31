//! Owned immutable local file maps. A map is opened once for each batch.
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Weak;

use bbtree::WithInlineKey;
use bbtree::file::{FileMap, FileWriter};
use memmap2::{Mmap, MmapOptions};
use uuid::Uuid;

use super::heap::HeapPages;
use super::local_files::{LocalFiles, OwnedFile};
use super::variable::{ByteArena, VarBytes, VarBytesQuery};
use crate::common::config::EXACT_SHARD_ENTRIES;
use crate::domain::error::EngineError;
use crate::format::ObjectRef;
use crate::object_store;

pub(super) type Value = [u8; 32];
type VariableMap<'a> = FileMap<'a, VarBytes, Value, WithInlineKey>;
type FixedMap<'a> = FileMap<'a, [u8; 16], Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyLayout {
    Fixed16,
    Variable,
}

/// Persisted layout only. T and L0 continue to use KeyLayout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ShardLayout {
    Fixed16,
    Variable,
    Inline15,
}

impl ShardLayout {
    pub(super) fn for_widths(min: usize, max: usize) -> Self {
        if min == 16 && max == 16 {
            Self::Fixed16
        } else if min >= 1 && max <= 15 {
            Self::Inline15
        } else {
            Self::Variable
        }
    }

    // The length breaks ties between a prefix and its zero extensions.
    // The empty prefix encodes the lower scan sentinel.
    fn slot(self, key: &[u8]) -> [u8; 16] {
        let mut slot = [0; 16];
        slot[..key.len()].copy_from_slice(key);
        if self == Self::Inline15 {
            slot[15] = key.len() as u8;
        }
        slot
    }

    fn accepts(self, len: usize) -> bool {
        if self == Self::Inline15 {
            (1..=15).contains(&len)
        } else {
            len == 16
        }
    }

    fn decode(self, slot: &[u8; 16]) -> &[u8] {
        if self == Self::Inline15 {
            &slot[..usize::from(slot[15])]
        } else {
            slot
        }
    }

    fn validate(self, mapping: &[u8], lower: &[u8]) -> Result<(), EngineError> {
        let count = match self {
            Self::Variable => {
                let map =
                    VariableMap::open(mapping).map_err(|_| corrupt("exact shard validation"))?;
                if map
                    .first_key_value()
                    .is_none_or(|(key, _)| key.bytes() != lower)
                {
                    return Err(corrupt("exact shard lower key"));
                }
                map.len()
            }
            Self::Fixed16 | Self::Inline15 => {
                let map = FixedMap::open(mapping).map_err(|_| corrupt("exact shard validation"))?;
                if self == Self::Inline15 {
                    for (slot, _) in map.iter() {
                        let len = usize::from(slot[15]);
                        if !(1..=15).contains(&len) || slot[len..15].iter().any(|&b| b != 0) {
                            return Err(corrupt("invalid inline PK slot"));
                        }
                    }
                }
                if map
                    .first_key_value()
                    .is_none_or(|(slot, _)| self.decode(slot) != lower)
                {
                    return Err(corrupt("exact shard lower key"));
                }
                map.len()
            }
        };
        if !(1..=EXACT_SHARD_ENTRIES).contains(&count) {
            return Err(corrupt("exact shard count"));
        }
        Ok(())
    }
}

/// Every owner shares the mapping and its disk lease. No path is ever rewritten.
pub(super) struct Shard {
    pub lower: Vec<u8>,
    pub layout: ShardLayout,
    mapping: Arc<Mmap>,
    _file: OwnedFile,
}

/// Shared read-only handle over a synced immutable shard file and its disk lease.
/// Implements `AsRef<[u8]>` so `Bytes::from_owner` can upload the mapped bytes
/// without allocating a second copy or writing a temporary file.
#[derive(Clone)]
pub(crate) struct MappedShard(Arc<Shard>);

impl MappedShard {
    pub(super) fn new(shard: Arc<Shard>) -> Self {
        Self(shard)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.bytes().len()
    }
}

impl AsRef<[u8]> for MappedShard {
    fn as_ref(&self) -> &[u8] {
        self.0.bytes()
    }
}
impl Shard {
    #[cfg(test)]
    pub(super) fn mapping_probe(&self) -> Weak<Mmap> {
        Arc::downgrade(&self.mapping)
    }

    pub(super) fn lower_bound(&self) -> &[u8] {
        &self.lower
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.mapping
    }

    #[cfg(test)]
    pub fn build(
        directory: &Path,
        entries: &[(Vec<u8>, Value)],
        local_files: &Arc<LocalFiles>,
    ) -> Result<Arc<Self>, EngineError> {
        if entries.is_empty()
            || entries.len() > EXACT_SHARD_ENTRIES
            || entries
                .iter()
                .any(|(key, _)| key.is_empty() || key.len() > 65_536)
            || entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(corrupt("invalid exact shard input"));
        }
        let layout = ShardLayout::for_widths(
            entries.iter().map(|(k, _)| k.len()).min().unwrap(),
            entries.iter().map(|(k, _)| k.len()).max().unwrap(),
        );
        Self::build_stream(
            directory,
            layout,
            entries.iter().map(|(key, value)| (key.as_slice(), *value)),
            local_files,
            u64::MAX,
        )
    }

    /// Consume an admitted, strictly ordered stream without copying its keys.
    /// The caller checks key widths and limits the stream to one shard.
    pub(super) fn build_stream<K: AsRef<[u8]>>(
        directory: &Path,
        layout: ShardLayout,
        entries: impl Iterator<Item = (K, Value)>,
        local_files: &Arc<LocalFiles>,
        limit: u64,
    ) -> Result<Arc<Self>, EngineError> {
        let mut entries = entries.peekable();
        let lower = entries
            .peek()
            .ok_or_else(|| corrupt("empty shard stream"))?
            .0
            .as_ref()
            .to_vec();
        local_files.reclaim()?;
        fs::create_dir_all(directory).map_err(io)?;
        let path = directory.join(format!("{}.bbtree", Uuid::new_v4().simple()));
        let mut file = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .open(&path)
            .map_err(io)?;
        let mut owned = local_files.own(path);
        match layout {
            ShardLayout::Fixed16 | ShardLayout::Inline15 => {
                let mut invalid = false;
                let writer = FileWriter::<[u8; 16], Value>::from_ascending(entries.map_while(
                    |(key, value)| {
                        let key = key.as_ref();
                        if !layout.accepts(key.len()) {
                            invalid = true;
                            return None;
                        }
                        Some((layout.slot(key), value))
                    },
                ))
                .map_err(|_| corrupt("exact shard order"))?;
                if invalid {
                    return Err(corrupt("exact shard width changed"));
                }
                if writer.len() > EXACT_SHARD_ENTRIES {
                    return Err(corrupt("exact shard exceeds entry limit"));
                }
                let bytes = writer.byte_len() as u64;
                crate::domain::failure::bound("PK shard bytes", bytes, limit)?;
                owned.reserve(bytes)?;
                writer.write(|bytes| file.write_all(bytes)).map_err(io)?;
            }
            ShardLayout::Variable => {
                // The arena precedes and outlives the pointer-bearing writer.
                let mut arena = ByteArena::default();
                let writer =
                    FileWriter::<VarBytes, Value, WithInlineKey, HeapPages>::from_ascending(
                        entries.map(|(key, value)| (arena.push(key.as_ref()), value)),
                    )
                    .map_err(|_| corrupt("exact shard order"))?;
                if writer.len() > EXACT_SHARD_ENTRIES {
                    return Err(corrupt("exact shard exceeds entry limit"));
                }
                let bytes = writer.byte_len() as u64;
                crate::domain::failure::bound("PK shard bytes", bytes, limit)?;
                owned.reserve(bytes)?;
                writer.write(|bytes| file.write_all(bytes)).map_err(io)?;
            }
        };
        file.sync_all().map_err(io)?;
        let mut permissions = file.metadata().map_err(io)?.permissions();
        permissions.set_readonly(true);
        file.set_permissions(permissions).map_err(io)?;
        drop(file);
        let file = File::open(owned.path()).map_err(io)?;
        // SAFETY: this uniquely named file is complete, synced, and read-only.
        // Kivo never modifies it after mapping. Owners retain the mapping; unlink
        // removes the name, not the mapped bytes. External mutation is unsupported.
        let mapping = Arc::new(unsafe { MmapOptions::new().map(&file) }.map_err(io)?);
        layout.validate(&mapping, &lower)?;
        Ok(Arc::new(Self {
            lower,
            layout,
            mapping,
            _file: owned,
        }))
    }

    pub(super) fn install_all(
        directory: &Path,
        shards: &[Arc<Self>],
        local_files: &LocalFiles,
    ) -> Result<(), EngineError> {
        let files: Vec<_> = shards.iter().map(|shard| &shard._file).collect();
        local_files.install(directory, &files)
    }

    pub(super) fn restore(
        path: &Path,
        lower: Vec<u8>,
        layout: ShardLayout,
        object: &ObjectRef,
        local_files: &Arc<LocalFiles>,
    ) -> Result<Option<Arc<Self>>, EngineError> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io(error)),
        };
        if file.metadata().map_err(io)?.len() != object.length() {
            return Err(corrupt("local exact shard length"));
        }
        let mut owned = local_files.own(path.to_path_buf());
        owned.reserve(object.length())?;
        let shard = Self::restore_owned(file, owned, lower, layout, object)?;
        local_files.retain(&shard._file)?;
        Ok(Some(shard))
    }

    pub(super) fn download(
        directory: &Path,
        lower: Vec<u8>,
        layout: ShardLayout,
        object: &ObjectRef,
        bytes: &[u8],
        local_files: &Arc<LocalFiles>,
    ) -> Result<Arc<Self>, EngineError> {
        if bytes.len() as u64 != object.length() {
            return Err(corrupt("downloaded shard length"));
        }
        let path = directory.join(format!("{}.bbtree", Uuid::new_v4().simple()));
        let mut owned = local_files.own(path.clone());
        owned.reserve(object.length())?;
        let mut file = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .open(path)
            .map_err(io)?;
        file.write_all(bytes).map_err(io)?;
        file.sync_all().map_err(io)?;
        let mut permissions = file.metadata().map_err(io)?.permissions();
        permissions.set_readonly(true);
        file.set_permissions(permissions).map_err(io)?;
        Self::restore_owned(file, owned, lower, layout, object)
    }

    fn restore_owned(
        file: File,
        owned: OwnedFile,
        lower: Vec<u8>,
        layout: ShardLayout,
        object: &ObjectRef,
    ) -> Result<Arc<Self>, EngineError> {
        // SAFETY: local shard files are immutable. Startup owns this history;
        // external mutation of its persistent volume is unsupported.
        let mapping = Arc::new(unsafe { MmapOptions::new().map(&file) }.map_err(io)?);
        if &object_store::digest(&mapping) != object.digest() {
            return Err(corrupt("local exact shard digest"));
        }
        layout.validate(&mapping, &lower)?;
        Ok(Arc::new(Self {
            lower,
            layout,
            mapping,
            _file: owned,
        }))
    }

    #[cfg(test)]
    pub fn lookup(&self, keys: &[&[u8]]) -> Result<Vec<Option<Value>>, EngineError> {
        let routes: Vec<_> = (0..keys.len()).map(|i| (0, i as u32)).collect();
        let mut values = vec![None; keys.len()];
        self.lookup_group(&routes, |i| keys[i], &mut values)?;
        Ok(values)
    }

    pub(super) fn lookup_group<'a>(
        &self,
        group: &[(u32, u32)],
        key: impl Fn(usize) -> &'a [u8],
        values: &mut [Option<Value>],
    ) -> Result<(), EngineError> {
        let map = self.open()?;
        // Compact valid positions across the whole group. A width miss
        // leaves its original result empty and consumes no search lane.
        let positions = group
            .iter()
            .map(|&(_, i)| i as usize)
            .filter(|&i| match &map {
                OpenedShard::Fixed(_, layout) => layout.accepts(key(i).len()),
                OpenedShard::Variable(_) => true,
            });
        lookup_chunks(positions, |chunk| match chunk.len() {
            1 => map.lookup_exact::<1>(chunk, &key, values),
            2 => map.lookup_exact::<2>(chunk, &key, values),
            3 => map.lookup_exact::<3>(chunk, &key, values),
            4 => map.lookup_exact::<4>(chunk, &key, values),
            5 => map.lookup_exact::<5>(chunk, &key, values),
            6 => map.lookup_exact::<6>(chunk, &key, values),
            7 => map.lookup_exact::<7>(chunk, &key, values),
            8 => map.lookup_exact::<8>(chunk, &key, values),
            _ => unreachable!("one through eight positions"),
        });
        Ok(())
    }
}

fn lookup_chunks(positions: impl Iterator<Item = usize>, mut visit: impl FnMut(&[usize])) {
    let mut chunk = [0; 8];
    let mut len = 0;
    for position in positions {
        chunk[len] = position;
        len += 1;
        if len == chunk.len() {
            visit(&chunk);
            len = 0;
        }
    }
    if len != 0 {
        visit(&chunk[..len]);
    }
}

impl OpenedShard<'_> {
    fn lookup_exact<'a, const N: usize>(
        &self,
        positions: &[usize],
        key: &impl Fn(usize) -> &'a [u8],
        values: &mut [Option<Value>],
    ) {
        let found = match self {
            Self::Fixed(map, layout) => {
                let slots: [_; N] = std::array::from_fn(|i| layout.slot(key(positions[i])));
                lookup_keys(map, slots.each_ref())
            }
            Self::Variable(map) => {
                let queries: [_; N] =
                    std::array::from_fn(|i| VarBytesQuery::new(key(positions[i])));
                lookup_keys(map, queries.each_ref().map(|q| &**q))
            }
        };
        for (&position, value) in positions.iter().zip(found) {
            values[position] = value.copied();
        }
    }
}

// One key cannot overlap another descent. Skip the batch executor.
fn lookup_keys<
    'a,
    K: bbtree::file::Storable + Ord,
    S: bbtree::InlineKeyStrategy<K>,
    const N: usize,
>(
    map: &'a FileMap<'_, K, Value, S>,
    keys: [&K; N],
) -> [Option<&'a Value>; N] {
    if N == 1 {
        [map.get(keys[0]); N]
    } else {
        map.get_many(keys)
    }
}

fn io(error: std::io::Error) -> EngineError {
    EngineError::LocalIo(Arc::new(error))
}
fn corrupt(reason: &str) -> EngineError {
    EngineError::Corruption {
        reason: reason.into(),
    }
}

impl Shard {
    /// Resume an ordered scan with bounded copied output, not a self-referential map.
    pub fn scan_chunk(
        &self,
        after: Option<&[u8]>,
        prefix: &[u8],
        entry_bytes: u64,
    ) -> Result<Vec<(Vec<u8>, Value)>, EngineError> {
        use std::ops::Bound;
        let after = after.filter(|&key| key >= prefix);
        if after.is_some_and(|key| !key.starts_with(prefix)) {
            return Ok(Vec::new());
        }
        let lower = after.unwrap_or(prefix);
        match self.open()? {
            OpenedShard::Fixed(map, layout) => {
                let width = if layout == ShardLayout::Inline15 {
                    15
                } else {
                    16
                };
                if prefix.len() > width {
                    return Ok(Vec::new());
                }
                // A longer cursor excludes its stored-width prefix. For a
                // shorter Fixed16 cursor the zero-padded key is strictly later.
                let key = layout.slot(&lower[..lower.len().min(width)]);
                let bound = if after.is_some()
                    && (layout == ShardLayout::Inline15 || lower.len() >= width)
                {
                    Bound::Excluded(&key)
                } else {
                    Bound::Included(&key)
                };
                collect_chunk(
                    map.range::<[u8; 16], _>((bound, Bound::Unbounded))
                        .map(|(key, value)| (layout.decode(key), value)),
                    prefix,
                    entry_bytes,
                )
            }
            OpenedShard::Variable(map) => {
                let key = VarBytesQuery::new(lower);
                let bound = if after.is_some() {
                    Bound::Excluded(&*key)
                } else {
                    Bound::Included(&*key)
                };
                collect_chunk(
                    map.range::<VarBytes, _>((bound, Bound::Unbounded))
                        .map(|(key, value)| (key.bytes(), value)),
                    prefix,
                    entry_bytes,
                )
            }
        }
    }
}
fn collect_chunk<'a>(
    entries: impl Iterator<Item = (&'a [u8], &'a Value)>,
    prefix: &[u8],
    entry_bytes: u64,
) -> Result<Vec<(Vec<u8>, Value)>, EngineError> {
    let mut result = Vec::new();
    for (key, value) in entries.take(128) {
        if !key.starts_with(prefix) {
            break;
        }
        if key.len() as u64 + 32 > entry_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "exact scan entry",
            });
        }
        result.push((key.to_vec(), *value));
    }
    Ok(result)
}

/// Borrowed map wrappers keep iterator lifetimes inside their mmap owners.
pub(super) enum OpenedShard<'a> {
    Fixed(FixedMap<'a>, ShardLayout),
    Variable(VariableMap<'a>),
}
impl Shard {
    pub(super) fn open(&self) -> Result<OpenedShard<'_>, EngineError> {
        // SAFETY: construction validated the complete immutable mapping.
        unsafe {
            match self.layout {
                ShardLayout::Fixed16 | ShardLayout::Inline15 => {
                    FixedMap::open_unchecked(&self.mapping)
                        .map(|map| OpenedShard::Fixed(map, self.layout))
                }
                ShardLayout::Variable => {
                    VariableMap::open_unchecked(&self.mapping).map(OpenedShard::Variable)
                }
            }
        }
        .map_err(|_| corrupt("exact shard header"))
    }

    pub(super) fn path(&self) -> &Path {
        self._file.path()
    }
}
impl OpenedShard<'_> {
    pub(super) fn iter(&self) -> impl Iterator<Item = (&[u8], Value)> {
        let fixed = match self {
            Self::Fixed(map, layout) => Some((map, *layout)),
            _ => None,
        };
        let variable = match self {
            Self::Variable(map) => Some(map),
            _ => None,
        };
        fixed
            .into_iter()
            .flat_map(|(map, layout)| {
                map.iter()
                    .map(move |(key, value)| (layout.decode(key), *value))
            })
            .chain(
                variable
                    .into_iter()
                    .flat_map(|map| map.iter())
                    .map(|(key, value)| (key.bytes(), *value)),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resources::Ledger;

    #[test]
    fn unlinked_file_remains_readable_until_last_mapping_is_released() {
        let directory = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let entries = vec![(vec![1; 16], [7; 32])];
        let local_files = LocalFiles::new(ledger.clone(), 1 << 20);
        let shard = Shard::build(directory.path(), &entries, &local_files).unwrap();
        let pinned = shard.clone();
        fs::remove_file(shard._file.path()).unwrap();
        drop(shard);
        assert_eq!(
            pinned.lookup(&[&entries[0].0]).unwrap(),
            vec![Some([7; 32])]
        );
        assert!(ledger.used("exact local shards") > 0);
        drop(pinned);
        assert_eq!(ledger.used("exact local shards"), 0);
    }
}

#[cfg(test)]
mod lookup_tests {
    use super::*;
    use crate::resources::Ledger;

    #[test]
    fn lookup_chunks_use_only_requested_lanes() {
        for count in 0..=128 {
            let mut chunks = Vec::new();
            lookup_chunks((0..count * 2).step_by(2), |chunk| {
                chunks.push(chunk.to_vec())
            });
            let positions: Vec<_> = (0..count * 2).step_by(2).collect();
            assert!(positions.chunks(8).eq(chunks.iter().map(Vec::as_slice)));
        }
    }

    #[test]
    fn exact_lanes_with_no_shared_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let files = LocalFiles::new(Arc::new(Ledger::default()), 1 << 24);
        for width in [10, 16, 257] {
            let entries: Vec<_> = (0..=255u8).map(|n| (vec![n; width], [n; 32])).collect();
            let shard = Shard::build(tmp.path(), &entries, &files).unwrap();
            for count in 1..=17 {
                let mut probes: Vec<_> = (0..count)
                    .map(|i| entries[(i * 67) % 256].0.as_slice())
                    .collect();
                let mut expected: Vec<_> = (0..count)
                    .map(|i| Some(entries[(i * 67) % 256].1))
                    .collect();
                assert_eq!(shard.lookup(&probes).unwrap(), expected);
                for miss in [&[][..], &[0; 17], &[0; 16][..15]] {
                    probes.insert(1, miss);
                    expected.insert(1, None);
                }
                assert_eq!(shard.lookup(&probes).unwrap(), expected);
            }
        }
    }

    #[test]
    fn map_rejects_wrong_lower_key() {
        let tmp = tempfile::tempdir().unwrap();
        let files = LocalFiles::new(Arc::new(Ledger::default()), 1 << 24);
        for width in [10, 16, 257] {
            let shard = Shard::build(tmp.path(), &[(vec![1; width], [0; 32])], &files).unwrap();
            assert!(
                matches!(
                    shard.layout.validate(shard.bytes(), &vec![2; width]),
                    Err(EngineError::Corruption { .. })
                ),
                "width {width}"
            );
        }
    }
}
