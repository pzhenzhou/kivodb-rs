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

/// Every owner shares the mapping and its disk lease. No path is ever rewritten.
pub(super) struct Shard {
    pub lower: Vec<u8>,
    pub layout: KeyLayout,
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

    pub(super) fn bytes(&self) -> &[u8] {
        &self.mapping
    }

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
        let layout = if entries.iter().all(|(key, _)| key.len() == 16) {
            KeyLayout::Fixed16
        } else {
            KeyLayout::Variable
        };
        Self::build_stream(
            directory,
            layout,
            entries.iter().map(|(key, value)| (key.as_slice(), *value)),
            local_files,
        )
    }

    /// Consume an admitted, strictly ordered stream without copying its keys.
    /// The caller checks key widths and limits the stream to one shard.
    pub(super) fn build_stream<K: AsRef<[u8]>>(
        directory: &Path,
        layout: KeyLayout,
        entries: impl Iterator<Item = (K, Value)>,
        local_files: &Arc<LocalFiles>,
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
            KeyLayout::Fixed16 => {
                let writer =
                    FileWriter::<[u8; 16], Value>::from_ascending(entries.map(|(key, value)| {
                        (key.as_ref().try_into().expect("checked 16-byte key"), value)
                    }))
                    .map_err(|_| corrupt("exact shard order"))?;
                if writer.len() > EXACT_SHARD_ENTRIES {
                    return Err(corrupt("exact shard exceeds entry limit"));
                }
                let bytes = writer.byte_len() as u64;
                owned.reserve(bytes)?;
                writer.write(|bytes| file.write_all(bytes)).map_err(io)?;
            }
            KeyLayout::Variable => {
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
        match layout {
            KeyLayout::Fixed16 => {
                FixedMap::open(&mapping).map_err(|_| corrupt("exact shard validation"))?;
            }
            KeyLayout::Variable => {
                VariableMap::open(&mapping).map_err(|_| corrupt("exact shard validation"))?;
            }
        }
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
        layout: KeyLayout,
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
        layout: KeyLayout,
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
        layout: KeyLayout,
        object: &ObjectRef,
    ) -> Result<Arc<Self>, EngineError> {
        // SAFETY: local shard files are immutable. Startup owns this history;
        // external mutation of its persistent volume is unsupported.
        let mapping = Arc::new(unsafe { MmapOptions::new().map(&file) }.map_err(io)?);
        if &object_store::digest(&mapping) != object.digest() {
            return Err(corrupt("local exact shard digest"));
        }
        let count = match layout {
            KeyLayout::Fixed16 => FixedMap::open(&mapping)
                .map_err(|_| corrupt("exact shard validation"))?
                .len(),
            KeyLayout::Variable => VariableMap::open(&mapping)
                .map_err(|_| corrupt("exact shard validation"))?
                .len(),
        };
        if count == 0 || count > EXACT_SHARD_ENTRIES {
            return Err(corrupt("exact shard count"));
        }
        Ok(Arc::new(Self {
            lower,
            layout,
            mapping,
            _file: owned,
        }))
    }

    pub fn lookup(&self, keys: &[&[u8]]) -> Result<Vec<Option<Value>>, EngineError> {
        match self.layout {
            KeyLayout::Fixed16 => {
                // SAFETY: build/open validated every page; the mapping is immutable.
                let map = unsafe { FixedMap::open_unchecked(&self.mapping) }
                    .map_err(|_| corrupt("exact shard header"))?;
                let mut output = Vec::with_capacity(keys.len());
                for chunk in keys.chunks(8) {
                    let padded: [[u8; 16]; 8] = std::array::from_fn(|index| {
                        chunk
                            .get(index)
                            .and_then(|key| (*key).try_into().ok())
                            .unwrap_or([0; 16])
                    });
                    let found = map.get_many(padded.each_ref());
                    output.extend(chunk.iter().zip(found).map(|(key, value)| {
                        if key.len() == 16 {
                            value.copied()
                        } else {
                            None
                        }
                    }));
                }
                Ok(output)
            }
            KeyLayout::Variable => {
                // SAFETY: same immutable, fully validated mapping as above.
                let map = unsafe { VariableMap::open_unchecked(&self.mapping) }
                    .map_err(|_| corrupt("exact shard header"))?;
                let mut output = Vec::with_capacity(keys.len());
                for chunk in keys.chunks(8) {
                    let queries: [VarBytesQuery<'_>; 8] = std::array::from_fn(|index| {
                        VarBytesQuery::new(chunk.get(index).copied().unwrap_or(&[]))
                    });
                    let found = map.get_many(queries.each_ref().map(|query| &**query));
                    output.extend(
                        found
                            .into_iter()
                            .take(chunk.len())
                            .map(|value| value.copied()),
                    );
                }
                Ok(output)
            }
        }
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
        let lower = after.unwrap_or(prefix);
        match self.layout {
            KeyLayout::Fixed16 => {
                if lower.len() > 16 {
                    return Ok(Vec::new());
                }
                let mut key = [0; 16];
                key[..lower.len()].copy_from_slice(lower);
                let bound = if after.is_some() {
                    Bound::Excluded(&key)
                } else {
                    Bound::Included(&key)
                };
                // SAFETY: immutable mapping was fully validated at construction.
                let map = unsafe { FixedMap::open_unchecked(&self.mapping) }
                    .map_err(|_| corrupt("exact shard header"))?;
                collect_chunk(
                    map.range::<[u8; 16], _>((bound, Bound::Unbounded))
                        .map(|(key, value)| (key.as_slice(), value)),
                    prefix,
                    entry_bytes,
                )
            }
            KeyLayout::Variable => {
                let key = VarBytesQuery::new(lower);
                let bound = if after.is_some() {
                    Bound::Excluded(&*key)
                } else {
                    Bound::Included(&*key)
                };
                // SAFETY: immutable mapping was fully validated at construction.
                let map = unsafe { VariableMap::open_unchecked(&self.mapping) }
                    .map_err(|_| corrupt("exact shard header"))?;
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
    Fixed(FixedMap<'a>),
    Variable(VariableMap<'a>),
}
impl Shard {
    pub(super) fn open(&self) -> Result<OpenedShard<'_>, EngineError> {
        // SAFETY: construction validated the complete immutable mapping.
        unsafe {
            match self.layout {
                KeyLayout::Fixed16 => {
                    FixedMap::open_unchecked(&self.mapping).map(OpenedShard::Fixed)
                }
                KeyLayout::Variable => {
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
            Self::Fixed(map) => Some(map),
            _ => None,
        };
        let variable = match self {
            Self::Variable(map) => Some(map),
            _ => None,
        };
        fixed
            .into_iter()
            .flat_map(|map| map.iter())
            .map(|(key, value)| (key.as_slice(), *value))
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
