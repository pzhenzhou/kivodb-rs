//! Local shard routing is a cache of authenticated remote object identities.
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::local_files::Routes;
use super::{BbtreeDirectory, local_files};
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::references;
use crate::object_store::{self, ObjectIdentity};

const INSTALLED: &str = "installed.json";
const CONTROL_BYTES: u64 = 4096;
const RECORD_BYTES: u64 = 48;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    version: u32,
    identity: TableHistory,
    generation: u64,
    routes: Routes,
}

impl Routes {
    fn path(&self, directory: &Path) -> PathBuf {
        directory.join(format!("{:032x}.routes", self.id))
    }
}

pub(super) struct Installed {
    paths: HashMap<[u8; 32], Uuid>,
}

fn key(object: &ObjectIdentity) -> Result<[u8; 32], EngineError> {
    Ok(object_store::digest(
        &serde_json::to_vec(object).map_err(failure::corrupt)?,
    ))
}

pub(crate) fn directory(root: &Path, identity: &TableHistory) -> PathBuf {
    // Length framing keeps histories with ambiguous concatenations distinct.
    let bytes = format!(
        "{}:{}{}",
        identity.table_id.len(),
        identity.table_id,
        identity.history_id
    );
    let hash = object_store::digest(bytes.as_bytes());
    let name: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    root.join("exact").join(name)
}

/// The pending publication pins this prepared installation across CAS retries.
#[must_use]
pub(crate) struct Installation {
    directory: PathBuf,
    owner: Arc<local_files::LocalFiles>,
    replacement: local_files::Installed,
    retired: Vec<PathBuf>,
    _routes: Option<local_files::OwnedFile>,
    marker: Vec<u8>,
}

impl BbtreeDirectory {
    #[cfg(test)]
    pub(crate) fn install_local(&self) -> Result<(), EngineError> {
        self.stage_local()?.install()
    }

    pub(crate) fn stage_local(&self) -> Result<Installation, EngineError> {
        fs::create_dir_all(&self.directory).map_err(io)?;
        let owner = self.resources.local_files.clone();
        let mut replacement = owner.current(&self.directory)?;
        let mut retired = Vec::new();
        let mut staged = None;
        let snapshot = self.remote.snapshot_generation;
        let count = self.remote.shards.len() as u64;
        if self.shards.len() != self.remote.shards.len() {
            return Err(failure::corrupt("unbound local PK shards"));
        }
        let routes = if let Some(routes) = &replacement.routes
            && routes.snapshot == snapshot
            && routes.count == count
        {
            routes.clone()
        } else {
            retired = replacement.prune(|path, lower| {
                self.shards
                    .binary_search_by(|shard| shard.lower_bound().cmp(lower))
                    .is_ok_and(|i| self.shards[i].path() == path)
            });
            let mut routes = Routes {
                snapshot,
                id: Uuid::new_v4().as_u128(),
                count,
                digest: [0; 32],
            };
            let path = routes.path(&self.directory);
            let mut file = owner.own(path.clone());
            file.reserve(
                count
                    .checked_mul(RECORD_BYTES)
                    .ok_or_else(|| failure::corrupt("local route length"))?,
            )?;
            let mut output = BufWriter::new(File::create_new(path).map_err(io)?);
            let mut hash = Sha256::new();
            for (shard, stored) in self.shards.iter().zip(&self.remote.shards) {
                if !Arc::ptr_eq(shard, &stored.local) {
                    return Err(failure::corrupt("local shard binding"));
                }
                let id = shard
                    .path()
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| Uuid::parse_str(s).ok())
                    .ok_or_else(|| failure::corrupt("local shard filename"))?;
                let identity = key(&references::identity(&stored.object)?)?;
                for field in [identity.as_slice(), id.as_bytes()] {
                    output.write_all(field).map_err(io)?;
                    hash.update(field);
                }
                shard.register(&mut replacement)?;
            }
            output.flush().map_err(io)?;
            output.get_ref().sync_all().map_err(io)?;
            routes.digest = hash.finalize().into();
            replacement.add(&file, &[])?;
            replacement.routes = Some(routes.clone());
            staged = Some(file);
            routes
        };
        let marker = serde_json::to_vec(&Marker {
            version: 2,
            identity: self.identity.clone(),
            generation: self.generation.0,
            routes,
        })
        .map_err(failure::corrupt)?;
        failure::bound("local PK marker", marker.len() as u64, CONTROL_BYTES)?;
        let prepared = Installation {
            directory: self.directory.clone(),
            owner,
            replacement,
            retired,
            _routes: staged,
            marker,
        };
        prepared.write_marker()?;
        File::open(&self.directory)
            .and_then(|file| file.sync_all())
            .map_err(io)?;
        Ok(prepared)
    }
}

impl Installation {
    fn write_marker(&self) -> Result<(), EngineError> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(self.directory.join("installed.tmp"))
            .map_err(io)?;
        file.write_all(&self.marker).map_err(io)?;
        file.sync_all().map_err(io)
    }

    /// Called only after confirmation. A retry after rename can reissue the
    /// exact same marker without decoding or allocating the route index.
    pub(crate) fn install(&self) -> Result<(), EngineError> {
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("before_marker");
        let temporary = self.directory.join("installed.tmp");
        let installed = self.directory.join(INSTALLED);
        if let Err(error) = fs::rename(&temporary, &installed) {
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(io(error));
            }
            self.write_marker()?;
            fs::rename(temporary, installed).map_err(io)?;
        }
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_marker");
        File::open(&self.directory)
            .and_then(|file| file.sync_all())
            .map_err(io)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_directory_sync");
        self.owner
            .install(&self.directory, self.replacement.clone(), &self.retired)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_shard_registration");
        Ok(())
    }
}

impl Installed {
    pub(super) fn load(
        directory: &Path,
        identity: &TableHistory,
        generation: u64,
        resources: &super::ExactResources,
    ) -> Result<Option<Self>, EngineError> {
        fs::create_dir_all(directory).map_err(io)?;
        let mut keep = HashSet::new();
        let installed = match File::open(directory.join(INSTALLED)) {
            Ok(file) => {
                let mut bytes = Vec::new();
                file.take(CONTROL_BYTES + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                let unsupported = EngineError::Unsupported {
                    operation: "local PK marker version",
                };
                #[derive(Deserialize)]
                struct Header {
                    version: Option<u32>,
                }
                if bytes.len() as u64 > CONTROL_BYTES
                    || serde_json::from_slice::<Header>(&bytes)
                        .map_err(failure::corrupt)?
                        .version
                        != Some(2)
                {
                    return Err(unsupported);
                }
                let marker: Marker = serde_json::from_slice(&bytes).map_err(failure::corrupt)?;
                if marker.identity != *identity || marker.generation > generation {
                    return Err(failure::corrupt("local PK history or generation"));
                }
                let path = marker.routes.path(directory);
                let mut input = BufReader::new(File::open(&path).map_err(io)?);
                if marker.routes.count.checked_mul(RECORD_BYTES)
                    != Some(input.get_ref().metadata().map_err(io)?.len())
                {
                    return Err(failure::corrupt("local route length"));
                }
                resources.restore_routes(&path, marker.routes.count * RECORD_BYTES)?;
                keep.insert(path);
                let mut hash = Sha256::new();
                let mut paths = HashMap::new();
                for _ in 0..marker.routes.count {
                    let mut key = [0; 32];
                    let mut name = [0; 16];
                    input.read_exact(&mut key).map_err(io)?;
                    input.read_exact(&mut name).map_err(io)?;
                    hash.update(key);
                    hash.update(name);
                    let id = Uuid::from_bytes(name);
                    if paths.insert(key, id).is_some()
                        || !keep.insert(directory.join(format!("{}.bbtree", id.simple())))
                    {
                        return Err(failure::corrupt("duplicate local PK route"));
                    }
                }
                if <[u8; 32]>::from(hash.finalize()) != marker.routes.digest {
                    return Err(failure::corrupt("local PK route digest"));
                }
                Some(Self { paths })
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(io(error)),
        };
        keep.insert(directory.join(INSTALLED));
        for entry in fs::read_dir(directory).map_err(io)? {
            let entry = entry.map_err(io)?;
            if !keep.contains(&entry.path()) {
                if entry.file_type().map_err(io)?.is_dir() {
                    fs::remove_dir_all(entry.path()).map_err(io)?;
                } else {
                    fs::remove_file(entry.path()).map_err(io)?;
                }
            }
        }
        Ok(installed)
    }

    pub(super) fn path(
        &self,
        directory: &Path,
        object: &ObjectIdentity,
    ) -> Result<Option<PathBuf>, EngineError> {
        Ok(self
            .paths
            .get(&key(object)?)
            .map(|id| directory.join(format!("{}.bbtree", id.simple()))))
    }
}

pub(super) fn io(error: std::io::Error) -> EngineError {
    EngineError::LocalIo(std::sync::Arc::new(error))
}

pub(crate) struct Scratch {
    pub file: File,
    _owner: local_files::OwnedFile,
}

/// The last Arrow buffer releases the private local file and its disk charge.
struct Projection {
    mapping: memmap2::Mmap,
    _owner: local_files::OwnedFile,
}
impl AsRef<[u8]> for Projection {
    fn as_ref(&self) -> &[u8] {
        &self.mapping
    }
}

impl super::ExactResources {
    pub(crate) fn project(
        self: &Arc<Self>,
        directory: &Path,
        work: &Arc<tokio::sync::Semaphore>,
        bytes: bytes::Bytes,
        lease: crate::resources::Retained,
    ) -> futures_util::future::BoxFuture<'static, Result<bytes::Bytes, EngineError>> {
        let resources = self.clone();
        let directory = directory.to_owned();
        let work = work.clone();
        Box::pin(async move {
            let permit = work
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Cancelled)?;
            tokio::task::spawn_blocking(move || {
                let _keep = (permit, lease);
                fs::create_dir_all(&directory).map_err(io)?;
                let mut scratch = resources.coverage_file(&directory, bytes.len() as u64)?;
                scratch.file.write_all(&bytes).map_err(io)?;
                // SAFETY: create_new gives this projection a unique private file.
                // No writes or truncation follow. Drop the only file handle before
                // exposing the read-only map. The owner only unlinks on retirement.
                let mapping = unsafe { memmap2::Mmap::map(&scratch.file) }.map_err(io)?;
                drop(scratch.file);
                if mapping[..] != bytes[..] {
                    return Err(failure::corrupt("local metadata copy"));
                }
                Ok(bytes::Bytes::from_owner(Projection {
                    mapping,
                    _owner: scratch._owner,
                }))
            })
            .await
            .map_err(failure::corrupt)?
        })
    }

    fn restore_routes(&self, path: &Path, bytes: u64) -> Result<(), EngineError> {
        drop(self.local_files.restore(path, bytes, &[])?);
        Ok(())
    }

    pub(crate) fn coverage_file(
        &self,
        directory: &Path,
        bytes: u64,
    ) -> Result<Scratch, EngineError> {
        let path = directory.join(format!("{}.coverage", Uuid::new_v4().simple()));
        let mut owner = self.local_files.own(path.clone());
        owner.reserve(bytes)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(io)?;
        file.set_len(bytes).map_err(io)?;
        Ok(Scratch {
            file,
            _owner: owner,
        })
    }

    pub(crate) fn retire_directory(&self, directory: &Path) -> Result<(), EngineError> {
        self.local_files
            .install(directory, Default::default(), &[])?;
        match fs::remove_dir_all(directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::bbtree::{ExactResources, tests};
    use crate::object_store::{ObjectKey, ObjectVersion};

    #[test]
    fn indexed_routes_exceed_legacy_json_limit_without_growing_marker() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path();
        let identity = tests::history(0);
        let count = 65536;
        let mut routes = Routes {
            snapshot: 1,
            id: 1,
            count,
            digest: [0; 32],
        };
        let mut out = BufWriter::new(File::create_new(routes.path(directory)).unwrap());
        let mut hash = Sha256::new();
        let mut legacy = 0;
        let object = |i: u64| ObjectIdentity {
            key: ObjectKey::new(format!(
                "rust-analytics-1/checkpoint/pk-installation/pk-shard-{i}"
            ))
            .unwrap(),
            version: ObjectVersion("version".into()),
            length: 4096,
            sha256: [255; 32],
        };
        for i in 0..count {
            let name = Uuid::from_u128(i.into());
            let id = object(i);
            legacy += serde_json::to_vec(&id).unwrap().len() + 39;
            for field in [key(&id).unwrap().as_slice(), name.as_bytes()] {
                out.write_all(field).unwrap();
                hash.update(field);
            }
        }
        out.flush().unwrap();
        routes.digest = hash.finalize().into();
        assert!(legacy > 16 << 20);
        let marker = Marker {
            version: 2,
            identity: identity.clone(),
            generation: 1,
            routes,
        };
        let bytes = serde_json::to_vec(&marker).unwrap();
        assert!(bytes.len() < CONTROL_BYTES as usize);
        fs::write(directory.join(INSTALLED), bytes).unwrap();
        let resources = ExactResources::new(Default::default()).unwrap();
        let installed = Installed::load(directory, &identity, 1, &resources)
            .unwrap()
            .unwrap();
        for i in [0, count / 2, count - 1] {
            assert_eq!(
                installed.path(directory, &object(i)).unwrap(),
                Some(directory.join(format!("{i:032x}.bbtree")))
            );
        }
        assert_eq!(installed.path(directory, &object(count)).unwrap(), None);
    }

    #[tokio::test]
    async fn metadata_projection_lives_through_the_last_buffer_slice() {
        let root = tempfile::tempdir().unwrap();
        let resources = ExactResources::new(Default::default()).unwrap();
        let data = bytes::Bytes::from_static(b"metadata");
        let mapped = resources
            .project(
                root.path(),
                &Arc::new(tokio::sync::Semaphore::new(1)),
                data,
                crate::resources::Retained::new(()),
            )
            .await
            .unwrap();
        let tail = mapped.slice(4..);
        drop(mapped);
        assert_eq!(tail.as_ref(), b"data");
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        drop(tail);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn unsupported_local_marker_preserves_existing_files() {
        let root = tempfile::tempdir().unwrap();
        let old = br#"{"identity":{},"generation":2,"shards":[]}"#;
        fs::write(root.path().join(INSTALLED), old).unwrap();
        let shard = root.path().join("existing.bbtree");
        fs::write(&shard, [1, 2]).unwrap();
        let resources = ExactResources::new(Default::default()).unwrap();
        assert!(matches!(
            Installed::load(root.path(), &tests::history(0), 2, &resources),
            Err(EngineError::Unsupported { .. })
        ));
        assert_eq!(fs::read(root.path().join(INSTALLED)).unwrap(), old);
        assert_eq!(fs::read(shard).unwrap(), [1, 2]);
    }
}
