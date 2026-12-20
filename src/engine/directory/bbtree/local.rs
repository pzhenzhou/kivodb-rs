//! Durable local installation records contain identities, never PK rows.
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::BbtreeDirectory;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::references;
use crate::object_store::{self, ObjectIdentity};

const INSTALLED: &str = "installed.json";
const CONTROL_BYTES: u64 = 16 << 20;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Installed {
    identity: TableHistory,
    generation: crate::common::identity::ManifestGeneration,
    shards: Vec<LocalShard>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalShard {
    object: ObjectIdentity,
    name: String,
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

impl BbtreeDirectory {
    /// Called only after remote publication is confirmed, before local C advances.
    pub(crate) fn install_local(&self) -> Result<(), EngineError> {
        fs::create_dir_all(&self.directory).map_err(io)?;
        let shards = self
            .remote
            .shards
            .iter()
            .map(|shard| {
                let name = shard
                    .local
                    .path()
                    .file_name()
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| failure::corrupt("local shard filename"))?
                    .to_owned();
                Ok(LocalShard {
                    object: references::identity(&shard.object)?,
                    name,
                })
            })
            .collect::<Result<_, EngineError>>()?;
        let installed = Installed {
            identity: self.identity.clone(),
            generation: self.generation.0,
            shards,
        };
        let bytes = serde_json::to_vec(&installed).map_err(failure::corrupt)?;
        failure::bound("local PK directory", bytes.len() as u64, CONTROL_BYTES)?;
        let temporary = self.directory.join("installed.tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)
            .map_err(io)?;
        file.write_all(&bytes).map_err(io)?;
        file.sync_all().map_err(io)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("before_marker");
        fs::rename(&temporary, self.directory.join(INSTALLED)).map_err(io)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_marker");
        File::open(&self.directory)
            .and_then(|file| file.sync_all())
            .map_err(io)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_directory_sync");
        self.resources
            .install_shards(&self.directory, &self.shards)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_shard_registration");
        Ok(())
    }
}

impl Installed {
    /// Private startup removes crash leftovers before any recovery writes begin.
    pub(crate) fn load(
        directory: &Path,
        identity: &TableHistory,
        generation: crate::common::identity::ManifestGeneration,
    ) -> Result<Option<Self>, EngineError> {
        fs::create_dir_all(directory).map_err(io)?;
        let installed = match File::open(directory.join(INSTALLED)) {
            Ok(file) => {
                let mut bytes = Vec::new();
                file.take(CONTROL_BYTES + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                failure::bound("local PK directory", bytes.len() as u64, CONTROL_BYTES)?;
                let value: Self = serde_json::from_slice(&bytes).map_err(failure::corrupt)?;
                if value.identity != *identity || value.generation > generation {
                    return Err(failure::corrupt("local PK history or generation"));
                }
                let mut names = HashSet::new();
                for shard in &value.shards {
                    let name = Path::new(&shard.name);
                    if name.file_name().and_then(|s| s.to_str()) != Some(shard.name.as_str())
                        || !shard.name.ends_with(".bbtree")
                        || !names.insert(&shard.name)
                    {
                        return Err(failure::corrupt("local PK shard path"));
                    }
                }
                Some(value)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(io(error)),
        };
        let keep: HashSet<_> = installed
            .iter()
            .flat_map(|value| value.shards.iter().map(|shard| shard.name.as_str()))
            .chain([INSTALLED])
            .collect();
        for entry in fs::read_dir(directory).map_err(io)? {
            let entry = entry.map_err(io)?;
            if !keep.contains(entry.file_name().to_str().unwrap_or("")) {
                if entry.file_type().map_err(io)?.is_dir() {
                    fs::remove_dir_all(entry.path()).map_err(io)?;
                } else {
                    fs::remove_file(entry.path()).map_err(io)?;
                }
            }
        }
        Ok(installed)
    }

    pub(crate) fn path(&self, directory: &Path, object: &ObjectIdentity) -> Option<PathBuf> {
        self.shards
            .iter()
            .find(|shard| shard.object == *object)
            .map(|shard| directory.join(&shard.name))
    }
}

pub(super) fn io(error: std::io::Error) -> EngineError {
    EngineError::LocalIo(std::sync::Arc::new(error))
}

impl super::ExactResources {
    pub(crate) fn retire_directory(&self, directory: &Path) -> Result<(), EngineError> {
        self.install_empty(directory)?;
        match fs::remove_dir_all(directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io(error)),
        }
    }
}
