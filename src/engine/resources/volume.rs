//! Admission for paths that share a filesystem. The WAL and checkpoint can
//! finish even when revocable storage has consumed all remaining space.
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;

#[derive(Clone, Default)]
pub(crate) struct Volumes {
    pub exact: Option<Arc<Volume>>,
    pub cache: Option<Arc<Volume>>,
    pub spill: Option<Arc<Volume>>,
}

#[derive(Default)]
struct Usage {
    bytes: u64,
    cache: u64,
}

/// One short transaction checks the aggregate and updates the cache
/// portion. The cache owner releases bytes only after draining the device.
pub(crate) struct Volume {
    limit: u64,
    recovery: u64,
    usage: Mutex<Usage>,
    pub revoke: Notify,
}
#[must_use]
pub(crate) struct Space {
    volume: Arc<Volume>,
    bytes: AtomicU64,
    kind: Purpose,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    Shared,
    Recovery,
    Cache,
}

fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "local disk",
        reason: "volume accounting unavailable".into(),
    }
}

fn device(path: &Path) -> Result<u64, EngineError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        for ancestor in path.ancestors() {
            let directory = if ancestor.as_os_str().is_empty() {
                Path::new(".")
            } else {
                ancestor
            };
            match std::fs::metadata(directory) {
                Ok(metadata) => return Ok(metadata.dev()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(EngineError::LocalIo(Arc::new(e))),
            }
        }
        Err(failed())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(0)
    }
}

impl Volumes {
    pub(crate) fn new(config: &KivoConfig) -> Result<Self, EngineError> {
        let Some(limit) = config.resources.local_disk_space else {
            return Ok(Self::default());
        };
        let wal = Path::new(&config.wal.dir);
        let exact = device(Path::new(&config.checkpoint.directory))?;
        let mut reserves = HashMap::new();
        reserves.insert(device(wal)?, config.wal.max_disk_bytes);
        let protected = reserves.entry(exact).or_default();
        *protected = protected.saturating_add(config.installation_disk_bytes());
        let mut volumes = HashMap::new();
        let mut get = |id| {
            let available = limit.saturating_sub(reserves.get(&id).copied().unwrap_or_default());
            if available == 0 {
                return Err(EngineError::ResourceExhausted {
                    resource: "local disk reserves",
                });
            }
            Ok(Some(
                volumes
                    .entry(id)
                    .or_insert_with(|| {
                        Volume::new(
                            available,
                            if id == exact {
                                config.exact_limits().shard
                            } else {
                                0
                            },
                        )
                    })
                    .clone(),
            ))
        };
        Ok(Self {
            exact: get(exact)?,
            cache: get(device(&wal.join(&config.query.cache.disk_dir))?)?,
            spill: get(device(&wal.join(&config.query.spill.dir))?)?,
        })
    }
}

impl Volume {
    fn new(limit: u64, recovery: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            recovery,
            usage: Mutex::default(),
            revoke: Notify::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn poison_for_test(&self) {
        std::thread::scope(|scope| {
            let result = scope
                .spawn(|| {
                    let Ok(_guard) = self.usage.lock() else {
                        return;
                    };
                    panic!("interrupt volume transaction");
                })
                .join();
            assert!(result.is_err());
        });
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Space, EngineError> {
        self.claim(bytes, Purpose::Shared)
    }

    pub(crate) fn cache(self: &Arc<Self>, bytes: u64) -> Result<Space, EngineError> {
        self.claim(bytes, Purpose::Cache)
    }

    pub(crate) fn claim(self: &Arc<Self>, bytes: u64, kind: Purpose) -> Result<Space, EngineError> {
        let space = Space {
            volume: self.clone(),
            bytes: AtomicU64::default(),
            kind,
        };
        space.resize(bytes)?;
        Ok(space)
    }
}

impl Space {
    pub(crate) fn resize(&self, bytes: u64) -> Result<(), EngineError> {
        let volume = &self.volume;
        let mut usage = volume.usage.lock().map_err(|_| failed())?;
        let old = self.bytes.load(Ordering::Relaxed);
        let limit = if self.kind == Purpose::Recovery {
            volume.limit + volume.recovery
        } else {
            volume.limit
        };
        let available = limit.saturating_sub(usage.bytes - old);
        let revoke = self.kind != Purpose::Cache
            && usage.cache != 0
            && bytes > old
            && available.saturating_sub(bytes) < usage.cache;
        let fits = bytes <= old || bytes <= available;
        if fits {
            usage.bytes = usage.bytes - old + bytes;
            if self.kind == Purpose::Cache {
                usage.cache = usage.cache - old + bytes;
            }
            self.bytes.store(bytes, Ordering::Relaxed);
        }
        drop(usage);
        if revoke {
            volume.revoke.notify_one();
        }
        if !fits {
            return Err(EngineError::ResourceExhausted {
                resource: "local volume",
            });
        }
        Ok(())
    }
}

impl Drop for Space {
    fn drop(&mut self) {
        let _ = self.resize(0);
    }
}

/// The private projection has exactly one writer. Installed files never resize.
pub(crate) struct ExactLease {
    pub(crate) component: super::Lease,
    pub(crate) space: Option<Space>,
}

impl ExactLease {
    pub(crate) fn resize(&self, bytes: u64) -> Result<(), EngineError> {
        let previous = if let Some(space) = &self.space {
            let old = space.bytes.load(Ordering::Relaxed);
            if bytes > old {
                space.resize(bytes)?;
            }
            old
        } else {
            0
        };
        let result = self
            .component
            .resize("exact local shards", bytes, "local projection");
        if let Some(space) = &self.space {
            space.resize(if result.is_ok() { bytes } else { previous })?;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn media_capacity_reclaim_obeys_completion_and_device_boundaries() {
        let volume = Volume::new(600, 100);
        let other = Volume::new(1000, 0);
        let cache = volume.cache(200).unwrap();
        let exact = volume.reserve(300).unwrap();
        let scratch = volume.reserve(100).unwrap();
        assert!(exact.resize(450).is_err());
        volume.revoke.notified().await;
        let independent = other.reserve(1000).unwrap();
        drop(cache);
        exact.resize(500).unwrap();
        assert!(volume.reserve(1).is_err());
        let protected = volume.claim(100, Purpose::Recovery).unwrap();
        assert!(volume.claim(1, Purpose::Recovery).is_err());
        assert!(volume.reserve(1).is_err());
        drop((protected, scratch, exact, independent));
        assert!(volume.reserve(600).is_ok());
    }
}
