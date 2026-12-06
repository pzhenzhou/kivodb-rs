//! Foyer values and the instance's two cache tiers.
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use foyer::{
    BlockEngineConfig, DeviceBuilder, Error, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    Load, PsyncIoEngineConfig, Spawner,
};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use vortex::buffer::ByteBuffer;

pub(in crate::query) use super::entry::{CacheValue, StoreKey};
use super::resident::{Key, ResidentCache, Value};
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;

/// Compressed bytes live only until the disk engine finishes consuming them.
struct DiskWrite {
    bytes: Box<[u8]>,
    _credit: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for DiskWrite {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

type Tiers = HybridCache<StoreKey, CacheValue>;

/// The cache structure is created when the database opens. Recovery of the
/// disk tier runs in the background; until it publishes the tiers, lookups
/// miss and admissions are skipped, so no query waits for warm-up.
pub(super) struct Store {
    /// Set once by the recovery task. `None` inside means no usable tier.
    cache: Arc<OnceLock<Option<Tiers>>>,
    published: watch::Sender<bool>,
    opened: AtomicBool,
    recovery: Mutex<Option<JoinHandle<()>>>,
    staging: usize,
    writes: Arc<tokio::sync::Semaphore>,
    disk_ready: Arc<AtomicBool>,
    resident: Arc<ResidentCache>,
    disk_bytes: usize,
    disk_configured: bool,
    directory: PathBuf,
    read: Handle,
    #[cfg(test)]
    hooks: Arc<testing::Hooks>,
}

impl Store {
    pub(super) fn new(config: &KivoConfig, read: Handle, resident: Arc<ResidentCache>) -> Self {
        let (disk_bytes, _, staging) = config.query.cache.disk_limits();
        Self {
            cache: Arc::default(),
            published: watch::channel(false).0,
            opened: AtomicBool::new(false),
            recovery: Mutex::new(None),
            disk_ready: Arc::default(),
            staging,
            writes: Arc::new(tokio::sync::Semaphore::new(staging / 4)),
            resident,
            disk_bytes,
            disk_configured: config.query.cache.disk_bytes > 0,
            directory: PathBuf::from(&config.wal.dir).join(&config.query.cache.disk_dir),
            read,
            #[cfg(test)]
            hooks: Arc::default(),
        }
    }

    /// Create the disk device, then start recovery on the read runtime.
    /// A directory that cannot hold the disk tier fails the open, as a
    /// structural error. Recovery failures only cost cache efficiency.
    pub(super) async fn open(&self) -> Result<(), EngineError> {
        if self.opened.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let device = if self.disk_configured {
            let directory = self.directory.clone();
            let capacity = self.disk_bytes;
            self.read
                .spawn_blocking(move || {
                    // foyer skips creation when the path exists, even as a file.
                    std::fs::create_dir_all(&directory)?;
                    if !std::fs::metadata(&directory)?.is_dir() {
                        return Err(io::Error::other("not a directory"));
                    }
                    if capacity == 0 {
                        return Ok(None);
                    }
                    FsDeviceBuilder::new(&directory)
                        .with_capacity(capacity)
                        .build()
                        .map(Some)
                        .map_err(io::Error::other)
                })
                .await
                .map_err(|error| EngineError::ComponentFailed {
                    component: "read cache open",
                    reason: error.to_string(),
                })?
                .map_err(|error| {
                    EngineError::LocalIo(Arc::new(io::Error::new(
                        error.kind(),
                        format!("read cache directory {}: {error}", self.directory.display()),
                    )))
                })?
        } else {
            None
        };
        let cache = self.cache.clone();
        let published = self.published.clone();
        let staging = self.staging;
        let disk_ready = self.disk_ready.clone();
        let read = self.read.clone();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        let task = self.read.spawn(async move {
            #[cfg(test)]
            hooks.recovery_gate().await;
            let builder = || {
                HybridCacheBuilder::new()
                    .with_flush_on_close(false)
                    .memory(0)
                    .with_shards(1)
                    .with_weighter(|_: &StoreKey, value: &CacheValue| value.weight())
                    .storage()
                    .with_spawner(Spawner::from(read.clone()))
                    .with_io_engine_config(PsyncIoEngineConfig::new())
            };
            let mut tiers = None;
            if let Some(device) = device && staging >= 128 << 10 {
                match builder()
                    .with_engine_config(BlockEngineConfig::new(device)
                        .with_flushers(1).with_recover_concurrency(1).with_reclaimers(1)
                        .with_block_size((staging/8).next_power_of_two().clamp(64<<10,4<<20))
                        .with_indexer_shards(4).with_blob_index_size(4096)
                        .with_buffer_pool_size(staging/4)
                        .with_submit_queue_size_threshold(staging/4))
                    .build()
                    .await
                {
                    Ok(built) => {disk_ready.store(true,Ordering::Release);tiers=Some(built);},
                    Err(error) => {
                        log::error!(target: "kivodb::query::cache", tier = "disk", error:display = error; "read cache disk tier unavailable")
                    }
                }
            }
            let _ = cache.set(tiers);
            published.send_replace(true);
        });
        *self.recovery.lock().map_err(|_| poisoned())? = Some(task);
        Ok(())
    }

    /// Tests wait for recovery before they measure hits.
    #[cfg(test)]
    pub(super) async fn ready(&self) {
        let mut published = self.published.subscribe();
        let _ = published.wait_for(|ready| *ready).await;
    }

    fn tiers(&self) -> Option<&Tiers> {
        self.cache.get()?.as_ref()
    }

    pub(super) fn is_warmable(&self) -> bool {
        self.disk_ready.load(Ordering::Acquire) && self.tiers().is_some()
    }

    #[cfg(test)]
    pub(super) async fn flush_bytes(&self) -> usize {
        let Some(cache) = self.tiers() else {
            return 0;
        };
        cache
            .flush_if(|_, value| matches!(value, CacheValue::Bytes(_)))
            .await;
        cache.storage().wait().await;
        cache.statistics().disk_write_bytes()
    }

    #[cfg(test)]
    pub(super) async fn clear(&self) {
        self.resident.clear();
        if let Some(cache) = self.tiers() {
            cache.clear().await.unwrap();
        }
    }

    #[cfg(test)]
    pub(super) fn usage(&self) -> usize {
        self.resident.usage()
    }

    pub(super) fn memory(&self, key: &StoreKey) -> Option<CacheValue> {
        match self.resident.get(&Key::Metadata(*key))? {
            Value::Metadata(value) => Some(value),
            _ => None,
        }
    }

    pub(super) async fn disk(&self, key: &StoreKey) -> Option<CacheValue> {
        let cache = self.tiers()?;
        // Load bytes without HybridCache::get's automatic memory promotion.
        // Foyer verifies disk integrity; the caller owns decoding and promotion.
        #[cfg(test)]
        let injected = self.hooks.take_error(key);
        #[cfg(not(test))]
        let injected = false;
        let loaded = if injected {
            Err(Error::io_error(io::Error::other(
                "injected cache backend error",
            )))
        } else {
            cache.storage().load(key).await
        };
        match loaded {
            Ok(Load::Entry { value, .. }) => Some(value),
            Ok(Load::Piece { piece, .. }) => Some(piece.value().clone()),
            Ok(Load::Miss | Load::Throttled) => None,
            Err(error) => {
                log::warn!(target: "kivodb::query::cache", tier = "disk", key:debug = key, error:display = error; "read cache lookup failed");
                None
            }
        }
    }

    pub(super) fn write_bytes(&self, key: StoreKey, bytes: &[u8]) {
        if !self.is_warmable() {
            return;
        }
        let Some(cache) = self.tiers() else {
            return;
        };
        let Ok(weight) = u32::try_from(bytes.len().saturating_add(128)) else {
            return;
        };
        let Ok(credit) = self.writes.clone().try_acquire_many_owned(weight) else {
            return;
        };
        let owned = bytes::Bytes::from_owner(DiskWrite {
            bytes: bytes.into(),
            _credit: credit,
        });
        let value = CacheValue::Bytes(ByteBuffer::from(owned));
        #[cfg(test)]
        self.hooks.admitted(key, &value);
        drop(cache.storage_writer(key).insert(value));
    }

    pub(super) fn admit(&self, key: StoreKey, value: CacheValue) {
        if let CacheValue::Bytes(bytes) = value {
            self.write_bytes(key, bytes.as_slice());
        } else {
            let bytes = value.weight().saturating_add(size_of::<StoreKey>() + 128);
            let header_bytes = bytes.saturating_sub(value.weight());
            if let Some(header) = self.resident.claim(header_bytes) {
                self.resident.insert(
                    Key::Metadata(key),
                    Value::Metadata(value),
                    bytes,
                    Some(header),
                );
            }
        }
    }

    pub(super) fn remove(&self, key: &StoreKey) {
        self.resident.remove(&Key::Metadata(*key));
        if let Some(cache) = self.tiers() {
            cache.remove(key);
        }
    }

    /// Join recovery before the tiers close; the runtime closes after this.
    pub(super) async fn close(&self) {
        let recovery = match self.recovery.lock() {
            Ok(mut recovery) => recovery.take(),
            Err(_) => None,
        };
        if let Some(recovery) = recovery
            && let Err(error) = recovery.await
        {
            log::error!(target: "kivodb::query::cache", error:display = error; "read cache recovery ended abnormally");
        }
        if let Some(cache) = self.tiers()
            && let Err(error) = cache.close().await
        {
            log::warn!(target: "kivodb::query::cache", tier = "disk", error:display = error; "read cache close failed");
        }
    }
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "read cache open",
        reason: "recovery state unavailable".into(),
    }
}

#[cfg(test)]
#[path = "backend_tests.rs"]
mod testing;
