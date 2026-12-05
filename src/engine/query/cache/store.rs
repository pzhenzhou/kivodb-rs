//! Foyer values and the instance's two cache tiers.
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use foyer::{
    BlockEngineConfig, Code, DeviceBuilder, Error, ErrorKind, FsDeviceBuilder, HybridCache,
    HybridCacheBuilder, HybridCacheProperties, Load, Location, PsyncIoEngineConfig, S3FifoConfig,
    Spawner,
};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use vortex::buffer::ByteBuffer;
use vortex::file::Footer;
use vortex::scan::selection::Selection;

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::format::row_selection::SelectionPage;
use crate::format::zonemap::bloom::Bloom;
use crate::storage::analytics::ObjectRef;

type Tiers = HybridCache<StoreKey, CacheValue>;

/// Fixed content identity; object paths and version tokens do not affect reuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct StoreKey {
    sha256: [u8; 32],
    length: u64,
    kind: u8,
    segment: u32,
}

impl StoreKey {
    pub(super) fn new(object: &ObjectRef, kind: u8, segment: u32) -> Self {
        Self {
            sha256: *object.digest(),
            length: object.length(),
            kind,
            segment,
        }
    }
}

impl Code for StoreKey {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        writer.write_all(&self.sha256).map_err(Error::io_error)?;
        self.length.encode(writer)?;
        self.kind.encode(writer)?;
        self.segment.encode(writer)
    }

    fn decode(reader: &mut impl Read) -> foyer::Result<Self> {
        let mut sha256 = [0; 32];
        reader.read_exact(&mut sha256).map_err(Error::io_error)?;
        Ok(Self {
            sha256,
            length: u64::decode(reader)?,
            kind: u8::decode(reader)?,
            segment: u32::decode(reader)?,
        })
    }

    fn estimated_size(&self) -> usize {
        45
    }
}

#[derive(Clone, Debug)]
pub(super) enum CacheValue {
    Bytes(ByteBuffer),
    Footer {
        footer: Footer,
        checksums: Arc<[u32]>,
    },
    Bloom {
        bloom: Arc<Bloom>,
        bytes: usize,
    },
    SelectionPages {
        pages: Arc<BTreeMap<u64, SelectionPage>>,
        bytes: usize,
    },
    Visible {
        selection: Option<Selection>,
        bytes: usize,
    },
}

impl CacheValue {
    pub(super) fn weight(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Footer { footer, checksums } => footer
                .approx_byte_size()
                .map_or(usize::MAX, |size| size.saturating_add(checksums.len() * 4)),
            Self::Bloom { bytes, .. }
            | Self::SelectionPages { bytes, .. }
            | Self::Visible { bytes, .. } => *bytes,
        }
    }
}

impl Code for CacheValue {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        match self {
            Self::Bytes(bytes) => writer.write_all(bytes.as_slice()).map_err(Error::io_error),
            Self::Footer { .. }
            | Self::Bloom { .. }
            | Self::SelectionPages { .. }
            | Self::Visible { .. } => {
                Err(Error::new(ErrorKind::Unsupported, "value is memory-only"))
            }
        }
    }

    fn decode(reader: &mut impl Read) -> foyer::Result<Self> {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).map_err(Error::io_error)?;
        Ok(Self::Bytes(ByteBuffer::from(bytes)))
    }

    fn estimated_size(&self) -> usize {
        self.weight()
    }
}

/// The cache structure is created when the database opens. Recovery of the
/// disk tier runs in the background; until it publishes the tiers, lookups
/// miss and admissions are skipped, so no query waits for warm-up.
pub(super) struct Store {
    /// Set once by the recovery task. `None` inside means no usable tier.
    cache: Arc<OnceLock<Option<Tiers>>>,
    published: watch::Sender<bool>,
    opened: AtomicBool,
    recovery: Mutex<Option<JoinHandle<()>>>,
    memory_bytes: usize,
    disk_bytes: usize,
    directory: PathBuf,
    read: Handle,
    #[cfg(test)]
    hooks: Arc<testing::Hooks>,
}

impl Store {
    pub(super) fn new(config: &KivoConfig, read: Handle) -> Self {
        Self {
            cache: Arc::default(),
            published: watch::channel(false).0,
            opened: AtomicBool::new(false),
            recovery: Mutex::new(None),
            memory_bytes: config.query.cache.memory_bytes as usize,
            disk_bytes: config.query.cache.disk_bytes as usize,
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
        let device = if self.disk_bytes > 0 {
            let directory = self.directory.clone();
            let capacity = self.disk_bytes;
            let device = self
                .read
                .spawn_blocking(move || {
                    // foyer skips creation when the path exists, even as a file.
                    std::fs::create_dir_all(&directory)?;
                    if !std::fs::metadata(&directory)?.is_dir() {
                        return Err(io::Error::other("not a directory"));
                    }
                    FsDeviceBuilder::new(&directory)
                        .with_capacity(capacity)
                        .build()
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
                })?;
            Some(device)
        } else {
            None
        };
        let cache = self.cache.clone();
        let published = self.published.clone();
        let memory_bytes = self.memory_bytes;
        let read = self.read.clone();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        let task = self.read.spawn(async move {
            #[cfg(test)]
            hooks.recovery_gate().await;
            let builder = || {
                HybridCacheBuilder::new()
                    .with_flush_on_close(false)
                    .memory(memory_bytes)
                    .with_eviction_config(S3FifoConfig::default())
                    .with_weighter(|_: &StoreKey, value: &CacheValue| value.weight())
                    .storage()
                    .with_spawner(Spawner::from(read.clone()))
                    .with_io_engine_config(PsyncIoEngineConfig::new())
            };
            let mut tiers = None;
            if let Some(device) = device {
                match builder()
                    .with_engine_config(BlockEngineConfig::new(device))
                    .build()
                    .await
                {
                    Ok(built) => tiers = Some(built),
                    Err(error) => {
                        log::error!(target: "kivodb::query::cache", tier = "disk", error:display = error; "read cache disk tier unavailable")
                    }
                }
            }
            if tiers.is_none() {
                match builder().build().await {
                    Ok(built) => tiers = Some(built),
                    Err(error) => {
                        log::error!(target: "kivodb::query::cache", tier = "memory", error:display = error; "read cache unavailable")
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
        self.tiers()
            .is_some_and(|cache| cache.memory().capacity() > 0)
    }

    #[cfg(test)]
    pub(super) async fn flush_bytes(&self) -> usize {
        let cache = self.tiers().unwrap();
        cache
            .flush_if(|_, value| matches!(value, CacheValue::Bytes(_)))
            .await;
        cache.storage().wait().await;
        cache.statistics().disk_write_bytes()
    }

    #[cfg(test)]
    pub(super) async fn clear(&self) {
        if let Some(cache) = self.tiers() {
            cache.clear().await.unwrap();
        }
    }

    #[cfg(test)]
    pub(super) fn usage(&self) -> usize {
        self.tiers().map_or(0, |cache| cache.memory().usage())
    }

    pub(super) fn memory(&self, key: &StoreKey) -> Option<CacheValue> {
        self.tiers()?
            .memory()
            .get(key)
            .map(|entry| entry.value().clone())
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

    pub(super) fn admit(&self, key: StoreKey, value: CacheValue) {
        let Some(cache) = self.tiers() else {
            return;
        };
        if value.weight() > cache.memory().capacity() / cache.memory().shards() {
            return;
        }
        #[cfg(test)]
        self.hooks.admitted(key, &value);
        let properties = if matches!(value, CacheValue::Bytes(_)) {
            HybridCacheProperties::default()
        } else {
            HybridCacheProperties::default().with_location(Location::InMem)
        };
        drop(cache.insert_with_properties(key, value, properties));
    }

    pub(super) fn remove(&self, key: &StoreKey) {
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
