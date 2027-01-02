//! Foyer values and the instance's two cache tiers.
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use datafusion::execution::memory_pool::MemoryPool;
use foyer::{
    BlockEngineConfig, DeviceBuilder, Error, Event, EventListener, FsDeviceBuilder, HybridCache,
    HybridCacheBuilder, HybridCachePolicy, HybridCacheProperties, Load, Location,
    PsyncIoEngineConfig, S3FifoConfig, Spawner,
};
use tokio::runtime::Handle;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinHandle;
use vortex::buffer::ByteBuffer;

use super::block::{BorrowedColumn, PhysicalColumn};
pub(in crate::query) use super::entry::{CacheKey, CacheValue, StoreKey};
use super::verified::VerifiedBytes;
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::query::memory::pins::{BackingStats, BufferPins};
use crate::resources::volume::{Space, Volume};

#[derive(Default)]
struct LeaveEvents([[AtomicU64; 4]; 4]);

impl EventListener for LeaveEvents {
    type Key = CacheKey;
    type Value = CacheValue;

    fn on_leave(&self, event: Event, _: &CacheKey, value: &CacheValue) {
        let index = match event {
            Event::Evict => 0,
            Event::Replace => 1,
            Event::Remove => 2,
            Event::Clear => 3,
        };
        let class = match value {
            CacheValue::Bytes(_) | CacheValue::Verified(_) => 0,
            CacheValue::Column(_) => 1,
            CacheValue::Tail(_) => 2,
            _ => 3,
        };
        self.0[class][index].fetch_add(1, Ordering::Relaxed);
    }
}

/// Keep each fully read disk payload inside its slot until verification consumes it.
struct DiskPayload {
    bytes: ByteBuffer,
    _permit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for DiskPayload {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

pub(super) type Tiers = HybridCache<CacheKey, CacheValue>;

/// The cache structure is created when the database opens. Recovery of the
/// disk tier runs in the background; until it publishes the tiers, lookups
/// miss and admissions are skipped, so no query waits for warm-up.
pub(in crate::query) struct Store {
    /// Set once by the recovery task. `None` inside means no usable tier.
    cache: Arc<OnceLock<Option<Tiers>>>,
    published: watch::Sender<bool>,
    opened: AtomicBool,
    recovery: Mutex<Option<JoinHandle<Option<Space>>>>,
    events: Arc<LeaveEvents>,
    staging: usize,
    disk_entry_limit: usize,
    block_size: usize,
    disk_active: Arc<AtomicBool>,
    disk_reads: Arc<Semaphore>,
    disk_read_permits: u32,
    volume: Option<Arc<Volume>>,
    stop: Arc<Notify>,
    closing: AtomicBool,
    pub(in crate::query) capacity: usize,
    pub(super) backing: Arc<BackingStats>,
    disk_bytes: usize,
    disk_configured: bool,
    directory: PathBuf,
    read: Handle,
    #[cfg(test)]
    hooks: Arc<testing::Hooks>,
}

impl Store {
    pub(super) fn new(config: &KivoConfig, read: Handle, volume: Option<Arc<Volume>>) -> Arc<Self> {
        let limits = config.cache_limits();
        Arc::new(Self {
            cache: Arc::default(),
            published: watch::channel(false).0,
            opened: AtomicBool::new(false),
            recovery: Mutex::new(None),
            events: Arc::default(),
            staging: limits.staging,
            disk_entry_limit: limits.disk_entry_limit,
            block_size: limits.block_size,
            disk_active: Arc::default(),
            disk_reads: Arc::new(Semaphore::new(limits.disk_reads as usize)),
            disk_read_permits: limits.disk_reads,
            volume,
            stop: Arc::default(),
            closing: AtomicBool::new(false),
            capacity: limits.capacity,
            backing: Arc::default(),
            disk_bytes: limits.disk_bytes,
            disk_configured: config.query.cache.disk_bytes > 0,
            directory: PathBuf::from(&config.wal.dir).join(&config.query.cache.disk_dir),
            read,
            #[cfg(test)]
            hooks: Arc::default(),
        })
    }

    /// Create the disk device, then start recovery on the read runtime.
    /// A directory that cannot hold the disk tier fails the open, as a
    /// structural error. Recovery failures only cost cache efficiency.
    pub(super) async fn open(&self) -> Result<(), EngineError> {
        if self.opened.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let volume = self.volume.clone();
        let lease = match &volume {
            Some(volume) => match volume.cache(self.disk_bytes as u64) {
                Ok(lease) => Some(lease),
                Err(EngineError::ResourceExhausted { .. }) => None,
                Err(error) => return Err(error),
            },
            None => None,
        };
        let path = if volume.is_some() {
            self.directory.join("kivodb-device")
        } else {
            self.directory.clone()
        };
        // A smaller budget can leave an existing disk tier inadmissible.
        // Return its extents even if no new device will be opened.
        let managed = volume.is_some();
        let device = if self.disk_configured || managed {
            let directory = path.clone();
            let capacity = if managed && lease.is_none() {
                0
            } else {
                self.disk_bytes
            };
            self.read
                .spawn_blocking(move || {
                    if managed && capacity == 0 {
                        match reclaim(directory) {
                            Ok(()) => return Ok(None),
                            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                            Err(e) => return Err(e),
                        }
                    }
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
        let capacity = self.capacity;
        let block_size = self.block_size;
        let disk_active = self.disk_active.clone();
        let cache = self.cache.clone();
        let published = self.published.clone();
        let staging = self.staging;
        let events = self.events.clone();
        let read = self.read.clone();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        let stop = self.stop.clone();
        let permits = self.disk_read_permits;
        let readers = self.disk_reads.clone();
        let task = self.read.spawn(async move {
            #[cfg(test)]
            hooks.recovery_gate().await;
            let builder = || {
                HybridCacheBuilder::new()
                    .with_event_listener(events.clone())
                    .with_flush_on_close(false)
                    .with_policy(HybridCachePolicy::WriteOnEviction)
                    .memory(capacity)
                    .with_shards(1)
                    .with_eviction_config(S3FifoConfig::default())
                    .with_weighter(|key: &CacheKey, value: &CacheValue| key.weight().saturating_add(value.weight()))
                    .with_filter(move |key: &CacheKey, value: &CacheValue| key.weight().saturating_add(value.weight()) <= capacity / 8)
                    .storage()
                    .with_spawner(Spawner::from(read.clone()))
                    .with_io_engine_config(PsyncIoEngineConfig::new())
            };
            let mut tiers = None;
            if let Some(device) = device
                && staging >= 128 << 10
            {
                match builder()
                    .with_engine_config(
                        BlockEngineConfig::new(device)
                            .with_flushers(1)
                            .with_recover_concurrency(1)
                            .with_reclaimers(1)
                            .with_block_size(block_size)
                            .with_indexer_shards(4)
                            .with_blob_index_size(4096)
                            .with_buffer_pool_size(staging / 4)
                            .with_submit_queue_size_threshold(staging / 4),
                    )
                    .build()
                    .await
                {
                    Ok(built) => {
                        disk_active.store(true, Ordering::Release);
                        tiers = Some(built);
                    }
                    Err(error) => {
                        log::error!(target: "kivodb::query::cache", tier = "disk", error:display = error; "read cache disk tier unavailable")
                    }
                }
            }
            if tiers.is_none() {
                match builder().build().await {
                    Ok(built) => tiers = Some(built),
                    Err(error) => log::error!(target: "kivodb::query::cache", error:display = error; "read cache memory tier unavailable"),
                }
            }
            let _ = cache.set(tiers);
            published.send_replace(true);
            if let (Some(volume), Some(lease)) = (volume, lease) {
                tokio::select! {
                    () = stop.notified() => return Some(lease),
                    () = volume.revoke.notified() => {}
                }
                disk_active.store(false, Ordering::Release);
                let _drained = readers.acquire_many(permits).await;
                if let Some(Some(tiers)) = cache.get()
                    && let Err(error) = tiers.close().await
                {
                    log::error!("cache eviction failed {error}");
                    return Some(lease);
                }
                // Foyer retains open partitions after close. Truncate the files
                // before returning their charge, even on filesystems with lazy unlink.
                let result = read.spawn_blocking(move || reclaim(path)).await;
                if !matches!(result, Ok(Ok(()))) {
                    log::error!("cache device reclamation failed {result:?}");
                    return Some(lease);
                }
            }
            None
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

    pub(in crate::query) fn observe(&self, sample: &mut super::CacheWorkSample) {
        sample.decoded_charged_bytes = self.backing.decoded() as u64;
        sample.resident_charged_bytes = self.backing.live() as u64;
        sample.resident_capacity_bytes = self.capacity as u64;
        if let Some(cache) = self.tiers() {
            sample.resident_indexed_bytes = Some(cache.memory().usage() as u64);
            sample.query_retained_bytes = Some(self.backing.retained() as u64);
            sample.leave_events = Some(std::array::from_fn(|i| {
                self.events
                    .0
                    .iter()
                    .map(|class| class[i].load(Ordering::Relaxed))
                    .sum()
            }));
            sample.leave_events_by_class = Some(std::array::from_fn(|class| {
                std::array::from_fn(|event| self.events.0[class][event].load(Ordering::Relaxed))
            }));
            let statistics = cache.statistics();
            sample.device_read_bytes = Some(statistics.disk_read_bytes() as u64);
            sample.device_write_bytes = Some(statistics.disk_write_bytes() as u64);
            sample.device_read_ios = Some(statistics.disk_read_ios() as u64);
            sample.device_write_ios = Some(statistics.disk_write_ios() as u64);
        }
    }

    pub(in crate::query) fn tiers(&self) -> Option<&Tiers> {
        self.cache.get()?.as_ref()
    }

    pub(super) fn is_warmable(&self) -> bool {
        self.tiers().is_some()
    }

    #[cfg(test)]
    pub(super) async fn flush_bytes(&self) -> usize {
        let Some(cache) = self.tiers() else {
            return 0;
        };
        cache
            .flush_if(|key, value| {
                matches!(value, CacheValue::Verified(_))
                    && key.weight().saturating_add(value.weight()) <= self.disk_entry_limit
                    && self.disk_active.load(Ordering::Acquire)
            })
            .await;
        cache.storage().wait().await;
        cache.statistics().disk_write_bytes()
    }

    #[cfg(test)]
    pub(super) async fn clear(&self) {
        if let Some(cache) = self.tiers() {
            // foyer 0.22.6 clear drains records without resetting usage. Exact
            // removal preserves its accounting before the test clears disk state.
            let mut keys = Vec::new();
            cache
                .memory()
                .flush_if(|key, _| {
                    keys.push(key.clone());
                    false
                })
                .await;
            for key in keys {
                cache.remove(&key);
            }
            cache.clear().await.unwrap();
        }
    }

    /// Test fixture enumeration uses a predicate that selects nothing for flush.
    #[cfg(test)]
    pub(super) async fn remove_if(&self, predicate: impl Fn(&CacheValue) -> bool) {
        if let Some(cache) = self.tiers() {
            let mut keys = Vec::new();
            cache
                .memory()
                .flush_if(|key, value| {
                    if predicate(value) {
                        keys.push(key.clone());
                    }
                    false
                })
                .await;
            for key in keys {
                cache.remove(&key);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn usage(&self) -> usize {
        self.tiers().map_or(0, |cache| cache.memory().usage())
    }

    pub(in crate::query) fn entry_limit(&self) -> usize {
        self.capacity / 8
    }

    pub(in crate::query) fn get(&self, key: &CacheKey) -> Option<CacheValue> {
        self.tiers()?
            .memory()
            .get(key)
            .map(|entry| entry.value().clone())
    }

    pub(super) fn memory(&self, key: &StoreKey) -> Option<CacheValue> {
        self.get(&CacheKey::Stored(*key))
    }

    pub(super) fn can_admit_bytes(&self, key: &StoreKey, length: usize) -> bool {
        self.tiers().is_some()
            && CacheKey::Stored(*key)
                .weight()
                .saturating_add(VerifiedBytes::weight_for(length))
                <= self.entry_limit()
    }

    pub(in crate::query) fn insert(&self, key: CacheKey, value: CacheValue) -> bool {
        let Some(cache) = self.tiers() else {
            return false;
        };
        let weight = key.weight().saturating_add(value.weight());
        if weight > self.entry_limit() || matches!(value, CacheValue::Bytes(_)) {
            return false;
        }
        let location = if matches!(value, CacheValue::Verified(_))
            && self.disk_active.load(Ordering::Acquire)
            && weight <= self.disk_entry_limit
        {
            Location::Default
        } else {
            Location::InMem
        };
        drop(cache.insert_with_properties(
            key,
            value,
            HybridCacheProperties::default().with_location(location),
        ));
        true
    }

    #[cfg(test)]
    pub(super) fn decoded_bytes(&self) -> usize {
        self.backing.decoded()
    }

    #[cfg(test)]
    pub(super) fn can_demote(&self) -> bool {
        self.disk_active.load(Ordering::Acquire)
    }

    /// Allocate a compute backing with this instance's live-byte observation.
    pub(in crate::query) fn pins(&self, bytes: usize) -> BufferPins {
        BufferPins::decoded(bytes, self.backing.clone())
    }

    pub(in crate::query) fn publish_column(
        &self,
        key: CacheKey,
        column: PhysicalColumn,
    ) -> Result<BorrowedColumn, EngineError> {
        let borrowed = column.published(self.backing.clone())?;
        self.insert(key, CacheValue::Column(borrowed.column.clone()));
        Ok(borrowed)
    }

    pub(in crate::query) fn borrow_column(
        &self,
        key: &CacheKey,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        match self.get(key) {
            Some(CacheValue::Column(column)) => column.borrow(pool).map(Some),
            _ => Ok(None),
        }
    }

    #[cfg(test)]
    pub(in crate::query) async fn memory_only(capacity: usize) -> Arc<Self> {
        let mut config = KivoConfig::default();
        config.query.cache.memory_bytes = capacity as u64;
        config.query.cache.disk_bytes = 0;
        let mut store = Self::new(&config, Handle::current(), None);
        Arc::get_mut(&mut store).unwrap().capacity = capacity;
        store.open().await.unwrap();
        store.ready().await;
        store
    }

    pub(super) async fn disk(&self, key: &StoreKey, length: u64) -> Option<CacheValue> {
        // A recovered entry can predate a smaller configured read slot.
        if length > self.disk_entry_limit as u64 {
            return None;
        }
        if self.closing.load(Ordering::Acquire) || !self.disk_active.load(Ordering::Acquire) {
            return None;
        }
        let permit = self.disk_reads.clone().acquire_owned().await.ok()?;
        if self.closing.load(Ordering::Acquire) || !self.disk_active.load(Ordering::Acquire) {
            return None;
        }
        let cache = self.tiers()?.clone();
        // Load bytes without HybridCache::get's automatic memory promotion.
        // Foyer verifies disk integrity; the caller owns decoding and promotion.
        #[cfg(test)]
        let injected = self.hooks.take_error(key);
        #[cfg(not(test))]
        let injected = false;
        let (loaded, permit) = if injected {
            (
                Err(Error::io_error(io::Error::other(
                    "injected cache backend error",
                ))),
                permit,
            )
        } else {
            let stored = CacheKey::Stored(*key);
            self.read
                .spawn(async move { (cache.storage().load(&stored).await, permit) })
                .await
                .ok()?
        };
        match loaded {
            Ok(Load::Entry {
                value: CacheValue::Bytes(bytes),
                ..
            }) => {
                let alignment = bytes.alignment();
                let payload = DiskPayload {
                    bytes,
                    _permit: permit,
                };
                Some(CacheValue::Bytes(ByteBuffer::from_bytes_aligned(
                    Bytes::from_owner(payload),
                    alignment,
                )))
            }
            Ok(Load::Entry { .. }) => None,
            Ok(Load::Piece { piece, .. }) => Some(piece.value().clone()),
            Ok(Load::Miss | Load::Throttled) => None,
            Err(error) => {
                log::warn!(target: "kivodb::query::cache", tier = "disk", key:debug = key, error:display = error; "read cache lookup failed");
                None
            }
        }
    }

    /// Admit only verified bytes or decoded immutable values.
    pub(super) fn admit(&self, key: StoreKey, value: CacheValue) {
        if matches!(value, CacheValue::Bytes(_)) {
            return;
        }
        #[cfg(test)]
        self.hooks.admitted(key, &value);
        self.insert(CacheKey::Stored(key), value);
    }

    /// Tests inject an untrusted disk entry to exercise boundary recovery.
    #[cfg(test)]
    pub(super) fn inject_bytes(&self, key: StoreKey, value: CacheValue) {
        if let Some(cache) = self.tiers() {
            drop(cache.storage_writer(CacheKey::Stored(key)).insert(value));
        }
    }

    pub(super) fn remove(&self, key: &StoreKey) {
        if let Some(cache) = self.tiers() {
            cache.remove(&CacheKey::Stored(*key));
        }
    }

    /// Join recovery before the tiers close; the runtime closes after this.
    pub(super) async fn close(&self) {
        self.closing.store(true, Ordering::Release);
        self.stop.notify_one();
        let recovery = match self.recovery.lock() {
            Ok(mut recovery) => recovery.take(),
            Err(_) => None,
        };
        // Keep unreclaimed extents charged through reader drain and tier close.
        let _lease = match recovery {
            Some(task) => match task.await {
                Ok(lease) => lease,
                Err(error) => {
                    log::error!(target: "kivodb::query::cache", error:display = error; "read cache recovery ended abnormally");
                    None
                }
            },
            None => None,
        };
        let _drained = self.disk_reads.acquire_many(self.disk_read_permits).await;
        self.disk_reads.close();
        if let Some(cache) = self.tiers()
            && (self.volume.is_none() || self.disk_active.load(Ordering::Acquire))
            && let Err(error) = cache.close().await
        {
            log::warn!(target: "kivodb::query::cache", tier = "disk", error:display = error; "read cache close failed");
        }
    }
}

fn reclaim(directory: PathBuf) -> io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && entry
                .file_name()
                .to_str()
                .and_then(|s| s.strip_prefix("foyer-storage-direct-fs-"))
                .is_some_and(|id| id.len() == 8 && id.bytes().all(|c| c.is_ascii_digit()))
        {
            std::fs::OpenOptions::new()
                .write(true)
                .open(entry.path())?
                .set_len(0)?;
        }
    }
    Ok(())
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
