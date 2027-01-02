//! Deterministic faults at the foyer boundary, without changing origin storage.
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex, mpsc};

use foyer::{Code, Load};
use tokio::sync::Semaphore;
use vortex::buffer::ByteBuffer;

use super::{CacheKey, CacheValue, Store, StoreKey};

pub(in crate::query::cache) struct Admission {
    pub key: StoreKey,
    pub bytes: ByteBuffer,
}

#[derive(Default)]
pub(super) struct Hooks {
    error: Mutex<Option<StoreKey>>,
    admissions: Mutex<Option<mpsc::Sender<Admission>>>,
    recovery: Mutex<Option<Arc<Semaphore>>>,
}

impl Hooks {
    /// Recovery waits here while a test holds it.
    pub(super) async fn recovery_gate(&self) {
        let gate = self.recovery.lock().unwrap().clone();
        if let Some(gate) = gate {
            drop(gate.acquire().await.unwrap());
        }
    }

    pub(super) fn take_error(&self, key: &StoreKey) -> bool {
        let mut error = self.error.lock().unwrap();
        if error.as_ref() == Some(key) {
            error.take();
            true
        } else {
            false
        }
    }

    pub(super) fn admitted(&self, key: StoreKey, value: &CacheValue) {
        let sender = self.admissions.lock().unwrap().clone();
        if let Some(sender) = sender
            && let CacheValue::Verified(bytes) = value
        {
            sender
                .send(Admission {
                    key,
                    bytes: bytes.bytes().clone(),
                })
                .unwrap();
        }
    }
}

impl Store {
    /// Hold recovery before `open`; add one permit to release it.
    pub(in crate::query::cache) fn hold_recovery(&self) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        *self.hooks.recovery.lock().unwrap() = Some(gate.clone());
        gate
    }

    pub(in crate::query::cache) fn inject_error(&self, key: StoreKey) {
        *self.hooks.error.lock().unwrap() = Some(key);
    }

    pub(in crate::query::cache) fn observe_admissions(&self) -> mpsc::Receiver<Admission> {
        let (sender, receiver) = mpsc::channel();
        *self.hooks.admissions.lock().unwrap() = Some(sender);
        receiver
    }

    pub(in crate::query::cache) fn stop_observing(&self) {
        self.hooks.admissions.lock().unwrap().take();
    }

    pub(in crate::query::cache) async fn corrupt_disk_entry(&self, key: StoreKey, value: Vec<u8>) {
        let cache = self.cache.get().and_then(Option::as_ref).unwrap();
        assert!(self.memory(&key).is_none());
        let directory = self.directory.clone();
        self.read
            .spawn_blocking(move || {
                // foyer 0.22.6 EntrySerializer writes uncompressed value then key.
                // Match both, require exactly one record, and change only its value.
                let mut needle = value;
                CacheKey::Stored(key).encode(&mut needle).unwrap();
                let mut matches = Vec::new();
                for entry in fs::read_dir(directory).unwrap() {
                    let path = entry.unwrap().path();
                    if !path
                        .file_name()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .starts_with("foyer-storage-direct-fs-")
                    {
                        continue;
                    }
                    let bytes = fs::read(&path).unwrap();
                    for (offset, window) in bytes.windows(needle.len()).enumerate() {
                        if window == needle {
                            matches.push((path.clone(), offset as u64));
                        }
                    }
                }
                assert_eq!(matches.len(), 1, "target foyer entry must be unique");
                let (path, offset) = &matches[0];
                let mut file = OpenOptions::new().write(true).open(path).unwrap();
                file.seek(SeekFrom::Start(*offset)).unwrap();
                file.write_all(&[needle[0] ^ 1]).unwrap();
                file.sync_data().unwrap();
            })
            .await
            .unwrap();
        let before = cache.statistics().disk_read_bytes();
        assert!(matches!(
            cache.storage().load(&CacheKey::Stored(key)).await.unwrap(),
            Load::Miss
        ));
        assert!(cache.statistics().disk_read_bytes() > before);
        let after = cache.statistics().disk_read_bytes();
        assert!(matches!(
            cache.storage().load(&CacheKey::Stored(key)).await.unwrap(),
            Load::Miss
        ));
        assert_eq!(
            cache.statistics().disk_read_bytes(),
            after,
            "foyer removed the invalid entry"
        );
    }
}

#[tokio::test]
async fn cancelled_disk_load_keeps_slot_until_close_can_drain() {
    use std::sync::atomic::Ordering;
    use std::task::Poll;

    use futures_util::poll;
    use tokio::runtime::Builder;
    use tokio::sync::oneshot;

    use crate::common::config::KivoConfig;
    use crate::query::cache::tests::object;

    let directory = tempfile::tempdir().unwrap();
    let runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().display().to_string();
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 64 << 20;
    config.query.cache.disk_io_threads = Some(1);
    let store = Store::new(&config, runtime.handle().clone(), None);
    store.open().await.unwrap();
    store.ready().await;
    let data = vec![5; 4096];
    let key = StoreKey::new(&object(&data), 3, 0);
    store.inject_bytes(key, CacheValue::Bytes(ByteBuffer::from(data)));
    store.flush_bytes().await;
    let Some(CacheValue::Bytes(raw)) = store.disk(&key, 4096).await else {
        panic!("expected a deserialized disk entry");
    };
    let escaped = raw.slice(0..1);
    drop(raw);
    assert_eq!(store.disk_reads.available_permits(), 0);
    drop(escaped);
    assert_eq!(store.disk_reads.available_permits(), 1);
    let (entered, started) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let worker = runtime.spawn_blocking(move || {
        entered.send(()).unwrap();
        held.recv().unwrap();
    });
    started.await.unwrap();
    let mut load = Box::pin(store.disk(&key, 4096));
    assert!(matches!(poll!(&mut load), Poll::Pending));
    assert_eq!(store.disk_reads.available_permits(), 0);
    drop(load);
    let mut close = Box::pin(store.close());
    assert!(matches!(poll!(&mut close), Poll::Pending));
    assert!(store.closing.load(Ordering::Acquire));
    assert_eq!(store.disk_reads.available_permits(), 0);
    assert!(store.disk(&key, 4096).await.is_none());
    release.send(()).unwrap();
    worker.await.unwrap();
    close.await;
    assert!(store.disk_reads.is_closed());
    assert_eq!(store.disk_reads.available_permits(), 1);
    runtime.shutdown_background();
}

#[test]
fn stalled_flusher_bounds_maximum_byte_entries() {
    use std::sync::Barrier;
    use std::thread;

    use tokio::runtime::Builder;
    use vortex::buffer::Alignment;

    use crate::common::config::KivoConfig;
    use crate::query::cache::ReadCache;
    use crate::query::cache::tests::object;
    use crate::query::cache::verified::VerifiedBytes;

    let directory = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().display().to_string();
    config.threads.total = 9;
    config.wal.sync_concurrency = 2;
    config.query.cache.disk_io_threads = Some(2);
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 128 << 20;
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let cache = ReadCache::new(&config, runtime.handle().clone());
    runtime.block_on(async {
        cache.open().await.unwrap();
        cache.ready().await;
    });
    let limits = config.cache_limits();
    let slot = limits.disk_entry_limit + 4096;
    let key_weight = CacheKey::Stored(StoreKey::new(&object(&[0]), 3, 0)).weight();
    let len = (limits.disk_entry_limit - key_weight - VerifiedBytes::weight_for(0)) & !63;
    let inserters = 23;
    let start = Barrier::new(inserters);
    let tasks = runtime.metrics().num_alive_tasks();
    // No thread drives this current-thread runtime until the admission burst ends.
    thread::scope(|scope| {
        for id in 0..inserters {
            let cache = &cache;
            let start = &start;
            scope.spawn(move || {
                let mut bytes = vec![0; len];
                start.wait();
                for seq in 0..(3 * limits.capacity / (len * inserters) + 1) {
                    bytes[..8].copy_from_slice(&((seq * inserters + id) as u64).to_le_bytes());
                    let key = StoreKey::new(&object(&bytes), 3, 0);
                    cache.admit_verified(key, &bytes, Alignment::none());
                }
            });
        }
    });
    assert_eq!(runtime.metrics().num_alive_tasks(), tasks);
    let work = cache.sample().work;
    assert!(work.leave_events.unwrap()[0] > 0);
    assert_eq!(work.device_write_bytes, Some(0));
    assert_eq!(work.query_retained_bytes, Some(0));
    let bound = limits.capacity + limits.staging / 4 + (inserters + 1) * slot;
    assert!(work.resident_charged_bytes <= bound as u64);
    assert!(bound < config.query.cache.memory_bytes as usize);
    runtime.block_on(async {
        cache.store.tiers().unwrap().storage().wait().await;
        assert!(cache.sample().work.device_write_bytes.unwrap() > 0);
        cache.close().await;
    });
}
