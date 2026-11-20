//! Deterministic faults at the foyer boundary, without changing origin storage.
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex, mpsc};

use foyer::{Code, Load};
use tokio::sync::Semaphore;
use vortex::buffer::ByteBuffer;

use super::{CacheValue, Store, StoreKey};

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
            && let CacheValue::Bytes(bytes) = value
        {
            sender
                .send(Admission {
                    key,
                    bytes: bytes.clone(),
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
                key.encode(&mut needle).unwrap();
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
            cache.storage().load(&key).await.unwrap(),
            Load::Miss
        ));
        assert!(cache.statistics().disk_read_bytes() > before);
        let after = cache.statistics().disk_read_bytes();
        assert!(matches!(
            cache.storage().load(&key).await.unwrap(),
            Load::Miss
        ));
        assert_eq!(
            cache.statistics().disk_read_bytes(),
            after,
            "foyer removed the invalid entry"
        );
    }
}
