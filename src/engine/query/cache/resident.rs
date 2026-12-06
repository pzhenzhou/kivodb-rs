//! One weighted eviction policy for immutable read data. A permit can survive
//! index eviction when a caller pins the backing allocation.
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::block::{ColumnKey, PhysicalColumn};
use super::entry::{CacheValue, StoreKey};
use super::tail_block::{SealedTailBlock, TailBlockKey, TailField};

#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::query) enum Key {
    Column(Arc<ColumnKey>),
    Metadata(StoreKey),
    Tail(TailBlockKey),
    TailPath(TailBlockKey, TailField),
}

#[derive(Clone)]
pub(in crate::query) enum Value {
    Column(Arc<PhysicalColumn>),
    Metadata(CacheValue),
    Tail(Arc<SealedTailBlock>),
}

struct Entry {
    value: Value,
    weight: usize,
    frequency: u8,
    _header: Option<OwnedSemaphorePermit>,
}

#[derive(Default)]
struct Queues {
    entries: HashMap<Key, Entry>,
    small: VecDeque<Key>,
    main: VecDeque<Key>,
    ghost: VecDeque<(u64, usize)>,
    history: std::collections::HashSet<u64>,
    ghost_bytes: usize,
    small_bytes: usize,
}

/// Weighted S3-FIFO. The ghost retains fingerprints, never data or source keys.
pub(in crate::query) struct ResidentCache {
    queues: Mutex<Queues>,
    hash: RandomState,
    permits: Arc<Semaphore>,
    pub(in crate::query) capacity: usize,
}

impl ResidentCache {
    pub(in crate::query) fn new(capacity: usize) -> Arc<Self> {
        let capacity = capacity.min(Semaphore::MAX_PERMITS);
        Arc::new(Self {
            queues: Mutex::default(),
            hash: RandomState::new(),
            permits: Arc::new(Semaphore::new(capacity)),
            capacity,
        })
    }

    pub(in crate::query) fn block_limit(&self) -> usize {
        (self.capacity / 8).min(u32::MAX as usize)
    }

    pub(in crate::query) fn get(&self, key: &Key) -> Option<Value> {
        let mut q = self.queues.lock().ok()?;
        let entry = q.entries.get_mut(key)?;
        entry.frequency = (entry.frequency + 1).min(3);
        Some(entry.value.clone())
    }

    pub(in crate::query) fn claim(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let n = u32::try_from(bytes).ok()?;
        if bytes > self.capacity {
            return None;
        }
        loop {
            if let Ok(permit) = self.permits.clone().try_acquire_many_owned(n) {
                return Some(permit);
            }
            let victim = self.evict()?;
            drop(victim);
        }
    }

    fn evict(&self) -> Option<Entry> {
        let mut q = self.queues.lock().ok()?;
        loop {
            if !q.small.is_empty() && (q.small_bytes > self.capacity / 10 || q.main.is_empty()) {
                let key = q.small.pop_front()?;
                let entry = q.entries.get_mut(&key)?;
                let weight = entry.weight;
                let promote = entry.frequency > 0;
                entry.frequency = 0;
                q.small_bytes -= weight;
                if promote {
                    q.main.push_back(key);
                    continue;
                }
                let hash = self.hash.hash_one(&key);
                if q.history.insert(hash) {
                    q.ghost_bytes += weight;
                    q.ghost.push_back((hash, weight));
                }
                while q.ghost_bytes > self.capacity
                    || q.ghost.len() > (self.capacity / 4096).min(8192)
                {
                    let (old, weight) = q.ghost.pop_front()?;
                    q.history.remove(&old);
                    q.ghost_bytes -= weight;
                }
                return q.entries.remove(&key);
            }
            let key = q.main.pop_front()?;
            let entry = q.entries.get_mut(&key)?;
            if entry.frequency == 0 {
                return q.entries.remove(&key);
            }
            entry.frequency -= 1;
            q.main.push_back(key);
        }
    }

    pub(in crate::query) fn insert(
        &self,
        key: Key,
        value: Value,
        weight: usize,
        header: Option<OwnedSemaphorePermit>,
    ) {
        let Ok(mut q) = self.queues.lock() else {
            return;
        };
        if q.entries.contains_key(&key) {
            return;
        }
        if q.history.contains(&self.hash.hash_one(&key)) {
            q.main.push_back(key.clone());
        } else {
            q.small_bytes += weight;
            q.small.push_back(key.clone());
        }
        q.entries.insert(
            key,
            Entry {
                value,
                weight,
                frequency: 0,
                _header: header,
            },
        );
    }

    pub(in crate::query) fn remove(&self, key: &Key) {
        let Ok(mut q) = self.queues.lock() else {
            return;
        };
        let Some(retired) = q.entries.remove(key) else {
            return;
        };
        if let Some(index) = q.small.iter().position(|k| k == key) {
            q.small.remove(index);
            q.small_bytes -= retired.weight;
        } else if let Some(index) = q.main.iter().position(|k| k == key) {
            q.main.remove(index);
        }
        drop(q);
        drop(retired);
    }

    pub(in crate::query) fn retire(&self, mut stale: impl FnMut(&Key) -> bool) {
        let Ok(mut q) = self.queues.lock() else {
            return;
        };
        let removed: std::collections::HashSet<_> =
            q.entries.keys().filter(|k| stale(k)).cloned().collect();
        let mut retired = Vec::with_capacity(removed.len());
        q.small.retain(|k| !removed.contains(k));
        q.main.retain(|k| !removed.contains(k));
        for key in removed {
            if let Some(entry) = q.entries.remove(&key) {
                retired.push(entry);
            }
        }
        q.small_bytes = q
            .small
            .iter()
            .filter_map(|k| q.entries.get(k))
            .map(|e| e.weight)
            .sum();
        drop(q);
        drop(retired);
    }

    #[cfg(test)]
    pub(in crate::query) fn clear(&self) {
        let retired = std::mem::take(&mut *self.queues.lock().unwrap());
        drop(retired);
    }

    #[cfg(test)]
    pub(in crate::query) fn usage(&self) -> usize {
        self.capacity - self.permits.available_permits()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::analytics::{ObjectKind, ObjectRef};

    #[test]
    fn weighted_burst_retains_hot_set_and_releases_evicted_bytes() {
        const UNIT: usize = 4096;
        let manager = ResidentCache::new(100 * UNIT);
        let obj = ObjectRef::new(
            "rust-analytics-1/cache/m9".into(),
            "v1".into(),
            1,
            [0; 32],
            ObjectKind::Data,
        )
        .unwrap();
        let key = |i| Key::Metadata(StoreKey::new(&obj, 1, i));
        let add = |i: u32, weight: usize| {
            let permit = manager.claim(weight).unwrap();
            manager.insert(
                key(i),
                Value::Metadata(CacheValue::Visible {
                    selection: Arc::default(),
                    bytes: weight,
                }),
                weight,
                Some(permit),
            );
        };
        // Thirty-five blocks take 70% of the byte budget. Cold blocks vary in size.
        for i in 0..35 {
            add(i, 2 * UNIT);
            assert!(manager.get(&key(i)).is_some());
        }
        for i in 0..150 {
            add(35 + i, if i % 2 == 0 { UNIT } else { 3 * UNIT });
        }
        let retained = (0..35).filter(|&i| manager.get(&key(i)).is_some()).count();
        assert!(retained * 10 >= 35 * 9, "{retained}/35");
        assert!(manager.usage() <= 100 * UNIT);
        manager.clear();
        assert_eq!(manager.usage(), 0);
    }
}
