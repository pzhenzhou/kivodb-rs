//! Database-wide immutable physical columns. The state lock elects all missing
//! columns of a projection at once. Leaders publish before joining other flights.
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};

#[cfg(test)]
use arrow_array::ArrayRef;
#[cfg(test)]
use arrow_schema::DataType;
use tokio::sync::{OwnedSemaphorePermit, watch};

pub(in crate::query) use super::block::{ColumnKey, PhysicalColumn};
use super::resident::{Key, ResidentCache, Value};
use crate::domain::error::EngineError;
use crate::query::registry::Registration;

type Flight = watch::Sender<Option<Arc<PhysicalColumn>>>;

#[derive(Default)]
struct State {
    pending: HashMap<ColumnKey, Flight>,
    hints: Box<[u64]>,
}

// A negative fingerprint prevents repeated speculative scans of an immutable
// unsupported or oversized column. Collisions affect admission only.
const BYPASS: u64 = 1 << 63;
impl State {
    fn hint(&mut self, fingerprint: u64) -> &mut u64 {
        let start = fingerprint as usize % self.hints.len();
        let slot = (0..8)
            .map(|offset| (start + offset) % self.hints.len())
            .find(|&index| self.hints[index] == 0 || self.hints[index] & !BYPASS == fingerprint)
            .unwrap_or(start);
        &mut self.hints[slot]
    }
}

pub(in crate::query) struct ColumnCache {
    resident: Arc<ResidentCache>,
    _hint_space: Option<OwnedSemaphorePermit>,
    pub entry_limit: usize,
    hash: RandomState,
    state: Mutex<State>,
}

pub(in crate::query) enum ColumnRead {
    Ready(Arc<PhysicalColumn>),
    Wait(watch::Receiver<Option<Arc<PhysicalColumn>>>),
    Fill(ColumnFill),
}

#[must_use]
pub(in crate::query) struct ColumnFill {
    cache: Arc<ColumnCache>,
    published: bool,
    reservation: Option<OwnedSemaphorePermit>,
    key: ColumnKey,
}

impl ColumnCache {
    #[cfg(test)]
    pub(in crate::query) fn new(capacity: usize) -> Arc<Self> {
        Self::shared(ResidentCache::new(capacity))
    }

    pub(super) fn shared(resident: Arc<ResidentCache>) -> Arc<Self> {
        let capacity = resident.capacity;
        let entry_limit = resident.block_limit();
        let count = (capacity / 1024).min(8192);
        let hint_space = resident.claim(count * size_of::<u64>());
        let hints = vec![0; count].into_boxed_slice();
        Arc::new(Self {
            resident,
            _hint_space: hint_space,
            entry_limit,
            hash: RandomState::new(),
            state: Mutex::new(State {
                hints,
                ..State::default()
            }),
        })
    }

    pub(in crate::query) fn append(
        &self,
        column: &mut PhysicalColumn,
        array: &arrow_array::ArrayRef,
        staging: &datafusion::execution::memory_pool::MemoryReservation,
    ) -> Result<bool, EngineError> {
        column.append(array, self.entry_limit, |n| self.resident.claim(n), staging)
    }

    pub(in crate::query) fn elect(
        self: &Arc<Self>,
        keys: &[ColumnKey],
    ) -> Result<Option<Vec<ColumnRead>>, EngineError> {
        if self.entry_limit == 0
            || self
                ._hint_space
                .as_ref()
                .is_none_or(|p| p.num_permits() == 0)
        {
            return Ok(None);
        }
        let hashes: Vec<_> = keys
            .iter()
            .map(|key| (self.hash.hash_one(key) & !BYPASS).max(1))
            .collect();
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let cached: Vec<_> = keys.iter().map(|key| self.lookup(key)).collect();
        let mut first = false;
        let mut missing = 0;
        for ((key, hit), hash) in keys.iter().zip(&cached).zip(hashes) {
            if hit.is_none() && !state.pending.contains_key(key) {
                let hint = state.hint(hash);
                if *hint == (hash | BYPASS) {
                    return Ok(None);
                }
                first |= *hint != hash;
                *hint = hash;
                missing += 1;
            }
        }
        if first || state.pending.len() + missing > state.hints.len() {
            return Ok(None);
        }
        let mut result = Vec::with_capacity(keys.len());
        // Clone hits before eviction. No reader waits until it publishes all of its own keys.
        for (key, hit) in keys.iter().zip(cached) {
            if let Some(column) = hit {
                result.push(ColumnRead::Ready(column));
            } else if let Some(flight) = state.pending.get(key) {
                result.push(ColumnRead::Wait(flight.subscribe()));
            } else {
                state.pending.insert(key.clone(), watch::channel(None).0);
                result.push(ColumnRead::Fill(ColumnFill {
                    cache: self.clone(),
                    published: false,
                    reservation: None,
                    key: key.clone(),
                }));
            }
        }
        drop(state);
        for read in &mut result {
            if let ColumnRead::Fill(fill) = read {
                let bytes = fill.key.resident_bytes();
                if bytes > self.entry_limit {
                    return Ok(None);
                }
                let Some(permit) = self.claim(bytes)? else {
                    return Ok(None);
                };
                fill.reservation = Some(permit);
            }
        }
        Ok(Some(result))
    }

    pub(in crate::query) fn exclude(&self, key: &ColumnKey) -> Result<(), EngineError> {
        let fingerprint = (self.hash.hash_one(key) & !BYPASS).max(1);
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        *state.hint(fingerprint) = fingerprint | BYPASS;
        Ok(())
    }

    /// Evict only the space needed by this chunk. Active readers can still
    /// own evicted columns. An unfunded fill immediately takes the ordinary path.
    fn claim(&self, bytes: usize) -> Result<Option<OwnedSemaphorePermit>, EngineError> {
        Ok(self.resident.claim(bytes))
    }

    pub(in crate::query) fn lookup(&self, key: &ColumnKey) -> Option<Arc<PhysicalColumn>> {
        match self.resident.get(&Key::Column(Arc::new(key.clone())))? {
            Value::Column(column) => Some(column),
            _ => None,
        }
    }
}

impl ColumnFill {
    pub(in crate::query) fn publish(
        mut self,
        mut column: PhysicalColumn,
    ) -> Result<Arc<PhysicalColumn>, EngineError> {
        let header = self.reservation.take().ok_or_else(unavailable)?;
        column.hold_key(header);
        let column = Arc::new(column);
        let flight = {
            let mut state = self.cache.state.lock().map_err(|_| unavailable())?;
            self.published = true;
            self.cache.resident.insert(
                Key::Column(Arc::new(self.key.clone())),
                Value::Column(column.clone()),
                column.weight(),
                None,
            );
            state.pending.remove(&self.key)
        };
        if let Some(flight) = flight {
            flight.send_replace(Some(column.clone()));
        }
        Ok(column)
    }
}

impl Drop for ColumnFill {
    fn drop(&mut self) {
        if !self.published
            && let Ok(mut state) = self.cache.state.lock()
        {
            state.pending.remove(&self.key);
        }
    }
}

pub(in crate::query) async fn join(
    mut receiver: watch::Receiver<Option<Arc<PhysicalColumn>>>,
    registration: &Registration,
) -> Result<Option<Arc<PhysicalColumn>>, EngineError> {
    tokio::select! {
        biased;
        _ = registration.cancelled() => Err(registration.stop_reason()),
        result = receiver.wait_for(Option::is_some) => Ok(result.ok().and_then(|value|value.clone())),
    }
}

fn unavailable() -> EngineError {
    EngineError::ComponentFailed {
        component: "decoded column cache",
        reason: "cache state unavailable".into(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::Int32Array;
    use tokio::sync::Barrier;

    use super::*;
    fn key(field: &str) -> ColumnKey {
        ColumnKey {
            digest: [2; 32],
            length: 1,
            schema: [1; 32],
            block: 0,
            field: u64::from(field.as_bytes()[0]),
            nested: Vec::new(),
            path: Vec::new(),
            target: DataType::Int32,
        }
    }
    fn column(cache: &ColumnCache) -> PhysicalColumn {
        let mut column = PhysicalColumn::default();
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let registration = crate::query::tests::registration();
        let charge = datafusion::execution::memory_pool::MemoryConsumer::new("test fill")
            .register(registration.memory());
        assert!(cache.append(&mut column, &values, &charge).unwrap());
        column
    }

    #[tokio::test]
    async fn overlapping_projections_elect_each_column_once() {
        let cache = ColumnCache::new(16 << 20);
        let keys = [key("a"), key("b"), key("c")];
        assert!(cache.elect(&keys).unwrap().is_none());
        let ready = Arc::new(Barrier::new(4));
        let mut readers = Vec::new();
        let decoded = Arc::new([const { AtomicUsize::new(0) }; 3]);
        for id in 0..4 {
            let (ready, cache, keys, decoded) =
                (ready.clone(), cache.clone(), keys.clone(), decoded.clone());
            readers.push(tokio::spawn(async move {
                let start = id % 2;
                let election = cache.elect(&keys[start..start + 2]).unwrap().unwrap();
                ready.wait().await;
                let mut waits = Vec::new();
                for (i, read) in election.into_iter().enumerate() {
                    match read {
                        ColumnRead::Fill(owner) => {
                            decoded[start + i].fetch_add(1, Ordering::Relaxed);
                            owner.publish(column(&cache)).unwrap();
                        }
                        ColumnRead::Wait(wait) => waits.push(wait),
                        ColumnRead::Ready(_) => panic!("publication before barrier"),
                    }
                }
                let registration = crate::query::tests::registration();
                for wait in waits {
                    assert_eq!(join(wait, &registration).await.unwrap().unwrap().rows(), 3);
                }
            }));
        }
        for reader in readers {
            reader.await.unwrap();
        }
        assert!(decoded.iter().all(|n| n.load(Ordering::Relaxed) == 1));
        assert!(
            cache
                .elect(&keys)
                .unwrap()
                .unwrap()
                .iter()
                .all(|read| matches!(read, ColumnRead::Ready(_)))
        );
    }

    #[tokio::test]
    async fn abandoned_multi_column_fill_wakes_waiters_and_can_be_re_elected() {
        let cache = ColumnCache::new(8 << 20);
        let keys = [key("x")];
        assert!(ColumnCache::new(0).elect(&keys).unwrap().is_none());
        assert!(cache.elect(&keys).unwrap().is_none());
        let leader = cache.elect(&keys).unwrap().unwrap();
        let ColumnRead::Wait(wait) = cache.elect(&keys).unwrap().unwrap().pop().unwrap() else {
            panic!()
        };
        drop(leader);
        assert!(
            join(wait, &crate::query::tests::registration())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            &cache.elect(&keys).unwrap().unwrap()[0],
            ColumnRead::Fill(_)
        ));
    }
}

#[cfg(test)]
#[test]
fn over_limit_column_never_allocates_or_repeats_its_fill() {
    use arrow_array::StringArray;
    let cache = ColumnCache::new(8 << 20);
    let registration = crate::query::tests::registration();
    let charge = datafusion::execution::memory_pool::MemoryConsumer::new("oversized")
        .register(registration.memory());
    let usable = (8 << 20) - 8192 * size_of::<u64>();
    let key = ColumnKey {
        digest: [0; 32],
        length: 1,
        schema: [1; 32],
        block: 0,
        field: 1,
        nested: Vec::new(),
        path: Vec::new(),
        target: DataType::Utf8,
    };
    let mut column = PhysicalColumn::for_key(&key);
    let array: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(cache.entry_limit)]));
    assert!(!cache.append(&mut column, &array, &charge).unwrap());
    assert_eq!(charge.size(), 0);
    assert!(cache.claim(usable).unwrap().is_some());
    cache.exclude(&key).unwrap();
    for _ in 0..4 {
        assert!(cache.elect(std::slice::from_ref(&key)).unwrap().is_none());
    }
}
