//! Database-wide immutable physical columns. The state lock elects all missing
//! columns of a projection at once. Leaders publish before joining other flights.
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, make_array};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::memory::pins::BufferPins;
use crate::query::registry::Registration;
use crate::storage;
use crate::storage::analytics::ObjectRef;

#[derive(Clone, Eq, PartialEq)]
pub(in crate::query) struct ColumnKey {
    pub object: Arc<ObjectRef>,
    pub field: String,
    pub path: Vec<String>,
    pub physical: DataType,
    pub target: DataType,
}

impl ColumnKey {
    fn resident_bytes(&self) -> usize {
        // Both the FIFO and hash table retain a key. Include their buckets,
        // owned strings, object identity and conversion descriptors.
        let names = self.field.capacity()
            + self.path.capacity() * size_of::<String>()
            + self.path.iter().map(String::capacity).sum::<usize>();
        2 * (size_of::<ColumnKey>() + names + 64)
            + self.object.key().len()
            + self.object.version().len()
            + self.physical.size()
            + self.target.size()
            + size_of::<PhysicalColumn>()
    }
}
impl Hash for ColumnKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.object.digest().hash(state);
        self.field.hash(state);
        self.path.hash(state);
        self.physical.hash(state);
        self.target.hash(state);
    }
}

struct Part {
    start: usize,
    array: ArrayRef,
    pins: Vec<BufferPins>,
}

#[derive(Default)]
pub(in crate::query) struct PhysicalColumn {
    _residency: Option<OwnedSemaphorePermit>,
    parts: Vec<Part>,
    rows: usize,
    bytes: usize,
}

impl PhysicalColumn {
    pub(in crate::query) fn for_key(key: &ColumnKey) -> Self {
        Self {
            bytes: key.resident_bytes(),
            ..Self::default()
        }
    }

    /// Own each backing separately. Vortex can return a small view of an
    /// external allocation whose capacity Arrow cannot report.
    pub(in crate::query) fn append(
        &mut self,
        array: &ArrayRef,
        cache: &ColumnCache,
        staging: &MemoryReservation,
    ) -> Result<bool, EngineError> {
        let mut pins = Vec::new();
        let data = array.to_data();
        // Scalar columns have only values, optional offsets and a validity bitmap.
        // Arrow copies in 64-byte allocation units. Reject before allocating.
        let buffers = data
            .buffers()
            .iter()
            .chain(data.nulls().map(|nulls| nulls.inner().inner()));
        let copy_bytes = buffers.fold(0usize, |sum, buf| {
            sum.saturating_add(buf.len().next_multiple_of(64) + size_of::<BufferPins>())
        });
        let metadata = 2 * size_of::<Part>()
            + array
                .get_array_memory_size()
                .saturating_sub(array.get_buffer_memory_size());
        let charge = copy_bytes.saturating_add(metadata);
        if self.bytes.saturating_add(charge) > cache.entry_limit {
            return Ok(false);
        }
        staging
            .try_grow(charge)
            .map_err(crate::query::error::from_datafusion)?;
        let Some(mut resident) = cache.claim(charge)? else {
            return Err(EngineError::ResourceExhausted {
                resource: "decoded residency",
            });
        };
        let mut retained = metadata;
        let data = storage::copy_data(data, |capacity| {
            retained += capacity + size_of::<BufferPins>();
            pins.push(BufferPins::default());
        })
        .map_err(failure::corrupt)?;
        if retained > charge {
            return Err(failure::corrupt("Arrow copy exceeded reserved capacity"));
        }
        drop(resident.split(charge - retained));
        if let Some(permit) = &mut self._residency {
            permit.merge(resident);
        } else {
            self._residency = Some(resident);
        }
        staging.shrink(charge - retained);
        self.bytes += retained;
        self.parts.push(Part {
            start: self.rows,
            array: make_array(data),
            pins,
        });
        self.rows += array.len();
        Ok(true)
    }

    pub(in crate::query) fn rows(&self) -> usize {
        self.rows
    }

    pub(in crate::query) fn pin_part(
        &self,
        index: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<ArrayRef> {
        let part = &self.parts[index];
        let mut pins = part.pins.iter();
        storage::pin_data(part.array.to_data(), &mut |buffer| {
            pins.next()
                .expect("one pin per backing")
                .acquire(buffer, pool)
        })
        .ok()
        .map(make_array)
    }

    pub(in crate::query) fn locate(&self, pos: usize) -> (usize, usize, usize) {
        let index = self.parts.partition_point(|part| part.start <= pos) - 1;
        let part = &self.parts[index];
        (index, pos - part.start, part.start + part.array.len())
    }
}

type Flight = watch::Sender<Option<Arc<PhysicalColumn>>>;

#[derive(Default)]
struct State {
    resident: HashMap<ColumnKey, Arc<PhysicalColumn>>,
    order: VecDeque<ColumnKey>,
    pending: HashMap<ColumnKey, Flight>,
    bytes: usize,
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
    budget: Arc<Semaphore>,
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
    pub(in crate::query) fn new(capacity: usize) -> Arc<Self> {
        let hints = vec![0; (capacity / 1024).min(8192)].into_boxed_slice();
        Arc::new(Self {
            budget: Arc::new(Semaphore::new(capacity - size_of_val(hints.as_ref()))),
            entry_limit: (capacity / 8).min(16 << 20),
            hash: RandomState::new(),
            state: Mutex::new(State {
                hints,
                ..State::default()
            }),
        })
    }

    pub(in crate::query) fn elect(
        self: &Arc<Self>,
        keys: &[ColumnKey],
    ) -> Result<Option<Vec<ColumnRead>>, EngineError> {
        if self.entry_limit == 0 {
            return Ok(None);
        }
        let hashes: Vec<_> = keys
            .iter()
            .map(|key| (self.hash.hash_one(key) & !BYPASS).max(1))
            .collect();
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let mut first = false;
        let mut missing = 0;
        for (key, hash) in keys.iter().zip(hashes) {
            if !state.resident.contains_key(key) && !state.pending.contains_key(key) {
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
        for key in keys {
            if let Some(column) = state.resident.get(key) {
                result.push(ColumnRead::Ready(column.clone()));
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
        let claim = || {
            self.budget
                .clone()
                .try_acquire_many_owned(bytes as u32)
                .ok()
        };
        if let Some(permit) = claim() {
            return Ok(Some(permit));
        }
        let mut evicted = Vec::new();
        {
            let mut state = self.state.lock().map_err(|_| unavailable())?;
            let mut needed = bytes.saturating_sub(self.budget.available_permits());
            while needed != 0 {
                let Some(key) = state.order.pop_front() else {
                    break;
                };
                let column = state.resident.remove(&key).expect("resident eviction key");
                state.bytes -= column.bytes;
                needed = needed.saturating_sub(column.bytes);
                evicted.push(column);
            }
        }
        drop(evicted);
        Ok(claim())
    }
}

impl ColumnFill {
    pub(in crate::query) fn publish(
        mut self,
        mut column: PhysicalColumn,
    ) -> Result<Arc<PhysicalColumn>, EngineError> {
        let header = self.reservation.take().expect("elected fill owns its key");
        if let Some(permit) = &mut column._residency {
            permit.merge(header);
        } else {
            column._residency = Some(header);
        }
        let column = Arc::new(column);
        let flight = {
            let mut state = self.cache.state.lock().map_err(|_| unavailable())?;
            self.published = true;
            state.bytes += column.bytes;
            state.order.push_back(self.key.clone());
            state.resident.insert(self.key.clone(), column.clone());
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
    use crate::storage::analytics::ObjectKind;
    fn key(field: &str) -> ColumnKey {
        ColumnKey {
            object: Arc::new(
                ObjectRef::new(
                    "rust-analytics-1/checkpoint/cache/columns".into(),
                    "version".into(),
                    1,
                    [2; 32],
                    ObjectKind::Data,
                )
                .unwrap(),
            ),
            field: field.into(),
            path: Vec::new(),
            physical: DataType::Int32,
            target: DataType::Int32,
        }
    }
    fn column(cache: &ColumnCache) -> PhysicalColumn {
        let mut column = PhysicalColumn::default();
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let registration = crate::query::tests::registration();
        let charge = datafusion::execution::memory_pool::MemoryConsumer::new("test fill")
            .register(registration.memory());
        assert!(column.append(&values, cache, &charge).unwrap());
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
        object: Arc::new(
            ObjectRef::new(
                "rust-analytics-1/checkpoint/cache/oversized".into(),
                "v1".into(),
                1,
                [0; 32],
                crate::storage::analytics::ObjectKind::Data,
            )
            .unwrap(),
        ),
        field: "a".into(),
        path: Vec::new(),
        physical: DataType::Utf8,
        target: DataType::Utf8,
    };
    let mut column = PhysicalColumn::for_key(&key);
    let array: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(cache.entry_limit)]));
    assert!(!column.append(&array, &cache, &charge).unwrap());
    assert_eq!(charge.size(), 0);
    assert!(cache.claim(usable).unwrap().is_some());
    cache.exclude(&key).unwrap();
    for _ in 0..4 {
        assert!(cache.elect(std::slice::from_ref(&key)).unwrap().is_none());
    }
}
