//! Database-wide immutable physical columns. The state lock elects all missing
//! columns of a projection at once. Leaders publish before joining other flights.
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};

#[cfg(test)]
use arrow_array::ArrayRef;
#[cfg(test)]
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryPool;
use tokio::sync::watch;

pub(in crate::query) use super::block::{BorrowedColumn, ColumnKey, PhysicalColumn};
use super::store::{CacheKey, CacheValue, Store};
use crate::domain::error::EngineError;
use crate::query::registry::Registration;

type Flight = watch::Sender<Option<BorrowedColumn>>;

#[derive(Default)]
struct State {
    pending: HashMap<ColumnKey, Flight>,
    hints: Box<[u64]>,
    demand: Demand,
}

// A negative fingerprint prevents repeated speculative scans of an immutable
// unsupported or oversized column. Collisions affect admission only.
const BYPASS: u64 = 1 << 63;
const SCANNED: u64 = 1 << 62;
const FINGERPRINT: u64 = (1 << 48) - 1;
impl State {
    fn hint(&mut self, fingerprint: u64) -> &mut u64 {
        let start = fingerprint as usize % self.hints.len();
        let slot = (0..8)
            .map(|offset| (start + offset) % self.hints.len())
            .find(|&index| self.hints[index] == 0 || self.hints[index] & FINGERPRINT == fingerprint)
            .unwrap_or(start);
        if self.hints[slot] & FINGERPRINT != fingerprint {
            self.hints[slot] = fingerprint;
        }
        &mut self.hints[slot]
    }
}

pub(in crate::query) struct ColumnCache {
    store: Arc<Store>,
    pub entry_limit: usize,
    hash: RandomState,
    state: Mutex<State>,
}

pub(in crate::query) enum ColumnRead {
    Ready(BorrowedColumn),
    Wait(watch::Receiver<Option<BorrowedColumn>>),
    Fill(ColumnFill),
}

#[must_use]
pub(in crate::query) struct ColumnFill {
    cache: Arc<ColumnCache>,
    published: bool,
    credit: Option<usize>,
    key: ColumnKey,
}

const EXACT_TOUCHES: u64 = 6;
const COUNT_SHIFT: u32 = 48;
const EPOCH_SHIFT: u32 = 52;
const EPOCH_MASK: u64 = 0x3ff;
const COOLDOWN: usize = 64;

#[derive(Default)]
struct Demand {
    misses: usize,
    credits: usize,
    transferred: usize,
    evictions: [u64; 3],
    resume_at: usize,
}

impl Demand {
    fn release(&mut self, credit: Option<usize>, published: bool) {
        if let Some(bytes) = credit {
            self.credits -= bytes;
            if published {
                self.transferred = self.transferred.wrapping_add(bytes);
            }
        }
    }

    fn permits(
        &mut self,
        store: &Store,
        credit: usize,
        needed: usize,
        indexed: Option<usize>,
    ) -> bool {
        let events = store.promotion_evictions();
        if self.evictions != events {
            self.evictions = events;
            self.resume_at = self.misses.saturating_add(COOLDOWN);
        }
        let committed = (self.credits - credit).saturating_add(needed);
        self.misses >= self.resume_at
            && store.decoded_bytes().saturating_add(committed)
                <= store.capacity - store.capacity / 4
            && indexed.is_none_or(|bytes| bytes.saturating_add(committed) <= store.capacity)
    }
}

impl ColumnCache {
    /// Called once per unique missing key in a block, irrespective of the
    /// number of row ordinals or projection aliases. Do not wait on other fills.
    pub(in crate::query) fn exact_miss(
        self: &Arc<Self>,
        key: &ColumnKey,
        may_fill: bool,
    ) -> Result<Option<ColumnFill>, EngineError> {
        if self.entry_limit == 0 {
            return Ok(None);
        }
        let hash = (self.hash.hash_one(key) & FINGERPRINT).max(1);
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        if state.hints.is_empty() || state.pending.contains_key(key) {
            return Ok(None);
        }
        state.demand.misses = state.demand.misses.saturating_add(1);
        let epoch = (state.demand.misses / state.hints.len()) as u64 & EPOCH_MASK;
        let hint = state.hint(hash);
        if *hint & BYPASS != 0 {
            return Ok(None);
        }
        let age = epoch.wrapping_sub((*hint >> EPOCH_SHIFT) & EPOCH_MASK) & EPOCH_MASK;
        let previous = if age <= 1 {
            (*hint >> COUNT_SHIFT) & 15
        } else {
            0
        };
        let count = (previous + 1).min(15);
        *hint = (*hint & SCANNED) | hash | (count << COUNT_SHIFT) | (epoch << EPOCH_SHIFT);
        if count < EXACT_TOUCHES || !may_fill || state.pending.len() >= state.hints.len() {
            return Ok(None);
        }
        let transferred = state.demand.transferred;
        drop(state);
        let indexed = self.store.promotion_indexed_bytes();
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let indexed = indexed
            .map(|bytes| bytes.saturating_add(state.demand.transferred.wrapping_sub(transferred)));
        if state.pending.contains_key(key)
            || state.pending.len() >= state.hints.len()
            || *state.hint(hash) & BYPASS != 0
        {
            return Ok(None);
        }
        // Only an inspection credit. Conversion resizes it from encoded lengths.
        let credit = self.entry_limit.min(1 << 20);
        if !state.demand.permits(&self.store, 0, credit, indexed) {
            return Ok(None);
        }
        state.demand.credits += credit;
        state.pending.insert(key.clone(), watch::channel(None).0);
        Ok(Some(ColumnFill {
            cache: self.clone(),
            key: key.clone(),
            published: false,
            credit: Some(credit),
        }))
    }
}

impl ColumnFill {
    pub(in crate::query) fn speculative(&self) -> bool {
        self.credit.is_some()
    }

    pub(in crate::query) fn reserve_promotion(
        &mut self,
        bytes: usize,
    ) -> Result<bool, EngineError> {
        let Some(credit) = self.credit else {
            return Ok(true);
        };
        let store = &self.cache.store;
        let transferred = self
            .cache
            .state
            .lock()
            .map_err(|_| unavailable())?
            .demand
            .transferred;
        let indexed = store.promotion_indexed_bytes();
        let mut state = self.cache.state.lock().map_err(|_| unavailable())?;
        // A concurrent publication can transfer its indexed bytes out of our
        // credits between the foyer sample and this lock.
        let indexed = indexed
            .map(|bytes| bytes.saturating_add(state.demand.transferred.wrapping_sub(transferred)));
        if !state.demand.permits(store, credit, bytes, indexed) {
            return Ok(false);
        }
        state.demand.credits = state.demand.credits - credit + bytes;
        self.credit = Some(bytes);
        Ok(true)
    }

    pub(in crate::query) fn admit_column(
        &mut self,
        column: &PhysicalColumn,
    ) -> Result<bool, EngineError> {
        if !self.speculative() {
            return Ok(true);
        }
        let bytes = CacheKey::Column(Arc::new(self.key.clone()))
            .weight()
            .saturating_add(column.weight());
        if bytes > self.cache.entry_limit {
            self.cache.exclude(&self.key)?;
            return Ok(false);
        }
        self.reserve_promotion(bytes)
    }
}

impl ColumnCache {
    #[cfg(test)]
    pub(in crate::query) async fn new(capacity: usize) -> Arc<Self> {
        Self::shared(Store::memory_only(capacity).await)
    }

    pub(super) fn shared(store: Arc<Store>) -> Arc<Self> {
        let capacity = store.capacity;
        let entry_limit = store.entry_limit();
        let count = (capacity / 1024).min(8192);
        let hints = vec![0; count].into_boxed_slice();
        Arc::new(Self {
            store,
            entry_limit,
            hash: RandomState::new(),
            state: Mutex::new(State {
                hints,
                ..State::default()
            }),
        })
    }

    /// Observe a projection without acquiring pending flights. The first scan
    /// follows Vortex; a later scan may elect each phase independently.
    pub(in crate::query) fn observe(
        &self,
        keys: &[ColumnKey],
        fixed: Option<&[u8; 32]>,
    ) -> Result<bool, EngineError> {
        if self.entry_limit == 0 || self.store.tiers().is_none() {
            return Ok(false);
        }
        let missing: Vec<_> = keys
            .iter()
            .filter(|key| {
                self.store
                    .get(&CacheKey::Column(Arc::new((*key).clone())))
                    .is_none()
            })
            .collect();
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let mut admitted = true;
        for key in missing {
            if state.pending.contains_key(key) {
                continue;
            }
            let hash = (self.hash.hash_one(key) & FINGERPRINT).max(1);
            let hint = state.hint(hash);
            if *hint & BYPASS != 0 {
                admitted = false;
            } else {
                // Replacement objects have a new identity at every cut. Only
                // Base columns require a second observation before admission.
                admitted &= fixed == Some(&key.digest) || *hint & SCANNED != 0;
                *hint |= SCANNED;
            }
        }
        Ok(admitted)
    }

    pub(in crate::query) fn elect(
        self: &Arc<Self>,
        keys: &[ColumnKey],
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<Vec<ColumnRead>>, EngineError> {
        if self.entry_limit == 0 || self.store.tiers().is_none() {
            return Ok(None);
        }
        let hashes: Vec<_> = keys
            .iter()
            .map(|key| (self.hash.hash_one(key) & FINGERPRINT).max(1))
            .collect();
        let cached = keys
            .iter()
            .map(|key| self.lookup(key, pool))
            .collect::<Result<Vec<_>, _>>()?;
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let mut first = false;
        let mut missing = 0;
        for ((key, hit), hash) in keys.iter().zip(&cached).zip(hashes) {
            if hit.is_none() && !state.pending.contains_key(key) {
                let hint = state.hint(hash);
                if *hint & BYPASS != 0 {
                    return Ok(None);
                }
                first |= *hint & SCANNED == 0;
                *hint |= SCANNED;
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
                    credit: None,
                    key: key.clone(),
                }));
            }
        }
        drop(state);
        Ok(Some(result))
    }

    pub(in crate::query) fn exclude(&self, key: &ColumnKey) -> Result<(), EngineError> {
        let fingerprint = (self.hash.hash_one(key) & FINGERPRINT).max(1);
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        *state.hint(fingerprint) = fingerprint | BYPASS;
        Ok(())
    }

    pub(in crate::query) fn lookup(
        &self,
        key: &ColumnKey,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        match self.store.get(&CacheKey::Column(Arc::new(key.clone()))) {
            Some(CacheValue::Column(column)) => column.borrow(pool).map(Some),
            _ => Ok(None),
        }
    }
}

impl ColumnFill {
    pub(in crate::query) fn publish(
        mut self,
        column: PhysicalColumn,
    ) -> Result<BorrowedColumn, EngineError> {
        let column = self
            .cache
            .store
            .publish_column(CacheKey::Column(Arc::new(self.key.clone())), column)?;
        let flight = {
            let mut state = self.cache.state.lock().map_err(|_| unavailable())?;
            self.published = true;
            state.demand.release(self.credit.take(), true);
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
            state.demand.release(self.credit.take(), false);
            state.pending.remove(&self.key);
        }
    }
}

pub(in crate::query) async fn join(
    mut receiver: watch::Receiver<Option<BorrowedColumn>>,
    registration: &Registration,
) -> Result<Option<BorrowedColumn>, EngineError> {
    tokio::select! {
        biased;
        _ = registration.cancelled() => Err(registration.stop_reason()),
        result = receiver.wait_for(Option::is_some) => {
            result.ok().and_then(|value| value.clone())
                .map(|value| value.reborrow(registration.memory())).transpose()
        },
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
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let registration = crate::query::tests::registration();
        let charge = datafusion::execution::memory_pool::MemoryConsumer::new("test fill")
            .register(registration.memory());
        let mut column = PhysicalColumn::new(registration.memory(), &charge);
        assert!(column.append(&values, cache.store.entry_limit()).unwrap());
        column
    }

    #[tokio::test]
    async fn changing_hot_set_keeps_demand_in_the_immutable_generation() {
        let cache = ColumnCache::new(32 << 20).await;
        let mut request = key("x");
        for generation in 1..=3 {
            request.digest[0] = generation;
            for touch in 1..=EXACT_TOUCHES {
                let owner = cache.exact_miss(&request, true).unwrap();
                assert_eq!(owner.is_some(), touch == EXACT_TOUCHES);
                if let Some(mut owner) = owner {
                    let value = column(&cache);
                    assert!(owner.admit_column(&value).unwrap());
                    drop(owner.publish(value).unwrap());
                }
            }
            let registration = crate::query::tests::registration();
            assert!(
                cache
                    .lookup(&request, registration.memory())
                    .unwrap()
                    .is_some()
            );
            for block in 1..=128 {
                let cold = ColumnKey {
                    block,
                    ..request.clone()
                };
                assert!(cache.exact_miss(&cold, true).unwrap().is_none());
            }
        }
        assert_eq!(cache.state.lock().unwrap().demand.credits, 0);
    }

    #[tokio::test]
    async fn exact_promotion_shares_flight_and_credits_follow_the_last_lease() {
        let cache = ColumnCache::new(32 << 20).await;
        let request = key("x");
        let mut owner = None;
        for _ in 0..16 {
            owner = cache.exact_miss(&request, true).unwrap();
            if owner.is_some() {
                break;
            }
        }
        let mut owner = owner.expect("repeat demand elects a leader");
        assert!(cache.exact_miss(&request, true).unwrap().is_none());
        assert!(!owner.reserve_promotion(cache.store.capacity).unwrap());
        let registration = crate::query::tests::registration();
        let reads = cache
            .elect(std::slice::from_ref(&request), registration.memory())
            .unwrap()
            .unwrap();
        let ColumnRead::Wait(waiter) = reads.into_iter().next().unwrap() else {
            panic!("analytical reader must join the exact flight");
        };
        drop(owner);
        assert!(join(waiter, &registration).await.unwrap().is_none());
        assert_eq!(cache.state.lock().unwrap().demand.credits, 0);
        let mut owner = cache.exact_miss(&request, true).unwrap().unwrap();
        let value = column(&cache);
        let weight = value.weight();
        assert!(owner.admit_column(&value).unwrap());
        let lease = owner.publish(value).unwrap();
        assert_eq!(cache.state.lock().unwrap().demand.credits, 0);
        let stored = CacheKey::Column(Arc::new(request));
        cache.store.tiers().unwrap().remove(&stored);
        assert!(cache.store.get(&stored).is_none());
        assert_eq!(cache.store.decoded_bytes(), weight);
        drop(lease);
        assert_eq!(cache.store.decoded_bytes(), 0);
    }

    #[tokio::test]
    async fn observation_never_elects_and_hint_churn_is_bounded() {
        let cache = ColumnCache::new(16 << 20).await;
        for block in 0..10_000 {
            let mut key = key("x");
            key.block = block;
            assert!(!cache.observe(std::slice::from_ref(&key), None).unwrap());
            assert!(cache.state.lock().unwrap().pending.is_empty());
            assert!(cache.observe(std::slice::from_ref(&key), None).unwrap());
            let elected = cache
                .elect(
                    std::slice::from_ref(&key),
                    crate::query::tests::registration().memory(),
                )
                .unwrap()
                .unwrap();
            assert!(matches!(elected[0], ColumnRead::Fill(_)));
            drop(elected);
        }
        let state = cache.state.lock().unwrap();
        assert_eq!(state.hints.len(), 8192);
        assert!(state.pending.is_empty());
    }

    #[tokio::test]
    async fn overlapping_projections_elect_each_column_once() {
        let cache = ColumnCache::new(16 << 20).await;
        let keys = [key("a"), key("b"), key("c")];
        assert!(
            cache
                .elect(&keys, crate::query::tests::registration().memory())
                .unwrap()
                .is_none()
        );
        let ready = Arc::new(Barrier::new(4));
        let mut readers = Vec::new();
        let decoded = Arc::new([const { AtomicUsize::new(0) }; 3]);
        for id in 0..4 {
            let (ready, cache, keys, decoded) =
                (ready.clone(), cache.clone(), keys.clone(), decoded.clone());
            readers.push(tokio::spawn(async move {
                let start = id % 2;
                let election = cache
                    .elect(
                        &keys[start..start + 2],
                        crate::query::tests::registration().memory(),
                    )
                    .unwrap()
                    .unwrap();
                ready.wait().await;
                let mut waits = Vec::new();
                for (i, read) in election.into_iter().enumerate() {
                    match read {
                        ColumnRead::Fill(owner) => {
                            decoded[start + i].fetch_add(1, Ordering::Relaxed);
                            drop(owner.publish(column(&cache)).unwrap());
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
                .elect(&keys, crate::query::tests::registration().memory())
                .unwrap()
                .unwrap()
                .iter()
                .all(|read| matches!(read, ColumnRead::Ready(_)))
        );
    }

    #[tokio::test]
    async fn abandoned_multi_column_fill_wakes_waiters_and_can_be_re_elected() {
        let cache = ColumnCache::new(8 << 20).await;
        let keys = [key("x")];
        assert!(
            ColumnCache::new(0)
                .await
                .elect(&keys, crate::query::tests::registration().memory())
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .elect(&keys, crate::query::tests::registration().memory())
                .unwrap()
                .is_none()
        );
        let leader = cache
            .elect(&keys, crate::query::tests::registration().memory())
            .unwrap()
            .unwrap();
        let ColumnRead::Wait(wait) = cache
            .elect(&keys, crate::query::tests::registration().memory())
            .unwrap()
            .unwrap()
            .pop()
            .unwrap()
        else {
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
            &cache
                .elect(&keys, crate::query::tests::registration().memory())
                .unwrap()
                .unwrap()[0],
            ColumnRead::Fill(_)
        ));
    }
}

#[cfg(test)]
#[tokio::test]
async fn over_limit_column_never_allocates_or_repeats_its_fill() {
    use arrow_array::StringArray;
    let cache = ColumnCache::new(8 << 20).await;
    let registration = crate::query::tests::registration();
    let charge = datafusion::execution::memory_pool::MemoryConsumer::new("oversized")
        .register(registration.memory());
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
    let mut column = PhysicalColumn::new(registration.memory(), &charge);
    let array: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(cache.entry_limit)]));
    assert!(!column.append(&array, cache.store.entry_limit()).unwrap());
    assert_eq!(charge.size(), 0);
    assert_eq!(cache.store.backing.live(), 0);
    cache.exclude(&key).unwrap();
    for _ in 0..4 {
        assert!(
            cache
                .elect(
                    std::slice::from_ref(&key),
                    crate::query::tests::registration().memory()
                )
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[tokio::test]
    async fn replacement_admission_preserves_base_scan_resistance() {
        let cache = ColumnCache::new(16 << 20).await;
        let base = ColumnKey {
            nested: vec![],
            digest: [1; 32],
            length: 40,
            schema: [2; 32],
            block: 0,
            field: 1,
            path: vec![],
            target: arrow_schema::DataType::Int64,
        };
        let dense = ColumnKey {
            digest: [3; 32],
            field: 2,
            ..base.clone()
        };
        assert!(
            !cache
                .observe(std::slice::from_ref(&base), Some(&dense.digest))
                .unwrap()
        );
        assert!(
            cache
                .observe(&[base, dense.clone()], Some(&dense.digest))
                .unwrap()
        );
        let next = ColumnKey {
            digest: [4; 32],
            ..dense
        };
        assert!(
            cache
                .observe(std::slice::from_ref(&next), Some(&next.digest))
                .unwrap()
        );
        cache.exclude(&next).unwrap();
        assert!(
            !cache
                .observe(std::slice::from_ref(&next), Some(&next.digest))
                .unwrap()
        );
    }
}
