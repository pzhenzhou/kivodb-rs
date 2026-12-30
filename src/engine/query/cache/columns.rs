//! Single-flight construction of immutable physical columns. Foyer owns residency.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[cfg(test)]
use arrow_array::ArrayRef;
#[cfg(test)]
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use tokio::sync::watch;

pub(in crate::query) use super::block::{BorrowedColumn, ColumnKey, PhysicalColumn, SparseKey};
use super::store::{CacheKey, Store};
use crate::domain::error::EngineError;
use crate::query::registry::Registration;

type Flight = watch::Sender<Option<BorrowedColumn>>;

#[derive(Default)]
struct State {
    pending: HashMap<Arc<ColumnKey>, Flight>,
}

impl State {
    fn remove(&mut self, key: &ColumnKey) -> Option<Flight> {
        let flight = self.pending.remove(key);
        if self.pending.is_empty() {
            self.pending = HashMap::new();
        } else if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit();
        }
        flight
    }
}

pub(in crate::query) struct ColumnCache {
    store: Arc<Store>,
    pub entry_limit: usize,
    max_pending: usize,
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
    _charge: MemoryReservation,
    key: Arc<ColumnKey>,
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
        Arc::new(Self {
            store,
            entry_limit,
            max_pending: count,
            state: Mutex::new(State::default()),
        })
    }

    #[cfg(test)]
    pub(in crate::query) fn acquire(
        self: &Arc<Self>,
        key: &ColumnKey,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<ColumnRead>, EngineError> {
        self.acquire_shared(Arc::new(key.clone()), pool)
    }

    /// Sparse selections may reuse a complete physical root but must
    /// neither elect an owner nor subscribe to another query's fill.
    pub(in crate::query) fn ready(
        &self,
        key: Arc<ColumnKey>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        self.store.borrow_column(&CacheKey::Column(key), pool)
    }

    /// Callers deduplicate aliases and complete owned fills before joining waiters.
    pub(in crate::query) fn acquire_shared(
        self: &Arc<Self>,
        key: Arc<ColumnKey>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<ColumnRead>, EngineError> {
        if self.entry_limit == 0 || self.store.tiers().is_none() {
            return Ok(None);
        }
        let stored = CacheKey::Column(key.clone());
        if stored.weight() >= self.entry_limit {
            return Ok(None);
        }
        if let Some(column) = self.store.borrow_column(&stored, pool)? {
            return Ok(Some(ColumnRead::Ready(column)));
        }
        let charge = MemoryConsumer::new("column flight").register(pool);
        if charge
            .try_grow(key.resident_bytes().saturating_add(1024))
            .is_err()
        {
            return Ok(None);
        }
        {
            let mut state = self.state.lock().map_err(|_| unavailable())?;
            if let Some(flight) = state.pending.get(&key) {
                return Ok(Some(ColumnRead::Wait(flight.subscribe())));
            }
            if state.pending.len() >= self.max_pending {
                return Ok(None);
            }
            state.pending.insert(key.clone(), watch::channel(None).0);
        }
        let mut owner = ColumnFill {
            cache: self.clone(),
            key,
            published: false,
            _charge: charge,
        };
        // A leader could have published between the first lookup and registration.
        if let Some(column) = self.store.borrow_column(&stored, pool)? {
            owner.complete(&column)?;
            Ok(Some(ColumnRead::Ready(column)))
        } else {
            Ok(Some(ColumnRead::Fill(owner)))
        }
    }
}

impl ColumnFill {
    pub(in crate::query) fn payload_limit(&self) -> usize {
        self.cache
            .entry_limit
            .saturating_sub(CacheKey::Column(self.key.clone()).weight())
    }

    fn complete(&mut self, column: &BorrowedColumn) -> Result<(), EngineError> {
        let flight = self
            .cache
            .state
            .lock()
            .map_err(|_| unavailable())?
            .remove(&self.key);
        self.published = true;
        if let Some(flight) = flight {
            flight.send_replace(Some(column.clone()));
        }
        Ok(())
    }

    pub(in crate::query) fn publish(
        mut self,
        column: PhysicalColumn,
    ) -> Result<BorrowedColumn, EngineError> {
        let column = self
            .cache
            .store
            .publish_column(CacheKey::Column(self.key.clone()), column)?;
        self.complete(&column)?;
        Ok(column)
    }
}

impl Drop for ColumnFill {
    fn drop(&mut self) {
        if !self.published
            && let Ok(mut state) = self.cache.state.lock()
        {
            let flight = state.remove(&self.key);
            drop(state);
            drop(flight);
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
            sparse: None,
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
    async fn m9_resolved_identity_multipart_and_refusal() {
        let cache = ColumnCache::new(8 << 20).await;
        let registration = crate::query::tests::registration();
        let pool = registration.memory();
        let mut request = key("fixed");
        let original = request.resident_bytes();
        assert_eq!(original, size_of::<ColumnKey>());
        request.sparse = Some(Box::new(SparseKey {
            digest: [7; 32],
            length: 4096,
            span: 2..3,
        }));
        assert_eq!(request.resident_bytes(), original + size_of::<SparseKey>());
        let acquire = |k: &ColumnKey| cache.acquire(k, pool).unwrap().unwrap();
        let ColumnRead::Fill(owner) = acquire(&request) else {
            panic!("owner")
        };
        let ColumnRead::Wait(wait) = acquire(&request) else {
            panic!("wait")
        };
        let staging = MemoryConsumer::new("multipart").register(pool);
        let mut parts = PhysicalColumn::new(pool, &staging);
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        for _ in 0..2 {
            assert!(parts.append(&values, owner.payload_limit()).unwrap());
        }
        let pinned = owner.publish(parts).unwrap();
        let shared = join(wait, &registration).await.unwrap().unwrap();
        assert_eq!(shared.locate(4), (1, 1, 6));
        for (digest, span) in [([8; 32], 2..3), ([7; 32], 3..4)] {
            let mut other = request.clone();
            let patch = other.sparse.as_mut().unwrap();
            patch.digest = digest;
            patch.span = span;
            let ColumnRead::Fill(owner) = acquire(&other) else {
                panic!("different generation")
            };
            let ColumnRead::Wait(wait) = acquire(&other) else {
                panic!("refused wait")
            };
            let oversized: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
                "x".repeat(cache.entry_limit),
            ]));
            let mut rejected = PhysicalColumn::new(pool, &staging);
            assert!(!rejected.append(&oversized, owner.payload_limit()).unwrap());
            drop(owner);
            assert!(join(wait, &registration).await.unwrap().is_none());
            assert_eq!(pinned.rows(), 6);
        }
        drop((pinned, shared, staging));
        assert!(cache.state.lock().unwrap().pending.is_empty());
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn m9_first_touch_flight_after_refusal() {
        let cache = ColumnCache::new(16 << 20).await;
        let registration = crate::query::tests::registration();
        let keys = [key("first")];
        let read = || {
            cache
                .acquire(&keys[0], registration.memory())
                .unwrap()
                .expect("first touch")
        };
        let ColumnRead::Fill(owner) = read() else {
            panic!("leader")
        };
        let ColumnRead::Wait(wait) = read() else {
            panic!("waiter")
        };
        drop(owner);
        assert!(join(wait, &registration).await.unwrap().is_none());
        assert!(matches!(read(), ColumnRead::Fill(_)));
        assert!(cache.state.lock().unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn m9_full_key_limit_flight_capacity_and_release() {
        let registration = crate::query::tests::registration();
        let pool = registration.memory();
        let request = key("quota");
        let size = column(ColumnCache::new(1 << 20).await.as_ref()).weight();
        let weight = CacheKey::Column(Arc::new(request.clone())).weight() + size;
        for spare in [0, 1] {
            let cache = ColumnCache::new((weight - spare) * 8).await;
            let ColumnRead::Fill(owner) = cache.acquire(&request, pool).unwrap().unwrap() else {
                panic!()
            };
            assert_eq!(owner.payload_limit(), size - spare);
            let mut live = vec![owner];
            for i in 1..cache.max_pending {
                let mut k = request.clone();
                k.block = i as u64;
                let ColumnRead::Fill(owner) = cache.acquire(&k, pool).unwrap().unwrap() else {
                    panic!()
                };
                live.push(owner);
            }
            let mut other = request.clone();
            other.block = u64::MAX;
            assert!(cache.acquire(&other, pool).unwrap().is_none());
            assert!(matches!(
                cache.acquire(&request, pool).unwrap(),
                Some(ColumnRead::Wait(_))
            ));
            drop(live);
            assert_eq!(cache.state.lock().unwrap().pending.capacity(), 0);
            assert_eq!(pool.reserved(), 0);
        }
    }

    #[tokio::test]
    async fn m9_churn_and_generation_ownership() {
        let cache = ColumnCache::new(32 << 20).await;
        let registration = crate::query::tests::registration();
        let mut request = key("x");
        let read = |k: &ColumnKey| cache.acquire(k, registration.memory()).unwrap().unwrap();
        let ColumnRead::Fill(owner) = read(&request) else {
            panic!()
        };
        let value = column(&cache);
        let weight = value.weight();
        let lease = owner.publish(value).unwrap();
        assert!(matches!(read(&request), ColumnRead::Ready(_)));
        let stored = CacheKey::Column(Arc::new(request.clone()));
        request.digest[0] += 1;
        for i in 0..8200 {
            request.block = i;
            assert!(matches!(read(&request), ColumnRead::Fill(_)));
        }
        assert_eq!(cache.state.lock().unwrap().pending.capacity(), 0);
        cache.store.tiers().unwrap().remove(&stored);
        assert_eq!(cache.store.decoded_bytes(), weight);
        drop(lease);
        assert_eq!(cache.store.decoded_bytes(), 0);
    }

    #[tokio::test]
    async fn overlapping_projections_elect_each_column_once() {
        let cache = ColumnCache::new(16 << 20).await;
        let keys = [key("a"), key("b"), key("c")];
        let ready = Arc::new(Barrier::new(4));
        let mut readers = Vec::new();
        let decoded = Arc::new([const { AtomicUsize::new(0) }; 3]);
        for id in 0..4 {
            let (ready, cache, keys, decoded) =
                (ready.clone(), cache.clone(), keys.clone(), decoded.clone());
            readers.push(tokio::spawn(async move {
                let start = id % 2;
                let registration = crate::query::tests::registration();
                let election: Vec<_> = keys[start..start + 2]
                    .iter()
                    .map(|key| cache.acquire(key, registration.memory()).unwrap().unwrap())
                    .collect();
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
        let registration = crate::query::tests::registration();
        assert!(keys.iter().all(|key| matches!(
            cache.acquire(key, registration.memory()).unwrap(),
            Some(ColumnRead::Ready(_))
        )));
    }

    #[tokio::test]
    async fn abandoned_fill_wakes_waiters_and_can_be_re_elected() {
        let cache = ColumnCache::new(8 << 20).await;
        let keys = [key("x")];
        assert!(
            ColumnCache::new(0)
                .await
                .acquire(&keys[0], crate::query::tests::registration().memory())
                .unwrap()
                .is_none()
        );
        let leader = cache
            .acquire(&keys[0], crate::query::tests::registration().memory())
            .unwrap()
            .unwrap();
        let registration = crate::query::tests::registration();
        assert!(
            cache
                .ready(Arc::new(keys[0].clone()), registration.memory())
                .unwrap()
                .is_none()
        );
        assert_eq!(registration.memory().reserved(), 0);
        let ColumnRead::Wait(wait) = cache
            .acquire(&keys[0], crate::query::tests::registration().memory())
            .unwrap()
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
                .acquire(&keys[0], crate::query::tests::registration().memory())
                .unwrap()
                .unwrap(),
            ColumnRead::Fill(_)
        ));
    }
}

#[cfg(test)]
#[tokio::test]
async fn over_limit_column_never_allocates_or_blacklists() {
    use arrow_array::StringArray;
    let cache = ColumnCache::new(8 << 20).await;
    let registration = crate::query::tests::registration();
    let charge = datafusion::execution::memory_pool::MemoryConsumer::new("oversized")
        .register(registration.memory());
    let key = ColumnKey {
        sparse: None,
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
    for _ in 0..4 {
        assert!(matches!(
            cache.acquire(&key, registration.memory()).unwrap().unwrap(),
            ColumnRead::Fill(_)
        ));
    }
}
