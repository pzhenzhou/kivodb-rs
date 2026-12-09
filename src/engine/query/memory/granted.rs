//! Distribute the admitted bytes among DataFusion memory consumers.
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};

use crate::query::registry::Registration;

#[derive(Debug)]
struct Consumer {
    covered: usize,
    excess: MemoryReservation,
}

#[derive(Debug, Default)]
struct Usage {
    covered: usize,
    consumers: HashMap<usize, Consumer>,
}

/// Each consumer borrows up to one operator minimum. Only its excess reaches
/// the shared pool. The execution tasks keep the grant until their last drop.
pub(in crate::query) struct GrantedQueryPool {
    minimum: usize,
    grant: OnceLock<MemoryReservation>,
    usage: Mutex<Usage>,
    // Drop the grant and excess reservations before removing the registry entry.
    owner: Arc<Registration>,
}

impl GrantedQueryPool {
    pub(in crate::query) fn new(owner: Arc<Registration>, minimum: usize) -> Self {
        Self {
            owner,
            minimum,
            grant: OnceLock::new(),
            usage: Mutex::default(),
        }
    }

    pub(in crate::query) fn install(&self, grant: MemoryReservation) {
        self.grant
            .set(grant)
            .expect("execution has one admission grant");
    }

    /// Atomically split `bytes` out of the pre-reserved grant after consumers
    /// have released their temporary charges so unused operator headroom returns
    /// to the shared pool when `GrantedQueryPool` drops.
    pub(in crate::query) fn split_retained(&self, bytes: usize) -> Option<MemoryReservation> {
        let usage = self.usage.lock().expect("operator memory ledger");
        let grant = self.grant.get()?;
        let available = grant.size().saturating_sub(usage.covered);
        let take = bytes.min(available);
        (take > 0).then(|| grant.split(take))
    }

    fn allocate(&self, reservation: &MemoryReservation, bytes: usize, checked: bool) -> Result<()> {
        let mut usage = self.usage.lock().expect("operator memory ledger");
        let available = self.grant.get().map_or(0, MemoryReservation::size) - usage.covered;
        let consumer = usage
            .consumers
            .get_mut(&reservation.consumer().id())
            .expect("registered operator");
        let covered = bytes.min(available).min(self.minimum - consumer.covered);
        let excess = bytes - covered;
        if excess != 0 {
            if checked {
                // A spillable operator needs another input batch to initiate a spill.
                // Its first batch (including after a spill) can use the full limit.
                if reservation.consumer().can_spill()
                    && consumer.covered.saturating_add(consumer.excess.size()) > 0
                    && let MemoryLimit::Finite(limit) = self.memory_limit()
                {
                    let headroom = self.minimum.min(limit / 8);
                    if self.reserved().saturating_add(excess) > limit - headroom {
                        return Err(DataFusionError::ResourcesExhausted(format!(
                            "{} needs {headroom} bytes of scan headroom",
                            self.name()
                        )));
                    }
                }
                consumer.excess.try_grow(excess)?;
            } else {
                consumer.excess.grow(excess);
            }
        }
        consumer.covered += covered;
        usage.covered += covered;
        Ok(())
    }
}

impl fmt::Debug for GrantedQueryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrantedQueryPool")
            .field("query", &self.owner.id())
            .field("minimum", &self.minimum)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for GrantedQueryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.owner.memory().fmt(f)
    }
}

impl MemoryPool for GrantedQueryPool {
    fn name(&self) -> &str {
        self.owner.memory().name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        let pool: Arc<dyn MemoryPool> = self.owner.memory().clone();
        let excess = consumer.clone_with_new_id().register(&pool);
        self.usage
            .lock()
            .expect("operator memory ledger")
            .consumers
            .insert(consumer.id(), Consumer { covered: 0, excess });
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        let removed = self
            .usage
            .lock()
            .expect("operator memory ledger")
            .consumers
            .remove(&consumer.id());
        drop(removed);
    }

    fn grow(&self, reservation: &MemoryReservation, bytes: usize) {
        self.allocate(reservation, bytes, false)
            .expect("unconditional pool growth");
    }

    fn try_grow(&self, reservation: &MemoryReservation, bytes: usize) -> Result<()> {
        self.allocate(reservation, bytes, true)
    }

    fn shrink(&self, reservation: &MemoryReservation, bytes: usize) {
        let mut usage = self.usage.lock().expect("operator memory ledger");
        let consumer = usage
            .consumers
            .get_mut(&reservation.consumer().id())
            .expect("registered operator");
        let excess = bytes.min(consumer.excess.size());
        consumer.excess.shrink(excess);
        consumer.covered -= bytes - excess;
        usage.covered -= bytes - excess;
    }

    fn reserved(&self) -> usize {
        self.owner.memory().reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.owner.memory().memory_limit()
    }
}

#[cfg(test)]
#[test]
fn operator_credit_is_charged_once_and_returns_on_last_release() {
    let registration = crate::query::tests::registration();
    let shared = registration.memory().clone();
    let underlying: Arc<dyn MemoryPool> = shared.clone();
    let grant = MemoryConsumer::new("admission").register(&underlying);
    grant.try_grow(1024).unwrap();
    let owner = Arc::downgrade(&registration);
    let operators = Arc::new(GrantedQueryPool::new(registration, 512));
    operators.install(grant);
    let pool: Arc<dyn MemoryPool> = operators;
    let a = MemoryConsumer::new("sort")
        .with_can_spill(true)
        .register(&pool);
    let b = MemoryConsumer::new("aggregate")
        .with_can_spill(true)
        .register(&pool);
    a.try_grow(512).unwrap();
    b.try_grow(700).unwrap();
    assert_eq!(shared.reserved(), 1212);
    b.shrink(188);
    assert_eq!(shared.reserved(), 1024);
    drop(pool);
    assert!(
        owner.upgrade().is_some(),
        "an outstanding consumer keeps the grant registered"
    );
    drop((a, b));
    assert!(owner.upgrade().is_none());
    assert_eq!(shared.reserved(), 0);
}

#[cfg(test)]
#[test]
fn spillable_growth_keeps_scan_headroom_after_the_first_batch() {
    let registration = crate::query::tests::registration();
    let pool: Arc<dyn MemoryPool> = Arc::new(GrantedQueryPool::new(registration, 1024));
    let MemoryLimit::Finite(limit) = pool.memory_limit() else {
        panic!("bounded query");
    };
    let spillable = MemoryConsumer::new("sort")
        .with_can_spill(true)
        .register(&pool);
    let scan = MemoryConsumer::new("scan").register(&pool);
    let headroom = 1024.min(limit / 8);
    spillable.try_grow(limit - headroom).unwrap();
    assert!(spillable.try_grow(1).is_err());
    scan.try_grow(headroom).unwrap();
    scan.free();
    spillable.free();
    spillable.try_grow(limit).unwrap();
}
