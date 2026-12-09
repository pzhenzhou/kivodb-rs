//! Query-class memory: one shared ledger and one view per query.
pub(in crate::query) mod pins;
pub(super) mod spill;
use std::fmt;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use tokio::sync::{Notify, Semaphore};

use super::registry::Registration;
#[cfg(test)]
use super::tests::Hold;
use crate::common::config::QueryConfig;
use crate::domain::error::EngineError;
use crate::storage::Provenance;

/// The only ledger for query-class memory. All queries of a database share it.
pub(crate) struct QueryMemory {
    pool: Arc<dyn MemoryPool>,
    operator_min_bytes: u64,
    admission: Admission,
}

impl QueryMemory {
    pub(crate) fn new(config: &QueryConfig) -> Result<Self, EngineError> {
        let size = usize::try_from(config.memory_bytes).map_err(|_| EngineError::InvalidInput {
            reason: "query.memory_bytes exceeds usize".into(),
        })?;
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(size));
        Ok(Self {
            pool,
            operator_min_bytes: config.operator_min_bytes,
            admission: Admission {
                turn: Arc::new(Semaphore::new(1)),
                released: Arc::default(),
                #[cfg(test)]
                hold: Default::default(),
            },
        })
    }

    /// A counting view with this query's upper bound.
    pub(crate) fn view(&self, name: String, limit_bytes: u64) -> Arc<dyn MemoryPool> {
        Arc::new_cyclic(|view: &Weak<QueryMemoryView>| QueryMemoryView {
            name,
            pool: self.pool.clone(),
            limit: usize::try_from(limit_bytes).unwrap_or(usize::MAX),
            used: Arc::default(),
            released: self.admission.released.clone(),
            provenance: Provenance::new(view.clone()),
        })
    }

    /// Acquire the FIFO head, then pin and reserve from its snapshot.
    /// A failed reservation drops the snapshot before waiting for memory.
    ///
    /// The schema-bound plan supplies the number of operator instances.
    pub(crate) async fn reserve_snapshot<T>(
        &self,
        view: &Arc<dyn MemoryPool>,
        registration: &Registration,
        instances: u64,
        mut capture: impl FnMut() -> Result<(T, u64), EngineError>,
    ) -> Result<(T, MemoryGrant), EngineError> {
        let minimum = self.operator_min_bytes.saturating_mul(instances);
        if matches!(view.memory_limit(), MemoryLimit::Finite(limit) if minimum > limit as u64)
            || matches!(self.pool.memory_limit(), MemoryLimit::Finite(size) if minimum > size as u64)
        {
            return Err(EngineError::ResourceExhausted {
                resource: "query memory grant",
            });
        }
        // The acquire future is created once and never restarted.
        // Cancellation abandons this query's place; RAII returns its queue slot.
        let _turn = tokio::select! {
            biased;
            _ = registration.cancelled() => return Err(registration.stop_reason()),
            _ = registration.sealed() => return Err(EngineError::Closed),
            permit = self.admission.turn.acquire() => permit.expect("admission semaphore is never closed"),
        };
        loop {
            let notified = self.admission.released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Every grant is at least operator_min_bytes. Below that amount,
            // no capture can produce a grant that fits. Once running queries
            // release their memory, the whole pool is available to the head.
            let can_reserve = match self.pool.memory_limit() {
                MemoryLimit::Finite(size) => {
                    size.saturating_sub(self.pool.reserved()) as u64 >= minimum
                }
                MemoryLimit::Infinite | MemoryLimit::Unknown => true,
            };
            if can_reserve {
                let (snapshot, delta_bytes) = capture()?;
                let grant = delta_bytes.saturating_add(minimum);
                let grant = usize::try_from(grant).unwrap_or(usize::MAX);
                // Never satisfiable within this query's bound: reject without waiting.
                if matches!(view.memory_limit(), MemoryLimit::Finite(limit) if grant > limit)
                    || matches!(self.pool.memory_limit(), MemoryLimit::Finite(size) if grant > size)
                {
                    return Err(EngineError::ResourceExhausted {
                        resource: "query memory grant",
                    });
                }
                let reservation =
                    MemoryConsumer::new(format!("{} grant", view.name())).register(view);
                if reservation.try_grow(grant).is_ok() {
                    return Ok((
                        snapshot,
                        MemoryGrant {
                            operators: reservation.split(minimum as usize),
                            delta: reservation,
                        },
                    ));
                }
                drop(snapshot);
            }
            #[cfg(test)]
            {
                let hold = self.admission.hold.lock().unwrap().take();
                if let Some(hold) = hold {
                    let _ = hold.entered.send(());
                    let _ = hold.release.await;
                }
            }
            // Notified was enabled before try_grow. A release before this await
            // still wakes the head. Only the head captures and reserves again.
            tokio::select! {
                biased;
                _ = registration.cancelled() => return Err(registration.stop_reason()),
                _ = registration.sealed() => return Err(EngineError::Closed),
                _ = &mut notified => {},
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn hold(&self, hold: Hold) {
        *self.admission.hold.lock().unwrap() = Some(hold);
    }

    #[cfg(test)]
    pub(crate) fn reserved(&self) -> usize {
        self.pool.reserved()
    }
}

/// One FIFO head, bounded waiters, and the shared memory-release signal.
struct Admission {
    turn: Arc<Semaphore>,
    released: Arc<Notify>,
    #[cfg(test)]
    hold: Mutex<Option<Hold>>,
}

/// Reserved memory that the query keeps until it ends. Dropping it returns
/// the bytes to the shared pool.
#[must_use]
pub(crate) struct MemoryGrant {
    pub(super) operators: MemoryReservation,
    pub(super) delta: MemoryReservation,
}

/// One query's view of the shared pool. It checks the per-query limit,
/// then forwards to the shared pool, and counts this query's bytes.
#[derive(Debug)]
pub(crate) struct QueryMemoryView {
    provenance: Arc<Provenance>,
    name: String,
    pool: Arc<dyn MemoryPool>,
    limit: usize,
    used: Arc<AtomicUsize>,
    released: Arc<Notify>,
}

pub(in crate::query) fn provenance(pool: &Arc<dyn MemoryPool>) -> Option<Arc<Provenance>> {
    pool.downcast_ref::<QueryMemoryView>()
        .map(|view| view.provenance.clone())
}

impl QueryMemoryView {
    fn claim(&self, additional: usize) -> datafusion::common::Result<()> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(additional)
                    .filter(|total| *total <= self.limit)
            })
            .map_err(|used| {
                DataFusionError::ResourcesExhausted(format!(
                    "{}: {additional} bytes requested, {used} of {} used",
                    self.name, self.limit
                ))
            })
            .map(|_| ())
    }
}

impl fmt::Display for QueryMemoryView {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (limit {} bytes)", self.name, self.limit)
    }
}

impl MemoryPool for QueryMemoryView {
    fn name(&self) -> &str {
        &self.name
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::AcqRel);
        self.pool.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::AcqRel);
        self.pool.shrink(reservation, shrink);
        self.released.notify_waiters();
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::common::Result<()> {
        self.claim(additional)?;
        self.pool
            .try_grow(reservation, additional)
            .inspect_err(|_| {
                self.used.fetch_sub(additional, Ordering::AcqRel);
            })
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

mod granted;
pub(super) use granted::GrantedQueryPool;
