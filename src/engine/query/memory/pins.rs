//! Allocation leases shared by the cache and every query that borrows its backing.
use std::collections::HashMap;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arrow_schema::ArrowError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use tokio::sync::Notify;

use super::QueryMemoryView;

type Slot<T> = OnceLock<Option<T>>;
pub(in crate::query) type LogicalPin = Arc<AssertUnwindSafe<Arc<Slot<QueryPin>>>>;
pub(in crate::query) type RetentionPin = Arc<AssertUnwindSafe<Arc<Slot<Retention>>>>;

/// Observations only. Foyer and FairSpillPool own the resource limits.
#[derive(Debug, Default)]
pub(in crate::query) struct BackingStats {
    live: AtomicUsize,
    decoded: AtomicUsize,
    retained: AtomicUsize,
}

impl BackingStats {
    pub(in crate::query) fn live(&self) -> usize {
        self.live.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::query) fn decoded(&self) -> usize {
        self.decoded.load(Ordering::Acquire)
    }

    pub(in crate::query) fn retained(&self) -> usize {
        self.retained.load(Ordering::Relaxed)
    }
}

struct Backing {
    decoded: bool,
    bytes: usize,
    stats: Arc<BackingStats>,
}

impl Drop for Backing {
    fn drop(&mut self) {
        if self.decoded {
            self.stats.decoded.fetch_sub(self.bytes, Ordering::Release);
        }
        self.stats.live.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// This reservation charges the shared pool directly, without choosing one query
/// as the permanent owner of an allocation that several queries can retain.
#[must_use]
pub(in crate::query) struct Retention {
    backing: Arc<Backing>,
    reservation: MemoryReservation,
    released: Arc<Notify>,
}

impl Drop for Retention {
    fn drop(&mut self) {
        self.reservation.free();
        self.backing
            .stats
            .retained
            .fetch_sub(self.backing.bytes, Ordering::Relaxed);
        // A direct shared-pool reservation does not call QueryMemoryView::shrink.
        self.released.notify_waiters();
    }
}

#[must_use]
pub(in crate::query) struct QueryPin {
    _retention: RetentionPin,
    used: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for QueryPin {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[derive(Default)]
struct Borrowers {
    retention: Weak<Slot<Retention>>,
    queries: HashMap<usize, Weak<Slot<QueryPin>>>,
}

/// One independently owned allocation. The mutex elects lease initializers only;
/// quota acquisition and release occur outside it. Weak slots keep idle residents
/// from retaining query reservations. A failed initializer publishes no lease.
pub(in crate::query) struct BufferPins {
    backing: Arc<Backing>,
    borrowers: Mutex<Borrowers>,
}

impl BufferPins {
    pub(in crate::query) fn new(bytes: usize, stats: Arc<BackingStats>) -> Self {
        Self::tracked(bytes, stats, false)
    }

    pub(in crate::query) fn decoded(bytes: usize, stats: Arc<BackingStats>) -> Self {
        Self::tracked(bytes, stats, true)
    }

    fn tracked(bytes: usize, stats: Arc<BackingStats>, decoded: bool) -> Self {
        if decoded {
            stats.decoded.fetch_add(bytes, Ordering::Release);
        }
        stats.live.fetch_add(bytes, Ordering::Relaxed);
        Self {
            backing: Arc::new(Backing {
                bytes,
                stats,
                decoded,
            }),
            borrowers: Mutex::default(),
        }
    }

    pub(in crate::query) fn weight(&self) -> usize {
        self.backing.bytes
    }

    /// Keep an allocation owned while a shared result waits for its consumers.
    pub(in crate::query) fn retain(
        &self,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<RetentionPin, ArrowError> {
        let view = pool
            .downcast_ref::<QueryMemoryView>()
            .ok_or_else(unavailable)?;
        let shared = {
            let mut borrowers = self.borrowers.lock().map_err(|_| unavailable())?;
            if let Some(existing) = borrowers.retention.upgrade()
                && !matches!(existing.get(), Some(None))
            {
                existing
            } else {
                let slot = Arc::new(OnceLock::new());
                borrowers.retention = Arc::downgrade(&slot);
                slot
            }
        };
        let reservation = shared.get_or_init(|| {
            let reservation = MemoryConsumer::new("cached backing retention").register(&view.pool);
            reservation.try_grow(self.backing.bytes).ok()?;
            self.backing
                .stats
                .retained
                .fetch_add(self.backing.bytes, Ordering::Relaxed);
            Some(Retention {
                backing: self.backing.clone(),
                reservation,
                released: view.released.clone(),
            })
        });
        if reservation.is_none() {
            let mut borrowers = self.borrowers.lock().map_err(|_| unavailable())?;
            if borrowers.retention.as_ptr() == Arc::as_ptr(&shared) {
                borrowers.retention = Weak::new();
            }
            return Err(unavailable());
        }
        Ok(Arc::new(AssertUnwindSafe(shared)))
    }

    /// Claim this backing once per query, sharing the one global reservation.
    pub(in crate::query) fn acquire(
        &self,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<LogicalPin, ArrowError> {
        let view = pool
            .downcast_ref::<QueryMemoryView>()
            .ok_or_else(unavailable)?;
        let retention = self.retain(pool)?;
        let key = Arc::as_ptr(&view.used) as usize;
        let local = {
            let mut borrowers = self.borrowers.lock().map_err(|_| unavailable())?;
            if let Some(existing) = borrowers.queries.get(&key).and_then(Weak::upgrade)
                && !matches!(existing.get(), Some(None))
            {
                existing
            } else {
                borrowers.queries.retain(|_, weak| weak.strong_count() != 0);
                let slot = Arc::new(OnceLock::new());
                borrowers.queries.insert(key, Arc::downgrade(&slot));
                slot
            }
        };
        let bytes = self.backing.bytes;
        let reservation = local.get_or_init(|| {
            view.claim(bytes).ok()?;
            Some(QueryPin {
                _retention: retention,
                used: view.used.clone(),
                bytes,
            })
        });
        if reservation.is_none() {
            let mut borrowers = self.borrowers.lock().map_err(|_| unavailable())?;
            if borrowers
                .queries
                .get(&key)
                .is_some_and(|weak| weak.as_ptr() == Arc::as_ptr(&local))
            {
                borrowers.queries.remove(&key);
            }
            return Err(unavailable());
        }
        Ok(Arc::new(AssertUnwindSafe(local)))
    }
}

fn unavailable() -> ArrowError {
    ArrowError::MemoryError("cached backing pin unavailable".into())
}

#[cfg(test)]
#[path = "pins_tests.rs"]
mod tests;

impl fmt::Debug for BufferPins {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BufferPins")
            .field("bytes", &self.backing.bytes)
            .finish()
    }
}

impl fmt::Debug for QueryPin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryPin")
            .field("bytes", &self.bytes)
            .finish()
    }
}
