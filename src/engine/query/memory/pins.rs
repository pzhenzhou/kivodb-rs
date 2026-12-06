//! One independently owned Arrow allocation can outlive its cache entry and cursor.
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arrow_schema::ArrowError;
use datafusion::execution::memory_pool::MemoryPool;
use tokio::sync::{Notify, OwnedSemaphorePermit};

use super::QueryMemoryView;

type Slot<T> = OnceLock<Option<T>>;
pub(in crate::query) type LogicalPin = Arc<AssertUnwindSafe<Arc<Slot<QueryPin>>>>;

/// The cached buffer and every query that borrows it share the same permit.
#[must_use]
pub(in crate::query) struct QueryPin {
    _resident: Arc<OwnedSemaphorePermit>,
    used: Arc<AtomicUsize>,
    bytes: usize,
    released: Arc<Notify>,
}

impl Drop for QueryPin {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
        self.released.notify_waiters();
    }
}

/// Each cache buffer owns a separate allocation with known capacity. Arrow slices
/// carry its query pin, even when the caller retains only the values or null bitmap.
pub(in crate::query) struct BufferPins {
    resident: Arc<OwnedSemaphorePermit>,
    queries: Mutex<HashMap<usize, Weak<Slot<QueryPin>>>>,
}

impl BufferPins {
    pub(in crate::query) fn new(resident: OwnedSemaphorePermit) -> Self {
        Self {
            resident: Arc::new(resident),
            queries: Mutex::default(),
        }
    }

    pub(in crate::query) fn acquire(
        &self,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<LogicalPin, ArrowError> {
        let view = pool
            .downcast_ref::<QueryMemoryView>()
            .ok_or_else(unavailable)?;
        let key = Arc::as_ptr(&view.used) as usize;
        let local = {
            let mut queries = self.queries.lock().map_err(|_| unavailable())?;
            if let Some(existing) = queries.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                queries.retain(|_, weak| weak.strong_count() != 0);
                let slot = Arc::new(OnceLock::new());
                queries.insert(key, Arc::downgrade(&slot));
                slot
            }
        };
        let bytes = self.resident.num_permits();
        let reservation = local.get_or_init(|| {
            view.claim(bytes).ok()?;
            Some(QueryPin {
                _resident: self.resident.clone(),
                used: view.used.clone(),
                bytes,
                released: view.released.clone(),
            })
        });
        if reservation.is_none() {
            return Err(unavailable());
        }
        Ok(Arc::new(AssertUnwindSafe(local)))
    }
}

fn unavailable() -> ArrowError {
    ArrowError::MemoryError("decoded column pin unavailable".into())
}

#[cfg(test)]
#[test]
fn escaped_buffer_retains_cache_credit_and_one_logical_charge_per_query() {
    use crate::common::config::QueryConfig;
    use crate::query::memory::QueryMemory;
    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let first = ledger.view("one".into(), 1024);
    let second = ledger.view("two".into(), 1024);
    let limited = ledger.view("small".into(), 1);
    let buffer = arrow_buffer::Buffer::from_slice_ref([7_u8; 64]);
    let bytes = buffer.capacity();
    let cache = Arc::new(tokio::sync::Semaphore::new(bytes));
    let pins = BufferPins::new(cache.clone().try_acquire_many_owned(bytes as u32).unwrap());
    let pin_array = |query| {
        let array = arrow_array::UInt8Array::new(
            arrow_buffer::ScalarBuffer::new(buffer.clone(), 0, 64),
            None,
        );
        crate::storage::pin_data(arrow_array::Array::to_data(&array), &mut |_| {
            pins.acquire(query)
        })
    };
    let escape = pin_array(&first).unwrap().buffers()[0].slice(63);
    let overlap = pin_array(&first).unwrap();
    let other = pin_array(&second).unwrap();
    assert!(pin_array(&limited).is_err());
    assert_eq!(
        (
            ledger.reserved(),
            first.reserved(),
            second.reserved(),
            limited.reserved()
        ),
        (0, bytes, bytes, 0)
    );
    drop((pins, buffer, overlap, other, first, second));
    assert_eq!(escape.as_slice(), &[7]);
    assert_eq!(cache.available_permits(), 0);
    drop(escape);
    assert_eq!(cache.available_permits(), bytes);
    assert_eq!(ledger.reserved(), 0);
}
