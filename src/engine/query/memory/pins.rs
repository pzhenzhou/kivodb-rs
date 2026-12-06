//! One independently owned Arrow allocation can outlive its cache entry and cursor.
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arrow_buffer::Buffer;
use arrow_schema::ArrowError;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use tokio::sync::Notify;

use super::QueryMemoryView;

type Slot<T> = OnceLock<Option<T>>;

#[derive(Default)]
struct Holders {
    global: Weak<Slot<GlobalPin>>,
    queries: HashMap<usize, Weak<Slot<QueryPin>>>,
}

fn acquire_slot<T>(weak: &mut Weak<Slot<T>>) -> Arc<Slot<T>> {
    if let Some(slot) = weak.upgrade() {
        return slot;
    }
    let slot = Arc::default();
    *weak = Arc::downgrade(&slot);
    slot
}

struct GlobalPin {
    reservation: Arc<MemoryReservation>,
    bytes: usize,
    released: Arc<Notify>,
}

impl Drop for GlobalPin {
    fn drop(&mut self) {
        self.reservation.shrink(self.bytes);
        self.released.notify_waiters();
    }
}

pub(in crate::query) struct QueryPin {
    _global: Arc<Slot<GlobalPin>>,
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
#[derive(Default)]
pub(in crate::query) struct BufferPins(Mutex<Holders>);

impl BufferPins {
    pub(in crate::query) fn acquire(
        &self,
        buffer: &Buffer,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Arc<AssertUnwindSafe<Arc<Slot<QueryPin>>>>, ArrowError> {
        let view = pool
            .downcast_ref::<QueryMemoryView>()
            .ok_or_else(unavailable)?;
        let key = Arc::as_ptr(&view.used) as usize;
        let (local, global) = {
            let mut holders = self.0.lock().map_err(|_| unavailable())?;
            holders.queries.retain(|_, weak| weak.strong_count() != 0);
            let local = acquire_slot(holders.queries.entry(key).or_default());
            (local, acquire_slot(&mut holders.global))
        };
        let bytes = buffer.capacity();
        let reservation = local.get_or_init(|| {
            global
                .get_or_init(|| {
                    view.decoded.try_grow(bytes).ok()?;
                    Some(GlobalPin {
                        reservation: view.decoded.clone(),
                        bytes,
                        released: view.released.clone(),
                    })
                })
                .as_ref()?;
            view.claim(bytes).ok()?;
            Some(QueryPin {
                _global: global,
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
fn escaped_buffer_pins_once_per_query_and_once_globally() {
    use crate::common::config::QueryConfig;
    use crate::query::memory::QueryMemory;
    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let first = ledger.view("one".into(), 1024);
    let second = ledger.view("two".into(), 1024);
    let limited = ledger.view("small".into(), 1);
    let buffer = Buffer::from_slice_ref([7_u8; 64]);
    let bytes = buffer.capacity();
    let pins = BufferPins::default();
    let pin_array = |query| {
        let array = arrow_array::UInt8Array::new(
            arrow_buffer::ScalarBuffer::new(buffer.clone(), 0, 64),
            None,
        );
        crate::storage::pin_data(arrow_array::Array::to_data(&array), &mut |buffer| {
            pins.acquire(buffer, query)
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
        (bytes, bytes, bytes, 0)
    );
    drop((pins, buffer, overlap, other, first, second));
    assert_eq!(escape.as_slice(), &[7]);
    assert_eq!(ledger.reserved(), bytes);
    drop(escape);
    assert_eq!(ledger.reserved(), 0);
}
