//! Native reservations share one consumer across an active provenance group.
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};

pub(super) const MAX_ATTACHMENTS: usize = 4096;
pub(super) const METADATA_PER_BUFFER: usize = 2048;
const SLAB_ATTACHMENTS: usize = 32;

struct State {
    used: usize,
    slabs: Vec<MemoryReservation>,
}

pub(super) struct Budget {
    registration: MemoryReservation,
    state: Mutex<State>,
    bytes: AtomicUsize,
    pub(super) seen: AtomicU64,
}

impl Budget {
    pub(super) fn new(pool: &Arc<dyn MemoryPool>) -> Result<Arc<Self>> {
        let registration = MemoryConsumer::new("query buffer provenance").register(pool);
        let bytes = SLAB_ATTACHMENTS * METADATA_PER_BUFFER;
        registration.try_grow(bytes)?;
        let mut slabs = Vec::with_capacity(MAX_ATTACHMENTS / SLAB_ATTACHMENTS);
        slabs.push(registration.split(bytes));
        Ok(Arc::new(Self {
            registration,
            state: Mutex::new(State { used: 0, slabs }),
            bytes: AtomicUsize::new(bytes),
            seen: AtomicU64::new(0),
        }))
    }

    pub(super) fn size(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }

    pub(super) fn claim(self: &Arc<Self>, count: usize) -> Result<Arc<Claim>> {
        loop {
            let required = {
                let mut state = self.state.lock().map_err(|_| failed())?;
                if count > MAX_ATTACHMENTS.saturating_sub(state.used) {
                    return Err(DataFusionError::ResourcesExhausted(
                        "query buffer provenance".into(),
                    ));
                }
                let required =
                    (state.used + count).next_multiple_of(SLAB_ATTACHMENTS) * METADATA_PER_BUFFER;
                if required <= self.size() {
                    state.used += count;
                    break;
                }
                required - self.size()
            };
            // Pool operations never run under either provenance mutex. Split
            // transfers prepaid bytes with DataFusion's atomic accounting.
            let credit = self.registration.new_empty();
            credit.try_grow(required)?;
            {
                let mut state = self.state.lock().map_err(|_| failed())?;
                let required = (state.used + count)
                    .min(MAX_ATTACHMENTS)
                    .next_multiple_of(SLAB_ATTACHMENTS)
                    * METADATA_PER_BUFFER;
                let accepted = credit.size().min(required.saturating_sub(self.size()));
                if accepted != 0 {
                    state.slabs.push(credit.split(accepted));
                    self.bytes.fetch_add(accepted, Ordering::Release);
                }
            }
            drop(credit);
        }
        Ok(Arc::new(Claim {
            budget: self.clone(),
            count,
        }))
    }
}

#[must_use]
pub(super) struct Claim {
    budget: Arc<Budget>,
    count: usize,
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Ok(mut state) = self.budget.state.lock() {
            state.used -= self.count;
        }
    }
}

fn failed() -> DataFusionError {
    DataFusionError::Internal("query provenance budget unavailable".into())
}
