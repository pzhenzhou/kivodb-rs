//! Query-scoped provenance for opaque Arrow custom allocations.
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, RefUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::{fmt, mem};

use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryPool;

#[path = "provenance_budget.rs"]
mod budget;
#[cfg(test)]
use self::budget::METADATA_PER_BUFFER;
use self::budget::{Budget, Claim, MAX_ATTACHMENTS};
use super as ownership;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct LeaseKey(usize);

impl LeaseKey {
    pub(crate) fn of<T>(owner: &Arc<T>) -> Self {
        Self(Arc::as_ptr(owner) as usize)
    }
}

struct Weight {
    key: LeaseKey,
    bytes: usize,
    seen: AtomicU64,
}

struct WeightEntry {
    weight: Arc<Weight>,
    owners: usize,
}

struct Binding {
    weight: Arc<Weight>,
    group: Weak<Budget>,
}

#[derive(Default)]
struct State {
    budget: Weak<Budget>,
    buffers: BTreeMap<(usize, u64), Binding>,
    weights: BTreeMap<LeaseKey, WeightEntry>,
    batch: u64,
}

/// The query owns this tracker. Allocations keep it alive only until their final
/// consumer drops. Registry records hold weak metadata groups, so the pool and
/// tracker never form a resource-owning cycle, including after mutex poisoning.
pub(crate) struct Provenance {
    pool: Weak<dyn MemoryPool>,
    state: Mutex<State>,
    next: AtomicU64,
    live: AtomicUsize,
}

impl Provenance {
    pub(crate) fn new(pool: Weak<dyn MemoryPool>) -> Arc<Self> {
        Arc::new(Self {
            pool,
            state: Mutex::default(),
            next: AtomicU64::new(1),
            live: AtomicUsize::new(0),
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.live.load(Ordering::Acquire) == 0
    }

    /// Register only buffers owned by this lease. A shared view arena must keep
    /// its existing owner directly. Registrations do not retain Arrow buffers.
    pub(crate) fn pin<T: Send + Sync + RefUnwindSafe + 'static>(
        self: &Arc<Self>,
        data: ArrayData,
        owner: Arc<T>,
        key: LeaseKey,
        bytes: usize,
        owns: impl Fn(&Buffer) -> bool,
    ) -> Result<ArrayData> {
        fn count(data: &ArrayData, owns: &impl Fn(&Buffer) -> bool) -> usize {
            data.buffers().iter().filter(|buffer| owns(buffer)).count()
                + data
                    .nulls()
                    .filter(|nulls| owns(nulls.inner().inner()))
                    .is_some() as usize
                + data
                    .child_data()
                    .iter()
                    .map(|child| count(child, owns))
                    .sum::<usize>()
        }
        let count = count(&data, &owns);
        if count == 0 {
            return Ok(data);
        }
        if count > MAX_ATTACHMENTS {
            return Err(exhausted());
        }
        let existing = self.state.lock().map_err(|_| failed())?.budget.upgrade();
        let group = if let Some(existing) = existing {
            existing
        } else {
            let pool = self.pool.upgrade().ok_or_else(exhausted)?;
            let candidate = Budget::new(&pool)?;
            let group = {
                let mut state = self.state.lock().map_err(|_| failed())?;
                if let Some(existing) = state.budget.upgrade() {
                    existing
                } else {
                    state.budget = Arc::downgrade(&candidate);
                    candidate.clone()
                }
            };
            drop(candidate);
            group
        };
        let claim = group.claim(count)?;
        let candidate = Arc::new(Weight {
            key,
            bytes,
            seen: AtomicU64::new(0),
        });
        ownership::remap(data, &mut |buffer| {
            if !owns(buffer) {
                return Ok(buffer.clone());
            }
            let token = self
                .next
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                    next.checked_add(1)
                })
                .map_err(|_| failed())?;
            let address = buffer.as_ptr() as usize;
            let ticket = Arc::new(AssertUnwindSafe(Attachment {
                tracker: self.clone(),
                _claim: claim.clone(),
                address,
                token,
            }));
            {
                let mut state = self.state.lock().map_err(|_| failed())?;
                if state.buffers.len() == MAX_ATTACHMENTS {
                    return Err(exhausted());
                }
                let entry = state.weights.entry(key).or_insert_with(|| WeightEntry {
                    weight: candidate.clone(),
                    owners: 0,
                });
                if entry.weight.bytes != bytes {
                    return Err(failed());
                }
                entry.owners += 1;
                let weight = entry.weight.clone();
                state.buffers.insert(
                    (address, token),
                    Binding {
                        weight,
                        group: Arc::downgrade(&group),
                    },
                );
                self.live.store(state.buffers.len(), Ordering::Release);
            }
            ownership::tracked_buffer(buffer, &owner, Some(ticket)).map_err(DataFusionError::from)
        })
    }

    /// One lock and one deduplication epoch per result batch. An empty tracker
    /// performs no lock or pool operation. Addresses are prepared by the caller.
    pub(crate) fn retained(&self, addresses: &[usize]) -> Result<usize> {
        if self.is_empty() {
            return Ok(0);
        }
        let mut state = self.state.lock().map_err(|_| failed())?;
        state.batch = state.batch.checked_add(1).ok_or_else(failed)?;
        let batch = state.batch;
        let mut bytes = 0usize;
        for &address in addresses {
            for (_, binding) in state.buffers.range((address, 0)..=(address, u64::MAX)) {
                if binding.weight.seen.swap(batch, Ordering::Relaxed) != batch {
                    bytes = bytes.saturating_add(binding.weight.bytes);
                }
                // The live Attachment keeps this group until remove obtains
                // the same lock. This temporary reference cannot be the last.
                let group = binding.group.upgrade().expect("live attachment metadata");
                if group.seen.swap(batch, Ordering::Relaxed) != batch {
                    bytes = bytes.saturating_add(group.size());
                }
            }
        }
        Ok(bytes)
    }

    #[cfg(test)]
    pub(crate) fn metadata_bytes(&self) -> usize {
        let mut state = self.state.lock().expect("healthy test tracker");
        state.batch += 1;
        let batch = state.batch;
        state
            .buffers
            .values()
            .map(|binding| {
                let group = binding.group.upgrade().expect("live attachment metadata");
                if group.seen.swap(batch, Ordering::Relaxed) != batch {
                    group.size()
                } else {
                    0
                }
            })
            .sum()
    }

    fn remove(&self, address: usize, token: u64) {
        let removed = {
            let Ok(mut state) = self.state.lock() else {
                self.live.store(usize::MAX, Ordering::Release);
                return;
            };
            let Some(binding) = state.buffers.remove(&(address, token)) else {
                return;
            };
            let entry = state
                .weights
                .get_mut(&binding.weight.key)
                .expect("registered lease");
            entry.owners -= 1;
            let weight = if entry.owners == 0 {
                state.weights.remove(&binding.weight.key)
            } else {
                None
            };
            self.live.store(state.buffers.len(), Ordering::Release);
            // Release empty native tree roots as well as every resource owner
            // after the lock. No quota operations occur in the critical section.
            let empty = state.buffers.is_empty().then(|| {
                // An in-flight pin can still own this budget. Its seen epoch
                // must not collide with a later lookup after the empty gap.
                let batch = state.batch;
                let empty = mem::take(&mut *state);
                state.batch = batch;
                empty
            });
            (empty, weight, binding)
        };
        drop(removed);
    }
}

#[must_use]
pub(super) struct Attachment {
    tracker: Arc<Provenance>,
    _claim: Arc<Claim>,
    address: usize,
    token: u64,
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.tracker.remove(self.address, self.token);
    }
}

fn exhausted() -> DataFusionError {
    DataFusionError::ResourcesExhausted("query buffer provenance".into())
}
fn failed() -> DataFusionError {
    DataFusionError::Internal("query buffer provenance unavailable".into())
}

impl fmt::Debug for Provenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Provenance")
            .field("attachments", &self.live.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "provenance_tests.rs"]
mod tests;
