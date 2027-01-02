//! Coalesced origin reads stay owned by the elected query, not a cache task.
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::store::StoreKey;
use crate::domain::error::EngineError;

type Outcome<T> = Result<T, EngineError>;
type Flight<T> = watch::Sender<Option<Outcome<T>>>;

/// The mutex protects election/removal only. No other lock is held with it.
pub(super) struct Flights<T> {
    active: Mutex<HashMap<StoreKey, Arc<Flight<T>>>>,
    #[cfg(test)]
    pub(super) waiter_entered: tokio::sync::Notify,
}

impl<T> Default for Flights<T> {
    fn default() -> Self {
        Self {
            active: Mutex::new(HashMap::new()),
            #[cfg(test)]
            waiter_entered: tokio::sync::Notify::new(),
        }
    }
}

impl<T: Clone> Flights<T> {
    pub(super) async fn read<F: Future<Output = Outcome<T>>>(
        &self,
        key: StoreKey,
        registration: &crate::query::registry::Registration,
        fetch: impl FnOnce() -> F,
    ) -> Outcome<T> {
        loop {
            if registration.is_cancelled() {
                return Err(registration.stop_reason());
            }
            let candidate = Arc::new(watch::channel(None).0);
            let existing = {
                let mut active = self.active.lock().map_err(|_| poisoned())?;
                // Insertion elects exactly one query as the owner of this read.
                match active.entry(key) {
                    Entry::Occupied(entry) => Some(entry.get().clone()),
                    Entry::Vacant(entry) => {
                        entry.insert(candidate.clone());
                        None
                    }
                }
            };
            if let Some(existing) = existing {
                let mut result = existing.subscribe();
                #[cfg(test)]
                self.waiter_entered.notify_one();
                loop {
                    let ready = result.borrow_and_update().clone();
                    if let Some(ready) = ready {
                        match ready {
                            // Each cancelled leader leaves the set. A surviving
                            // waiter uses its own read when it wins the next election.
                            Err(EngineError::Cancelled) => break,
                            other => return other,
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = registration.cancelled() => return Err(registration.stop_reason()),
                        changed = result.changed() => changed.map_err(|_| poisoned())?,
                    }
                }
            } else {
                let leader = Leader {
                    flights: self,
                    key,
                    result: candidate,
                };
                return leader.complete(fetch().await);
            }
        }
    }

    pub(super) async fn read_until<F: Future<Output = Outcome<T>>>(
        &self,
        key: StoreKey,
        deadline: tokio::time::Instant,
        expired: fn() -> EngineError,
        fetch: impl FnOnce() -> F,
    ) -> Outcome<T> {
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(expired());
            }
            let candidate = Arc::new(watch::channel(None).0);
            let existing = {
                let mut active = self.active.lock().map_err(|_| poisoned())?;
                match active.entry(key) {
                    Entry::Occupied(entry) => Some(entry.get().clone()),
                    Entry::Vacant(entry) => {
                        entry.insert(candidate.clone());
                        None
                    }
                }
            };
            if let Some(existing) = existing {
                let mut result = existing.subscribe();
                #[cfg(test)]
                self.waiter_entered.notify_one();
                loop {
                    let ready = result.borrow_and_update().clone();
                    if let Some(ready) = ready {
                        match ready {
                            // A cancelled or shorter-deadline leader leaves the set so
                            // surviving waiters re-elect under their own deadline.
                            Err(
                                EngineError::Cancelled | EngineError::MaintenanceDeadline { .. },
                            ) => break,
                            other => return other,
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(deadline) => return Err(expired()),
                        changed = result.changed() => changed.map_err(|_| poisoned())?,
                    }
                }
            } else {
                let leader = Leader {
                    flights: self,
                    key,
                    result: candidate,
                };
                return leader.complete(fetch().await);
            }
        }
    }
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "read cache flights",
        reason: "flight state unavailable".into(),
    }
}

/// Drop hands off cancellation even when the query future is dropped mid-read.
#[must_use]
struct Leader<'a, T> {
    flights: &'a Flights<T>,
    key: StoreKey,
    result: Arc<Flight<T>>,
}

impl<T: Clone> Leader<'_, T> {
    fn complete(self, outcome: Outcome<T>) -> Outcome<T> {
        // Drop removes the flight before a query-local failure wakes waiters.
        if !outcome.as_ref().is_err_and(super::query_local) {
            self.result.send_replace(Some(outcome.clone()));
        }
        outcome
    }
}

impl<T> Drop for Leader<'_, T> {
    fn drop(&mut self) {
        let removed = match self.flights.active.lock() {
            Ok(mut active) => active.remove(&self.key),
            Err(_) => None,
        };
        drop(removed);
        if self.result.borrow().is_none() {
            self.result.send_replace(Some(Err(EngineError::Cancelled)));
        }
    }
}
