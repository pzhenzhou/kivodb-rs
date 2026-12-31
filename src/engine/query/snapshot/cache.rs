//! Per-table singleflight cache for `(Q, I]` increment resolution.
//!
//! Concurrent `RealTime` queries and `Update`/`Delete` row lookups on the same
//! table share a single active resolution chain and extend incrementally from
//! `I_prev` to `I_curr` instead of rebuilding `(Q, I]` from scratch.
//!
//! Each table slot holds only a `Weak<CachedIncrement>`. Strong ownership stays
//! on active resolved `QuerySnapshot` values, so idle tables retain zero
//! `IndexSnapshot` state, zero `RunPin` leases, and zero `ReaderLease` entries.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use tokio::runtime::Handle;
use tokio::sync::Mutex as AsyncMutex;

use super::{
    BaseCoverage, Delta, Parts, QuerySnapshot, memory_error, merge_base_coverage,
    resolution_budget, resolve_base_coverage, shrink_grant,
};
use crate::common::config::WriteConfig;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::index::{IndexSnapshot, snapshot};
use crate::query::registry::Registration;

/// Resolved `(Q, through]` increment shared among active snapshots on one table.
pub(super) struct CachedIncrement {
    view_generation: crate::visibility::ViewGeneration,
    base_indexed_csn: crate::common::identity::CommitSeq,
    base_roots: Weak<IndexSnapshot>,
    through: u64,
    roots: Arc<IndexSnapshot>,
    coverage: BaseCoverage,
    roots_retained_bytes: u64,
    retained_bytes: u64,
}

struct TableSlot {
    // Async singleflight coordinator intentionally held across `spawn_blocking`
    // so concurrent resolutions on one table coalesce and extend incrementally.
    turn: AsyncMutex<Option<Weak<CachedIncrement>>>,
}

/// Shared coordinator owned by `QueryService` for all tables of one database.
#[derive(Default)]
pub(crate) struct IncrementCache {
    tables: Mutex<HashMap<TableHistory, Arc<TableSlot>>>,
    #[cfg(test)]
    built_revisions: std::sync::atomic::AtomicUsize,
}

impl IncrementCache {
    fn slot(&self, identity: &TableHistory) -> Result<Arc<TableSlot>, EngineError> {
        let mut tables = self.tables.lock().map_err(|_| poisoned())?;
        Ok(tables
            .entry(identity.clone())
            .or_insert_with(|| {
                Arc::new(TableSlot {
                    turn: AsyncMutex::new(None),
                })
            })
            .clone())
    }

    pub(crate) fn remove_table(&self, identity: &TableHistory) {
        let removed = match self.tables.lock() {
            Ok(mut tables) => tables.remove(identity),
            Err(_) => None,
        };
        drop(removed);
    }

    #[cfg(test)]
    pub(crate) fn built_revisions(&self) -> usize {
        self.built_revisions
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Resolve a pinned `(Q, I]` increment, reusing or incrementally extending
    /// any active `CachedIncrement` for the same `(identity, epoch, Q, roots)`.
    pub(crate) async fn resolve(
        &self,
        mut snapshot: QuerySnapshot,
        read: &Handle,
        write: &WriteConfig,
        registration: Option<Arc<Registration>>,
        cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Result<QuerySnapshot, EngineError> {
        if !matches!(snapshot.parts().delta, Delta::Pinned(_)) {
            return Ok(snapshot);
        }
        let identity = snapshot.parts().view.identity().clone();
        let slot = self.slot(&identity)?;
        let mut guard = match &registration {
            Some(reg) => {
                tokio::select! {
                    biased;
                    _ = reg.cancelled() => return Err(reg.stop_reason()),
                    guard = slot.turn.lock() => guard,
                }
            }
            None => slot.turn.lock().await,
        };
        if cancelled() {
            return Err(EngineError::Cancelled);
        }

        let target = snapshot
            .increment()
            .expect("only pinned snapshots enter resolution")
            .delta
            .interval()
            .1;
        let view_generation = snapshot.parts().view.view_generation;
        let base_indexed_csn = snapshot.parts().view.indexed_csn();
        let base_roots = snapshot.parts().view.roots.clone();

        let previous = guard.as_ref().and_then(Weak::upgrade);
        let matches_base = previous.as_ref().is_some_and(|cached| {
            cached.view_generation == view_generation
                && cached.base_indexed_csn == base_indexed_csn
                && cached
                    .base_roots
                    .upgrade()
                    .is_some_and(|roots| Arc::ptr_eq(&roots, &base_roots))
        });

        // Case 1: exact match on an active resolved increment (zero blocking work).
        if matches_base && let Some(cached) = previous.as_ref().filter(|c| c.through == target) {
            let parts = snapshot
                .parts
                .take()
                .expect("resolution owns snapshot parts");
            let Delta::Pinned(increment) = parts.delta else {
                unreachable!("only pinned snapshots enter resolution");
            };
            let tail = parts.view.tail().extend(&increment.delta)?;
            let mut view = (*parts.view).clone();
            view.roots = cached.roots.clone();
            view.tail = tail;
            view.indexed_csn = target;
            let mut grant = parts.grant;
            shrink_grant(&mut grant, cached.retained_bytes);
            snapshot.parts = Some(Parts {
                view: Arc::new(view),
                delta: Delta::Resolved {
                    coverage: cached.coverage.clone(),
                    _cached: Some(cached.clone()),
                },
                grant,
                release_owner: parts.release_owner,
            });
            return Ok(snapshot);
        }

        // Case 2: incremental prefix extension from `cached.through` to `target`.
        let extend_from = if matches_base {
            previous.as_ref().filter(|c| c.through < target).cloned()
        } else {
            None
        };

        let write = write.clone();
        let queued_at = std::time::Instant::now();
        let (mut snapshot, resolved, built_revs) = read
            .spawn_blocking(move || {
                if let Some(registration) = &registration {
                    registration.record_read_blocking_queue(queued_at.elapsed());
                }
                let parts = snapshot
                    .parts
                    .take()
                    .expect("resolution owns snapshot parts");
                let Delta::Pinned(increment) = parts.delta else {
                    unreachable!("only pinned snapshots enter resolution");
                };
                let (delta_pin, start_roots, prev_coverage, prev_roots_retained) =
                    match &extend_from {
                        Some(cached) => (
                            increment.delta.subinterval(cached.through, target)?,
                            cached.roots.clone(),
                            Some(&cached.coverage),
                            cached.roots_retained_bytes,
                        ),
                        None => (increment.delta.clone(), parts.view.roots.clone(), None, 0),
                    };
                let workspace = delta_pin.records().try_fold(0_u64, |sum, raw| {
                    sum.checked_add(raw.q_workspace).ok_or_else(memory_error)
                })?;
                let built = snapshot::build_at(
                    &start_roots,
                    parts.view.schema(),
                    parts.view.directories().map(AsRef::as_ref),
                    &delta_pin,
                    &resolution_budget(&write, workspace),
                    &cancelled,
                )
                .map_err(|error| match error {
                    EngineError::Closed if cancelled() => EngineError::Cancelled,
                    other => other,
                })?;
                if built.through != target {
                    return Err(failure::corrupt("increment resolution did not reach I"));
                }
                let built_revs = built.revisions;
                let tail = parts.view.tail().extend(&increment.delta)?;
                let mut view = (*parts.view).clone();
                let roots = Arc::new(built.roots);
                let delta_coverage = resolve_base_coverage(
                    &view,
                    &roots,
                    base_indexed_csn,
                    &built.new_keys,
                    workspace,
                    &cancelled,
                )?;
                let coverage = match prev_coverage {
                    Some(existing) => merge_base_coverage(existing, delta_coverage),
                    None => delta_coverage,
                };
                let roots_retained_bytes = prev_roots_retained.saturating_add(built.retained_bytes);
                let retained_bytes = roots_retained_bytes.saturating_add(coverage.retained_bytes());
                let cached = Arc::new(CachedIncrement {
                    view_generation,
                    base_indexed_csn,
                    base_roots: Arc::downgrade(&base_roots),
                    through: target,
                    roots: roots.clone(),
                    coverage: coverage.clone(),
                    roots_retained_bytes,
                    retained_bytes,
                });
                view.roots = roots;
                view.tail = tail;
                view.indexed_csn = target;
                let mut grant = parts.grant;
                shrink_grant(&mut grant, retained_bytes);
                snapshot.parts = Some(Parts {
                    view: Arc::new(view),
                    delta: Delta::Resolved {
                        coverage,
                        _cached: Some(cached.clone()),
                    },
                    grant,
                    release_owner: parts.release_owner,
                });
                Ok::<_, EngineError>((snapshot, cached, built_revs))
            })
            .await
            .map_err(|error| EngineError::ComponentFailed {
                component: "increment resolution",
                reason: error.to_string(),
            })??;

        #[cfg(test)]
        self.built_revisions
            .fetch_add(built_revs, std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        let _ = built_revs;

        if !matches_base || previous.as_ref().is_none_or(|c| c.through < target) {
            *guard = Some(Arc::downgrade(&resolved));
        }
        // Keep `snapshot` alive until after `guard` is updated so its strong
        // reference keeps the newly stored `Weak` alive for waiting callers.
        drop(guard);
        let _ = &mut snapshot;
        Ok(snapshot)
    }
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "increment resolution cache",
        reason: "cache lock unavailable".into(),
    }
}
