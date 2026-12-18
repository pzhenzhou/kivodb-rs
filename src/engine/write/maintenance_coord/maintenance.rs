//! Automatic maintenance turns, WAL reclamation, and timer scheduling.
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Instant;

use super::checkpoint_state::MaintenanceCapture;
use super::maintenance_state::MaintenanceSample;
use super::runs::RunStore;
#[cfg(test)]
pub(super) use super::table_core::admission_sample;
use super::table_core::{
    Table, available, compaction_lock, compaction_work, index_metadata_requested,
    mark_service_failed,
};
use super::{checkpointing, compaction, garbage, indexing, input, publication};
use crate::api::CheckpointPhase;
use crate::common::identity::RevisionToken;
use crate::domain::error::{EngineError, RetryClass};
use crate::visibility::ReadView;
use crate::wal::ReclaimBoundary;
use crate::write::failed;

/// An additional WAL consumer, distinct from a memory ReadView. The inclusive
/// safe boundary can only advance. Drop releases this runtime consumer. Durable
/// external consumers must retain their own recovery protocol before using this API.
pub struct WalRetention {
    table: Weak<Table>,
    id: u64,
}

impl WalRetention {
    pub fn advance(&self, safe: RevisionToken) -> Result<(), EngineError> {
        let table = self.table.upgrade().ok_or(EngineError::Closed)?;
        if &safe.identity != table.definition.identity() {
            return Err(input::invalid("consumer history mismatch"));
        }
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if safe.revision > p.runs.ingested_revision() {
            return Err(input::invalid("consumer exceeds ingestion"));
        }
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        m.advance_consumer(self.id, safe.revision)?;
        drop(m);
        drop(p);
        table.service.maintenance_lane.request(&table);
        Ok(())
    }
}

impl Drop for WalRetention {
    fn drop(&mut self) {
        if let Some(table) = self.table.upgrade() {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove_consumer(self.id);
            table.service.maintenance_lane.request(&table);
        }
    }
}

pub(super) fn retain_wal(
    table: &Arc<Table>,
    safe: RevisionToken,
) -> Result<WalRetention, EngineError> {
    available(table)?;
    if &safe.identity != table.definition.identity() {
        return Err(input::invalid("consumer history mismatch"));
    }
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    let id = m.retain_consumer(
        safe.revision,
        p.runs.ingested_revision(),
        table.service.config.write.pending_capacity,
    )?;
    Ok(WalRetention {
        table: Arc::downgrade(table),
        id,
    })
}

pub(super) fn sample(table: &Table) -> MaintenanceSample {
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    let snapshot = (p.runs.clone(), p.index.view.clone());
    drop(p);
    let p = snapshot;
    let (retired, mut sample) = m.snapshot_base();
    drop(m);

    sample.base_files = file_count(&p.1);
    {
        let gc = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
        sample.gc_active = gc.active;
        sample.gc_report = gc.report.clone();
        sample.gc_retry = gc.retry.snapshot();
    }
    let c = p.1.checkpoint();
    let q = p.1.queryable();
    let lag = p.0.lag_metrics(c, q);
    sample.queryable_lag = lag.queryable_lag;
    sample.checkpoint_lag = lag.checkpoint_lag;
    sample.uncheckpointed_bytes += lag.uncheckpointed_bytes;
    sample.oldest_uncheckpointed_age = sample
        .oldest_uncheckpointed_age
        .max(lag.oldest_uncheckpointed_age);
    sample.index_backlog_bytes += lag.index_backlog_bytes;
    sample.oldest_unindexed_age = sample.oldest_unindexed_age.max(lag.oldest_unindexed_age);
    sample.result_records = result_records(&p.0, &p.1);
    sample.result_bytes = p.0.result_memory_bytes();
    for (w, bytes, since) in retired.values() {
        if w.strong_count() > 0 {
            sample.retained_view_bytes += bytes;
            sample.oldest_retained_view_age = sample.oldest_retained_view_age.max(since.elapsed());
        }
    }

    // Remove only dead entries from the captured generation. Concurrent additions survive.
    let dead: Vec<_> = retired
        .iter()
        .filter(|(_, (w, _, _))| w.strong_count() == 0)
        .map(|(r, _)| *r)
        .collect();
    for revision in dead {
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_retired(revision);
    }

    table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .populate_retry_sample(&mut sample);
    let summary = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .orphan_summary();
    match compaction_lock(table).map(|state| state.sample(&table.service.config.compaction)) {
        Ok(compaction) => sample.compaction = compaction,
        Err(error) => sample.failure = Some(error),
    }
    let compaction_busy =
        compaction_work(table).is_ok_and(|work| work.lock().is_ok_and(|state| state.busy()));
    sample.compaction_active = summary.compacting || compaction_busy;
    sample.last_orphan = summary.last_orphan;
    sample.orphan_rounds = summary.orphan_rounds;
    sample.possible_orphan_bytes = summary.possible_orphan_bytes;
    sample
}

pub(super) fn start_timer(table: &Arc<Table>) {
    table.timer_done.send_replace(false);
    let weak = Arc::downgrade(table);
    table.service.executors.checkpoint.spawn(async move {
        loop {
            let Some(t) = weak.upgrade() else {
                return;
            };
            let mut changed = t.index_changed.subscribe();
            let mut deferred = t.compaction_deferred.subscribe();
            if t.index_stopped.load(Ordering::Acquire) {
                t.timer_done.send_replace(true);
                return;
            }
            let c = &t.service.config.checkpoint;
            let delay = if c.interval.is_zero() {
                c.retry_interval
            } else {
                c.retry_interval.min(c.interval)
            };
            if indexing::retry_due(&t) {
                t.service.index_lane.request(&t);
            }
            observe(&t).await;
            let queries = t.service.queries.clone();
            let deadline = *deferred.borrow_and_update();
            let wait = deadline
                .filter(|end| *end > tokio::time::Instant::now() && queries.active_queries() > 0);
            t.service.maintenance_lane.request(&t);
            drop(t);
            // Only histories with deferred work subscribe to foreground idle.
            // Keep the original timer and shutdown/index wakeups armed.
            tokio::select! {
                _ = tokio::time::sleep(delay) => {},
                _ = changed.changed() => {},
                _ = deferred.changed() => {},
                _ = async {
                    let Some(end) = wait else {return};
                    tokio::select! {
                        _ = tokio::time::sleep_until(end) => {},
                        _ = queries.foreground_idle() => {},
                    }
                }, if wait.is_some() => {},
            }
        }
    });
}

async fn observe(table: &Arc<Table>) {
    if table.service.config.backlog.enabled && table.service.config.backlog.wal_high_bytes > 0 {
        let Ok(slot) = table
            .service
            .observation_slots
            .clone()
            .acquire_owned()
            .await
        else {
            return;
        };
        let store = table.service.store.clone();
        let identity = table.definition.identity().clone();
        #[cfg(test)]
        let fail = table.backlog.lock().unwrap().fail_observation;
        let observed = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            #[cfg(test)]
            if fail {
                return Err(crate::wal::WalError::Failed);
            }
            store.observed_bytes(&identity)
        })
        .await;
        let bytes = match observed {
            Ok(Ok(n)) => Some(n),
            _ => None,
        };
        table
            .backlog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe_wal(bytes, Instant::now());
    }
}

fn wal_error(e: crate::wal::WalError) -> EngineError {
    EngineError::WalMaintenance(Arc::new(e))
}

/// Gate new automatic checks only. Never defer an existing build or handoff.
fn automatic_selection(table: &Table) -> bool {
    let config = &table.service.config.compaction;
    let Ok(state) = compaction_lock(table) else {
        return false;
    };
    if !state.enabled(config) {
        return false;
    }
    let dirty = state.is_dirty();
    let periodic = state.periodic_due(config);
    let urgent = state.urgent(config);
    drop(state);
    if !(dirty
        || periodic
            && table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .compaction_interval_due(config.interval))
    {
        return false;
    }
    if urgent || table.service.queries.active_queries() == 0 {
        return true;
    }
    let now = tokio::time::Instant::now();
    let end = *table.compaction_deferred.borrow();
    if let Some(end) = end {
        return now >= end;
    }
    // One normal compaction period is the maximum headroom deferral.
    table
        .compaction_deferred
        .send_replace(Some(now + config.interval));
    false
}

pub(super) async fn turn(table: &Arc<Table>) {
    if table.service.health.is_failed() {
        return;
    }
    garbage::schedule(table);
    let Ok(slot) = table.service.maintenance_cpu.clone().acquire_owned().await else {
        return;
    };
    // Pending authority resolution has priority over admission and reclaim debt.
    let pending = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pending_id_and_active();
    if let Some((id, active)) = pending {
        if publication::retry_cleanup(table).await.is_err() {
            super::table_core::mark_service_failed(&table.service);
            return;
        }
        if !active
            && table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry_ready(Instant::now())
        {
            let _ = publication::resume(table, &id, true);
        }
        return;
    }
    // Release covered memory independently of physical WAL consumer retention.
    let removed = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        let c = p.index.view.checkpoint();
        let removed = p.runs.trim(c);
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remember(&removed);
        let results = if p.index.view.directories.is_some() {
            p.runs.trim_results(c)
        } else {
            Vec::new()
        };
        (removed, results)
    };
    drop(removed);
    let _ = sample(table);
    let Ok((c, q, bytes, rows)) = super::table_core::checkpoint_debt(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let boundary = table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .next_reclaim_boundary(c);
    if let Some(boundary) = boundary {
        let token = RevisionToken {
            identity: table.definition.identity().clone(),
            revision: boundary,
        };
        #[cfg(test)]
        let fail = table
            .maintenance
            .lock()
            .unwrap()
            .take_injected_reclaim_failure();
        let result = async {
            #[cfg(test)]
            if fail {
                return Err(EngineError::Object(
                    crate::object_store::ObjectError::Transient(
                        "injected safe pre-mutation failure".into(),
                    ),
                ));
            }
            let ticket = match table.service.wal.try_reclaim(ReclaimBoundary {
                safe_through: token,
            }) {
                Ok(ticket) => ticket,
                Err(crate::wal::MaintenanceAdmission::Busy) => return Ok(None),
                Err(crate::wal::MaintenanceAdmission::Rejected(error)) => {
                    return Err(wal_error(error));
                }
            };
            let result = ticket.wait().await;
            if matches!(result, Err(crate::wal::WalError::Failed)) {
                mark_service_failed(&table.service);
            }
            result.map(Some).map_err(wal_error)
        }
        .await;
        if table.service.store.is_failed() {
            mark_service_failed(&table.service);
        }
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_reclaim_outcome(boundary, result, &table.service.config.checkpoint);
    }

    let cfg = &table.service.config.checkpoint;
    let MaintenanceCapture {
        round,
        pending,
        blocked,
        target,
        bound,
        attempts,
        failure,
    } = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .maintenance_capture();
    if round.working || pending || blocked || !cfg.publish || !bound {
        return;
    }
    let Ok(backlog_driving) = super::table_core::checkpoint_pressure(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let (driving, ordinary, allow_selection) = table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .evaluate_driving(c, q, backlog_driving, bytes, rows, cfg);
    if !table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .checkpoint_retry_ready(Instant::now())
    {
        return;
    }
    // An installed round and a cleanup debt both own a directory whose cleanup is due.
    if matches!(
        round.phase,
        CheckpointPhase::Install | CheckpointPhase::CleanupDebt
    ) {
        if let Err(e) = checkpointing::discard_local(table).await {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .fail_checkpoint_retry(e, 1, cfg, Instant::now());
        }
        return;
    }
    let (busy, ready, has_readers) = match compaction_work(table)
        .and_then(|work| Ok(work.lock().map_err(|_| failed())?.status()))
    {
        Ok(status) => status,
        Err(_) => {
            mark_service_failed(&table.service);
            return;
        }
    };
    let compacting = round.compacting
        || ready
        || (!busy && allow_selection && c > 0 && has_readers && automatic_selection(table));
    let exact_rewrite = match table
        .publication
        .lock()
        .map_err(|_| failed())
        .map(|publication| publication.index.view.clone())
        .and_then(|view| index_metadata_requested(table, &view))
    {
        Ok(requested) => requested,
        Err(_) => {
            mark_service_failed(&table.service);
            return;
        }
    };
    if !compacting && !exact_rewrite && (!driving || c == q) {
        return;
    }
    if let Some(error) = failure {
        // These permits are known temporary competition, not a static capacity failure.
        use crate::write::checkpoint_dispatch::{HandoffCapacity, handoff_capacity};
        // No pending CAS, no active owner. Only unpublished aggregate
        // pressure may change the next complete-revision prefix.
        let retry =
            target.filter(|&end| !round.compacting && end > c && aggregate_pressure(&error));
        let quota = handoff_capacity(&error);
        if let Some(ref quota) = quota {
            let available = match quota {
                HandoffCapacity::Exact(e) => e.history.as_ref().is_some_and(|history| {
                    table
                        .service
                        .exact_maintenance
                        .requested(history)
                        .is_ok_and(|requested| !requested)
                }),
                HandoffCapacity::Workspace => table
                    .service
                    .handoff_workspace
                    .available_bytes()
                    .is_ok_and(|bytes| bytes >= table.service.config.write.index_workspace_bytes),
                HandoffCapacity::Index(required) => {
                    let pool = crate::resources::Pool::new(
                        table.service.resources.clone(),
                        "index handoff",
                        table.service.config.write.index_handoff_pool_bytes,
                    );
                    pool.available_permits() as u64 >= *required
                }
            };
            if !available {
                table
                    .maintenance
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .defer_checkpoint_capacity(error, cfg, Instant::now());
                return;
            }
        } else if retry.is_none()
            && !matches!(error, EngineError::PublicationExcluded { .. })
            && !matches!(error.retry_class(), RetryClass::Transient)
        {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .fail_checkpoint_retry(error, 1, cfg, Instant::now());
            return;
        }
        // The owner is idle. Cleanup completes before a replacement build is eligible.
        let result = checkpointing::discard_local(table).await;
        match result {
            Ok(()) => {
                table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear_round_failure();
                if let Some(end) = retry {
                    let Ok(mut p) = table.publication.lock() else {
                        mark_service_failed(&table.service);
                        return;
                    };
                    p.index.retry_cut = Some((c + ((end - c) / 2).max(1), end == c + 1));
                    drop(p);
                    if end == c + 1 {
                        table
                            .maintenance
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .defer_checkpoint_capacity(error, cfg, Instant::now());
                    }
                } else if quota.is_none()
                    && !matches!(error, EngineError::PublicationExcluded { .. })
                {
                    table
                        .maintenance
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .fail_checkpoint_retry(error, attempts.max(1), cfg, Instant::now());
                }
            }
            Err(e) => table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .fail_checkpoint_retry(e, 1, cfg, Instant::now()),
        }
        return;
    }
    let result = if round.publishable || (round.phase == CheckpointPhase::Idle && ready) {
        publication::publish(table).map(|_| ())
    } else if round.phase == CheckpointPhase::Idle {
        if busy {
            return;
        }
        if compacting {
            compaction::request(table, compaction::Request::Automatic).map(|_| ())
        } else {
            checkpointing::request_build(table, ordinary && driving).map(|_| ())
        }
    } else {
        Ok(())
    };
    if let Err(e) = result {
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fail_checkpoint_retry(e, 1, cfg, Instant::now());
    }
    drop(slot);
}

pub(super) fn file_count(view: &ReadView) -> u64 {
    view.directories()
        .and_then(|directory| directory.files.as_ref())
        .map_or(0, |files| files.directory.len() as u64)
}

fn result_records(runs: &RunStore, view: &ReadView) -> usize {
    let persisted = view
        .directories()
        .and_then(|snapshot| snapshot.operations.as_ref())
        .map_or(0, |root| match root.summary() {
            crate::storage::analytics::SubtreeSummary::Count(count) => *count as usize,
            _ => 0,
        });
    persisted.saturating_add(runs.uncheckpointed_result_count(view.checkpoint()))
}

fn aggregate_pressure(e: &EngineError) -> bool {
    match e {
        EngineError::ReservationRejected(r) => {
            matches!(r.dimension, "file metadata" | "file temporary")
        }
        EngineError::ResourceExhausted {
            resource: "analytics temporary files" | "checkpoint sort temporary capacity",
        }
        | EngineError::CheckpointCapacity {
            resource:
                "analytics manifest retirement candidates" | "analytics manifest" | "cut file masks",
            ..
        } => true,
        _ => false,
    }
}

#[tokio::test(start_paused = true)]
async fn compaction_headroom_reopens_on_idle_and_has_a_fixed_deadline() {
    use crate::api::ServiceLifecycle;
    use crate::query::tests::{QueryMemory, Registering};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = super::tests::config(&dir);
    cfg.compaction.enabled = true;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (_wal, _service, tables) = super::tests::fixture(&cfg, &["foreground"]).await;
    let table = &tables[0].inner;
    let queries = &table.service.queries;
    let registry = queries.registry();
    let memory = QueryMemory::new(&cfg.query).unwrap();
    let running = || {
        let r = registry
            .register(
                registry.next_id(),
                Registering {
                    table: table.definition.identity().clone(),
                    visibility: crate::query::Visibility::Indexed,
                    memory: memory.view("barrier".into(), 1 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        r.start_running().unwrap();
        r
    };
    let hold = running();
    assert!(!automatic_selection(table));
    let mut idle = Box::pin(queries.foreground_idle());
    assert!(futures_util::poll!(&mut idle).is_pending());
    drop(hold);
    assert!(futures_util::poll!(&mut idle).is_ready());
    assert!(automatic_selection(table));
    let hold = running();
    tokio::time::advance(cfg.compaction.interval / 2).await;
    assert!(!automatic_selection(table));
    tokio::time::advance(cfg.compaction.interval / 2).await;
    assert!(automatic_selection(table));
    assert_eq!(queries.active_queries(), 1);
    drop(hold);
    drop(idle);
    tables[0].close().await.unwrap();
}
