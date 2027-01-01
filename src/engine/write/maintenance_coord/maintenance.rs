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
use crate::common::identity::CommitPoint;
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
    pub fn advance(&self, safe: CommitPoint) -> Result<(), EngineError> {
        let table = self.table.upgrade().ok_or(EngineError::Closed)?;
        if &safe.history != table.definition.identity() {
            return Err(input::invalid("consumer history mismatch"));
        }
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if safe.csn > p.runs.committed_csn() {
            return Err(input::invalid("consumer exceeds ingestion"));
        }
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        m.advance_consumer(self.id, safe.csn)?;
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
    safe: CommitPoint,
) -> Result<WalRetention, EngineError> {
    available(table)?;
    if &safe.history != table.definition.identity() {
        return Err(input::invalid("consumer history mismatch"));
    }
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    let id = m.retain_consumer(
        safe.csn,
        p.runs.committed_csn(),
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
    let c = p.1.checkpoint_csn();
    let q = p.1.indexed_csn();
    let lag = p.0.lag_metrics(c, q);
    sample.index_lag = lag.index_lag;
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
    for csn in dead {
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_retired(csn);
    }

    table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .populate_retry_sample(&mut sample);
    let summary = match table.checkpoint.lock() {
        Ok(state) => state.orphan_summary(),
        Err(_) => {
            sample.failure = Some(super::table_core::poisoned(table));
            return sample;
        }
    };
    sample.compaction_active = summary.compacting;
    match compaction_lock(table).and_then(|state| state.sample(&table.service.config.compaction)) {
        Ok((compaction, busy)) => {
            sample.compaction = compaction;
            sample.compaction_active |= busy;
        }
        Err(error) => sample.failure = Some(error),
    }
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
            t.service.maintenance_lane.request(&t);
            drop(t);
            tokio::select! {
                _ = tokio::time::sleep(delay) => {},
                _ = changed.changed() => {},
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
    if table.index_stopped.load(Ordering::Acquire) || !state.enabled(config) {
        return false;
    }
    let ready = state.search_ready(config);
    let released = !ready
        && compaction::account_headroom(table)
            .is_ok_and(|available| state.capacity_released(available.min(config.memory_bytes)));
    if !released && !ready {
        return false;
    }
    let dirty = released || state.is_dirty();
    let periodic = state.periodic_due(config);
    drop(state);
    dirty
        || periodic
            && table
                .maintenance
                .lock()
                .map(|m| m.compaction_interval_due(config.interval))
                .unwrap_or_else(|_| {
                    mark_service_failed(&table.service);
                    false
                })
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
    let pending = match table.checkpoint.lock() {
        Ok(owner) => owner.pending_id_and_active(),
        Err(_) => {
            mark_service_failed(&table.service);
            return;
        }
    };
    if let Some((id, active)) = pending {
        drop(slot);
        if publication::retry_cleanup(table).await.is_err() {
            super::table_core::mark_service_failed(&table.service);
            return;
        }
        if !active
            && table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .authority_ready(Instant::now())
        {
            let _ = publication::resume(table, &id, true);
        }
        return;
    }
    // Release covered memory independently of physical WAL consumer retention.
    let removed = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        let c = p.index.view.checkpoint_csn();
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
        let point = CommitPoint {
            history: table.definition.identity().clone(),
            csn: boundary,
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
            let observer = match table.service.wal.try_reclaim(ReclaimBoundary {
                safe_through: point,
            }) {
                Ok(observer) => observer,
                Err(crate::wal::MaintenanceAdmission::Busy) => return Ok(None),
                Err(crate::wal::MaintenanceAdmission::Rejected(error)) => {
                    return Err(wal_error(error));
                }
            };
            let result = observer.wait().await;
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
        credit_ready,
        round,
        pending,
        blocked,
        target,
        bound,
        attempts,
        failure,
    } = match table.checkpoint.lock() {
        Ok(state) => state.maintenance_capture(),
        Err(_) => return mark_service_failed(&table.service),
    };
    if round.working || pending || blocked || !cfg.publish || !bound {
        return;
    }
    let Ok(pressure) = super::table_core::checkpoint_pressure(table) else {
        mark_service_failed(&table.service);
        return;
    };
    let (driving, ordinary, allow_selection) = {
        let Ok(mut owner) = table.maintenance.lock() else {
            mark_service_failed(&table.service);
            return;
        };
        let decision = owner.evaluate_driving(c, q, pressure.backlog, bytes, rows, cfg);
        owner.pressure(c < q && decision.0, &table.service.pressure);
        // Advisory demand is valid for this decision only. Never latch it in
        // MaintenanceState::driving or authorize an optional rewrite.
        if pressure.credit || credit_ready {
            (true, false, false)
        } else {
            decision
        }
    };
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
    // A ready bundle belongs to Work until handoff. Advancing can use the
    // independent checkpoint slot while construction yields at batch boundaries.
    let advance = driving && c < q;
    // Excess backlog defers an optional transfer even with automatic cuts off.
    if ready && c < q && !ordinary && !advance && round.phase == CheckpointPhase::Idle {
        return;
    }
    // When Drain targets I > Q, wait for indexing before handing off a
    // ready rewrite. An already dispatched publication always finishes.
    if driving && !ordinary && c == q && round.phase == CheckpointPhase::Idle {
        return;
    }
    let compacting = round.compacting
        || (ready && !advance)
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
                match table.checkpoint.lock() {
                    Ok(mut state) => state.clear_round_failure(),
                    Err(_) => return mark_service_failed(&table.service),
                }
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
    let result = if round.publishable
        || (round.phase == CheckpointPhase::Idle && ready && !advance && !exact_rewrite)
    {
        publication::publish(table).map(|_| ())
    } else if round.phase == CheckpointPhase::Idle {
        if busy && !advance && !exact_rewrite {
            return;
        }
        if compacting && !exact_rewrite {
            compaction::request(table, compaction::Request::Automatic).map(|_| ())
        } else {
            let intent = if pressure.credit && advance {
                checkpointing::BuildIntent::Credit
            } else {
                checkpointing::BuildIntent::Normal
            };
            checkpointing::request_build(table, intent).map(|_| {
                use crate::common::metrics::Pressure;
                let trigger = if pressure.backlog || pressure.credit {
                    Pressure::Urgent
                } else {
                    Pressure::Normal
                };
                trigger.add(1);
            })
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
    persisted.saturating_add(runs.uncheckpointed_result_count(view.checkpoint_csn()))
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
async fn m9_s1c_automatic_selection_tracks_waiters_without_blocking() {
    use crate::api::ServiceLifecycle;
    use crate::query::tests::{QueryMemory, Registering};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = super::tests::config(&dir);
    cfg.compaction.enabled = true;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let (_wal, _service, tables) = super::tests::fixture(&cfg, &["foreground", "other"]).await;
    let table = &tables[0].inner;
    let queries = &table.service.queries;
    let registry = queries.registry();
    let memory = QueryMemory::new(&cfg.query).unwrap();
    let running = || {
        let r = registry
            .register(
                registry.next_id(),
                Registering {
                    table: tables[1].inner.definition.identity().clone(),
                    visibility: crate::query::Visibility::Indexed,
                    memory: memory.view("barrier".into(), 1 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        assert!(automatic_selection(table));
        assert!(table.service.pressure.contended());
        r.start_running().unwrap();
        r
    };
    let hold = running();
    assert!(automatic_selection(table));
    let mut idle = Box::pin(queries.foreground_idle());
    assert!(futures_util::poll!(&mut idle).is_pending());
    drop(hold);
    assert!(futures_util::poll!(&mut idle).is_ready());
    assert!(automatic_selection(table));
    let hold = running();
    tokio::time::advance(cfg.compaction.interval / 2).await;
    assert!(automatic_selection(table));
    tokio::time::advance(cfg.compaction.interval / 2).await;
    assert!(automatic_selection(table));
    assert_eq!(queries.active_queries(), 1);
    drop(hold);
    drop(idle);
    use crate::api::Writer;
    use crate::write::tests::{batch, until};
    let ledger = &table.service.resources;
    let capacity = cfg.write.queue_capacity as u64;
    let full = ledger
        .reserve(
            &mut ledger.lock(),
            vec![crate::resources::Claim::global(
                "accepted requests",
                capacity,
                capacity,
            )],
            "queued write",
        )
        .unwrap();
    let writer = &tables[1];
    let mut waiting = Box::pin(writer.submit_put(batch(vec![1])));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(automatic_selection(table));
    assert!(table.service.pressure.contended());
    drop(waiting);
    drop(full);
    assert!(automatic_selection(table));
    writer
        .inner
        .hooks
        .pause_ingest
        .store(true, Ordering::Release);
    let accepted = writer.try_submit_put(batch(vec![2])).unwrap();
    until(|| writer.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    drop(accepted);
    assert!(automatic_selection(table));
    writer.inner.hooks.release();
    until(|| !table.service.pressure.contended()).await;
    tables[1].close().await.unwrap();
    tables[0].close().await.unwrap();
}
