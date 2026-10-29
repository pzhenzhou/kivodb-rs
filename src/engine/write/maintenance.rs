//! Automatic turns share the index/checkpoint scheduler. Timers hold no work slot.
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use super::indexing::Scheduler;
use super::retry::Retry;
use super::{RawRecord, Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RetryClass, RevisionToken};
use crate::wal::ReclaimBoundary;

#[derive(Clone, Debug, Default)]
pub struct MaintenanceSample {
    pub gc_active: bool,
    pub gc_report: Option<crate::gc::GcReport>,
    pub gc_retry: super::RetrySample,
    pub base_files: u64,
    pub compaction_active: bool,
    pub compaction: super::compaction::Sample,
    pub queryable_lag: u64,
    pub checkpoint_lag: u64,
    pub uncheckpointed_bytes: u64,
    pub oldest_uncheckpointed_age: Duration,
    pub index_backlog_bytes: u64,
    pub oldest_unindexed_age: Duration,
    pub result_records: usize,
    pub result_bytes: u64,
    pub result_capacity: usize,
    pub retained_view_bytes: u64,
    pub oldest_retained_view_age: Duration,
    pub reclaimed_through: u64,
    pub reclaim_pending: Option<u64>,
    pub wal_bytes_before_purge: u64,
    pub wal_bytes_after_purge: u64,
    pub reclaim_attempts: u64,
    pub queue_time: Duration,
    pub turns: u64,
    pub retry_exhausted: bool,
    pub failure: Option<EngineError>,
    pub last_orphan: Option<super::publication::OrphanDiagnostic>,
    pub orphan_rounds: u64,
    pub possible_orphan_bytes: u64,
    pub checkpoint_retry: super::RetrySample,
    pub reclaim_retry: super::RetrySample,
}
pub(super) struct State {
    #[cfg(test)]
    pub(super) fail_reclaims: usize,
    requested: u64,
    driving: bool,
    pub(super) checkpoint_retry: Retry,
    reclaim_retry: Retry,
    last_checkpoint: Instant,
    pub(super) last_compaction: Instant,
    authorized: u64,
    consumers: HashMap<u64, u64>,
    next_consumer: u64,
    retained_bytes: Arc<std::sync::atomic::AtomicU64>,
    retired_raw_bytes: Arc<std::sync::atomic::AtomicU64>,
    retired: imbl::HashMap<u64, (Weak<crate::storage::Retention>, u64, Instant)>,
    bases: imbl::HashMap<u64, (Weak<crate::storage::Retention>, u64, Instant)>,
    sample: MaintenanceSample,
    queued_at: Option<Instant>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            fail_reclaims: 0,
            requested: 0,
            driving: false,
            checkpoint_retry: Retry::default(),
            reclaim_retry: Retry::default(),
            last_checkpoint: Instant::now(),
            last_compaction: Instant::now(),
            authorized: 0,
            consumers: HashMap::new(),
            next_consumer: 0,
            retained_bytes: Arc::default(),
            retired_raw_bytes: Arc::default(),
            retired: imbl::HashMap::new(),
            bases: imbl::HashMap::new(),
            sample: MaintenanceSample::default(),
            queued_at: None,
        }
    }
}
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
            return Err(super::input::invalid("consumer history mismatch"));
        }
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if safe.revision > p.runs.ingested {
            return Err(super::input::invalid("consumer exceeds ingestion"));
        }
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        let old = m.consumers.get_mut(&self.id).ok_or(EngineError::Closed)?;
        if safe.revision < *old {
            return Err(super::input::invalid("consumer boundary regressed"));
        }
        *old = safe.revision;
        drop(m);
        drop(p);
        table.service.scheduler.request_maintenance(&table);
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
                .consumers
                .remove(&self.id);
            table.service.scheduler.request_maintenance(&table);
        }
    }
}
impl WriteTable {
    /// Coalesce a full maintenance request through the captured I. A later I is
    /// a follow-up target, never a mutation of an in-progress checkpoint input.
    /// Observe completion with await_checkpoint. Dropping the observer cancels nothing.
    pub fn request_maintenance(&self) -> Result<RevisionToken, EngineError> {
        self.available()?;
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let token = RevisionToken {
            identity: self.identity().clone(),
            revision: p.runs.ingested,
        };
        let mut m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        m.requested = m.requested.max(token.revision);
        m.driving = true;
        // Expedite only a completed recoverable round; never reset active work.
        if !m.checkpoint_retry.stopped {
            m.checkpoint_retry.next = Instant::now();
        }
        if !m.reclaim_retry.stopped {
            m.reclaim_retry.next = Instant::now();
        }
        drop(m);
        drop(p);
        self.inner
            .service
            .scheduler
            .request_maintenance(&self.inner);
        Ok(token)
    }

    pub fn retain_wal(&self, safe: RevisionToken) -> Result<WalRetention, EngineError> {
        self.available()?;
        if &safe.identity != self.identity() {
            return Err(super::input::invalid("consumer history mismatch"));
        }
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if safe.revision < m.authorized || safe.revision > p.runs.ingested {
            return Err(super::input::invalid(
                "consumer starts outside retained WAL",
            ));
        }
        if m.consumers.len() >= self.inner.service.config.write.pending_capacity {
            return Err(EngineError::ResourceExhausted {
                resource: "WAL consumers",
            });
        }
        m.next_consumer = m
            .next_consumer
            .checked_add(1)
            .ok_or_else(|| super::input::invalid("consumer ID exhausted"))?;
        let id = m.next_consumer;
        m.consumers.insert(id, safe.revision);
        Ok(WalRetention {
            table: Arc::downgrade(&self.inner),
            id,
        })
    }

    pub fn maintenance_sample(&self) -> MaintenanceSample {
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let snapshot = (p.runs.clone(), p.index.view.clone());
        drop(p);
        let p = snapshot;
        let retired = m.retired.clone();
        let bases = m.bases.clone();
        let mut sample = m.sample.clone();
        drop(m);

        sample.base_files = file_count(&p.1);
        {
            let gc = self.inner.garbage.lock().unwrap_or_else(|e| e.into_inner());
            sample.gc_active = gc.active;
            sample.gc_report = gc.report.clone();
            sample.gc_retry = gc.retry.snapshot();
        }
        let c = p.1.checkpoint();
        let q = p.1.queryable();
        sample.queryable_lag = p.0.ingested - q;
        sample.checkpoint_lag = p.0.ingested - c;
        for (revision, raw) in &p.0.runs {
            if *revision > c {
                sample.uncheckpointed_bytes += raw.logical_bytes();
                sample.oldest_uncheckpointed_age = sample
                    .oldest_uncheckpointed_age
                    .max(raw.ingested_at.elapsed());
            }
            if *revision > q {
                sample.index_backlog_bytes += raw.logical_bytes();
                sample.oldest_unindexed_age =
                    sample.oldest_unindexed_age.max(raw.ingested_at.elapsed());
            }
        }
        sample.result_records = p.0.results.len();
        sample.result_bytes =
            p.0.results
                .keys()
                .map(|id| id.as_str().len() as u64 + 256)
                .sum();
        sample.result_capacity = self.inner.service.config.checkpoint.max_result_records;
        for (w, bytes, since) in retired.values() {
            if w.strong_count() > 0 {
                sample.retained_view_bytes += bytes;
                sample.oldest_retained_view_age =
                    sample.oldest_retained_view_age.max(since.elapsed());
            }
        }
        for (w, bytes, since) in bases.values() {
            if w.strong_count() > 0 {
                sample.retained_view_bytes += bytes;
                sample.oldest_retained_view_age =
                    sample.oldest_retained_view_age.max(since.elapsed());
            }
        }
        // Remove only dead entries from the captured generation. Concurrent additions survive.
        let dead: Vec<_> = retired
            .iter()
            .filter(|(_, (w, _, _))| w.strong_count() == 0)
            .map(|(r, _)| *r)
            .collect();
        for revision in dead {
            let removed = self
                .inner
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retired
                .remove(&revision);
            drop(removed);
        }
        for (generation, (owner, _, _)) in &bases {
            if owner.strong_count() == 0 {
                let removed = self
                    .inner
                    .maintenance
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .bases
                    .remove(generation);
                drop(removed);
            }
        }
        let m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        sample.checkpoint_retry = m.checkpoint_retry.snapshot();
        sample.reclaim_retry = m.reclaim_retry.snapshot();
        sample.failure = sample
            .checkpoint_retry
            .failure
            .clone()
            .or_else(|| sample.reclaim_retry.failure.clone());
        sample.retry_exhausted =
            (m.checkpoint_retry.stopped || m.reclaim_retry.stopped) && sample.failure.is_some();
        drop(m);
        let s = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match super::compaction::sample(&self.inner) {
            Ok(compaction) => sample.compaction = compaction,
            Err(error) => sample.failure = Some(error),
        }
        sample.compaction_active = (s.compacting() && s.phase != CheckpointPhase::Idle)
            || super::compaction::work(&self.inner).is_ok_and(|work| {
                work.lock()
                    .is_ok_and(|state| state.phase != CheckpointPhase::Idle)
            });
        sample.last_orphan = s.last_orphan.clone();
        sample.orphan_rounds = s.orphan_rounds;
        sample.possible_orphan_bytes = s.possible_orphan_bytes;
        sample
    }
}
pub(super) fn remember(table: &Table, removed: &[Arc<RawRecord>]) {
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    for raw in removed {
        raw.retention
            .retire(&m.retired_raw_bytes, raw.logical_bytes());
        m.retired.entry(raw.record.revision).or_insert_with(|| {
            (
                Arc::downgrade(&raw.retention),
                raw.logical_bytes(),
                Instant::now(),
            )
        });
    }
}
pub(super) fn installed(table: &Table, old: &super::ReadView, c: u64) {
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(base) = old.resident_base() {
        base._lease.retire(&m.retained_bytes, base.bytes);
        m.bases.insert(
            base.manifest.generation,
            (Arc::downgrade(&base._lease), base.bytes, Instant::now()),
        );
    }
    m.last_checkpoint = Instant::now();
    m.checkpoint_retry.success();
    if m.requested <= c {
        m.driving = false;
    }
}
pub(super) fn recovered(table: &Table, reclaimed: u64) {
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    m.authorized = reclaimed;
    m.sample.reclaimed_through = reclaimed;
}

#[derive(Default)]
pub(super) struct Queue {
    ready: VecDeque<Arc<Table>>,
    workers: usize,
}
impl Scheduler {
    pub(super) fn request_maintenance(self: &Arc<Self>, table: &Arc<Table>) {
        let mut q = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire)
            || table.maintenance_scheduled.swap(true, Ordering::AcqRel)
        {
            return;
        }
        table.maintenance_idle.send_replace(false);
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queued_at = Some(Instant::now());
        q.ready.push_back(table.clone());
        if q.workers < table.service.config.checkpoint.workers {
            q.workers += 1;
            let scheduler = self.clone();
            tokio::spawn(async move {
                scheduler.maintenance_turns().await;
            });
        }
    }

    async fn maintenance_turns(self: Arc<Self>) {
        loop {
            let table = {
                let mut q = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
                match q.ready.pop_front() {
                    Some(t) => t,
                    None => {
                        q.workers -= 1;
                        return;
                    }
                }
            };
            {
                let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(t) = m.queued_at.take() {
                    m.sample.queue_time += t.elapsed();
                }
                m.sample.turns += 1;
            }
            let scheduler = self.clone();
            tokio::spawn(async move {
                if !table.index_stopped.load(Ordering::Acquire) {
                    let child = table.clone();
                    if tokio::spawn(async move { turn(&child).await })
                        .await
                        .is_err()
                    {
                        table.service.mark_failed();
                    }
                }
                // Barriers observe terminal maintenance failures through health.
                if failure(&table).is_some() {
                    table
                        .service
                        .health_changed
                        .send_modify(|n| *n = n.wrapping_add(1));
                }
                let _q = scheduler
                    .maintenance
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                table.maintenance_scheduled.store(false, Ordering::Release);
                table.maintenance_idle.send_replace(true);
            });
        }
    }
}
pub(super) fn start_timer(table: &Arc<Table>) {
    table.timer_done.send_replace(false);
    let weak = Arc::downgrade(table);
    tokio::spawn(async move {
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
            if super::indexing::retry_due(&t) {
                t.service.scheduler.request(&t);
            }
            observe(&t).await;
            t.service.scheduler.request_maintenance(&t);
            drop(t);
            tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = changed.changed() => {} }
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
        table.backlog.lock().unwrap_or_else(|e| e.into_inner()).wal = match observed {
            Ok(Ok(n)) => Some((n, Instant::now())),
            _ => None,
        };
    }
}
fn wal_error(e: crate::wal::WalError) -> EngineError {
    EngineError::WalMaintenance(Arc::new(e))
}
pub(super) async fn turn(table: &Arc<Table>) {
    if table.service.failed.load(Ordering::Acquire) {
        return;
    }
    super::garbage::schedule(table);
    let Ok(slot) = table.service.maintenance_cpu.clone().acquire_owned().await else {
        return;
    };
    let writer = WriteTable {
        inner: table.clone(),
    };
    // Pending authority resolution has priority over admission and reclaim debt.
    let pending = {
        let s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        s.pending.as_ref().map(|p| (p.id.clone(), s.active))
    };
    if let Some((id, active)) = pending {
        if !active
            && table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry
                .ready(Instant::now())
        {
            let _ = writer.recover_publication(&id);
        }
        return;
    }
    // Release covered memory independently of physical WAL consumer retention.
    let removed = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        let c = p.index.view.checkpoint();
        let removed = p.runs.trim(c);
        remember(table, &removed);
        let results = if p.index.view.directories.is_some() {
            p.runs.trim_results(c)
        } else {
            Vec::new()
        };
        (removed, results)
    };
    drop(removed);
    let diagnostic = writer.clone();
    let sample = match tokio::task::spawn_blocking(move || diagnostic.maintenance_sample()).await {
        Ok(sample) => sample,
        Err(_) => {
            table.service.mark_failed();
            return;
        }
    };
    let (c, q) = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        (p.index.view.checkpoint(), p.index.view.queryable())
    };
    let boundary = {
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        let safe = m.consumers.values().copied().fold(c, u64::min);
        if m.sample.reclaim_pending.is_none() && safe > m.sample.reclaimed_through {
            m.authorized = m.authorized.max(safe);
            m.sample.reclaim_pending = Some(safe);
        }
        m.sample
            .reclaim_pending
            .filter(|_| m.reclaim_retry.ready(Instant::now()))
    };
    if let Some(boundary) = boundary {
        let token = RevisionToken {
            identity: table.definition.identity().clone(),
            revision: boundary,
        };
        #[cfg(test)]
        let fail = {
            let mut m = table.maintenance.lock().unwrap();
            let fail = m.fail_reclaims > 0;
            m.fail_reclaims = m.fail_reclaims.saturating_sub(1);
            fail
        };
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
                table.service.mark_failed();
            }
            result.map(Some).map_err(wal_error)
        }
        .await;
        if table.service.store.is_failed() {
            table.service.mark_failed();
        }
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        m.sample.reclaim_attempts += 1;
        match result {
            Ok(Some(report)) => {
                m.sample.reclaimed_through = boundary;
                m.sample.reclaim_pending = None;
                m.sample.wal_bytes_before_purge = report.observed_bytes_before;
                m.sample.wal_bytes_after_purge = report.observed_bytes_after;
                m.reclaim_retry.success();
            }
            Ok(None) => {
                m.sample.reclaim_attempts -= 1;
            }
            Err(error) => {
                m.reclaim_retry
                    .fail(error, 1, &table.service.config.checkpoint, Instant::now());
            }
        }
    }

    let cfg = &table.service.config.checkpoint;
    let (active, phase, pending, failure, used, bound, blocked, attempts) = {
        let s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        (
            s.active || s.input.is_some() || s.cleaning,
            s.phase,
            s.pending.is_some(),
            s.cleanup_failure.clone().or_else(|| s.failure.clone()),
            s.used,
            s.remote.is_some(),
            s.blocked.is_some(),
            s.attempts as usize,
        )
    };
    if active || pending || blocked || !cfg.publish || !bound {
        return;
    }
    let failed_compaction = {
        let state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.compacting()
            && phase == CheckpointPhase::Idle
            && failure.is_some()
            && state.debt.is_none()
            && state.cleanup_failure.is_none()
    };
    if failed_compaction {
        // Compaction owns its bounded retry policy. Its capacity cannot stop flush.
        let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.failure = None;
        drop(state);
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoint_retry
            .success();
        return;
    }
    let backlog_driving = super::backlog::needs_checkpoint(table);
    let driving = {
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        if c < q
            && (backlog_driving
                || (cfg.trigger_bytes > 0 && sample.uncheckpointed_bytes >= cfg.trigger_bytes)
                || (!cfg.interval.is_zero() && m.last_checkpoint.elapsed() >= cfg.interval))
        {
            m.driving = true;
        }
        m.driving
    };
    {
        let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        if !m.checkpoint_retry.ready(Instant::now()) {
            return;
        }
    }
    if phase == CheckpointPhase::Install {
        if let Err(e) = writer.discard_local_checkpoint().await {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry
                .fail(e, 1, cfg, Instant::now());
        }
        return;
    }
    let compacting = {
        let s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        (s.compacting() && (phase != CheckpointPhase::Idle || failure.is_some()))
            || (!driving
                && c > 0
                && super::compaction::sample(table).is_ok_and(|s| s.enabled)
                && super::compaction::work(table)
                    .is_ok_and(|work| work.lock().is_ok_and(|state| state.readers.is_some()))
                && (super::compaction::needs_check(table)
                    || table
                        .maintenance
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_compaction
                        .elapsed()
                        >= table.service.config.compaction.interval))
    };
    let exact_rewrite = match table
        .publication
        .lock()
        .map_err(|_| super::failed())
        .map(|publication| publication.index.view.clone())
        .and_then(|view| writer.index_metadata_requested(&view))
    {
        Ok(requested) => requested,
        Err(_) => {
            table.service.mark_failed();
            return;
        }
    };
    if !compacting && !exact_rewrite && (!driving || c == q) {
        return;
    }
    if let Some(error) = failure {
        // These permits are known temporary competition, not a static capacity failure.
        let quota = matches!(&error, EngineError::ReservationRejected(e)
            if matches!(e.dimension, "resident base" | "resident histories" | "index handoff" | "exact memory layers"));
        if quota {
            let available = match &error {
                EngineError::ReservationRejected(e) if e.dimension == "exact memory layers" => {
                    e.history.as_ref().is_some_and(|history| {
                        table
                            .service
                            .exact_maintenance
                            .requested(history)
                            .is_ok_and(|requested| !requested)
                    })
                }
                EngineError::ReservationRejected(e) if e.dimension == "resident histories" => {
                    table.service.resident_bases.available_permits() > 0
                }
                EngineError::ReservationRejected(e) if e.dimension == "index handoff" => {
                    let pool = crate::resources::Pool::new(
                        table.service.resources.clone(),
                        "index handoff",
                        table.service.config.write.index_handoff_pool_bytes,
                    );
                    pool.available_permits() as u64
                        >= table.service.config.write.index_handoff_bytes
                }
                _ => table.service.resident_space.available_permits() >= cfg.memory_bytes as usize,
            };
            if !available {
                let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
                m.checkpoint_retry.sample.failure = Some(error);
                m.checkpoint_retry.sample.class = Some(RetryClass::Capacity);
                m.checkpoint_retry
                    .sample
                    .failed_since
                    .get_or_insert(Instant::now());
                m.checkpoint_retry.next = Instant::now() + cfg.retry_interval;
                return;
            }
        } else if !matches!(error, EngineError::PublicationExcluded { .. })
            && !matches!(error.retry_class(), RetryClass::Transient)
        {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry
                .fail(error, 1, cfg, Instant::now());
            return;
        }
        // The owner is idle. Cleanup completes before a replacement build is eligible.
        let result = writer.discard_local_checkpoint().await;
        match result {
            Ok(()) => {
                table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .failure = None;
                if !quota && !matches!(error, EngineError::PublicationExcluded { .. }) {
                    table
                        .maintenance
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .checkpoint_retry
                        .fail(error, attempts.max(1), cfg, Instant::now());
                }
            }
            Err(e) => table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry
                .fail(e, 1, cfg, Instant::now()),
        }
        return;
    }
    let compaction_ready = super::compaction::work(table).is_ok_and(|work| {
        work.lock()
            .is_ok_and(|state| state.phase == CheckpointPhase::LocalReady)
    });
    let result = if (phase == CheckpointPhase::LocalReady && !used)
        || (phase == CheckpointPhase::Idle && compaction_ready)
    {
        writer.publish_checkpoint().map(|_| ())
    } else if phase == CheckpointPhase::Idle {
        if compacting {
            writer.request_compaction().map(|_| ())
        } else {
            writer.request_checkpoint().map(|_| ())
        }
    } else {
        Ok(())
    };
    if let Err(e) = result {
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoint_retry
            .fail(e, 1, cfg, Instant::now());
    }
    drop(slot);
}

pub(super) fn retained_debt(table: &Table, _covered: u64) -> u64 {
    table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retired_raw_bytes
        .load(Ordering::Acquire)
}

/// Fixed-size admission snapshot under the publication lock; no diagnostic enumeration.
pub(super) fn admission_sample(table: &Table) -> MaintenanceSample {
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    MaintenanceSample {
        uncheckpointed_bytes: p.runs.total_raw_bytes - p.index.checkpoint_raw_bytes,
        index_backlog_bytes: p.runs.total_raw_bytes - p.index.queryable_raw_bytes,
        result_records: p.runs.results.len(),
        result_bytes: p.runs.result_bytes,
        retained_view_bytes: m.retained_bytes.load(Ordering::Acquire)
            + m.retired_raw_bytes.load(Ordering::Acquire),
        ..MaintenanceSample::default()
    }
}

pub(super) fn failure(table: &Table) -> Option<EngineError> {
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    m.checkpoint_retry
        .sample
        .failure
        .clone()
        .or_else(|| m.reclaim_retry.sample.failure.clone())
}

pub(super) fn consumers_empty(table: &Table) -> bool {
    table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .consumers
        .is_empty()
}

pub(super) fn publication_finished(
    table: &Table,
    pending: bool,
    error: Option<EngineError>,
    attempts: usize,
) {
    let Some(error) = error else {
        return;
    };
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    if matches!(error, EngineError::PublicationExcluded { .. }) {
        m.driving = true;
        m.checkpoint_retry.stopped = false;
        m.checkpoint_retry.next = Instant::now() + table.service.config.checkpoint.retry_interval;
    } else if pending {
        m.checkpoint_retry.fail(
            error,
            attempts,
            &table.service.config.checkpoint,
            Instant::now(),
        );
    }
}

pub(super) fn file_count(view: &super::ReadView) -> u64 {
    view.directories()
        .and_then(|directory| directory.files.as_ref())
        .map_or(0, |files| files.directory.len() as u64)
}
