//! Automatic turns share the index/checkpoint scheduler. Timers hold no work slot.
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use super::indexing::Scheduler;
use super::{RawRecord, Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
use crate::wal::{ReclaimBoundary, WalStorage};

#[derive(Clone, Debug, Default)]
pub struct MaintenanceSample {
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
}
pub(super) struct State {
    #[cfg(test)]
    pub(super) fail_reclaims: usize,
    requested: u64,
    driving: bool,
    attempts: usize,
    retry_at: Instant,
    last_checkpoint: Instant,
    authorized: u64,
    consumers: HashMap<u64, u64>,
    next_consumer: u64,
    retired: HashMap<u64, (Weak<RawRecord>, Instant)>,
    bases: Vec<(Weak<tokio::sync::OwnedSemaphorePermit>, u64, Instant)>,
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
            attempts: 0,
            retry_at: Instant::now(),
            last_checkpoint: Instant::now(),
            authorized: 0,
            consumers: HashMap::new(),
            next_consumer: 0,
            retired: HashMap::new(),
            bases: Vec::new(),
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
        if safe.revision > p.0.ingested {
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
            revision: p.0.ingested,
        };
        let mut m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        m.requested = m.requested.max(token.revision);
        m.driving = true;
        m.attempts = 0;
        m.sample.retry_exhausted = false;
        m.retry_at = Instant::now();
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
        if safe.revision < m.authorized || safe.revision > p.0.ingested {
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
        let mut m = self
            .inner
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut sample = m.sample.clone();
        let c = p.2.view.checkpoint();
        let q = p.2.view.queryable();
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
        m.retired.retain(|_, (w, _)| w.strong_count() > 0);
        m.bases.retain(|(w, _, _)| w.strong_count() > 0);
        for (w, since) in m.retired.values() {
            if let Some(raw) = w.upgrade() {
                sample.retained_view_bytes += raw.logical_bytes();
                sample.oldest_retained_view_age =
                    sample.oldest_retained_view_age.max(since.elapsed());
            }
        }
        for (w, bytes, since) in &m.bases {
            if w.strong_count() > 0 {
                sample.retained_view_bytes += bytes;
                sample.oldest_retained_view_age =
                    sample.oldest_retained_view_age.max(since.elapsed());
            }
        }
        sample
    }
}
pub(super) fn remember(table: &Table, removed: &[Arc<RawRecord>]) {
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    m.retired.retain(|_, (w, _)| w.strong_count() > 0);
    for raw in removed {
        m.retired
            .entry(raw.record.revision)
            .or_insert_with(|| (Arc::downgrade(raw), Instant::now()));
    }
}
pub(super) fn installed(table: &Table, old: &super::ReadView, c: u64) {
    let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(base) = old.resident_base() {
        m.bases
            .push((Arc::downgrade(&base._lease), base.bytes, Instant::now()));
    }
    m.bases.retain(|(w, _, _)| w.strong_count() > 0);
    m.sample.failure = None;
    m.last_checkpoint = Instant::now();
    m.attempts = 0;
    m.retry_at = Instant::now();
    m.sample.retry_exhausted = false;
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
            if table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sample
                .retry_exhausted
            {
                table
                    .service
                    .health_changed
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            let _q = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
            table.maintenance_scheduled.store(false, Ordering::Release);
            table.maintenance_idle.send_replace(true);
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
            t.service.scheduler.request_maintenance(&t);
            drop(t);
            tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = changed.changed() => {} }
        }
    });
}
fn wal_error(e: crate::wal::WalError) -> EngineError {
    EngineError::ComponentFailed {
        component: "WAL maintenance",
        reason: e.to_string(),
    }
}
async fn turn(table: &Arc<Table>) {
    if table.service.failed.load(Ordering::Acquire) {
        return;
    }
    if table.service.config.backlog.enabled && table.service.config.backlog.wal_high_bytes > 0 {
        let store = table.service.store.clone();
        let observed = tokio::task::spawn_blocking(move || store.observed_bytes()).await;
        table.backlog.lock().unwrap_or_else(|e| e.into_inner()).wal = match observed {
            Ok(Ok(n)) => Some((n, Instant::now())),
            _ => None,
        };
    }
    let writer = WriteTable {
        inner: table.clone(),
    };
    // Release covered memory independently of physical WAL consumer retention.
    let removed = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        let c = p.2.view.checkpoint();
        p.0.trim(c)
    };
    remember(table, &removed);
    drop(removed);
    let sample = writer.maintenance_sample();
    let (c, q) = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        (p.2.view.checkpoint(), p.2.view.queryable())
    };
    let boundary = {
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        if Instant::now() < m.retry_at || m.sample.retry_exhausted {
            return;
        }
        let safe = m.consumers.values().copied().fold(c, u64::min);
        if m.sample.reclaim_pending.is_none() && safe > m.sample.reclaimed_through {
            m.authorized = m.authorized.max(safe);
            m.sample.reclaim_pending = Some(safe);
        }
        m.sample.reclaim_pending
    };
    if let Some(boundary) = boundary {
        let store = table.service.store.clone();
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
        let result = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if fail {
                return Err(EngineError::ComponentFailed {
                    component: "reclaim",
                    reason: "injected pre-write failure".into(),
                });
            }
            store
                .reclaim(ReclaimBoundary {
                    safe_through: token,
                })
                .map_err(wal_error)?;
            store.purge().map_err(wal_error)
        })
        .await;
        if table.service.store.is_failed() {
            table.service.mark_failed();
        }
        let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        m.sample.reclaim_attempts += 1;
        match result {
            Ok(Ok(report)) => {
                m.sample.reclaimed_through = boundary;
                m.sample.reclaim_pending = None;
                m.sample.wal_bytes_before_purge = report.observed_bytes_before;
                m.sample.wal_bytes_after_purge = report.observed_bytes_after;
                m.sample.failure = None;
                m.attempts = 0;
            }
            result => {
                m.sample.failure = Some(match result {
                    Ok(Err(e)) => e,
                    Err(e) => {
                        table.service.mark_failed();
                        crate::checkpoint::io(e)
                    }
                    _ => unreachable!(),
                });
                m.attempts += 1;
                m.sample.retry_exhausted =
                    m.attempts >= table.service.config.checkpoint.retry_attempts;
                m.retry_at = Instant::now() + table.service.config.checkpoint.retry_interval;
                return;
            }
        }
    }
    let cfg = &table.service.config.checkpoint;
    let (active, phase, pending, failure, used, bound, blocked) = {
        let s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        (
            s.active || s.input.is_some() || s.cleaning,
            s.phase,
            s.pending.is_some(),
            s.failure.clone(),
            s.used,
            s.remote.is_some(),
            s.blocked.is_some(),
        )
    };
    if active || pending || blocked || !cfg.publish || !bound {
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
    if phase == CheckpointPhase::Install
        || (driving
            && failure.is_some()
            && !matches!(failure, Some(EngineError::CheckpointCapacity { .. })))
    {
        if let Some(error) = &failure {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sample
                .failure = Some(error.clone());
        }
        if let Err(e) = writer.discard_local_checkpoint().await {
            let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
            m.sample.failure = Some(e);
            m.attempts += 1;
            m.sample.retry_exhausted = m.attempts >= cfg.retry_attempts;
            m.retry_at = Instant::now() + cfg.retry_interval;
        } else {
            table
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .failure = None;
        }
        return;
    }
    if !driving || c == q {
        return;
    }
    if matches!(failure, Some(EngineError::CheckpointCapacity { .. })) {
        return;
    }
    if phase == CheckpointPhase::LocalReady && !used {
        if let Err(e) = writer.publish_checkpoint() {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sample
                .failure = Some(e);
        }
    } else if phase == CheckpointPhase::Idle {
        {
            let mut m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
            if m.attempts >= cfg.retry_attempts {
                m.sample.retry_exhausted = true;
                return;
            }
            m.attempts += 1;
            m.retry_at = Instant::now() + cfg.retry_interval;
        }
        if let Err(e) = writer.request_checkpoint() {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sample
                .failure = Some(e);
        }
    }
}

pub(super) fn retained_debt(table: &Table, covered: u64) -> u64 {
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    m.retired
        .iter()
        .filter(|(revision, _)| **revision <= covered)
        .filter_map(|(_, (w, _))| w.upgrade())
        .map(|r| r.logical_bytes())
        .sum()
}

pub(super) fn failure(table: &Table) -> Option<EngineError> {
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    m.sample
        .retry_exhausted
        .then(|| m.sample.failure.clone())
        .flatten()
}

pub(super) fn consumers_empty(table: &Table) -> bool {
    table
        .maintenance
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .consumers
        .is_empty()
}
