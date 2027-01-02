//! Pure per-history maintenance state: retries, WAL consumers, retired debt, and metrics.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use super::checkpoint_state::OrphanDiagnostic;
use super::compaction_state::Sample as CompactionSample;
use super::input;
use super::retry::{ResolutionDisposition, Retry, RetrySample};
use super::runs::RawRecord;
use crate::common::config::CheckpointConfig;
use crate::common::identity::CommitSeq;
use crate::domain::error::EngineError;
use crate::visibility::ReadView;
use crate::wal::PurgeReport;

#[derive(Clone, Debug, Default)]
pub struct MaintenanceSample {
    pub gc_active: bool,
    pub gc_report: Option<crate::gc::GcReport>,
    pub gc_retry: RetrySample,
    pub base_files: u64,
    pub compaction_active: bool,
    pub compaction: CompactionSample,
    pub index_lag: u64,
    pub checkpoint_lag: u64,
    pub uncheckpointed_bytes: u64,
    pub oldest_uncheckpointed_age: Duration,
    pub index_backlog_bytes: u64,
    pub oldest_unindexed_age: Duration,
    pub result_records: usize,
    pub result_bytes: u64,
    /// Deprecated. Zero indicates that there is no cumulative result count limit.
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
    pub last_orphan: Option<OrphanDiagnostic>,
    pub orphan_rounds: u64,
    pub possible_orphan_bytes: u64,
    pub checkpoint_retry: RetrySample,
    pub reclaim_retry: RetrySample,
}

pub(in crate::write) type RetiredMap =
    imbl::HashMap<u64, (Weak<crate::storage::Retention>, u64, Instant)>;

pub(in crate::write) struct MaintenanceState {
    backlog: Option<crate::resources::pressure::Demand>,
    #[cfg(test)]
    fail_reclaims: usize,
    requested: u64,
    eligible_since: Option<Instant>,
    drain: Option<u64>,
    driving: bool,
    authority_retry: Retry,
    checkpoint_retry: Retry,
    reclaim_retry: Retry,
    last_checkpoint: Instant,
    last_compaction: Instant,
    authorized: u64,
    consumers: HashMap<u64, u64>,
    next_consumer: u64,
    retired_raw_bytes: Arc<AtomicU64>,
    retired: RetiredMap,
    sample: MaintenanceSample,
    queued_at: Option<Instant>,
}

impl Default for MaintenanceState {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            fail_reclaims: 0,
            backlog: None,
            requested: 0,
            eligible_since: None,
            drain: None,
            driving: false,
            authority_retry: Retry::default(),
            checkpoint_retry: Retry::default(),
            reclaim_retry: Retry::default(),
            last_checkpoint: Instant::now(),
            last_compaction: Instant::now(),
            authorized: 0,
            consumers: HashMap::new(),
            next_consumer: 0,
            retired_raw_bytes: Arc::default(),
            retired: imbl::HashMap::new(),
            sample: MaintenanceSample::default(),
            queued_at: None,
        }
    }
}

impl MaintenanceState {
    pub(in crate::write) fn remember(&mut self, removed: &[Arc<RawRecord>]) {
        for raw in removed {
            raw.retention
                .retire(&self.retired_raw_bytes, raw.logical_bytes());
            self.retired.entry(raw.record.csn).or_insert_with(|| {
                (
                    Arc::downgrade(&raw.retention),
                    raw.logical_bytes(),
                    Instant::now(),
                )
            });
        }
    }

    pub(in crate::write) fn record_installed(&mut self, old: &ReadView, c: u64) {
        if c <= old.checkpoint_csn() {
            return;
        }
        self.backlog = None;
        self.last_checkpoint = Instant::now();
        self.checkpoint_retry.success();
        if self.requested <= c {
            self.driving = false;
        }
    }

    pub(in crate::write) fn record_recovered(&mut self, reclaimed: u64) {
        self.authorized = reclaimed;
        self.sample.reclaimed_through = reclaimed;
    }

    pub(in crate::write) fn pressure(
        &mut self,
        active: bool,
        service: &crate::resources::pressure::Pressure,
    ) {
        if active {
            self.backlog.get_or_insert_with(|| service.checkpoint());
        } else {
            self.backlog = None;
        }
    }

    #[cfg(test)]
    pub(in crate::write) fn driving(&self) -> bool {
        self.driving
    }

    pub(in crate::write) fn request_drain(&mut self, c: u64, i: u64, now: Instant) {
        self.drain = Some(i);
        if c < i {
            self.request_drive(i, now);
        }
    }

    pub(in crate::write) fn record_compaction_queued(&mut self) -> Instant {
        self.last_compaction = Instant::now();
        *self.eligible_since.get_or_insert(self.last_compaction)
    }

    pub(in crate::write) fn serviced(&mut self) {
        self.eligible_since = None;
    }

    pub(in crate::write) fn compaction_interval_due(&self, interval: Duration) -> bool {
        self.last_compaction.elapsed() >= interval
    }

    pub(in crate::write) fn authority_ready(&self, now: Instant) -> bool {
        self.authority_retry.ready(now)
    }

    pub(in crate::write) fn authority_resolved(&mut self) {
        self.authority_retry.success();
    }

    pub(in crate::write) fn checkpoint_retry_ready(&self, now: Instant) -> bool {
        self.checkpoint_retry.ready(now)
    }

    pub(in crate::write) fn fail_checkpoint_retry(
        &mut self,
        error: EngineError,
        attempts: usize,
        config: &CheckpointConfig,
        now: Instant,
    ) {
        self.checkpoint_retry.fail(error, attempts, config, now);
    }

    pub(in crate::write) fn defer_checkpoint_capacity(
        &mut self,
        error: EngineError,
        config: &CheckpointConfig,
        now: Instant,
    ) {
        self.checkpoint_retry
            .defer_capacity(error, config.retry_interval, now);
    }

    pub(in crate::write) fn record_publication_finished(
        &mut self,
        disposition: Option<ResolutionDisposition>,
        error: EngineError,
        attempts: usize,
        config: &CheckpointConfig,
    ) {
        if matches!(error, EngineError::PublicationExcluded { .. }) {
            self.authority_resolved();
            self.driving = true;
            self.checkpoint_retry
                .retry_after(config.retry_interval, Instant::now());
        } else if let Some(disposition) = disposition {
            self.authority_retry.fail_resolution(
                disposition,
                error,
                attempts,
                config,
                Instant::now(),
            );
        }
    }

    pub(in crate::write) fn retained_debt(&self) -> u64 {
        self.retired_raw_bytes.load(Ordering::Acquire)
    }

    pub(in crate::write) fn active_failure(&self) -> Option<EngineError> {
        self.authority_retry
            .active_failure()
            .or_else(|| self.checkpoint_retry.active_failure())
            .or_else(|| self.reclaim_retry.active_failure())
    }

    /// Close still reports reclaim failures and unresolved publication. A cleanly
    /// abandoned capacity-limited checkpoint leaves the authoritative WAL intact.
    pub(in crate::write) fn close_failure(&self) -> Option<EngineError> {
        self.reclaim_retry
            .active_failure()
            .or_else(|| self.authority_retry.non_capacity_failure())
            .or_else(|| self.checkpoint_retry.non_capacity_failure())
    }

    pub(in crate::write) fn consumers_empty(&self) -> bool {
        self.consumers.is_empty()
    }

    pub(in crate::write) fn resume_interrupted(&mut self) {
        self.authority_retry.resume_interrupted();
        self.checkpoint_retry.resume_interrupted();
    }

    pub(in crate::write) fn request_drive(&mut self, committed: u64, now: Instant) {
        self.requested = self.requested.max(committed);
        self.driving = true;
        // Expedite only a completed recoverable round; never reset active work.
        self.authority_retry.expedite(now);
        self.checkpoint_retry.expedite(now);
        self.reclaim_retry.expedite(now);
    }

    pub(in crate::write) fn retain_consumer(
        &mut self,
        safe_csn: CommitSeq,
        committed: u64,
        pending_capacity: usize,
    ) -> Result<u64, EngineError> {
        if safe_csn < self.authorized || safe_csn > committed {
            return Err(input::invalid("consumer starts outside retained WAL"));
        }
        if self.consumers.len() >= pending_capacity {
            return Err(EngineError::ResourceExhausted {
                resource: "WAL consumers",
            });
        }
        self.next_consumer = self
            .next_consumer
            .checked_add(1)
            .ok_or_else(|| input::invalid("consumer ID exhausted"))?;
        let id = self.next_consumer;
        self.consumers.insert(id, safe_csn);
        Ok(id)
    }

    pub(in crate::write) fn advance_consumer(
        &mut self,
        id: u64,
        safe_csn: CommitSeq,
    ) -> Result<(), EngineError> {
        let old = self.consumers.get_mut(&id).ok_or(EngineError::Closed)?;
        if safe_csn < *old {
            return Err(input::invalid("consumer boundary regressed"));
        }
        *old = safe_csn;
        Ok(())
    }

    pub(in crate::write) fn remove_consumer(&mut self, id: u64) {
        self.consumers.remove(&id);
    }

    pub(in crate::write) fn enqueue_turn(&mut self, now: Instant) {
        self.queued_at.get_or_insert(now);
    }

    pub(in crate::write) fn begin_turn(&mut self) {
        if let Some(t) = self.queued_at.take() {
            self.sample.queue_time += t.elapsed();
        }
        self.sample.turns += 1;
    }

    #[cfg(test)]
    pub(in crate::write) fn inject_reclaim_failures(&mut self, count: usize) {
        self.fail_reclaims = count;
    }

    #[cfg(test)]
    pub(in crate::write) fn checkpoint_epoch(&self) -> Instant {
        self.last_checkpoint
    }

    #[cfg(test)]
    pub(in crate::write) fn rewind_compaction_timer_for_test(&mut self, interval: Duration) {
        self.last_compaction = Instant::now() - interval;
    }

    #[cfg(test)]
    pub(in crate::write) fn take_injected_reclaim_failure(&mut self) -> bool {
        let fail = self.fail_reclaims > 0;
        self.fail_reclaims = self.fail_reclaims.saturating_sub(1);
        fail
    }

    pub(in crate::write) fn next_reclaim_boundary(&mut self, checkpoint: u64) -> Option<u64> {
        let safe = self.consumers.values().copied().fold(checkpoint, u64::min);
        if self.sample.reclaim_pending.is_none() && safe > self.sample.reclaimed_through {
            self.authorized = self.authorized.max(safe);
            self.sample.reclaim_pending = Some(safe);
        }
        self.sample
            .reclaim_pending
            .filter(|_| self.reclaim_retry.ready(Instant::now()))
    }

    pub(in crate::write) fn record_reclaim_outcome(
        &mut self,
        boundary: u64,
        result: Result<Option<PurgeReport>, EngineError>,
        config: &CheckpointConfig,
    ) {
        self.sample.reclaim_attempts += 1;
        match result {
            Ok(Some(report)) => {
                self.sample.reclaimed_through = boundary;
                self.sample.reclaim_pending = None;
                self.sample.wal_bytes_before_purge = report.observed_bytes_before;
                self.sample.wal_bytes_after_purge = report.observed_bytes_after;
                self.reclaim_retry.success();
            }
            Ok(None) => {
                self.sample.reclaim_attempts -= 1;
            }
            Err(error) => {
                self.reclaim_retry.fail(error, 1, config, Instant::now());
            }
        }
    }

    fn due(&self, pressure: bool, bytes: u64, rows: u64, cfg: &CheckpointConfig) -> bool {
        pressure
            || (!cfg.interval.is_zero() && self.last_checkpoint.elapsed() >= cfg.interval)
            || (cfg.trigger_bytes > 0
                && (bytes >= cfg.trigger_bytes
                    || cfg.trigger_bytes <= cfg.batch_bytes && rows >= cfg.batch_rows))
    }

    pub(in crate::write) fn checkpoint_priority(
        &self,
        c: u64,
        pressure: bool,
        bytes: u64,
        rows: u64,
        cfg: &CheckpointConfig,
    ) -> bool {
        self.driving
            || !self.ordinary(c, pressure, bytes, rows, cfg)
            || self.due(pressure, bytes, rows, cfg)
    }

    fn ordinary(
        &self,
        c: u64,
        pressure: bool,
        bytes: u64,
        rows: u64,
        cfg: &CheckpointConfig,
    ) -> bool {
        self.requested <= c && !pressure && bytes <= cfg.batch_bytes && rows <= cfg.batch_rows
    }

    pub(in crate::write) fn evaluate_driving(
        &mut self,
        c: u64,
        q: u64,
        backlog_driving: bool,
        uncheckpointed_bytes: u64,
        rows: u64,
        cfg: &CheckpointConfig,
    ) -> (bool, bool, bool) {
        let ordinary = self.ordinary(c, backlog_driving, uncheckpointed_bytes, rows, cfg);
        // A batch boundary alone does not authorize automatic publication.
        if c < q && self.due(backlog_driving, uncheckpointed_bytes, rows, cfg) {
            self.driving = true;
        }
        let drained = self.drain.is_some_and(|target| c >= target && c == q);
        if self.drain.is_some_and(|target| c >= target) {
            self.drain = None;
        }
        let select = !drained
            && ordinary
            && (c >= q
                || !self.checkpoint_priority(c, backlog_driving, uncheckpointed_bytes, rows, cfg));
        (self.driving, ordinary, select)
    }

    pub(in crate::write) fn snapshot_base(&self) -> (RetiredMap, MaintenanceSample) {
        (self.retired.clone(), self.sample.clone())
    }

    pub(in crate::write) fn remove_retired(&mut self, csn: CommitSeq) {
        let removed = self.retired.remove(&csn);
        drop(removed);
    }

    pub(in crate::write) fn populate_retry_sample(&self, sample: &mut MaintenanceSample) {
        sample.checkpoint_retry = if self.authority_retry.active_failure().is_some() {
            self.authority_retry.snapshot()
        } else {
            self.checkpoint_retry.snapshot()
        };
        sample.reclaim_retry = self.reclaim_retry.snapshot();
        sample.failure = sample
            .checkpoint_retry
            .failure
            .clone()
            .or_else(|| sample.reclaim_retry.failure.clone());
        sample.retry_exhausted =
            Retry::is_any_exhausted(&self.checkpoint_retry, &self.reclaim_retry)
                || Retry::is_any_exhausted(&self.authority_retry, &self.reclaim_retry);
    }
}

#[cfg(test)]
mod pressure_tests {
    use super::*;

    #[test]
    fn m9_drain_does_not_start_maintenance() {
        let cfg = CheckpointConfig::default();
        let mut state = MaintenanceState::default();
        let now = state.last_checkpoint;
        state.request_drain(7, 7, now);
        assert_eq!(
            state.evaluate_driving(7, 7, false, 0, 0, &cfg),
            (false, true, false)
        );
        state.request_drain(7, 10, now);
        assert_eq!(
            state.evaluate_driving(7, 7, false, 5, 1, &cfg),
            (true, false, false)
        );
        let age = state.record_compaction_queued();
        assert_eq!(age, state.record_compaction_queued());
        state.serviced();
        assert!(state.eligible_since.is_none());
    }

    #[test]
    fn m9_batch_limit_does_not_publish_an_explicit_cut() {
        let cfg = CheckpointConfig {
            trigger_bytes: u64::MAX,
            interval: Duration::ZERO,
            ..Default::default()
        };
        let mut state = MaintenanceState::default();
        assert_eq!(
            state.evaluate_driving(1, 10, false, 1, cfg.batch_rows + 1, &cfg),
            (false, false, false)
        );
        assert_eq!(
            state.evaluate_driving(1, 10, true, 1, cfg.batch_rows + 1, &cfg),
            (true, false, false)
        );
    }

    #[test]
    fn m9_s1a_due_checkpoint_preempts_selection() {
        let cfg = CheckpointConfig {
            interval: Duration::from_millis(50),
            ..Default::default()
        };
        let mut state = MaintenanceState::default();
        state.last_checkpoint -= cfg.interval;
        assert!(!state.evaluate_driving(1, 2, false, 1, 1, &cfg).2);
        assert!(state.checkpoint_priority(1, false, 1, 1, &cfg));
        assert!(!state.evaluate_driving(1, 2, true, 1, 1, &cfg).2);
        assert!(!state.evaluate_driving(1, 2, false, 1, 1, &cfg).2);
        state.record_compaction_queued();
        assert!(!state.evaluate_driving(1, 2, false, 1, 1, &cfg).2);
    }

    #[test]
    fn full_backlog_preempts_selection() {
        let cfg = CheckpointConfig {
            trigger_bytes: 0,
            ..Default::default()
        };
        let mut state = MaintenanceState::default();
        assert!(
            !state
                .evaluate_driving(1, 10, false, cfg.batch_bytes + 1, 1, &cfg)
                .2
        );
        assert!(
            !state
                .evaluate_driving(1, 10, false, 1, cfg.batch_rows + 1, &cfg)
                .2
        );
        assert!(
            state
                .evaluate_driving(1, 10, false, cfg.batch_bytes, cfg.batch_rows, &cfg)
                .2
        );
        assert!(!state.evaluate_driving(1, 10, true, 1, 1, &cfg).2);
        state.request_drive(10, state.last_checkpoint);
        assert!(!state.evaluate_driving(1, 10, false, 1, 1, &cfg).2);
    }
}
