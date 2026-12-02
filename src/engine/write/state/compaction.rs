//! Pure per-history compaction policy, build-stage state, and generic candidate queue.
use std::collections::VecDeque;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::checkpoint_state::{CheckpointState, CheckpointTicket};
use super::proposal::Bundle;
use crate::checkpoint;
use crate::checkpoint::compaction::catalog::{Accounting, Catalog, Generation};
use crate::checkpoint::compaction::plan::{Candidate, PlanIdentity, Reason, Rejections};
use crate::checkpoint::compaction::{Readers, select};
use crate::common::config::CompactionConfig;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;
use crate::resources::Lease;

pub(in crate::write) const DEAD_WAIT_ROUNDS: usize = 8;

/// Why automatic compaction of one history paused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PauseReason {
    /// The attempt-record table is full, so a new no-benefit result cannot be
    /// recorded. `reset_compaction_no_benefit` clears the no-benefit records.
    NoBenefitCapacity,
    /// A plan failed `max_attempts` times at the minimum input budget.
    AttemptsExhausted,
    /// Loading the compaction catalog failed. `resume_compaction` retries it.
    CatalogCapacity,
}

/// Diagnostics of one history's compaction policy, captured under its lock.
#[derive(Clone, Debug, Default)]
pub struct Sample {
    /// Whether compaction is enabled, after any runtime switch.
    pub enabled: bool,
    /// Why automatic compaction paused, if it did.
    pub paused: Option<PauseReason>,
    /// Time since the pause began; zero when not paused.
    pub paused_for: Duration,
    /// Retained plan attempt records, including no-benefit records.
    pub no_benefit_entries: usize,
    /// Bytes of the retained attempt records.
    pub no_benefit_bytes: u64,
    /// Configured maximum of `no_benefit_entries`.
    pub entry_capacity: usize,
    /// Configured maximum of `no_benefit_bytes`.
    pub byte_capacity: u64,
    /// Current adaptive input budget in bytes; zero before the first selection.
    /// Deadline and resource failures halve it; successes increase it.
    pub input_budget: u64,
    /// Duration of the last observed commit. A commit longer than the target
    /// halves `input_budget`.
    pub commit_window: Duration,
    /// Time spent waiting for an unknown commit outcome: the current wait, or
    /// the last one when no wait is in progress.
    pub unknown_wait: Duration,
    /// Bytes charged in the rolling I/O window plus bytes of I/O in flight.
    pub io_window_bytes: u64,
    /// Largest number of files that overlap one key range in the last check.
    pub max_fanout: usize,
    /// Compaction is enabled and `max_fanout` reached the warning level.
    pub fanout_warning: bool,
    /// The last check found input that the configured output targets cannot hold.
    pub capacity_conflict: bool,
    /// The last check reached the fan-in threshold but found no candidate.
    pub unserviceable: bool,
    /// Estimated output files of the current candidate; zero without one.
    pub estimated_output_files: usize,
    /// Why the input sets of the last selection check were not candidates.
    /// When the check found no candidate, these counts are its stop reasons.
    pub rejections: Rejections,
    /// Number of completed selection checks.
    pub checks: u64,
    /// Number of explicit no-benefit resets.
    pub reset_rounds: u64,
    /// Generation of the loaded compaction catalog.
    pub catalog_generation: Option<u64>,
    /// Accounted bytes of the loaded compaction catalog.
    pub catalog_bytes: u64,
    /// Operator guidance while compaction is paused.
    pub recovery: Option<&'static str>,
    /// Error of the last attempt; `None` after a successful selection or attempt.
    pub failure: Option<EngineError>,
}

/// Policy inputs of one selection, captured under the state lock.
pub(in crate::write) struct Admission {
    pub(in crate::write) threshold: usize,
    pub(in crate::write) serve_dead: bool,
    pub(in crate::write) settings: CompactionConfig,
    /// Moved-row bound of the commit under the current adaptive budget.
    pub(in crate::write) moved_rows: u64,
    pub(in crate::write) excluded: Vec<Arc<PlanIdentity>>,
}

pub(crate) struct CommitLimits {
    pub rows: u64,
    pub pages: u64,
    pub bytes: u64,
}

#[derive(Clone)]
struct Record {
    identity: Arc<PlanIdentity>,
    bytes: u64,
    attempts: usize,
    retry_at: Instant,
    no_benefit: bool,
    _lease: Option<Arc<Lease>>,
}

#[derive(Clone)]
struct IoCharge {
    at: Instant,
    bytes: u64,
}

#[derive(Clone, Default)]
enum LastFailure {
    #[default]
    None,
    Error(EngineError),
    NoBenefit(Arc<PlanIdentity>),
}
impl LastFailure {
    fn as_error(&self) -> Option<EngineError> {
        match self {
            Self::None => None,
            Self::Error(error) => Some(error.clone()),
            Self::NoBenefit(_) => Some(EngineError::CompactionNoBenefit),
        }
    }
}

#[derive(Clone)]
pub(crate) struct State {
    work: Arc<Mutex<Work>>,
    catalog: Option<Arc<Catalog>>,
    catalog_failure: Option<EngineError>,
    candidate: Option<Arc<Candidate>>,
    enabled: Option<bool>,
    records: Vec<Record>,
    bytes: u64,
    pause: Option<PauseReason>,
    paused_at: Option<Instant>,
    last_flush: Instant,
    budget: u64,
    #[cfg(test)]
    commit_override: Option<[u64; 3]>,
    commit_window: Duration,
    commit_started: Option<Instant>,
    unknown_started: Option<Instant>,
    unknown_wait: Duration,
    io: VecDeque<IoCharge>,
    io_bytes: u64,
    in_flight_io: u64,
    dead_rounds: usize,
    rejections: Rejections,
    checks: u64,
    resets: u64,
    max_fanout: usize,
    capacity_conflict: bool,
    unserviceable: bool,
    dirty: bool,
    failure: LastFailure,
}

impl Default for State {
    fn default() -> Self {
        Self {
            work: Arc::new(Mutex::new(Work::default())),
            catalog: None,
            catalog_failure: None,
            candidate: None,
            enabled: None,
            records: Vec::new(),
            bytes: 0,
            pause: None,
            paused_at: None,
            last_flush: Instant::now(),
            budget: 0,
            #[cfg(test)]
            commit_override: None,
            commit_window: Duration::ZERO,
            commit_started: None,
            unknown_started: None,
            unknown_wait: Duration::ZERO,
            io: VecDeque::new(),
            io_bytes: 0,
            in_flight_io: 0,
            dead_rounds: 0,
            rejections: Rejections::default(),
            checks: 0,
            resets: 0,
            max_fanout: 0,
            capacity_conflict: false,
            unserviceable: false,
            dirty: true,
            failure: LastFailure::None,
        }
    }
}

impl State {
    pub(in crate::write) fn work_handle(&self) -> Arc<Mutex<Work>> {
        self.work.clone()
    }

    pub(crate) fn require_candidate(&self) -> Result<Arc<Candidate>, EngineError> {
        self.candidate
            .clone()
            .ok_or_else(|| checkpoint::corrupt("compaction plan missing"))
    }

    pub(crate) fn commit_inputs(&self) -> Result<(Arc<Candidate>, Arc<Catalog>), EngineError> {
        let candidate = self
            .candidate
            .clone()
            .ok_or_else(|| checkpoint::corrupt("compaction candidate absent at commit"))?;
        let catalog = self
            .catalog
            .clone()
            .ok_or_else(|| checkpoint::corrupt("compaction catalog absent at commit"))?;
        Ok((candidate, catalog))
    }

    pub(crate) fn no_benefit_error(&self) -> Result<EngineError, EngineError> {
        let _ = self
            .candidate
            .as_ref()
            .ok_or_else(|| checkpoint::corrupt("missing compaction plan"))?;
        Ok(EngineError::CompactionNoBenefit)
    }

    pub(crate) fn active_catalog(&self) -> Option<Arc<Catalog>> {
        self.catalog.clone()
    }

    #[cfg(test)]
    pub(crate) fn has_candidate(&self) -> bool {
        self.candidate.is_some()
    }

    pub(in crate::write) fn complete_check(
        &mut self,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        if let Some(error) = error {
            self.failure = match error {
                EngineError::CompactionNoBenefit => match &self.candidate {
                    Some(candidate) => LastFailure::NoBenefit(candidate.identity.clone()),
                    None => LastFailure::Error(error.clone()),
                },
                other => LastFailure::Error(other.clone()),
            };
        }
        self.settle_io(config, None)?;
        self.candidate = None;
        Ok(())
    }

    pub(in crate::write) fn finish_active(
        &mut self,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        let Some(candidate) = self.candidate.clone() else {
            return Ok(());
        };
        self.finish(&candidate, error, config)
    }

    pub(in crate::write) fn catalog_for(
        &self,
        generation: u64,
    ) -> Result<Option<Arc<Catalog>>, EngineError> {
        if let Some(catalog) = &self.catalog
            && catalog.generation == Generation(generation)
        {
            return Ok(Some(catalog.clone()));
        }
        if let Some(error) = &self.catalog_failure {
            return Err(error.clone());
        }
        Ok(None)
    }

    pub(in crate::write) fn install_catalog(
        &mut self,
        catalog: Arc<Catalog>,
    ) -> Result<(), EngineError> {
        if self
            .catalog
            .as_ref()
            .is_some_and(|c| c.generation.0 > catalog.generation.0)
        {
            return Err(EngineError::Conflict {
                reason: "compaction catalog advanced during load".into(),
            });
        }
        self.catalog = Some(catalog);
        Ok(())
    }

    pub(in crate::write) fn record_catalog_failure(&mut self, error: EngineError) {
        self.catalog_failure = Some(error);
        self.pause(PauseReason::CatalogCapacity);
    }

    pub(in crate::write) fn mark_capacity_conflict(&mut self) {
        self.capacity_conflict = true;
    }

    pub(in crate::write) fn begin_selection(
        &mut self,
        config: &CompactionConfig,
        now: Instant,
    ) -> Result<Admission, EngineError> {
        if !self.enabled(config) {
            return Err(EngineError::Closed);
        }
        if self.pause.is_some() {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction paused",
            });
        }
        self.expire_io(config, now);
        if self.budget == 0 {
            self.budget = config.input_bytes;
        }
        let mut settings = config.clone();
        settings.input_bytes = self.budget;
        let threshold = self.threshold(config, now);
        let excluded: Vec<_> = self
            .records
            .iter()
            .filter(|r| r.no_benefit || r.attempts >= config.max_attempts || r.retry_at > now)
            .map(|r| r.identity.clone())
            .collect();
        Ok(Admission {
            threshold,
            serve_dead: self.dead_rounds >= DEAD_WAIT_ROUNDS,
            moved_rows: self.budget_limits(config).rows,
            settings,
            excluded,
        })
    }

    pub(in crate::write) fn commit_selection(
        &mut self,
        selected: &select::Selection,
        threshold: usize,
        catalog_generation: Generation,
        config: &CompactionConfig,
        retry_attempts: usize,
        account: &Accounting,
    ) -> Result<(), EngineError> {
        self.dirty = false;
        self.failure = LastFailure::None;
        self.checks += 1;
        self.max_fanout = selected.max_fanout;
        self.rejections = selected.rejections;
        self.capacity_conflict = selected.capacity_conflict;
        self.unserviceable = selected.max_fanout >= threshold && selected.candidate.is_none();
        self.dead_rounds = if selected.dead_waiting {
            self.dead_rounds.saturating_add(1)
        } else {
            0
        };
        if let Some(candidate) = &selected.candidate {
            if !self.enabled(config) {
                return Err(EngineError::Closed);
            }
            if self
                .catalog
                .as_ref()
                .is_none_or(|c| c.generation != catalog_generation)
            {
                return Err(EngineError::Conflict {
                    reason: "catalog advanced during selection".into(),
                });
            }
            if candidate.reason == Reason::DeadRows {
                self.dead_rounds = 0;
            }
            // Reserve a conservative per-job window charge before admitting work.
            let charge = candidate.input_bytes.saturating_add(
                config
                    .target_bytes
                    .saturating_mul(candidate.inputs.len() as u64)
                    .saturating_mul(retry_attempts as u64 + 1),
            );
            if self
                .io_bytes
                .saturating_add(self.in_flight_io)
                .saturating_add(charge)
                > config.io_budget_bytes_per_window
            {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction rolling IO budget",
                });
            }
            self.admit(candidate, config, Some(account))?;
            self.in_flight_io = self.in_flight_io.saturating_add(charge);
            self.candidate = Some(Arc::new(candidate.clone()));
        }
        Ok(())
    }

    pub(in crate::write) fn record_installed(
        &mut self,
        catalog: &Option<Result<Arc<Catalog>, EngineError>>,
        flushed: bool,
        uploaded: Option<u64>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        if !flushed {
            let input = self
                .candidate
                .as_ref()
                .map_or(0, |candidate| candidate.input_bytes);
            let consumed = uploaded.map(|bytes| bytes.saturating_add(input));
            self.settle_io(config, consumed)?;
            self.candidate = None;
        }
        if flushed {
            self.last_flush = Instant::now();
            self.dirty = true;
        }
        match catalog {
            Some(Ok(catalog)) => {
                self.invalidate(catalog, config);
                self.catalog_failure = None;
                self.catalog = Some(catalog.clone());
            }
            Some(Err(error)) => {
                self.catalog_failure = Some(error.clone());
                self.pause(PauseReason::CatalogCapacity);
                self.catalog = None;
            }
            None => {}
        }
        Ok(())
    }

    pub(in crate::write) fn settle(
        &mut self,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        self.settle_io(config, None)?;
        self.candidate = None;
        Ok(())
    }

    pub(in crate::write) fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub(in crate::write) fn set_enabled(&mut self, enabled: bool, config: &CompactionConfig) {
        if enabled && !self.enabled(config) {
            self.last_flush = Instant::now();
            self.dirty = true;
        }
        self.enabled = Some(enabled);
    }

    pub(in crate::write) fn sample(&self, config: &CompactionConfig) -> Sample {
        Sample {
            enabled: self.enabled(config),
            paused: self.pause,
            paused_for: self.paused_at.map_or(Duration::ZERO, |at| at.elapsed()),
            no_benefit_entries: self.records.len(),
            no_benefit_bytes: self.bytes,
            entry_capacity: config.no_benefit_entries,
            byte_capacity: config.no_benefit_bytes,
            input_budget: self.budget,
            commit_window: self.commit_window,
            unknown_wait: self
                .unknown_started
                .map_or(self.unknown_wait, |start| start.elapsed()),
            io_window_bytes: self.io_bytes.saturating_add(self.in_flight_io),
            max_fanout: self.max_fanout,
            fanout_warning: self.enabled(config) && self.max_fanout >= config.warn_fanout,
            capacity_conflict: self.capacity_conflict,
            unserviceable: self.unserviceable,
            estimated_output_files: self
                .candidate
                .as_ref()
                .map_or(0, |candidate| candidate.estimated.len()),
            rejections: self.rejections,
            checks: self.checks,
            reset_rounds: self.resets,
            catalog_generation: self.catalog.as_ref().map(|catalog| catalog.generation.0),
            catalog_bytes: self.catalog.as_ref().map_or(0, |catalog| catalog.bytes),
            failure: self.failure.as_error(),
            recovery: self.pause.map(|_| {
                "resume after capacity/layout change; explicit reset_no_benefit starts a new bounded round"
            }),
        }
    }

    pub(in crate::write) fn commit_limits(&self, config: &CompactionConfig) -> CommitLimits {
        #[cfg(test)]
        if let Some([rows, pages, bytes]) = self.commit_override {
            return CommitLimits { rows, pages, bytes };
        }
        self.budget_limits(config)
    }

    #[cfg(test)]
    pub(in crate::write) fn apply_test_commit_limits(slot: &Mutex<Arc<Self>>, limits: [u64; 3]) {
        let mut current = slot.lock().unwrap();
        let mut next = current.as_ref().clone();
        next.commit_override = Some(limits);
        *current = Arc::new(next);
    }

    #[cfg(test)]
    pub(in crate::write) fn apply_test_candidate(slot: &Mutex<Arc<Self>>, candidate: Candidate) {
        let mut current = slot.lock().unwrap();
        let mut next = current.as_ref().clone();
        next.candidate = Some(Arc::new(candidate));
        *current = Arc::new(next);
    }

    pub(in crate::write) fn end_commit(
        &mut self,
        now: Instant,
        unresolved: bool,
        config: &CompactionConfig,
    ) {
        self.commit_observe(now, false, config);
        if !unresolved {
            self.unknown_started = None;
        }
    }

    pub(in crate::write) fn resume(
        &mut self,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        if self.pause == Some(PauseReason::NoBenefitCapacity) && !self.space(1, config) {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction no-benefit capacity",
            });
        }
        self.pause = None;
        self.paused_at = None;
        self.catalog_failure = None;
        self.dirty = true;
        for record in &mut self.records {
            if !record.no_benefit {
                record.attempts = 0;
                record.retry_at = Instant::now();
            }
        }
        Ok(())
    }

    pub(in crate::write) fn reset_no_benefit(&mut self) {
        self.records.retain(|record| !record.no_benefit);
        self.bytes = self.records.iter().map(|record| record.bytes).sum();
        self.resets += 1;
        self.dirty = true;
        if self.pause == Some(PauseReason::NoBenefitCapacity) {
            self.pause = None;
            self.paused_at = None;
        }
    }

    pub(in crate::write) fn finish(
        &mut self,
        candidate: &Candidate,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        let budget = self.budget;
        self.failure = match error {
            None => LastFailure::None,
            Some(EngineError::CompactionNoBenefit) => {
                LastFailure::NoBenefit(candidate.identity.clone())
            }
            Some(other) => LastFailure::Error(other.clone()),
        };
        if let Some(error) = error {
            self.candidate = None;
            self.settle_io(config, None)?;
            if matches!(error, EngineError::Unsupported { .. } | EngineError::Closed) {
                return Ok(());
            }
            let no_benefit = matches!(error, EngineError::CompactionNoBenefit);
            if let Some(record) = self
                .records
                .iter_mut()
                .find(|r| r.identity == candidate.identity)
            {
                record.no_benefit = no_benefit;
                record.attempts += 1;
                record.retry_at =
                    Instant::now() + Duration::from_secs(1u64 << record.attempts.min(10));
                if record.attempts >= config.max_attempts
                    && !no_benefit
                    && (budget <= config.min_budget_bytes
                        || candidate.input_bytes <= config.min_budget_bytes)
                {
                    self.pause(PauseReason::AttemptsExhausted);
                }
            }
            if no_benefit && !self.space(1, config) {
                self.pause(PauseReason::NoBenefitCapacity);
            }
            if matches!(
                error,
                EngineError::MaintenanceDeadline { .. }
                    | EngineError::ResourceExhausted { .. }
                    | EngineError::ReservationRejected(_)
            ) && !no_benefit
            {
                self.budget = (budget / 2).max(config.min_budget_bytes);
            }
        } else {
            self.budget = budget
                .saturating_add(config.min_budget_bytes)
                .min(config.input_bytes);
        }
        Ok(())
    }

    pub(in crate::write) fn enabled(&self, config: &CompactionConfig) -> bool {
        self.enabled.unwrap_or(config.enabled)
    }

    /// Commit work that the current adaptive budget allows. Selection admits
    /// only jobs whose moved rows fit `rows`; the commit checks all three.
    fn budget_limits(&self, config: &CompactionConfig) -> CommitLimits {
        let bytes = if self.budget == 0 {
            config.input_bytes
        } else {
            self.budget
        };
        let memory = (u128::from(config.memory_bytes) * u128::from(bytes)
            / u128::from(config.input_bytes)) as u64;
        CommitLimits {
            rows: (memory / 256).max(1),
            pages: (memory / 4096).max(1),
            bytes,
        }
    }

    pub(in crate::write) fn commit_start(&mut self, now: Instant) {
        self.commit_started = Some(now);
        self.unknown_started = None;
        self.commit_window = Duration::ZERO;
        self.unknown_wait = Duration::ZERO;
    }

    pub(in crate::write) fn commit_observe(
        &mut self,
        now: Instant,
        unknown: bool,
        config: &CompactionConfig,
    ) {
        if let Some(start) = self.commit_started.take() {
            self.commit_window = now.duration_since(start);
            if self.commit_window > config.commit_window_target {
                self.budget = (self.budget / 2).max(config.min_budget_bytes);
            }
        }
        if unknown && self.unknown_started.is_none() {
            self.unknown_started = Some(now);
        }
        if let Some(start) = self.unknown_started {
            self.unknown_wait = now.duration_since(start);
        }
    }

    fn threshold(&self, config: &CompactionConfig, now: Instant) -> usize {
        if now.duration_since(self.last_flush) >= config.quiet_after {
            config.quiet_fan_in
        } else {
            config.fan_in
        }
    }

    fn pause(&mut self, reason: PauseReason) {
        self.pause = Some(reason);
        self.paused_at.get_or_insert(Instant::now());
    }

    fn space(&self, bytes: u64, config: &CompactionConfig) -> bool {
        self.records.len() < config.no_benefit_entries
            && self.bytes.saturating_add(bytes) <= config.no_benefit_bytes
    }

    fn expire_io(&mut self, config: &CompactionConfig, now: Instant) {
        while self
            .io
            .front()
            .is_some_and(|charge| now.duration_since(charge.at) >= config.io_budget_window)
        {
            self.io_bytes -= self.io.pop_front().expect("checked front").bytes;
        }
    }

    fn charge_io(
        &mut self,
        bytes: u64,
        config: &CompactionConfig,
        now: Instant,
    ) -> Result<(), EngineError> {
        self.expire_io(config, now);
        if self
            .io_bytes
            .saturating_add(self.in_flight_io)
            .saturating_add(bytes)
            > config.io_budget_bytes_per_window
        {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction rolling IO budget",
            });
        }
        self.io_bytes += bytes;
        // Coalesce at the newer timestamp when the bounded accounting ring fills.
        if self.io.len() == 1024 {
            let last = self.io.back_mut().expect("full IO ring");
            last.at = now;
            last.bytes += bytes;
        } else {
            self.io.push_back(IoCharge { at: now, bytes });
        }
        Ok(())
    }

    /// Moves the in-flight reservation into the window. `consumed` is what a
    /// published job actually read and uploaded; the window records it, at
    /// most the reservation. Without it (failed or rejected jobs) the window
    /// records the reservation.
    fn settle_io(
        &mut self,
        config: &CompactionConfig,
        consumed: Option<u64>,
    ) -> Result<(), EngineError> {
        let reserved = mem::take(&mut self.in_flight_io);
        if reserved > 0 {
            let bytes = consumed.map_or(reserved, |bytes| bytes.min(reserved));
            self.charge_io(bytes, config, Instant::now())?;
        }
        Ok(())
    }

    fn invalidate(&mut self, catalog: &Catalog, config: &CompactionConfig) -> Vec<Record> {
        let files: Vec<_> = catalog.entries.values().cloned().collect();
        let mut retired = Vec::new();
        let mut kept = Vec::new();
        for record in self.records.drain(..) {
            if crate::checkpoint::compaction::plan::matches_layout(&record.identity, &files) {
                kept.push(record);
            } else {
                self.bytes -= record.bytes;
                retired.push(record);
            }
        }
        self.records = kept;
        if matches!(&self.failure, LastFailure::NoBenefit(plan) if !crate::checkpoint::compaction::plan::matches_layout(plan, &files))
        {
            self.failure = LastFailure::None;
        }
        if self.pause == Some(PauseReason::NoBenefitCapacity) && self.space(1, config) {
            self.pause = None;
            self.paused_at = None;
        }
        retired
    }

    fn admit(
        &mut self,
        candidate: &Candidate,
        config: &CompactionConfig,
        accounting: Option<&Accounting>,
    ) -> Result<(), EngineError> {
        if self
            .records
            .iter()
            .any(|r| r.identity == candidate.identity)
        {
            return Ok(());
        }
        let bytes = candidate.identity.bytes();
        if !self.space(bytes, config) {
            self.pause(PauseReason::NoBenefitCapacity);
            return Err(EngineError::ResourceExhausted {
                resource: "compaction no-benefit capacity",
            });
        }
        let lease = accounting.map(|a| a.reserve(bytes)).transpose()?;
        self.records.push(Record {
            identity: candidate.identity.clone(),
            bytes,
            attempts: 0,
            retry_at: Instant::now(),
            no_benefit: false,
            _lease: lease,
        });
        self.bytes += bytes;
        Ok(())
    }
}

/// One compaction build. The handoff moves a ready bundle to the checkpoint
/// round; the stage then waits until that round settles.
// One stage exists per table, inline as the former `Option<Bundle>` field was;
// a box would add one allocation per build and save no memory.
#[allow(clippy::large_enum_variant)]
enum Stage {
    Idle,
    /// A task checks the candidate before a build is authorized.
    Checking,
    /// The job waits for a compaction worker, or a worker builds it.
    Building,
    /// The bundle waits for handoff to the checkpoint round.
    Ready {
        bundle: Bundle,
    },
    /// The checkpoint round owns the bundle.
    HandedOff,
    /// The directory of a failed build or a failed Close cleanup. It keeps its
    /// reservation.
    Debt {
        directory: checkpoint::build::Directory,
    },
}

/// Build ownership is independent of flush. The gate serializes admission with
/// close. Publication takes checkpoint then work when handing off a ready bundle.
pub(crate) struct Work {
    readers: Option<Readers>,
    stage: Stage,
    target: Option<RevisionToken>,
    completion: watch::Sender<Option<Result<checkpoint::LocalReady, EngineError>>>,
    idle: watch::Sender<bool>,
    failure: Option<EngineError>,
    builds: u64,
}

impl Default for Work {
    fn default() -> Self {
        Self {
            readers: None,
            stage: Stage::Idle,
            target: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            failure: None,
            builds: 0,
        }
    }
}

pub(in crate::write) enum BeginCheck {
    Started(CheckpointTicket),
    Existing(CheckpointTicket),
}

impl Work {
    /// A check, a build, a ready bundle or a handed-off bundle exists.
    pub(in crate::write) fn busy(&self) -> bool {
        !matches!(self.stage, Stage::Idle | Stage::Debt { .. })
    }

    /// A built bundle waits for handoff.
    pub(in crate::write) fn ready(&self) -> bool {
        matches!(self.stage, Stage::Ready { .. })
    }

    /// Capture `(busy, ready, has_readers)` for one maintenance decision.
    pub(in crate::write) fn status(&self) -> (bool, bool, bool) {
        (self.busy(), self.ready(), self.readers.is_some())
    }

    /// Bind compaction readers while no compaction work is active.
    pub(in crate::write) fn bind_readers(&mut self, readers: Readers) -> Result<(), EngineError> {
        if self.busy() {
            return Err(EngineError::Conflict {
                reason: "compaction dependencies active".into(),
            });
        }
        self.readers = Some(readers);
        Ok(())
    }

    /// Readers for an in-flight check.
    pub(in crate::write) fn readers_for_check(&self) -> Option<Readers> {
        self.busy().then(|| self.readers.clone()).flatten()
    }

    /// Record a compaction build start and capture the bound readers.
    pub(in crate::write) fn start_build(&mut self) -> Option<Readers> {
        self.builds += 1;
        self.readers.clone()
    }

    /// Subscribe to the work-idle watch channel for Close drain.
    pub(in crate::write) fn subscribe_idle(&self) -> watch::Receiver<bool> {
        self.idle.subscribe()
    }

    /// Start a new check or join an in-flight check/build/handoff.
    pub(in crate::write) fn begin_check(
        &mut self,
        target: RevisionToken,
    ) -> Result<BeginCheck, EngineError> {
        match self.stage {
            Stage::Idle => {}
            Stage::Debt { .. } => {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction cleanup debt",
                });
            }
            Stage::Checking | Stage::Building | Stage::Ready { .. } | Stage::HandedOff => {
                return Ok(BeginCheck::Existing(CheckpointTicket {
                    completion: self.completion.subscribe(),
                }));
            }
        }
        self.target = Some(target);
        self.failure = None;
        self.completion = watch::channel(None).0;
        self.enter(Stage::Checking);
        Ok(BeginCheck::Started(CheckpointTicket {
            completion: self.completion.subscribe(),
        }))
    }

    /// Replace the stage and publish the derived idle signal: no task runs.
    fn enter(&mut self, stage: Stage) {
        self.stage = stage;
        self.idle
            .send_replace(!matches!(self.stage, Stage::Checking | Stage::Building));
    }

    /// Checking -> Building: the check queued a build.
    pub(in crate::write) fn queued(&mut self) {
        if matches!(self.stage, Stage::Checking) {
            self.enter(Stage::Building);
        }
    }

    /// Complete a check or aborted build without a bundle and notify waiters.
    pub(in crate::write) fn finish_check(&mut self, result: Result<(), EngineError>) {
        if matches!(self.stage, Stage::Checking | Stage::Building) {
            self.enter(Stage::Idle);
        }
        self.failure = result.as_ref().err().cloned();
        let completed = result.map(|()| checkpoint::LocalReady {
            target: self.target.clone().expect("accepted compaction check"),
            publication: None,
            utilization: checkpoint::Utilization::default(),
            compaction: None,
        });
        self.completion.send_replace(Some(completed));
    }

    /// The checkpoint round that owned the handed-off bundle settled.
    pub(in crate::write) fn settled(&mut self) {
        if matches!(self.stage, Stage::HandedOff) {
            self.enter(Stage::Idle);
        }
    }

    /// Finish a compaction build into Ready, Idle, or Debt.
    pub(in crate::write) fn complete_build(
        &mut self,
        built: Result<Bundle, checkpoint::build::Failure>,
    ) {
        let stage = match built {
            Ok(bundle) => {
                self.completion
                    .send_replace(Some(Ok(bundle.report.clone())));
                Stage::Ready { bundle }
            }
            Err(failure) => {
                self.failure = Some(failure.error.clone());
                self.completion.send_replace(Some(Err(failure.error)));
                failure
                    .debt
                    .map_or(Stage::Idle, |directory| Stage::Debt { directory })
            }
        };
        self.enter(stage);
    }

    /// Hand off a ready bundle into an idle checkpoint round.
    pub(in crate::write) fn handoff_to(
        &mut self,
        checkpoint: &mut CheckpointState,
        retry_round_timeout: Duration,
        checkpoint_idle: &watch::Sender<bool>,
    ) {
        match mem::replace(&mut self.stage, Stage::HandedOff) {
            Stage::Ready { bundle } => {
                checkpoint.accept_proposal(retry_round_timeout, checkpoint_idle, bundle);
                self.enter(Stage::HandedOff);
            }
            stage => self.stage = stage,
        }
    }

    /// Extract any unhanded bundle or debt directory for close cleanup.
    pub(in crate::write) fn take_for_close(
        &mut self,
    ) -> (Option<Bundle>, Option<checkpoint::build::Directory>) {
        match mem::replace(&mut self.stage, Stage::Idle) {
            Stage::Ready { bundle } => (Some(bundle), None),
            Stage::Debt { directory } => (None, Some(directory)),
            stage => {
                self.stage = stage;
                (None, None)
            }
        }
    }

    /// Record close cleanup result.
    pub(in crate::write) fn finish_close(&mut self, debt: Option<checkpoint::build::Directory>) {
        self.enter(debt.map_or(Stage::Idle, |directory| Stage::Debt { directory }));
    }

    #[cfg(test)]
    pub(in crate::write) fn is_idle(&self) -> bool {
        matches!(self.stage, Stage::Idle)
    }

    #[cfg(test)]
    pub(in crate::write) fn has_debt(&self) -> bool {
        matches!(self.stage, Stage::Debt { .. })
    }

    /// The directory of a ready bundle or of a debt.
    #[cfg(test)]
    pub(in crate::write) fn directory_mut(&mut self) -> Option<&mut checkpoint::build::Directory> {
        match &mut self.stage {
            Stage::Ready { bundle } => Some(&mut bundle.directory),
            Stage::Debt { directory } => Some(directory),
            _ => None,
        }
    }
}

pub(in crate::write) struct Queue<T> {
    pub(in crate::write) ready: Vec<Queued<T>>,
    pub(in crate::write) running: bool,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            ready: Vec::new(),
            running: false,
        }
    }
}

impl<T> Queue<T> {
    pub(in crate::write) fn take_highest(&mut self) -> Option<Queued<T>> {
        let index = self
            .ready
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.score.total_cmp(&b.score))
            .map(|(index, _)| index)?;
        Some(self.ready.remove(index))
    }

    #[cfg(test)]
    pub(in crate::write) fn ready_count(&self) -> usize {
        self.ready.len()
    }
}

pub(in crate::write) struct Queued<T> {
    pub(in crate::write) table: Arc<T>,
    pub(in crate::write) input: checkpoint::build::Input,
    pub(in crate::write) score: f64,
}

#[cfg(test)]
#[path = "../test_suites/maintenance/compaction_tests.rs"]
mod tests;
