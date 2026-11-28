//! Per-history policy state. Publication ownership remains in checkpointing.
use std::collections::VecDeque;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use super::{Table, WriteTable};
use crate::checkpoint;
use crate::checkpoint::compaction::catalog::{Accounting, Catalog, FileChange, Generation};
use crate::checkpoint::compaction::plan::{Candidate, PlanIdentity, Reason, Rejections};
use crate::checkpoint::compaction::{Readers, select};
use crate::common::config::CompactionConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::resources::{Lease, Retained};

const DEAD_WAIT_ROUNDS: usize = 8;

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
    failure: Option<EngineError>,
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
            failure: None,
        }
    }
}
/// Capture immutable policy state. Data-sized work runs after releasing the lock.
pub(crate) fn lock(table: &Table) -> Result<Arc<State>, EngineError> {
    table
        .compaction
        .lock()
        .map(|state| state.clone())
        .map_err(|_| {
            table.service.mark_failed();
            EngineError::ComponentFailed {
                component: "compaction",
                reason: "poisoned state".into(),
            }
        })
}

fn update<T>(
    table: &Table,
    change: impl Fn(&mut State) -> Result<T, EngineError>,
) -> Result<T, EngineError> {
    loop {
        let previous = lock(table)?;
        let mut next = previous.as_ref().clone();
        // Changes may reserve quota, compare layouts, or retire retained descriptors.
        // All of these operations occur outside the publication critical section.
        let result = change(&mut next);
        let next = Arc::new(next);
        let old = {
            let mut current = table.compaction.lock().map_err(|_| {
                table.service.mark_failed();
                EngineError::ComponentFailed {
                    component: "compaction",
                    reason: "poisoned state".into(),
                }
            })?;
            if !Arc::ptr_eq(&current, &previous) {
                continue;
            }
            mem::replace(&mut *current, next)
        };
        drop(old);
        return result;
    }
}
impl State {
    pub(super) fn work_handle(&self) -> Arc<Mutex<Work>> {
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
        let plan = self
            .candidate
            .as_ref()
            .ok_or_else(|| checkpoint::corrupt("missing compaction plan"))?
            .identity
            .clone();
        Ok(EngineError::CompactionNoBenefit { plan })
    }

    pub(crate) fn active_catalog(&self) -> Option<Arc<Catalog>> {
        self.catalog.clone()
    }

    #[cfg(test)]
    pub(crate) fn has_candidate(&self) -> bool {
        self.candidate.is_some()
    }

    fn complete_check(
        &mut self,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        if let Some(error) = error {
            self.failure = Some(error.clone());
        }
        self.settle_io(config, None)?;
        self.candidate = None;
        Ok(())
    }

    fn finish_active(
        &mut self,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        let Some(candidate) = self.candidate.clone() else {
            return Ok(());
        };
        self.finish(&candidate, error, config)
    }

    fn catalog_for(&self, generation: u64) -> Result<Option<Arc<Catalog>>, EngineError> {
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

    fn install_catalog(&mut self, catalog: Arc<Catalog>) -> Result<(), EngineError> {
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

    fn record_catalog_failure(&mut self, error: EngineError) {
        self.catalog_failure = Some(error);
        self.pause(PauseReason::CatalogCapacity);
    }

    fn mark_capacity_conflict(&mut self) {
        self.capacity_conflict = true;
    }

    fn begin_selection(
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

    fn commit_selection(
        &mut self,
        selected: &select::Selection,
        threshold: usize,
        catalog_generation: Generation,
        config: &CompactionConfig,
        retry_attempts: usize,
        account: &Accounting,
    ) -> Result<(), EngineError> {
        self.dirty = false;
        self.failure = None;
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

    fn record_installed(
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

    fn settle(&mut self, config: &CompactionConfig) -> Result<(), EngineError> {
        self.settle_io(config, None)?;
        self.candidate = None;
        Ok(())
    }

    fn is_dirty(&self) -> bool {
        self.dirty
    }

    fn set_enabled(&mut self, enabled: bool, config: &CompactionConfig) {
        if enabled && !self.enabled(config) {
            self.last_flush = Instant::now();
            self.dirty = true;
        }
        self.enabled = Some(enabled);
    }

    fn sample(&self, config: &CompactionConfig) -> Sample {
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
            failure: self.failure.clone(),
            recovery: self.pause.map(|_| {
                "resume after capacity/layout change; explicit reset_no_benefit starts a new bounded round"
            }),
        }
    }

    fn commit_limits(&self, config: &CompactionConfig) -> CommitLimits {
        #[cfg(test)]
        if let Some([rows, pages, bytes]) = self.commit_override {
            return CommitLimits { rows, pages, bytes };
        }
        self.budget_limits(config)
    }

    #[cfg(test)]
    fn apply_test_commit_limits(table: &Table, limits: [u64; 3]) {
        update(table, |state| {
            state.commit_override = Some(limits);
            Ok(())
        })
        .unwrap();
    }

    #[cfg(test)]
    fn replace_candidate_for_test(table: &Table, candidate: Candidate) {
        update(table, |state| {
            state.candidate = Some(Arc::new(candidate.clone()));
            Ok(())
        })
        .unwrap();
    }

    fn end_commit(&mut self, now: Instant, unresolved: bool, config: &CompactionConfig) {
        self.commit_observe(now, false, config);
        if !unresolved {
            self.unknown_started = None;
        }
    }

    fn resume(&mut self, config: &CompactionConfig) -> Result<(), EngineError> {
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

    fn reset_no_benefit(&mut self) {
        self.records.retain(|record| !record.no_benefit);
        self.bytes = self.records.iter().map(|record| record.bytes).sum();
        self.resets += 1;
        self.dirty = true;
        if self.pause == Some(PauseReason::NoBenefitCapacity) {
            self.pause = None;
            self.paused_at = None;
        }
    }

    fn threshold(&self, config: &CompactionConfig, now: Instant) -> usize {
        if now.duration_since(self.last_flush) >= config.quiet_after {
            config.quiet_fan_in
        } else {
            config.fan_in
        }
    }

    fn enabled(&self, config: &CompactionConfig) -> bool {
        self.enabled.unwrap_or(config.enabled)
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
        if matches!(&self.failure, Some(EngineError::CompactionNoBenefit { plan }) if !crate::checkpoint::compaction::plan::matches_layout(plan, &files))
        {
            self.failure = None;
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

pub(super) fn accounting(table: &Table) -> Result<Arc<Accounting>, EngineError> {
    let limits = table
        .service
        .config
        .maintenance_limits()
        .map_err(super::input::invalid)?;
    Ok(Arc::new(Accounting {
        ledger: table.service.resources.clone(),
        limit: table
            .service
            .config
            .write
            .maintenance_bytes
            .saturating_sub(limits.total_workspace_bytes),
    }))
}

pub(super) async fn ensure_catalog(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
) -> Result<Arc<Catalog>, EngineError> {
    if let Some(catalog) = lock(table)?.catalog_for(snapshot.generation)? {
        return Ok(catalog);
    }
    let config = &table.service.config.compaction;
    let account = accounting(table)?;
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let loaded = match account.reserve(config.catalog_bytes.min(config.memory_bytes / 16)) {
        Ok(scratch) => {
            Catalog::load(
                readers.files.as_ref(),
                snapshot.clone(),
                config,
                deadline,
                Retained::from_arc(scratch),
                Some(account.clone()),
            )
            .await
        }
        Err(error) => Err(error),
    };
    match loaded {
        Ok(catalog) => {
            let catalog = Arc::new(catalog);
            {
                let publication = table
                    .publication
                    .lock()
                    .map_err(|_| checkpoint::corrupt("publication poisoned"))?;
                if publication
                    .index
                    .view
                    .directories()
                    .is_none_or(|current| current.generation != catalog.generation.0)
                {
                    return Err(EngineError::Conflict {
                        reason: "head advanced during catalog load".into(),
                    });
                }
            }
            update(table, |state| state.install_catalog(catalog.clone()))?;
            Ok(catalog)
        }
        Err(error) => {
            update(table, |state| {
                state.record_catalog_failure(error.clone());
                Ok(())
            })?;
            Err(error)
        }
    }
}

/// Policy inputs of one selection, captured under the state lock.
struct Admission {
    threshold: usize,
    serve_dead: bool,
    settings: CompactionConfig,
    /// Moved-row bound of the commit under the current adaptive budget.
    moved_rows: u64,
    excluded: Vec<Arc<PlanIdentity>>,
}

pub(super) async fn prepare(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
) -> Result<Option<Candidate>, EngineError> {
    let config = &table.service.config.compaction;
    // The compaction writer caps every object at the output byte target, so
    // it must hold the largest artifact of this history's format. Reject
    // before any build work instead of failing when the result is frozen.
    let artifacts = snapshot.format.limits().max_artifact_bytes();
    if config.target_bytes < artifacts {
        update(table, |state| {
            state.mark_capacity_conflict();
            Ok(())
        })?;
        return Err(checkpoint::capacity(
            "compaction target_bytes below format artifact caps",
            artifacts,
            config.target_bytes,
        ));
    }
    let catalog = ensure_catalog(table, snapshot, readers).await?;
    let now = Instant::now();
    let Admission {
        threshold,
        serve_dead,
        mut settings,
        moved_rows,
        excluded,
    } = update(table, |state| state.begin_selection(config, now))?;
    // Keep the configured policy identity stable while the adaptive input budget changes.
    settings.min_budget_bytes = settings.min_budget_bytes.min(settings.input_bytes);
    let deadline = now + table.service.config.checkpoint.retry_round_timeout;
    let work = catalog.clone();
    let cpu = table
        .service
        .maintenance_cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(checkpoint::worker_error)?;
    let workspace = WriteTable {
        inner: table.clone(),
    }
    .reserve_compaction_workspace()?;
    let mut selected = {
        let _cpu = cpu;
        let _workspace = workspace;
        select::choose(
            &work,
            &settings,
            threshold,
            serve_dead,
            moved_rows,
            deadline,
            |id| {
                excluded.iter().any(|old| {
                    old.inputs == id.inputs && old.cuts == id.cuts && old.layout == id.layout
                })
            },
        )?
    };
    let account = accounting(table)?;
    if let Some(candidate) = &mut selected.candidate {
        let bounds_bytes = candidate
            .estimated
            .iter()
            .chain(&candidate.protected)
            .map(|bounds| bounds.min.len() + bounds.max.len() + 48)
            .sum::<usize>();
        let reference_bytes = candidate
            .reference
            .iter()
            .map(|range| range.bounds.min.len() + range.bounds.max.len() + 64)
            .sum::<usize>();
        candidate.allocation = Some(account.reserve(
            candidate.identity.bytes()
                + (bounds_bytes + reference_bytes + candidate.inputs.len() * 16) as u64,
        )?);
    }
    update(table, |state| {
        state.commit_selection(
            &selected,
            threshold,
            catalog.generation,
            config,
            table.service.config.analytics_write.retry_attempts,
            &account,
        )
    })?;
    Ok(selected.candidate)
}

pub(super) fn finish_active(table: &Table, error: Option<&EngineError>) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| state.finish_active(error, config))
}

#[cfg(test)]
pub(super) fn finished(
    table: &Table,
    candidate: &Candidate,
    error: Option<&EngineError>,
    config: &CompactionConfig,
) -> Result<(), EngineError> {
    update(table, |state| state.finish(candidate, error, config))
}

pub(super) fn finish_check(table: &Table, error: Option<&EngineError>) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| state.complete_check(error, config))?;
    let work = work(table)?;
    work.lock().map_err(|_| super::failed())?.settled();
    Ok(())
}
impl State {
    fn finish(
        &mut self,
        candidate: &Candidate,
        error: Option<&EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        let budget = self.budget;
        self.failure = error.cloned();
        if let Some(error) = error {
            self.candidate = None;
            self.settle_io(config, None)?;
            if matches!(error, EngineError::Unsupported { .. } | EngineError::Closed) {
                return Ok(());
            }
            let no_benefit = matches!(error, EngineError::CompactionNoBenefit { .. });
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
}

/// `uploaded` holds the upload attempt bytes of the installed compaction
/// publication, which with its input bytes settles the rolling I/O window.
pub(crate) fn installed(
    table: &Table,
    catalog: Option<Result<Arc<Catalog>, EngineError>>,
    flushed: bool,
    uploaded: Option<u64>,
) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| {
        state.record_installed(&catalog, flushed, uploaded, config)
    })
}

pub(super) fn settled(table: &Table) -> Result<(), EngineError> {
    update(table, |state| {
        state.settle(&table.service.config.compaction)
    })?;
    let work = work(table)?;
    work.lock().map_err(|_| super::failed())?.settled();
    Ok(())
}

pub(super) fn needs_check(table: &Table) -> bool {
    lock(table).is_ok_and(|state| state.is_dirty())
}

pub(super) fn sample(table: &Table) -> Result<Sample, EngineError> {
    let config = &table.service.config.compaction;
    Ok(lock(table)?.sample(config))
}
impl WriteTable {
    /// A switch stops new jobs and is checked before output and publication.
    /// It preserves valid failure records. It does not cancel an uncertain CAS.
    pub fn set_compaction_enabled(&self, enabled: bool) -> Result<(), EngineError> {
        if enabled {
            // Runtime enable uses the same capacity validation as startup enable.
            let mut config = self.inner.service.config.clone();
            config.compaction.enabled = true;
            config.maintenance_limits().map_err(super::input::invalid)?;
        }
        update(&self.inner, |state| {
            state.set_enabled(enabled, &self.inner.service.config.compaction);
            Ok(())
        })
    }

    /// Resume finite attempts without erasing valid no-benefit records.
    pub fn resume_compaction(&self) -> Result<(), EngineError> {
        let config = &self.inner.service.config.compaction;
        update(&self.inner, |state| state.resume(config))
    }

    /// Explicitly discard only this history's no-benefit attempt round.
    pub fn reset_compaction_no_benefit(&self) -> Result<(), EngineError> {
        update(&self.inner, |state| {
            state.reset_no_benefit();
            Ok(())
        })
    }

    pub(crate) fn check_compaction_enabled(&self) -> Result<(), EngineError> {
        if lock(&self.inner)?.enabled(&self.inner.service.config.compaction) {
            Ok(())
        } else {
            Err(EngineError::Closed)
        }
    }
}

pub(crate) fn prepare_catalog(
    table: &Table,
    parent: u64,
    generation: u64,
    changes: &[FileChange],
) -> Option<Result<Arc<Catalog>, EngineError>> {
    let previous = match lock(table) {
        Ok(state) => state.active_catalog(),
        Err(error) => return Some(Err(error)),
    }?;
    if previous.generation != Generation(parent) {
        return Some(Err(checkpoint::corrupt("catalog parent mismatch")));
    }
    Some(
        previous
            .apply(
                Generation(generation),
                changes,
                table.service.config.compaction.catalog_bytes,
            )
            .map(Arc::new),
    )
}

#[cfg(test)]
#[path = "../../test_suites/maintenance/compaction_tests.rs"]
mod tests;

#[cfg(test)]
pub(super) fn replace_candidate_for_test(table: &Table, candidate: Candidate) {
    State::replace_candidate_for_test(table, candidate);
}
pub(crate) struct CommitLimits {
    pub rows: u64,
    pub pages: u64,
    pub bytes: u64,
}
pub(crate) fn commit_limits(table: &Table) -> Result<CommitLimits, EngineError> {
    let config = &table.service.config.compaction;
    Ok(lock(table)?.commit_limits(config))
}
impl State {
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

    fn commit_start(&mut self, now: Instant) {
        self.commit_started = Some(now);
        self.unknown_started = None;
        self.commit_window = Duration::ZERO;
        self.unknown_wait = Duration::ZERO;
    }

    fn commit_observe(&mut self, now: Instant, unknown: bool, config: &CompactionConfig) {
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
}
pub(super) fn begin_commit(table: &Table) -> Result<(), EngineError> {
    update(table, |state| {
        state.commit_start(Instant::now());
        Ok(())
    })
}
pub(super) fn record_commit(table: &Table, unknown: bool) -> Result<(), EngineError> {
    update(table, |state| {
        state.commit_observe(Instant::now(), unknown, &table.service.config.compaction);
        Ok(())
    })
}

#[cfg(test)]
pub(super) fn test_commit_limits(table: &Table, limits: [u64; 3]) {
    State::apply_test_commit_limits(table, limits);
}

pub(super) fn end_commit(table: &Table, unresolved: bool) -> Result<(), EngineError> {
    update(table, |state| {
        state.end_commit(Instant::now(), unresolved, &table.service.config.compaction);
        Ok(())
    })
}

mod schedule;
pub(super) use schedule::{Queue, request, stop_queued};

mod work;
#[cfg(test)]
use schedule::Queued;
pub(crate) use work::Work;
pub(super) use work::{close_work, handoff, work};
