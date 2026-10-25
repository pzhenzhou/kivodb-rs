//! Per-history policy state. Publication ownership remains in checkpointing.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::time::Instant;

use super::{Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
use crate::checkpoint;
use crate::checkpoint::compaction::catalog::{Accounting, Catalog, Generation};
use crate::checkpoint::compaction::plan::{Candidate, PlanIdentity, Reason, Rejections};
use crate::checkpoint::compaction::{Readers, select};
use crate::common::config::{CompactionConfig, MaintenanceLimits};
use crate::index::base::DirectorySnapshot;
use crate::resources::Lease;

const DEAD_WAIT_ROUNDS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PauseReason {
    NoBenefitCapacity,
    AttemptsExhausted,
    CatalogCapacity,
}
#[derive(Clone, Debug, Default)]
pub struct Sample {
    pub enabled: bool,
    pub paused: Option<PauseReason>,
    pub paused_for: Duration,
    pub no_benefit_entries: usize,
    pub no_benefit_bytes: u64,
    pub entry_capacity: usize,
    pub byte_capacity: u64,
    pub input_budget: u64,
    pub commit_window: Duration,
    pub unknown_wait: Duration,
    pub io_window_bytes: u64,
    pub max_fanout: usize,
    pub fanout_warning: bool,
    pub capacity_conflict: bool,
    pub unserviceable: bool,
    pub estimated_output_files: usize,
    /// Why the input sets of the last selection check were not candidates.
    /// When the check found no candidate, these counts are its stop reasons.
    pub rejections: Rejections,
    pub checks: u64,
    pub reset_rounds: u64,
    pub catalog_generation: Option<u64>,
    pub catalog_bytes: u64,
    pub recovery: Option<&'static str>,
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
    pub work: Arc<Mutex<Work>>,
    pub catalog: Option<Arc<Catalog>>,
    pub catalog_failure: Option<EngineError>,
    pub candidate: Option<Arc<Candidate>>,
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
            std::mem::replace(&mut *current, next)
        };
        drop(old);
        return result;
    }
}
impl State {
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
        let reserved = std::mem::take(&mut self.in_flight_io);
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
            if record.identity.matches_layout(&files) {
                kept.push(record);
            } else {
                self.bytes -= record.bytes;
                retired.push(record);
            }
        }
        self.records = kept;
        if matches!(&self.failure, Some(EngineError::CompactionNoBenefit { plan }) if !plan.matches_layout(&files))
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
    let limits =
        MaintenanceLimits::for_config(&table.service.config).map_err(super::input::invalid)?;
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
    {
        let state = lock(table)?;
        if let Some(catalog) = &state.catalog
            && catalog.generation == Generation(snapshot.generation)
        {
            return Ok(catalog.clone());
        }
        if let Some(error) = &state.catalog_failure {
            return Err(error.clone());
        }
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
                scratch,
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
            update(table, |state| {
                if state
                    .catalog
                    .as_ref()
                    .is_some_and(|c| c.generation.0 > catalog.generation.0)
                {
                    return Err(EngineError::Conflict {
                        reason: "compaction catalog advanced during load".into(),
                    });
                }
                state.catalog = Some(catalog.clone());
                Ok(())
            })?;
            Ok(catalog)
        }
        Err(error) => {
            update(table, |state| {
                state.catalog_failure = Some(error.clone());
                state.pause(PauseReason::CatalogCapacity);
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
            state.capacity_conflict = true;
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
    } = update(table, |state| {
        if !state.enabled(config) {
            return Err(EngineError::Closed);
        }
        if state.pause.is_some() {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction paused",
            });
        }
        state.expire_io(config, now);
        if state.budget == 0 {
            state.budget = config.input_bytes;
        }
        let mut settings = config.clone();
        settings.input_bytes = state.budget;
        let threshold = state.threshold(config, now);
        let excluded: Vec<_> = state
            .records
            .iter()
            .filter(|r| r.no_benefit || r.attempts >= config.max_attempts || r.retry_at > now)
            .map(|r| r.identity.clone())
            .collect();
        Ok(Admission {
            threshold,
            serve_dead: state.dead_rounds >= DEAD_WAIT_ROUNDS,
            moved_rows: state.budget_limits(config).rows,
            settings,
            excluded,
        })
    })?;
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
    let mut selected = tokio::task::spawn_blocking(move || {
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
        )
    })
    .await
    .map_err(checkpoint::worker_error)??;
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
        state.dirty = false;
        state.failure = None;
        state.checks += 1;
        state.max_fanout = selected.max_fanout;
        state.rejections = selected.rejections;
        state.capacity_conflict = selected.capacity_conflict;
        state.unserviceable = selected.max_fanout >= threshold && selected.candidate.is_none();
        state.dead_rounds = if selected.dead_waiting {
            state.dead_rounds.saturating_add(1)
        } else {
            0
        };
        if let Some(candidate) = &selected.candidate {
            if !state.enabled(config) {
                return Err(EngineError::Closed);
            }
            if state
                .catalog
                .as_ref()
                .is_none_or(|c| c.generation != catalog.generation)
            {
                return Err(EngineError::Conflict {
                    reason: "catalog advanced during selection".into(),
                });
            }
            if candidate.reason == Reason::DeadRows {
                state.dead_rounds = 0;
            }
            // Reserve a conservative per-job window charge before admitting work.
            let charge = candidate.input_bytes.saturating_add(
                config
                    .target_bytes
                    .saturating_mul(candidate.inputs.len() as u64)
                    .saturating_mul(table.service.config.analytics_write.retry_attempts as u64 + 1),
            );
            if state
                .io_bytes
                .saturating_add(state.in_flight_io)
                .saturating_add(charge)
                > config.io_budget_bytes_per_window
            {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction rolling IO budget",
                });
            }
            state.admit(candidate, config, Some(&account))?;
            state.in_flight_io = state.in_flight_io.saturating_add(charge);
        }
        Ok(())
    })?;
    Ok(selected.candidate)
}

pub(super) fn finished(
    table: &Table,
    candidate: &Candidate,
    error: Option<&EngineError>,
) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| state.finish(candidate, error, config))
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
        if !flushed {
            let input = state
                .candidate
                .as_ref()
                .map_or(0, |candidate| candidate.input_bytes);
            let consumed = uploaded.map(|bytes| bytes.saturating_add(input));
            state.settle_io(config, consumed)?;
            state.candidate = None;
        }
        if flushed {
            state.last_flush = Instant::now();
            state.dirty = true;
        }
        match &catalog {
            Some(Ok(catalog)) => {
                state.invalidate(catalog, config);
                state.catalog_failure = None;
                state.catalog = Some(catalog.clone());
            }
            Some(Err(error)) => {
                state.catalog_failure = Some(error.clone());
                state.pause(PauseReason::CatalogCapacity);
                state.catalog = None;
            }
            None => {}
        }
        Ok(())
    })
}

pub(super) fn settled(table: &Table) -> Result<(), EngineError> {
    update(table, |state| {
        state.settle_io(&table.service.config.compaction, None)?;
        state.candidate = None;
        Ok(())
    })?;
    let work = work(table)?;
    work.lock().map_err(|_| super::failed())?.phase = CheckpointPhase::Idle;
    Ok(())
}

pub(super) fn needs_check(table: &Table) -> bool {
    lock(table).is_ok_and(|state| state.dirty)
}

pub(super) fn sample(table: &Table) -> Result<Sample, EngineError> {
    let config = &table.service.config.compaction;
    let state = lock(table)?;
    Ok(Sample {
        enabled: state.enabled(config),
        paused: state.pause,
        paused_for: state.paused_at.map_or(Duration::ZERO, |at| at.elapsed()),
        no_benefit_entries: state.records.len(),
        no_benefit_bytes: state.bytes,
        entry_capacity: config.no_benefit_entries,
        byte_capacity: config.no_benefit_bytes,
        input_budget: state.budget,
        commit_window: state.commit_window,
        unknown_wait: state.unknown_started.map_or(state.unknown_wait, |start| start.elapsed()),
        io_window_bytes: state.io_bytes.saturating_add(state.in_flight_io),
        max_fanout: state.max_fanout,
        fanout_warning: state.enabled(config) && state.max_fanout >= config.warn_fanout,
        capacity_conflict: state.capacity_conflict,
        unserviceable: state.unserviceable,
        estimated_output_files: state.candidate.as_ref().map_or(0, |candidate| candidate.estimated.len()),
        rejections: state.rejections,
        checks: state.checks,
        reset_rounds: state.resets,
        catalog_generation: state.catalog.as_ref().map(|catalog| catalog.generation.0),
        catalog_bytes: state.catalog.as_ref().map_or(0, |catalog| catalog.bytes),
        failure: state.failure.clone(),
        recovery: state.pause.map(|_| "resume after capacity/layout change; explicit reset_no_benefit starts a new bounded round"),
    })
}
impl WriteTable {
    /// A switch stops new jobs and is checked before output and publication.
    /// It preserves valid failure records. It does not cancel an uncertain CAS.
    pub fn set_compaction_enabled(&self, enabled: bool) -> Result<(), EngineError> {
        if enabled {
            // Runtime enable uses the same capacity validation as startup enable.
            let mut config = self.inner.service.config.clone();
            config.compaction.enabled = true;
            MaintenanceLimits::for_config(&config).map_err(super::input::invalid)?;
        }
        update(&self.inner, |state| {
            if enabled && !state.enabled(&self.inner.service.config.compaction) {
                state.last_flush = Instant::now();
                state.dirty = true;
            }
            state.enabled = Some(enabled);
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

#[derive(Default)]
pub(super) struct Queue {
    ready: Vec<Queued>,
    running: bool,
}
impl Queue {
    fn take_highest(&mut self) -> Option<Queued> {
        let index = self
            .ready
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.score.total_cmp(&b.score))
            .map(|(index, _)| index)?;
        Some(self.ready.remove(index))
    }
}
struct Queued {
    table: Arc<Table>,
    input: checkpoint::build::Input,
    score: f64,
}
pub(super) async fn check_and_queue(table: Arc<Table>, input: checkpoint::build::Input) {
    let readers = match work(&table)
        .and_then(|work| Ok(work.lock().map_err(|_| super::failed())?.readers.clone()))
    {
        Ok(readers) => readers,
        Err(error) => {
            complete_check(&table, Err(error));
            return;
        }
    };
    let selected = match (input.view.directories(), readers) {
        (Some(snapshot), Some(readers)) => prepare(&table, snapshot.clone(), &readers).await,
        _ => Err(EngineError::Unsupported {
            operation: "analytics compaction readers",
        }),
    };
    match selected {
        Ok(Some(candidate)) => {
            let score = candidate.score;
            if let Err(error) = update(&table, |state| {
                state.candidate = Some(Arc::new(candidate.clone()));
                Ok(())
            }) {
                complete_check(&table, Err(error));
                return;
            }
            let service = table.service.clone();
            let start = {
                let Ok(mut queue) = service.compaction_queue.lock() else {
                    complete_check(
                        &table,
                        Err(checkpoint::corrupt("compaction queue poisoned")),
                    );
                    return;
                };
                if table
                    .index_stopped
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    drop(queue);
                    complete_check(&table, Err(EngineError::Closed));
                    return;
                }
                queue.ready.push(Queued {
                    table,
                    input,
                    score,
                });
                let start = !queue.running;
                queue.running = true;
                start
            };
            if start {
                tokio::spawn(dispatch(service));
            }
        }
        Ok(None) => complete_check(&table, Ok(())),
        Err(error) => complete_check(&table, Err(error)),
    }
}
pub(super) fn complete_check(table: &Table, result: Result<(), EngineError>) {
    if let Err(error) = &result
        && update(table, |state| {
            state.failure = Some(error.clone());
            Ok(())
        })
        .is_err()
    {
        table.service.mark_failed();
    }
    if settled(table).is_err() {
        table.service.mark_failed();
    }
    let Ok(work) = work(table) else {
        table.service.mark_failed();
        return;
    };
    let Ok(mut state) = work.lock() else {
        table.service.mark_failed();
        return;
    };
    state.active = false;
    state.phase = CheckpointPhase::Idle;
    state.failure = result.as_ref().err().cloned();
    let completed = result.map(|()| checkpoint::LocalReady {
        target: state.target.clone().expect("accepted compaction check"),
        publication: None,
        utilization: checkpoint::Utilization::default(),
        compaction: None,
    });
    state.completion.send_replace(Some(completed));
    state.idle.send_replace(true);
}

async fn dispatch(service: Arc<super::WriteService>) {
    loop {
        {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                service.mark_failed();
                return;
            };
            if queue.ready.is_empty() {
                queue.running = false;
                return;
            }
        }
        let Ok(permit) = service.compaction_space.clone().acquire_owned().await else {
            service.mark_failed();
            return;
        };
        let job = {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                service.mark_failed();
                return;
            };
            queue.take_highest()
        };
        let Some(job) = job else {
            continue;
        };
        if job
            .table
            .index_stopped
            .load(std::sync::atomic::Ordering::Acquire)
            || (WriteTable {
                inner: job.table.clone(),
            })
            .check_compaction_enabled()
            .is_err()
        {
            complete_check(&job.table, Err(EngineError::Closed));
            continue;
        }
        {
            let Ok(work) = work(&job.table) else {
                continue;
            };
            let Ok(mut state) = work.lock() else {
                job.table.service.mark_failed();

                continue;
            };
            state.phase = crate::api::CheckpointPhase::Build;
        }
        tokio::spawn(async move {
            let worker = job.table.clone();
            if let Err(error) =
                tokio::spawn(async move { turn(&worker, job.input, permit).await }).await
            {
                job.table.service.mark_failed();
                complete_check(&job.table, Err(checkpoint::worker_error(error)));
            }
        });
    }
}

pub(crate) fn prepare_catalog(
    table: &Table,
    parent: u64,
    generation: u64,
    changes: &[crate::storage::analytics::tree::Mutation],
) -> Option<Result<Arc<Catalog>, EngineError>> {
    let previous = match lock(table) {
        Ok(state) => state.catalog.clone(),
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
#[path = "compaction_tests.rs"]
mod tests;

#[cfg(test)]
pub(super) fn replace_candidate_for_test(table: &Table, candidate: Candidate) {
    update(table, |state| {
        state.candidate = Some(Arc::new(candidate.clone()));
        Ok(())
    })
    .unwrap();
}
#[cfg(test)]
impl Queue {
    pub(super) fn ready_count(&self) -> usize {
        self.ready.len()
    }
}

/// Build ownership is independent of flush. The gate serializes admission with
/// close. Publication takes checkpoint then work when handing off a ready bundle.
pub(crate) struct Work {
    pub readers: Option<Readers>,
    pub active: bool,
    pub phase: CheckpointPhase,
    pub target: Option<RevisionToken>,
    pub completion: watch::Sender<Option<Result<checkpoint::LocalReady, EngineError>>>,
    pub idle: watch::Sender<bool>,
    pub bundle: Option<checkpoint::analytics::Bundle>,
    pub debt: Option<checkpoint::build::Directory>,
    pub failure: Option<EngineError>,
    pub builds: u64,
}
impl Default for Work {
    fn default() -> Self {
        Self {
            readers: None,
            active: false,
            phase: CheckpointPhase::Idle,
            target: None,
            completion: watch::channel(None).0,
            idle: watch::channel(true).0,
            bundle: None,
            debt: None,
            failure: None,
            builds: 0,
        }
    }
}
pub(super) fn work(table: &Table) -> Result<Arc<Mutex<Work>>, EngineError> {
    Ok(lock(table)?.work.clone())
}
pub(super) fn request(
    writer: &WriteTable,
) -> Result<super::checkpointing::CheckpointTicket, EngineError> {
    if writer.check_compaction_enabled().is_err() {
        return Err(EngineError::Unsupported {
            operation: "compaction disabled",
        });
    }
    let table = &writer.inner;
    let gate = table.gate.lock().map_err(|_| super::failed())?;
    super::check_available(table, &gate)?;
    let input = {
        let publication = table.publication.lock().map_err(|_| super::failed())?;
        let mut view = (*publication.index.view).clone();
        if view.history_format().is_none() || view.checkpoint() == 0 {
            return Err(EngineError::Unsupported {
                operation: "compaction requires analytics base",
            });
        }
        view.queryable = view.checkpoint();
        view.tail = publication.runs.pin(
            view.identity().clone(),
            view.checkpoint(),
            view.checkpoint(),
        )?;
        view.roots = Arc::new(crate::index::IndexSnapshot::empty(&table.definition));
        checkpoint::build::Input {
            records: view.tail.clone(),
            view: Arc::new(view),
        }
    };
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::failed())?;
    if state.active || state.phase != CheckpointPhase::Idle {
        return Ok(super::checkpointing::CheckpointTicket {
            completion: state.completion.subscribe(),
        });
    }
    if state.debt.is_some() {
        return Err(EngineError::ResourceExhausted {
            resource: "compaction cleanup debt",
        });
    }
    state.target = Some(RevisionToken {
        identity: input.view.identity().clone(),
        revision: input.view.checkpoint(),
    });
    state.failure = None;
    state.completion = watch::channel(None).0;
    state.phase = CheckpointPhase::Checking;
    state.active = true;
    state.idle.send_replace(false);
    let ticket = super::checkpointing::CheckpointTicket {
        completion: state.completion.subscribe(),
    };
    table
        .maintenance
        .lock()
        .map_err(|_| super::failed())?
        .last_compaction = std::time::Instant::now();
    let table = table.clone();
    tokio::spawn(async move {
        let owner = table.clone();
        if let Err(error) = tokio::spawn(check_and_queue(owner, input)).await {
            table.service.mark_failed();
            complete_check(&table, Err(checkpoint::worker_error(error)));
        }
    });
    Ok(ticket)
}
async fn turn(table: &Arc<Table>, input: checkpoint::build::Input, permit: OwnedSemaphorePermit) {
    let Ok(work) = work(table) else {
        table.service.mark_failed();
        return;
    };
    let readers = {
        let Ok(mut state) = work.lock() else {
            table.service.mark_failed();
            return;
        };
        state.builds += 1;
        state.readers.clone()
    };
    let backend = match table.checkpoint.lock() {
        Ok(state) => state.analytics_backend.clone(),
        Err(_) => {
            table.service.mark_failed();
            complete_check(table, Err(super::failed()));
            return;
        }
    };
    let Some(backend) = backend else {
        complete_check(
            table,
            Err(EngineError::Unsupported {
                operation: "analytics compaction writer",
            }),
        );
        return;
    };
    let mut config = table.service.config.checkpoint.clone();
    config.memory_bytes = table.service.config.compaction.memory_bytes;
    config.temp_bytes = table.service.config.compaction.temp_bytes;
    config.max_files = table.service.config.compaction.max_output_files;
    config.rows_per_file = table.service.config.compaction.target_rows;
    config.max_object_bytes = table.service.config.compaction.target_bytes as usize;
    let directory = checkpoint::build::Directory::reserved(
        std::path::PathBuf::from(&config.directory).join(crate::common::identity::fresh_id()),
        permit,
    );
    let built = backend.compact(input, directory, config, readers).await;
    if let Ok(policy) = lock(table)
        && let Some(candidate) = &policy.candidate
        && finished(
            table,
            candidate,
            built.as_ref().err().map(|failure| &failure.error),
        )
        .is_err()
    {
        table.service.mark_failed();
    }
    let Ok(mut state) = work.lock() else {
        table.service.mark_failed();
        return;
    };
    state.active = false;
    match built {
        Ok(bundle) => {
            state.phase = CheckpointPhase::LocalReady;
            state
                .completion
                .send_replace(Some(Ok(bundle.report.clone())));
            state.bundle = Some(bundle);
        }
        Err(failure) => {
            state.phase = CheckpointPhase::Idle;
            state.failure = Some(failure.error.clone());
            state.debt = failure.debt;
            state.completion.send_replace(Some(Err(failure.error)));
        }
    }
    state.idle.send_replace(true);
}

/// Only an idle publication lane may accept this proposal. A flush already in
/// Build or LocalReady keeps priority. The caller holds the checkpoint lock.
pub(super) fn handoff(
    table: &Table,
    checkpoint: &mut super::checkpointing::State,
) -> Result<(), EngineError> {
    if checkpoint.phase != CheckpointPhase::Idle
        || checkpoint.active
        || checkpoint.cleaning
        || checkpoint.debt.is_some()
    {
        return Ok(());
    }
    let work = work(table)?;
    let mut state = work.lock().map_err(|_| super::failed())?;
    if let Some(bundle) = state.bundle.take() {
        checkpoint.target = Some(bundle.report.target.clone());
        checkpoint.utilization = bundle.report.utilization.clone();
        checkpoint.analytics_bundle = Some(bundle);
        checkpoint.phase = CheckpointPhase::LocalReady;
        checkpoint.used = false;
        checkpoint.failure = None;
        checkpoint.round_deadline =
            Some(Instant::now() + table.service.config.checkpoint.retry_round_timeout);
        state.phase = CheckpointPhase::Upload;
    }
    Ok(())
}

pub(super) async fn close_work(table: &Table) -> Result<(), EngineError> {
    let work = work(table)?;
    let mut idle = work.lock().map_err(|_| super::failed())?.idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(checkpoint::worker_error)?;
    }
    let (bundle, debt) = {
        let mut state = work.lock().map_err(|_| super::failed())?;
        (state.bundle.take(), state.debt.take())
    };
    let (outcome, debt) = tokio::task::spawn_blocking(move || {
        let mut directory = if let Some(bundle) = bundle {
            drop(bundle.proposal);
            Some(bundle.directory)
        } else {
            debt
        };
        let outcome = directory
            .as_mut()
            .map_or(Ok(()), |directory| directory.cleanup());
        let debt = if outcome.is_err() { directory } else { None };
        (outcome, debt)
    })
    .await
    .map_err(checkpoint::worker_error)?;
    let mut state = work.lock().map_err(|_| super::failed())?;
    state.debt = debt;
    state.phase = CheckpointPhase::Idle;
    outcome
}

/// Remove only queued work. Active work keeps its owner and close joins it.
pub(super) fn stop_queued(table: &Arc<Table>) {
    let removed = {
        let Ok(mut queue) = table.service.compaction_queue.lock() else {
            table.service.mark_failed();
            return;
        };
        queue
            .ready
            .iter()
            .position(|job| Arc::ptr_eq(&job.table, table))
            .map(|index| queue.ready.remove(index))
    };
    if removed.is_some() {
        complete_check(table, Err(EngineError::Closed));
    }
}

pub(crate) struct CommitLimits {
    pub rows: u64,
    pub pages: u64,
    pub bytes: u64,
}
pub(crate) fn commit_limits(table: &Table) -> Result<CommitLimits, EngineError> {
    let config = &table.service.config.compaction;
    let state = lock(table)?;
    #[cfg(test)]
    if let Some([rows, pages, bytes]) = state.commit_override {
        return Ok(CommitLimits { rows, pages, bytes });
    }
    Ok(state.budget_limits(config))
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
    update(table, |state| {
        state.commit_override = Some(limits);
        Ok(())
    })
    .unwrap();
}

pub(super) fn end_commit(table: &Table, unresolved: bool) -> Result<(), EngineError> {
    update(table, |state| {
        state.commit_observe(Instant::now(), false, &table.service.config.compaction);
        if !unresolved {
            state.unknown_started = None;
        }
        Ok(())
    })
}
