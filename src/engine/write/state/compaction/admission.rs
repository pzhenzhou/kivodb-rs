//! Rolling reservations, admission and the per-history minimum search interval.
use std::mem;
use std::sync::Arc;

use super::{
    Accounting, Admission, CompactionConfig, DEAD_WAIT_ROUNDS, EngineError, Generation, Instant,
    IoCharge, LastFailure, Reason, State, checkpoint,
};
use crate::checkpoint::compaction::select;

#[derive(Default, Clone)]
pub(super) struct Backoff {
    next: Option<Instant>,
    misses: u32,
    quiet: bool,
    constrained: bool,
    capacity: u64,
}

pub(in crate::write) enum Outcome {
    Admitted(f64),
    Incomplete,
    Deferred,
    Blocked,
    Empty,
}

impl State {
    #[cfg(test)]
    pub(in crate::write) fn exhausted(&self) -> bool {
        self.exhausted.is_some()
    }

    pub(in crate::write) fn observe_foreground(&mut self, last: Option<Instant>) {
        if let Some(last) = last {
            self.last_flush = self.last_flush.max(last);
        }
    }

    pub(in crate::write) fn search_ready(&self, config: &CompactionConfig) -> bool {
        let now = Instant::now();
        self.search.next.is_none_or(|next| {
            now >= next
                || !self.search.quiet && self.quiet(config, now)
                || self
                    .io
                    .front()
                    .is_some_and(|entry| now.duration_since(entry.at) >= config.io_budget_window)
        })
    }

    pub(in crate::write) fn wake_search(&mut self) {
        self.search = Backoff::default();
        self.dirty = true;
        self.exhausted = None;
    }

    pub(in crate::write) fn finish_search(&mut self, config: &CompactionConfig) -> Outcome {
        if self.resume.is_some() {
            Outcome::Incomplete
        } else if self.unserviceable {
            Outcome::Blocked
        } else if self.exhausted.is_some() {
            self.empty_search(config);
            Outcome::Empty
        } else {
            Outcome::Deferred
        }
    }

    pub(in crate::write) fn empty_search(&mut self, config: &CompactionConfig) {
        let now = Instant::now();
        let delay = config
            .interval
            .saturating_mul(1 << self.search.misses.min(6));
        self.search.next = now.checked_add(delay);
        self.search.misses = self.search.misses.saturating_add(1);
        self.search.quiet = self
            .exhausted
            .map_or_else(|| self.quiet(config, now), |(_, _, quiet)| quiet);
    }

    pub(in crate::write) fn limit_workspace(
        &mut self,
        pass: &mut Admission,
        free: u64,
        config: &CompactionConfig,
    ) {
        let available = free.min(config.memory_bytes);
        let allowed = (u128::from(config.input_bytes) * u128::from(available)
            / u128::from(config.memory_bytes)) as u64;
        pass.settings.input_bytes = pass.settings.input_bytes.min(allowed);
        let fixed = checkpoint::compaction::catalog::commit_bytes(0, config.max_inputs);
        let per_row = checkpoint::compaction::catalog::commit_bytes(1, 0);
        pass.moved_rows = pass
            .moved_rows
            .min(available.saturating_sub(fixed) / per_row);
        self.search.constrained = pass.settings.input_bytes < self.budget;
        self.search.capacity = available;
    }

    pub(in crate::write) fn capacity_released(&self, available: u64) -> bool {
        self.search.constrained && available > self.search.capacity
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
        let window = config.io_budget_bytes_per_window;
        let remaining = window
            .saturating_sub(self.io_bytes)
            .saturating_sub(self.in_flight_io);
        let scaled = (u128::from(config.input_bytes) * u128::from(remaining)
            / u128::from(window.max(1))) as u64;
        settings.input_bytes = self.budget.min(remaining).min(scaled);
        let threshold = self.threshold(config, now);
        let excluded: Vec<_> = self
            .records
            .iter()
            .filter(|r| r.no_benefit || r.attempts >= config.max_attempts || r.retry_at > now)
            .map(|r| r.identity.clone())
            .collect();
        Ok(Admission {
            remaining,
            threshold,
            quiet: self.quiet(config, now),
            resume: self.resume,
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
        if self
            .catalog
            .as_ref()
            .is_some_and(|c| c.generation != catalog_generation)
        {
            return Err(EngineError::Conflict {
                reason: "catalog advanced during selection".into(),
            });
        }
        self.resume = selected.resume;
        self.dirty = self.resume.is_some();
        self.exhausted = (selected.candidate.is_none()
            && selected.resume.is_none()
            && !selected.deferred
            && !selected.capacity_conflict
            && !self.records.iter().any(|r| {
                !r.no_benefit && r.attempts < config.max_attempts && r.retry_at > Instant::now()
            }))
        .then_some((
            self.catalog
                .as_ref()
                .map_or(catalog_generation, |c| c.layout),
            threshold,
            selected.quiet,
        ));
        self.failure = LastFailure::None;
        self.checks += 1;
        self.lifecycle.check(selected);
        self.max_fanout = selected.max_fanout;
        self.rejections = selected.rejections;
        self.capacity_conflict =
            selected.capacity_conflict && !self.search.constrained && !selected.deferred;
        self.unserviceable =
            selected.resume.is_none() && self.capacity_conflict && selected.candidate.is_none();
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
            let charge = candidate.reservation(config, retry_attempts);
            if self
                .io_bytes
                .saturating_add(self.in_flight_io)
                .saturating_add(charge)
                > config.io_budget_bytes_per_window
            {
                self.capacity_conflict = charge > config.io_budget_bytes_per_window;
                self.unserviceable = self.capacity_conflict;
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction rolling IO budget",
                });
            }
            self.admit(candidate, config, Some(account))?;
            self.search = Backoff::default();
            self.in_flight_io = self.in_flight_io.saturating_add(charge);
            self.candidate = Some(Arc::new(candidate.clone()));
        }
        Ok(())
    }

    pub(super) fn expire_io(&mut self, config: &CompactionConfig, now: Instant) {
        while self
            .io
            .front()
            .is_some_and(|charge| now.duration_since(charge.at) >= config.io_budget_window)
        {
            self.io_bytes -= self.io.pop_front().expect("checked front").bytes;
        }
    }

    #[cfg(test)]
    pub(super) fn charge_io(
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
        self.record_io(bytes, now);
        Ok(())
    }

    pub(super) fn record_io(&mut self, bytes: u64, now: Instant) {
        self.io_bytes += bytes;
        // Coalesce at the newer timestamp when the bounded accounting ring fills.
        if self.io.len() == 1024 {
            let last = self.io.back_mut().expect("full IO ring");
            last.at = now;
            last.bytes += bytes;
        } else {
            self.io.push_back(IoCharge { at: now, bytes });
        }
    }

    /// Moves the in-flight reservation into the window. `consumed` is what a
    /// published job actually read and uploaded. Failed jobs retain the reservation.
    pub(super) fn settle_io(
        &mut self,
        config: &CompactionConfig,
        consumed: Option<u64>,
    ) -> Result<(), EngineError> {
        let reserved = mem::take(&mut self.in_flight_io);
        if reserved > 0 {
            let bytes = consumed.unwrap_or(reserved);
            let now = Instant::now();
            self.expire_io(config, now);
            if bytes > 0 {
                self.record_io(bytes, now);
            }
            if bytes < reserved {
                self.search = Backoff::default();
            }
            self.lifecycle.settle(bytes);
            if bytes > reserved {
                return Err(checkpoint::corrupt("compaction IO reservation overrun"));
            }
        }
        Ok(())
    }
}
