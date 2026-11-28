//! Admission hysteresis is independent of request rate limiting. Accepted work
//! retains its reservation until actual completion and never rechecks this gate.
use std::time::{Duration, Instant};

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;

#[derive(Clone, Debug, Default)]
pub struct BacklogSample {
    pub paused: bool,
    pub reason: Option<&'static str>,
    pub pending_bytes: u64,
    pub peak_pending_bytes: u64,
    pub wal_bytes: Option<u64>,
    pub wal_observation_age: Option<Duration>,
}

#[derive(Default)]
pub(super) struct State {
    #[cfg(test)]
    pub(super) fail_observation: bool,
    paused: bool,
    reason: Option<&'static str>,
    peak: u64,
    wal: Option<(u64, Instant)>,
}

pub(super) enum AdmitOutcome {
    Allowed,
    Paused { reason: &'static str },
    Rejected(EngineError),
}

impl State {
    pub(super) fn observe_wal(&mut self, bytes: Option<u64>, at: Instant) {
        self.wal = bytes.map(|n| (n, at));
    }

    #[cfg(test)]
    pub(super) fn observed_wal_after(&self, cutoff: Instant) -> bool {
        self.wal.is_some_and(|(_, at)| at > cutoff)
    }

    pub(super) fn sample(&self, pending_bytes: u64) -> BacklogSample {
        BacklogSample {
            paused: self.paused,
            reason: self.reason,
            pending_bytes,
            peak_pending_bytes: self.peak,
            wal_bytes: self.wal.map(|v| v.0),
            wal_observation_age: self.wal.map(|v| v.1.elapsed()),
        }
    }

    pub(super) fn admit(
        &mut self,
        cfg: &KivoConfig,
        pending_bytes: u64,
        charge: u64,
        uncheckpointed_bytes: u64,
        retained_view_bytes: u64,
    ) -> AdmitOutcome {
        let c = &cfg.backlog;
        let wal_stale = c.wal_high_bytes > 0
            && self.wal.is_none_or(|(_, at)| {
                at.elapsed() > cfg.checkpoint.retry_interval.saturating_mul(3)
            });
        let wal_high = c.wal_high_bytes > 0 && self.wal.is_some_and(|(n, _)| n >= c.wal_high_bytes);
        let wal_low = c.wal_high_bytes == 0 || self.wal.is_some_and(|(n, _)| n <= c.wal_low_bytes);
        if self.paused
            && uncheckpointed_bytes <= c.low_bytes
            && retained_view_bytes <= c.retained_low_bytes
            && wal_low
            && !wal_stale
        {
            self.paused = false;
            self.reason = None;
        }
        let reason = if wal_stale {
            Some("WAL observation unavailable or stale")
        } else if wal_high {
            Some("history WAL high watermark")
        } else if retained_view_bytes >= c.retained_high_bytes {
            Some("retained view high watermark")
        } else if uncheckpointed_bytes >= c.high_bytes {
            Some("uncheckpointed high watermark")
        } else {
            None
        };
        if let Some(reason) = reason {
            self.paused = true;
            self.reason = Some(reason);
        }
        if self.paused {
            let reason = self.reason.unwrap_or("waiting for low watermark");
            return AdmitOutcome::Paused { reason };
        }
        if pending_bytes.saturating_add(charge) > c.pending_bytes {
            return AdmitOutcome::Rejected(EngineError::Backlog {
                reason: "accepted completion headroom",
            });
        }
        self.peak = self.peak.max(pending_bytes + charge);
        AdmitOutcome::Allowed
    }

    pub(super) fn needs_checkpoint(&self, cfg: &KivoConfig) -> bool {
        cfg.backlog.enabled && self.paused
    }
}
