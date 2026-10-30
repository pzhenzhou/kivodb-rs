//! Admission hysteresis is independent of request rate limiting. Accepted work
//! retains its reservation until actual completion and never rechecks this gate.
use super::*;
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
    pub(super) wal: Option<(u64, Instant)>,
}
impl WriteTable {
    pub fn backlog_sample(&self) -> BacklogSample {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        let b = self.inner.backlog.lock().unwrap_or_else(|e| e.into_inner());
        BacklogSample {
            paused: b.paused,
            reason: b.reason,
            pending_bytes: gate.pending_bytes,
            peak_pending_bytes: b.peak,
            wal_bytes: b.wal.map(|v| v.0),
            wal_observation_age: b.wal.map(|v| v.1.elapsed()),
        }
    }
}
pub(super) fn admit(table: &WriteTable, gate: &Gate, charge: u64) -> Result<(), EngineError> {
    let cfg = &table.inner.service.config;
    if !cfg.backlog.enabled {
        return Ok(());
    }
    let m = super::maintenance::admission_sample(&table.inner);
    let c = &cfg.backlog;
    let mut b = table
        .inner
        .backlog
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let wal_stale = c.wal_high_bytes > 0
        && b.wal
            .is_none_or(|(_, at)| at.elapsed() > cfg.checkpoint.retry_interval.saturating_mul(3));
    let wal_high = c.wal_high_bytes > 0 && b.wal.is_some_and(|(n, _)| n >= c.wal_high_bytes);
    let wal_low = c.wal_high_bytes == 0 || b.wal.is_some_and(|(n, _)| n <= c.wal_low_bytes);
    if b.paused
        && m.uncheckpointed_bytes <= c.low_bytes
        && m.retained_view_bytes <= c.retained_low_bytes
        && wal_low
        && !wal_stale
    {
        b.paused = false;
        b.reason = None;
    }
    let reason =
        if m.result_records.saturating_add(gate.accepted) >= cfg.checkpoint.max_result_records {
            Some("complete result history capacity")
        } else if wal_stale {
            Some("WAL observation unavailable or stale")
        } else if wal_high {
            Some("history WAL high watermark")
        } else if m.retained_view_bytes >= c.retained_high_bytes {
            Some("retained view high watermark")
        } else if m.uncheckpointed_bytes >= c.high_bytes {
            Some("uncheckpointed high watermark")
        } else {
            None
        };
    if let Some(reason) = reason {
        b.paused = true;
        b.reason = Some(reason);
    }
    if b.paused {
        let reason = b.reason.unwrap_or("waiting for low watermark");
        drop(b);
        table
            .inner
            .service
            .scheduler
            .request_maintenance(&table.inner);
        return Err(EngineError::Backlog { reason });
    }
    if gate.pending_bytes.saturating_add(charge) > c.pending_bytes {
        return Err(EngineError::Backlog {
            reason: "accepted completion headroom",
        });
    }
    b.peak = b.peak.max(gate.pending_bytes + charge);
    Ok(())
}
pub(super) fn needs_checkpoint(table: &Table) -> bool {
    table.service.config.backlog.enabled
        && table
            .backlog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .paused
}
