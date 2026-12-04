//! Process-wide bounded diagnostics and typed metric primitives.
//! No object identity is a label.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

mod histogram;
pub use histogram::{Histogram, HistogramSample};

/// Adds elapsed microseconds to `counter` when dropped, including on early return.
/// Diagnostics only; no protocol decision reads the counter.
#[must_use]
pub struct ElapsedMicros<'a> {
    counter: &'a AtomicU64,
    started: Instant,
}

impl<'a> ElapsedMicros<'a> {
    pub fn start(counter: &'a AtomicU64) -> Self {
        Self {
            counter,
            started: Instant::now(),
        }
    }
}

impl Drop for ElapsedMicros<'_> {
    fn drop(&mut self) {
        let elapsed = u64::try_from(self.started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.counter.fetch_add(elapsed, Ordering::Relaxed);
    }
}

static ORPHAN_ROUNDS: AtomicU64 = AtomicU64::new(0);
static POSSIBLE_BYTES: AtomicU64 = AtomicU64::new(0);
static LOST_RECORDS: AtomicU64 = AtomicU64::new(0);
static EVICTED_DETAILS: AtomicU64 = AtomicU64::new(0);
pub(crate) fn orphan_round(bytes: u64, evicted: bool, logged: bool) {
    ORPHAN_ROUNDS.fetch_add(1, Ordering::Relaxed);
    POSSIBLE_BYTES.fetch_add(bytes, Ordering::Relaxed);
    EVICTED_DETAILS.fetch_add(u64::from(evicted), Ordering::Relaxed);
    LOST_RECORDS.fetch_add(u64::from(!logged), Ordering::Relaxed);
}
/// (completed rounds, possible bytes, evicted details, failed log writes).
/// These counters do not authorize deletion or imply crash-complete discovery.
pub fn orphan_diagnostics() -> (u64, u64, u64, u64) {
    (
        ORPHAN_ROUNDS.load(Ordering::Relaxed),
        POSSIBLE_BYTES.load(Ordering::Relaxed),
        EVICTED_DETAILS.load(Ordering::Relaxed),
        LOST_RECORDS.load(Ordering::Relaxed),
    )
}
