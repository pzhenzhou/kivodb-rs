//! Process-wide bounded diagnostics and typed metric primitives.
//! No object identity is a label.
use std::sync::atomic::{AtomicU64, Ordering};

mod histogram;
pub use histogram::{Histogram, HistogramSample};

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
