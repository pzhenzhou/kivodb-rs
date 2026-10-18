//! Opt-in timing for SHA-256 calls in component experiments. No production API.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

static ACTIVE: AtomicBool = AtomicBool::new(false);
static NANOS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static CALLS: AtomicU64 = AtomicU64::new(0);

pub(crate) struct Capture;
impl Capture {
    /// Run one opt-in experiment at a time. Normal tests leave the probe off.
    pub(crate) fn start() -> Self {
        assert!(!ACTIVE.swap(true, Ordering::SeqCst));
        NANOS.store(0, Ordering::Relaxed);
        BYTES.store(0, Ordering::Relaxed);
        CALLS.store(0, Ordering::Relaxed);
        Self
    }

    pub(crate) fn totals(&self) -> (u64, u64, u64) {
        (
            NANOS.load(Ordering::Relaxed),
            BYTES.load(Ordering::Relaxed),
            CALLS.load(Ordering::Relaxed),
        )
    }
}
impl Drop for Capture {
    fn drop(&mut self) {
        ACTIVE.store(false, Ordering::SeqCst);
    }
}

pub(crate) struct Span(Option<(Instant, u64)>);
pub(crate) fn measure(bytes: u64) -> Span {
    Span(
        ACTIVE
            .load(Ordering::Relaxed)
            .then(|| (Instant::now(), bytes)),
    )
}
impl Drop for Span {
    fn drop(&mut self) {
        if let Some((start, bytes)) = self.0 {
            NANOS.fetch_add(
                start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
                Ordering::Relaxed,
            );
            BYTES.fetch_add(bytes, Ordering::Relaxed);
            CALLS.fetch_add(1, Ordering::Relaxed);
        }
    }
}
