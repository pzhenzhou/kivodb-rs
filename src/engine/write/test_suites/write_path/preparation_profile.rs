//! Opt-in local preparation CPU measurement on the worker executing each stage.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static ENABLED: AtomicBool = AtomicBool::new(false);
static PUT: AtomicU64 = AtomicU64::new(0);
static MUTATION: AtomicU64 = AtomicU64::new(0);
static FALLBACK: AtomicU64 = AtomicU64::new(0);

pub(crate) enum Stage {
    Put,
    Mutation,
}

#[must_use]
pub(crate) struct CpuScope {
    counter: Option<&'static AtomicU64>,
    started: u64,
}

impl CpuScope {
    pub(crate) fn start(stage: Stage) -> Self {
        let counter = ENABLED.load(Ordering::Relaxed).then_some(match stage {
            Stage::Put => &PUT,
            Stage::Mutation => &MUTATION,
        });
        Self {
            counter,
            started: if counter.is_some() { thread_cpu() } else { 0 },
        }
    }
}

impl Drop for CpuScope {
    fn drop(&mut self) {
        if let Some(counter) = self.counter {
            counter.fetch_add(thread_cpu().saturating_sub(self.started), Ordering::Relaxed);
        }
    }
}

fn thread_cpu() -> u64 {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: The platform clock accepts a writable timespec; no pointer escapes.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    assert_eq!(status, 0);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

fn start() {
    FALLBACK.store(0, Ordering::Relaxed);
    PUT.store(0, Ordering::Relaxed);
    MUTATION.store(0, Ordering::Relaxed);
    ENABLED.store(
        std::env::var("M2_CPU").as_deref() != Ok("0"),
        Ordering::Relaxed,
    );
}

fn finish() -> (u64, u64) {
    ENABLED.store(false, Ordering::Relaxed);
    (
        PUT.load(Ordering::Relaxed),
        MUTATION.load(Ordering::Relaxed),
    )
}

#[path = "preparation_workload.rs"]
mod workload;

pub(crate) fn record_fallback() {
    if ENABLED.load(Ordering::Relaxed) {
        FALLBACK.fetch_add(1, Ordering::Relaxed);
    }
}
