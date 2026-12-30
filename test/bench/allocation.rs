//! Opt-in thread-local allocation counters for this measurement executable only.
#[cfg(not(feature = "mimalloc"))]
use std::alloc::System as BackingAllocator;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

#[cfg(feature = "mimalloc")]
use mimalloc::MiMalloc as BackingAllocator;
#[derive(Clone, Copy, Default, Debug)]
pub struct Counts {
    pub calls: u64,
    pub bytes: u64,
    pub reallocations: u64,
    pub moved_bytes: u64,
}
thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static COUNTS: Cell<Counts> = const { Cell::new(Counts { calls: 0, bytes: 0, reallocations: 0, moved_bytes: 0 }) };
}
// Synchronous builder probes borrow their inputs for the entire interval.
// Track the net live bytes on this thread, including buffers held at return.
#[cfg(test)]
thread_local! {
    pub(crate) static LIVE_BYTES: Cell<Option<(i64, i64)>> = const { Cell::new(None) };
}

#[cfg(test)]
pub(crate) static LIVE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
#[cfg(test)]
pub(crate) static PEAK: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

#[cfg(test)]
fn resize(delta: i64) {
    use std::sync::atomic::Ordering::Relaxed;
    if PROCESS_ACTIVE.load(Relaxed) {
        let live = LIVE.fetch_add(delta, Relaxed) + delta;
        if live > PEAK.load(Relaxed) {
            PEAK.fetch_max(live, Relaxed);
        }
    }
    let _ = LIVE_BYTES.try_with(|state| {
        if let Some((live, peak)) = state.get() {
            let next = live + delta;
            state.set(Some((next, peak.max(next))));
        }
    });
}

pub struct CountingAllocator;
fn add(size: usize, realloc: bool, moved: usize) {
    if PROCESS_ACTIVE.load(std::sync::atomic::Ordering::Relaxed) {
        PROCESS_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        PROCESS_BYTES.fetch_add(size as u64, std::sync::atomic::Ordering::Relaxed);
        PROCESS_MOVED.fetch_add(moved as u64, std::sync::atomic::Ordering::Relaxed);
    }
    let _ = ACTIVE.try_with(|active| {
        if active.get() {
            let _ = COUNTS.try_with(|counts| {
                let mut c = counts.get();
                c.calls += 1;
                c.bytes += size as u64;
                c.reallocations += u64::from(realloc);
                c.moved_bytes += moved as u64;
                counts.set(c);
            });
        }
    });
}
// SAFETY: Every operation forwards the exact pointer/layout contract to BackingAllocator.
// Counters use const-initialized TLS cells and perform no allocations. Teardown
// failures are ignored. Returned pointers are never dereferenced by the counter.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forwards the caller-validated `GlobalAlloc::alloc` layout directly to `BackingAllocator`.
        let p = unsafe { BackingAllocator.alloc(layout) };
        if !p.is_null() {
            #[cfg(test)]
            resize(layout.size() as i64);
            add(layout.size(), false, 0);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forwards the caller-validated `GlobalAlloc::alloc_zeroed` layout directly to `BackingAllocator`.
        let p = unsafe { BackingAllocator.alloc_zeroed(layout) };
        if !p.is_null() {
            #[cfg(test)]
            resize(layout.size() as i64);
            add(layout.size(), false, 0);
        }
        p
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: Forwards the caller-validated `GlobalAlloc::realloc` arguments directly to `BackingAllocator`.
        let p = unsafe { BackingAllocator.realloc(ptr, layout, size) };
        if !p.is_null() {
            #[cfg(test)]
            resize(size as i64 - layout.size() as i64);
            add(
                size,
                true,
                if p != ptr { layout.size().min(size) } else { 0 },
            );
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Forwards the caller-validated `GlobalAlloc::dealloc` pointer and layout to `BackingAllocator`.
        unsafe { BackingAllocator.dealloc(ptr, layout) }
        #[cfg(test)]
        resize(-(layout.size() as i64));
    }
}
pub fn start() {
    COUNTS.with(|s| s.set(Counts::default()));
    ACTIVE.with(|s| s.set(true));
}
pub fn stop() -> Counts {
    ACTIVE.with(|s| s.set(false));
    COUNTS.with(Cell::get)
}

// Opt-in process counters include async and blocking workers. Use one isolated
// profile per process; unlike the thread-local counters these include runtime work.
static PROCESS_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static PROCESS_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PROCESS_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PROCESS_MOVED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[allow(dead_code)]
pub fn process_start() {
    use std::sync::atomic::Ordering::Relaxed;
    PROCESS_CALLS.store(0, Relaxed);
    PROCESS_BYTES.store(0, Relaxed);
    PROCESS_MOVED.store(0, Relaxed);
    PROCESS_ACTIVE.store(true, Relaxed);
}
#[allow(dead_code)]
pub fn process_stop() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    PROCESS_ACTIVE.store(false, Relaxed);
    (
        PROCESS_CALLS.load(Relaxed),
        PROCESS_BYTES.load(Relaxed),
        PROCESS_MOVED.load(Relaxed),
    )
}
