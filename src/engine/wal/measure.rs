//! Per-turn measurements. File-system counters are local to the blocking worker.
use std::cell::RefCell;
use std::time::Duration;

#[derive(Clone, Debug, Default)]
pub struct AppendTimings {
    pub physical_turn: u64,
    pub prepare_queue: Duration,
    pub prepare: Duration,
    pub finalize_queue: Duration,
    pub finalize: Duration,
    pub dispatch_queue: Duration,
    pub lease_wait: Duration,
    pub framing: Duration,
    pub backend: Duration,
    pub file_write: Duration,
    pub sync: Duration,
    pub sync_calls: u64,
    pub written_bytes: u64,
    /// Contiguous entry bytes copied by protobuf into LogBatch (excluding control values).
    pub entry_copy_bytes: u64,
    /// Backend estimate before finish_populate; not physical file growth.
    pub framed_bytes: u64,
}
thread_local! { static IO: RefCell<AppendTimings> = RefCell::new(AppendTimings::default()); }
pub(super) fn reset() {
    IO.with(|s| *s.borrow_mut() = AppendTimings::default());
}
pub(super) fn update(f: impl FnOnce(&mut AppendTimings)) {
    IO.with(|s| f(&mut s.borrow_mut()));
}
pub(super) fn take() -> AppendTimings {
    IO.with(|s| std::mem::take(&mut *s.borrow_mut()))
}
