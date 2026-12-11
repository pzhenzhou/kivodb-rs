//! Scoped synchronous structural counts. Disabled outside explicit test measurements.
use std::cell::Cell;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub scalar: usize,
    pub tuple: usize,
    pub buffers: usize,
}
thread_local! {
    static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) };
}

pub(super) fn scalar() {
    COUNTS.set(COUNTS.get().map(|mut counts| {
        counts.scalar += 1;
        counts
    }));
}

pub(super) fn tuple() {
    COUNTS.set(COUNTS.get().map(|mut counts| {
        counts.tuple += 1;
        counts
    }));
}

pub(crate) fn measure<T>(run: impl FnOnce() -> T) -> (T, Counts) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            COUNTS.set(None);
        }
    }
    assert!(COUNTS.replace(Some(Counts::default())).is_none());
    let _reset = Reset;
    let result = run();
    let counts = COUNTS.get().unwrap();
    (result, counts)
}

pub(super) fn buffers(measure: impl FnOnce() -> usize) {
    if let Some(mut counts) = COUNTS.get() {
        counts.buffers = measure();
        COUNTS.set(Some(counts));
    }
}
