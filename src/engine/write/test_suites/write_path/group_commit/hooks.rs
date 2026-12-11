//! Deterministic ready-order control and successful WAL-group observations.
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use tokio::sync::Notify;

#[derive(Default)]
pub(in crate::write) struct GroupHook {
    armed: AtomicBool,
    pub(in crate::write) reject_next: AtomicBool,
    count: AtomicUsize,
    changed: Notify,
    resume: Notify,
    pub(in crate::write) mixed: AtomicU64,
    pub(in crate::write) puts: AtomicU64,
    pub(in crate::write) mutations: AtomicU64,
    pub(in crate::write) suffix: AtomicU64,
}

impl GroupHook {
    pub(in crate::write) fn hold(&self) {
        self.count.store(0, Ordering::Release);
        self.armed.store(true, Ordering::Release);
    }

    pub(in crate::write) fn enqueued(&self) {
        self.count.fetch_add(1, Ordering::Release);
        self.changed.notify_one();
    }

    pub(in crate::write) async fn ready(&self, count: usize) {
        loop {
            let changed = self.changed.notified();
            if self.count.load(Ordering::Acquire) >= count {
                return;
            }
            changed.await;
        }
    }

    pub(in crate::write) async fn before_head(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.resume.notified().await;
        }
    }

    pub(in crate::write) fn release(&self) {
        self.resume.notify_one();
    }

    pub(in crate::write) fn committed(&self, puts: usize, total: usize) {
        let counter = if puts == 0 {
            &self.mutations
        } else if puts == total {
            &self.puts
        } else {
            &self.mixed
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}
