//! Structural execution observations. No wall-clock assertions.
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Mutex, mpsc};
use std::thread::{self, ThreadId};

use tokio::sync::oneshot;

#[derive(Default)]
pub(crate) struct Probe {
    pub read_threads: AtomicUsize,
    pub shutdown: Mutex<Vec<&'static str>>,
    pub fail_writer: std::sync::atomic::AtomicBool,
    pub writers_sealed: tokio::sync::Notify,
    pub drained: tokio::sync::Notify,
    pub mutation: Pause,
    pub prepare_history: Pause,
    pub drained_history: Pause,
    pub abandons: AtomicUsize,

    pub physical: Pause,
    pub names: Mutex<BTreeMap<&'static str, String>>,
    pub threads: Mutex<BTreeMap<&'static str, ThreadId>>,
    pub compaction: Mutex<Option<Hold>>,
}

#[derive(Debug)]
pub(crate) struct Hold {
    pub entered: oneshot::Sender<()>,
    pub release: mpsc::Receiver<()>,
}

impl Probe {
    pub fn record(&self, job: &'static str) {
        self.threads
            .lock()
            .unwrap()
            .insert(job, thread::current().id());
        self.names.lock().unwrap().insert(
            job,
            std::thread::current().name().unwrap_or("unnamed").into(),
        );
        if job == "compaction" {
            let hold = self.compaction.lock().unwrap().take();
            if let Some(hold) = hold {
                let _ = hold.entered.send(());
                // Sender drop also releases the worker when a test panics.
                let _ = hold.release.recv();
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Pause {
    pub armed: std::sync::atomic::AtomicBool,
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}
impl Pause {
    pub async fn wait(&self) {
        if self.armed.swap(false, std::sync::atomic::Ordering::Relaxed) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}
