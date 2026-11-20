//! Structural execution observations. No wall-clock assertions.
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Mutex, mpsc};
use std::thread::{self, ThreadId};

use tokio::sync::oneshot;

#[derive(Default)]
pub(crate) struct Probe {
    pub read_threads: AtomicUsize,
    pub names: Mutex<BTreeMap<&'static str, String>>,
    pub threads: Mutex<BTreeMap<&'static str, ThreadId>>,
    pub compaction: Mutex<Option<Hold>>,
}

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
