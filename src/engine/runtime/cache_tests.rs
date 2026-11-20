//! Read blocking work is bounded and joined, independently of async workers.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use tokio::sync::{mpsc, oneshot};

use super::RuntimeSet;
use crate::common::config::KivoConfig;

struct BlockingGate {
    released: Mutex<bool>,
    wake: Condvar,
}

// Separate runtimes are required to exercise real blocking threads and Close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c7_read_blocking_bound_and_close() {
    let mut config = KivoConfig::default();
    config.query.cache.memory_bytes = 0;
    assert!(config.query.validate().is_err());
    config.query.cache.memory_bytes = 268_435_456;
    for directory in ["", "/outside", "../outside"] {
        config.query.cache.disk_dir = directory.into();
        assert!(config.query.validate().is_err());
    }
    config.query.cache.disk_dir = "query-cache".into();
    let workers = config.threads.groups().unwrap().read;
    assert_eq!(config.query.cache.disk_io_threads(workers), workers);
    config.query.cache.disk_io_threads = Some(0);
    assert!(config.query.validate().is_err());
    let limit = 2;
    config.query.cache.disk_io_threads = Some(limit);
    config.query.validate().unwrap();
    let runtimes = RuntimeSet::new(&config).unwrap();
    let read = runtimes.executors.read.clone();
    let probe = runtimes.executors.probe.clone();
    let barrier = Arc::new(BlockingGate {
        released: Mutex::new(false),
        wake: Condvar::new(),
    });
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (entered, mut entries) = mpsc::unbounded_channel();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let barrier = barrier.clone();
        let active = active.clone();
        let peak = peak.clone();
        let entered = entered.clone();
        tasks.push(read.spawn_blocking(move || {
            let running = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(running, Ordering::SeqCst);
            entered.send(()).unwrap();
            let mut released = barrier.released.lock().unwrap();
            while !*released {
                released = barrier.wake.wait(released).unwrap();
            }
            active.fetch_sub(1, Ordering::SeqCst);
        }));
    }
    for _ in 0..limit {
        entries.recv().await.unwrap();
    }
    let (finished, mut finish) = oneshot::channel();
    runtimes
        .shutdown(move || {
            finished.send(()).unwrap();
        })
        .unwrap();
    assert!(matches!(
        finish.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    {
        *barrier.released.lock().unwrap() = true;
        barrier.wake.notify_all();
    }
    for task in tasks {
        task.await.unwrap();
    }
    finish.await.unwrap();
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(peak.load(Ordering::SeqCst) <= limit);
    // Every thread created while the first jobs were held has now started and
    // joined. This also makes the no-cap negative control independent of when
    // the operating system first schedules those threads.
    assert!(probe.read_threads.load(Ordering::Relaxed) <= workers + limit);
}
