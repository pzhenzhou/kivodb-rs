//! Database-owned executors and shutdown outside every async runtime.
mod objects;
pub use objects::RuntimeObjects;
#[cfg(test)]
pub(crate) mod probe;

#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::{io, thread};

use tokio::runtime::{Builder, Handle};

#[cfg(test)]
use self::probe::Probe;
use crate::common::config::{
    CHECKPOINT_BLOCKING_THREADS, INDEX_BLOCKING_THREADS, KivoConfig, MAINTENANCE_BLOCKING_THREADS,
};

const CHECKPOINT_NICE_DELTA: i32 = 2;
const MAINTENANCE_NICE_DELTA: i32 = 10;

// A blocking worker can inherit the priority of an already lowered worker.
// Use the coordinator's baseline and never raise a thread's priority.
#[cfg(any(test, target_os = "linux"))]
fn nice_target(baseline: i32, delta: i32, current: i32) -> Option<i32> {
    const NICE_MAX: i32 = 19;
    let target = (baseline + delta).min(NICE_MAX);
    (current < target).then_some(target)
}

#[cfg(target_os = "linux")]
mod priority {
    use std::ffi::c_int;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[cfg(target_env = "musl")]
    type Which = c_int;
    #[cfg(not(target_env = "musl"))]
    type Which = std::ffi::c_uint;
    const PRIO_PROCESS: Which = 0;

    unsafe extern "C" {
        fn __errno_location() -> *mut c_int;
        fn getpriority(which: Which, who: u32) -> c_int;
        fn setpriority(which: Which, who: u32, prio: c_int) -> c_int;
    }

    pub(super) fn current(runtime: &'static str) -> Option<i32> {
        // SAFETY: errno belongs to this thread. PRIO_PROCESS with id zero
        // reads its own nice value. A successful getpriority can return -1.
        unsafe {
            let errno = __errno_location();
            *errno = 0;
            let value = getpriority(PRIO_PROCESS, 0);
            if value == -1 && *errno != 0 {
                warn(runtime, None, io::Error::from_raw_os_error(*errno));
                return None;
            }
            Some(value)
        }
    }

    pub(super) fn lower(runtime: &'static str, baseline: i32, delta: i32) {
        if let Some(current) = current(runtime)
            && let Some(target) = super::nice_target(baseline, delta, current)
        {
            // SAFETY: On Linux this changes only the calling thread's nice
            // value. All arguments are integers with no lifetime requirements.
            if unsafe { setpriority(PRIO_PROCESS, 0, target) } != 0 {
                warn(runtime, Some(target), io::Error::last_os_error());
            }
        }
    }

    fn warn(runtime: &'static str, nice: Option<i32>, error: io::Error) {
        static WARNED: AtomicBool = AtomicBool::new(false);
        if !WARNED.swap(true, Ordering::Relaxed) {
            log::warn!(
                target: "kivodb::runtime",
                runtime,
                nice,
                error:display = error;
                "unable to lower background runtime thread priority"
            );
        }
    }
}

#[derive(Clone)]
pub(crate) struct Executors {
    #[cfg(test)]
    pub probe: Arc<Probe>,
    pub write: Handle,
    pub index: Handle,
    pub checkpoint: Handle,
    pub maintenance: Handle,
    /// Foreground queries. Its worker count is the configured read share.
    pub read: Handle,
}

impl Executors {
    pub(crate) fn contains_current(&self) -> bool {
        Handle::try_current().is_ok_and(|current| {
            [
                &self.write,
                &self.index,
                &self.checkpoint,
                &self.maintenance,
                &self.read,
            ]
            .iter()
            .any(|handle| handle.id() == current.id())
        })
    }

    #[cfg(test)]
    pub(crate) fn current() -> Self {
        Self {
            probe: Default::default(),
            write: Handle::current(),
            index: Handle::current(),
            checkpoint: Handle::current(),
            maintenance: Handle::current(),
            read: Handle::current(),
        }
    }
}

/// The coordinator owns all Runtime values, including partially built sets.
/// Dropping this owner disconnects its channel and shuts down on that OS thread.
/// Explicit close sends a callback that runs only after all runtime workers join.
/// Reserve the coordinator at startup so shutdown never needs to create a thread.
#[must_use]
pub(crate) struct RuntimeSet {
    executors: Executors,
    shutdown: mpsc::SyncSender<Box<dyn FnOnce() + Send>>,
}

impl RuntimeSet {
    pub(crate) fn clone_executors(&self) -> Executors {
        self.executors.clone()
    }

    pub(crate) fn spawn_startup<F>(self, start: impl FnOnce(Self) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.executors.write.clone().spawn(start(self));
    }

    pub(crate) fn spawn_maintenance<F>(&self, job: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.executors.maintenance.spawn(job)
    }

    pub(crate) fn new(config: &KivoConfig) -> Result<Self, io::Error> {
        let groups = config.threads.groups().map_err(io::Error::other)?;
        let blocking = config.wal.sync_concurrency;
        let read_blocking = config.query.cache.disk_io_threads(groups.read);
        if read_blocking == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero read blocking threads",
            ));
        }
        if blocking == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero WAL blocking threads",
            ));
        }
        #[cfg(test)]
        let probe = Arc::new(Probe::default());
        let (ready, receive) = mpsc::sync_channel(1);
        let (shutdown, stopped) = mpsc::sync_channel::<Box<dyn FnOnce() + Send>>(1);
        thread::Builder::new()
            .name("kivodb-shutdown".into())
            .spawn(move || {
                #[cfg(target_os = "linux")]
                let baseline = priority::current("kivodb-shutdown");
                let mut runtimes = Vec::with_capacity(5);
                let result: Result<Executors, io::Error> = (|| {
                    for (name, workers, blocking, delta) in [
                        ("kivodb-write", groups.write, Some(blocking), None),
                        (
                            "kivodb-index",
                            groups.index,
                            Some(INDEX_BLOCKING_THREADS),
                            None,
                        ),
                        (
                            "kivodb-checkpoint",
                            groups.checkpoint,
                            Some(CHECKPOINT_BLOCKING_THREADS),
                            Some(CHECKPOINT_NICE_DELTA),
                        ),
                        (
                            "kivodb-maintenance",
                            groups.maintenance,
                            Some(MAINTENANCE_BLOCKING_THREADS),
                            Some(MAINTENANCE_NICE_DELTA),
                        ),
                        ("kivodb-read", groups.read, Some(read_blocking), None),
                    ] {
                        let mut builder = Builder::new_multi_thread();
                        builder
                            .worker_threads(workers)
                            .thread_name(name)
                            .enable_all();
                        #[cfg(test)]
                        if name == "kivodb-read" {
                            let probe = probe.clone();
                            builder.on_thread_start(move || {
                                probe.read_threads.fetch_add(1, Ordering::Relaxed);
                            });
                        }
                        #[cfg(target_os = "linux")]
                        if let (Some(baseline), Some(delta)) = (baseline, delta) {
                            builder.on_thread_start(move || priority::lower(name, baseline, delta));
                        }
                        #[cfg(not(target_os = "linux"))]
                        let _ = delta;
                        if let Some(limit) = blocking {
                            builder.max_blocking_threads(limit);
                        }
                        runtimes.push(builder.build()?);
                    }
                    Ok(Executors {
                        #[cfg(test)]
                        probe: probe.clone(),
                        write: runtimes[0].handle().clone(),
                        index: runtimes[1].handle().clone(),
                        checkpoint: runtimes[2].handle().clone(),
                        maintenance: runtimes[3].handle().clone(),
                        read: runtimes[4].handle().clone(),
                    })
                })();
                let built = result.is_ok();
                if ready.send(result).is_err() || !built {
                    return;
                }
                let completion = stopped.recv().ok();
                // Runtime::drop joins workers and started blocking jobs. This thread
                // has never entered a runtime, including on partial startup failure.
                drop(runtimes);
                if let Some(completion) = completion {
                    completion();
                }
            })?;
        let executors = receive
            .recv()
            .map_err(|_| io::Error::other("runtime coordinator ended during startup"))??;
        Ok(Self {
            executors,
            shutdown,
        })
    }

    /// The callback must not need an executor that this set owns.
    pub(crate) fn shutdown(
        self,
        complete: impl FnOnce() + Send + 'static,
    ) -> Result<(), io::Error> {
        self.shutdown
            .send(Box::new(complete))
            .map_err(|_| io::Error::other("runtime coordinator ended before shutdown"))
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;
    use crate::common::config::ThreadConfig;

    #[test]
    fn background_priority_respects_inheritance_and_nice_limit() {
        assert_eq!(nice_target(0, CHECKPOINT_NICE_DELTA, 0), Some(2));
        assert_eq!(nice_target(5, MAINTENANCE_NICE_DELTA, 5), Some(15));
        assert_eq!(nice_target(-3, CHECKPOINT_NICE_DELTA, -3), Some(-1));
        assert_eq!(nice_target(18, CHECKPOINT_NICE_DELTA, 18), Some(19));
        assert_eq!(nice_target(5, CHECKPOINT_NICE_DELTA, 7), None);
        assert_eq!(nice_target(5, CHECKPOINT_NICE_DELTA, 10), None);
        assert_eq!(nice_target(19, MAINTENANCE_NICE_DELTA, 19), None);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn background_priority_does_not_compound_on_blocking_threads() {
        fn observed_nice() -> i32 {
            // SAFETY: Linux exposes errno for this thread. PRIO_PROCESS with
            // id zero reads this thread's priority and takes no pointers.
            unsafe {
                let errno = libc::__errno_location();
                *errno = 0;
                let value = libc::getpriority(libc::PRIO_PROCESS, 0);
                assert!(value != -1 || *errno == 0);
                value
            }
        }

        let baseline = observed_nice();
        let runtimes = RuntimeSet::new(&KivoConfig::default()).unwrap();
        let workers = &runtimes.executors;
        for (handle, delta) in [
            (&workers.read, 0),
            (&workers.write, 0),
            (&workers.index, 0),
            (&workers.checkpoint, 2),
            (&workers.maintenance, 10),
        ] {
            let (worker, blocking) = handle
                .spawn(async {
                    let worker = observed_nice();
                    let blocking = tokio::task::spawn_blocking(observed_nice).await.unwrap();
                    (worker, blocking)
                })
                .await
                .unwrap();
            let expected = (baseline + delta).min(19);
            assert_eq!((worker, blocking), (expected, expected));
        }
    }

    #[tokio::test]
    async fn runtimes_have_distinct_identity_and_shutdown_joins_blocking_work() {
        let config = KivoConfig {
            threads: ThreadConfig {
                total: 10,
                read_ratio: 0.75,
            },
            ..Default::default()
        };
        let runtimes = RuntimeSet::new(&config).unwrap();
        let executors = runtimes.executors.clone();
        assert!(!executors.contains_current());
        assert!(Executors::current().contains_current());
        let handles = [
            &executors.write,
            &executors.index,
            &executors.checkpoint,
            &executors.maintenance,
            &executors.read,
        ];
        for (index, handle) in handles.iter().enumerate() {
            assert_eq!(handle.metrics().num_workers(), [2, 1, 1, 1, 5][index]);
            assert!(
                handles[..index]
                    .iter()
                    .all(|other| other.id() != handle.id())
            );
            let name = handle
                .spawn(async { thread::current().name().unwrap().to_owned() })
                .await
                .unwrap();
            assert_eq!(
                name,
                [
                    "kivodb-write",
                    "kivodb-index",
                    "kivodb-checkpoint",
                    "kivodb-maintenance",
                    "kivodb-read"
                ][index]
            );
        }
        let (entered, entry) = oneshot::channel();
        let (release, released) = mpsc::sync_channel(1);
        let (finished, mut finish) = oneshot::channel();
        executors.write.spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv().unwrap();
        });
        entry.await.unwrap();
        runtimes
            .shutdown(move || {
                let _ = finished.send(());
            })
            .unwrap();
        assert!(matches!(
            finish.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        finish.await.unwrap();
        for handle in handles {
            assert!(handle.spawn(async {}).await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn dropping_from_an_owned_runtime_does_not_wait_for_itself() {
        let runtimes = RuntimeSet::new(&KivoConfig::default()).unwrap();
        let handle = runtimes.executors.write.clone();
        let (retained, released) = oneshot::channel::<()>();
        let (started, start) = oneshot::channel();
        runtimes.executors.index.spawn(async move {
            let _retained = retained;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        start.await.unwrap();
        let (finished, finish) = oneshot::channel();
        handle.spawn(async move {
            drop(runtimes);
            finished.send(()).unwrap();
        });
        finish.await.unwrap();
        assert!(released.await.is_err());
    }
}

#[cfg(test)]
#[path = "runtime/cache_tests.rs"]
mod cache_tests;
