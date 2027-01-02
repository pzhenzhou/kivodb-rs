//! One service-owned retirement worker. Durable Catalog tombstones are its input.
use std::collections::{HashSet, VecDeque};

use tokio::sync::{Notify, watch};

use super::*;

pub(super) enum RetirementOwner {
    Runtime(Arc<TableRuntime>),
    Restored(OwnedSemaphorePermit),
}

impl RetirementOwner {
    fn runtime(&self) -> Option<&Arc<TableRuntime>> {
        match self {
            Self::Runtime(runtime) => Some(runtime),
            Self::Restored(_permit) => None,
        }
    }
}

struct Entry {
    identity: TableHistory,
    after: u64,
    owner: RetirementOwner,
    drained: bool,
    failed: bool,
}
pub(super) struct Owner {
    queue: Mutex<VecDeque<Entry>>,
    known: Mutex<HashSet<TableHistory>>,
    tables: Arc<Mutex<HashMap<TableHistory, Arc<TableRuntime>>>>,
    wal: Arc<WalStore>,
    writers: Arc<WriteService>,
    #[cfg(test)]
    before_turn: crate::runtime::probe::Pause,
    stopped: AtomicBool,
    wake: Notify,
    done: watch::Sender<Option<Vec<String>>>,
}
impl Owner {
    pub fn start(
        wal: Arc<WalStore>,
        tables: Arc<Mutex<HashMap<TableHistory, Arc<TableRuntime>>>>,
        writers: Arc<WriteService>,
    ) -> Arc<Self> {
        let owner = Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            known: Mutex::new(HashSet::new()),
            tables,
            wal,
            writers,
            #[cfg(test)]
            before_turn: Default::default(),
            stopped: AtomicBool::new(false),
            wake: Notify::new(),
            done: watch::channel(None).0,
        });
        let work = owner.clone();
        owner.writers.spawn_maintenance(async move {
            let child = work.clone();
            let failures = match tokio::spawn(async move { child.run().await }).await {
                Ok(failures) => failures,
                Err(e) => {
                    work.writers.mark_failed();
                    vec![format!("retirement worker failed: {e}")]
                }
            };
            work.done.send_replace(Some(failures));
        });
        owner
    }

    pub fn enqueue(&self, identity: TableHistory, after: u64, owner: RetirementOwner) {
        if !self
            .known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(identity.clone())
        {
            return;
        }
        self.queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(Entry {
                identity,
                after,
                owner,
                drained: false,
                failed: false,
            });
        self.wake.notify_one();
    }

    pub fn remember(&self, identity: TableHistory) {
        self.known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(identity);
    }

    pub fn identities(&self) -> HashSet<TableHistory> {
        self.known.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    #[cfg(test)]
    pub(super) fn pause_turn(&self) -> &crate::runtime::probe::Pause {
        self.before_turn.armed.store(true, Ordering::Relaxed);
        self.wake.notify_one();
        &self.before_turn
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    pub async fn join(&self) -> Vec<String> {
        let mut done = self.done.subscribe();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            if done.changed().await.is_err() {
                return vec!["retirement owner lost".into()];
            }
        }
    }

    async fn run(&self) -> Vec<String> {
        let mut failures = Vec::new();
        let mut capacity = self.writers.wal_maintenance_changes();
        loop {
            #[cfg(test)]
            self.before_turn.wait().await;
            if self.stopped.load(Ordering::Acquire) {
                return failures;
            }
            let count = self.queue.lock().unwrap_or_else(|e| e.into_inner()).len();
            for _ in 0..count {
                let Some(mut entry) = self
                    .queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pop_front()
                else {
                    break;
                };
                if !entry.drained {
                    if let Some(runtime) = entry.owner.runtime() {
                        match runtime.writer.close().await {
                            Ok(report) if report.failures.is_empty() => {
                                runtime.writer.detach_retired().await
                            }
                            result => {
                                failures.push(format!(
                                    "DROP {:?} cleanup requires recovery: {result:?}",
                                    entry.identity
                                ));
                                entry.failed = true;
                            }
                        }
                    }
                    if !entry.failed
                        && let Err(error) = self.writers.retire_exact(&entry.identity).await
                    {
                        failures.push(format!("DROP {:?} PK cleanup: {error}", entry.identity));
                        entry.failed = true;
                    }
                    entry.drained = true;
                }
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                if !self.stopped.load(Ordering::Acquire)
                    && !entry.failed
                    && now >= entry.after
                    && entry
                        .owner
                        .runtime()
                        .is_none_or(|r| r.writer.retirement_ready())
                {
                    let result = match self.writers.try_retire_wal(entry.identity.clone()).await {
                        Ok(()) => Ok(()),
                        Err(crate::wal::MaintenanceAdmission::Busy) => {
                            self.queue
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push_back(entry);
                            continue;
                        }
                        Err(crate::wal::MaintenanceAdmission::Rejected(error)) => Err(error),
                    };
                    if self.wal.is_failed() || result.is_err() {
                        self.writers.mark_failed();
                    }
                    match result {
                        Ok(()) => {
                            self.writers.mark_protection_retired(&entry.identity);
                            let removed = self
                                .tables
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&entry.identity);
                            drop(removed);
                            continue;
                        }
                        result => {
                            failures.push(format!(
                                "retirement {:?} requires restart: {result:?}",
                                entry.identity
                            ));
                            entry.failed = true;
                        }
                    }
                }
                self.queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_back(entry);
            }
            tokio::select! { _ = capacity.changed() => {}, _ = self.wake.notified() => {}, _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {} }
        }
    }
}
