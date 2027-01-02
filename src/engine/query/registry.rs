//! Running-query registry: identity, state, cancellation and drain.
//!
//! A `Registration` is shared by the query task and the result cursor. The
//! registry entry is removed when the last holder drops it, so Close waits for
//! both accepted work and an unreleased result stream.
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::spill_file::SpillFile;
use tokio::sync::watch;

use super::request::Visibility;
#[cfg(test)]
use super::sample::ReadSample;
use super::sample::{ErrorClass, QueryMetrics, ScanInput};
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::storage::analytics::read::ReadCancellation;

/// Identity of one query. A database instance never reuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(u64);

impl fmt::Display for QueryId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "q{}", self.0)
    }
}

/// Lifecycle state shown by the running-query list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryState {
    /// Waiting for memory admission. The query holds no snapshot.
    Queued,
    /// Admitted and producing results.
    Running,
    /// Cancelled, failed or completed, while accepted work or the result
    /// stream still holds resources. It still blocks Close.
    Finishing,
}

/// One row of the running-query list.
#[derive(Clone, Debug)]
pub struct QueryInfo {
    pub id: QueryId,
    pub table: TableHistory,
    pub visibility: Visibility,
    pub state: QueryState,
    pub elapsed: Duration,
    /// Bytes reserved through this query's memory view.
    pub memory_bytes: u64,
    /// Current bytes in live temporary spill files owned by this query.
    pub spill_bytes: u64,
}

struct Entry {
    id: QueryId,
    table: TableHistory,
    visibility: Visibility,
    started: Instant,
    memory: Arc<dyn MemoryPool>,
    spill: Mutex<BTreeMap<PathBuf, Weak<dyn SpillFile>>>,
    cancel: Cancel,
    progress: Mutex<Progress>,
}

/// The cancellation mark in two forms that `set` changes together: a watch
/// for tasks that await it, and the flag that object reads check before they
/// schedule new work through `RangeSource`.
#[derive(Default)]
struct Cancel {
    watch: watch::Sender<Option<EngineError>>,
    reads: ReadCancellation,
}

impl Cancel {
    fn set(&self, reason: &EngineError) {
        self.watch.send_if_modified(|first| {
            if first.is_some() {
                return false;
            }
            self.reads.cancel();
            *first = Some(reason.clone());
            true
        });
    }
}

/// State and the first error class. One mutex keeps them consistent.
struct Progress {
    state: QueryState,
    error: Option<ErrorClass>,
}

impl Entry {
    fn stop_queued(&self, reason: &EngineError) {
        if let Ok(progress) = self.progress.lock()
            && progress.state == QueryState::Queued
        {
            self.cancel.set(reason);
        }
    }

    fn info(&self) -> Result<QueryInfo, EngineError> {
        let files: Vec<_> = self
            .spill
            .lock()
            .map_err(|_| poisoned())?
            .values()
            .cloned()
            .collect();
        let spill_bytes = files
            .into_iter()
            .filter_map(|file| file.upgrade())
            .try_fold(0u64, |total, file| {
                file.size()
                    .and_then(|size| total.checked_add(size))
                    .ok_or_else(|| EngineError::ComponentFailed {
                        component: "query spill accounting",
                        reason: "invalid local file size".into(),
                    })
            })?;
        let state = self
            .progress
            .lock()
            .map_or(QueryState::Finishing, |progress| progress.state);
        Ok(QueryInfo {
            id: self.id,
            table: self.table.clone(),
            visibility: self.visibility,
            state,
            elapsed: self.started.elapsed(),
            memory_bytes: self.memory.reserved() as u64,
            spill_bytes,
        })
    }
}

struct Entries {
    running: BTreeMap<QueryId, Arc<Entry>>,
}

/// All registered queries of one database.
pub(crate) struct Registry {
    entries: Mutex<Entries>,
    next: AtomicU64,
    active: watch::Sender<usize>,
    queued: watch::Sender<usize>,
    running: watch::Sender<usize>,
    #[cfg(test)]
    executing: AtomicUsize,
    #[cfg(test)]
    idle: tokio::sync::Notify,
    sealed: watch::Sender<bool>,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            entries: Mutex::new(Entries {
                running: BTreeMap::new(),
            }),
            next: AtomicU64::new(1),
            active: watch::Sender::new(0),
            queued: watch::Sender::new(0),
            running: watch::Sender::new(0),
            #[cfg(test)]
            executing: AtomicUsize::new(0),
            #[cfg(test)]
            idle: tokio::sync::Notify::new(),
            sealed: watch::Sender::new(false),
        }
    }
}

/// Inputs of one registration.
pub(crate) struct Registering {
    pub table: TableHistory,
    pub visibility: Visibility,
    pub memory: Arc<dyn MemoryPool>,
    pub metrics: Arc<QueryMetrics>,
}

impl Registry {
    #[cfg(test)]
    pub(super) fn active_queries(&self) -> usize {
        self.executing.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) async fn foreground_idle(&self) {
        loop {
            // Register before checking to cover the last producer racing us.
            let idle = self.idle.notified();
            if self.active_queries() == 0 {
                return;
            }
            idle.await;
        }
    }

    pub(crate) fn is_sealed(&self) -> bool {
        *self.sealed.borrow()
    }

    pub(crate) fn next_id(&self) -> QueryId {
        QueryId(self.next.fetch_add(1, Ordering::Relaxed))
    }

    /// Fails with `Closed` after `seal`.
    pub(crate) fn register(
        self: &Arc<Self>,
        id: QueryId,
        input: Registering,
    ) -> Result<Arc<Registration>, EngineError> {
        let entry = Arc::new(Entry {
            id,
            table: input.table,
            visibility: input.visibility,
            started: Instant::now(),
            memory: input.memory,
            spill: Mutex::default(),
            cancel: Cancel::default(),
            progress: Mutex::new(Progress {
                state: QueryState::Queued,
                error: None,
            }),
        });
        {
            let mut entries = self.entries.lock().map_err(|_| poisoned())?;
            if *self.sealed.borrow() {
                return Err(EngineError::Closed);
            }
            entries.running.insert(id, entry.clone());
            // Count under the same lock as the `sealed` check. Otherwise Close
            // could seal and observe zero between the insert and the count.
            self.active.send_modify(|active| *active += 1);
            self.queued.send_modify(|n| *n += 1);
        }
        Ok(Arc::new(Registration {
            opened: Default::default(),
            bloom_reads: Default::default(),
            unique_scan: Default::default(),
            entry,
            registry: self.clone(),
            metrics: input.metrics,
        }))
    }

    pub(crate) fn list(&self) -> Result<Vec<QueryInfo>, EngineError> {
        let entries: Vec<Arc<Entry>> = self
            .entries
            .lock()
            .map_err(|_| poisoned())?
            .running
            .values()
            .cloned()
            .collect();
        entries.iter().map(|entry| entry.info()).collect()
    }

    /// Signal the query's cancellation mark. It uses the same mark as the
    /// result cursor.
    pub(crate) fn cancel(&self, id: QueryId) -> Result<(), EngineError> {
        let entry = self
            .entries
            .lock()
            .map_err(|_| poisoned())?
            .running
            .get(&id)
            .cloned()
            .ok_or(EngineError::NotFound)?;
        entry.cancel.set(&EngineError::Cancelled);
        Ok(())
    }

    /// Reject new queries. Running queries continue; queued queries return Closed. A poisoned registry
    /// already rejects every registration.
    pub(crate) fn seal(&self) {
        if let Ok(entries) = self.entries.lock() {
            self.sealed.send_replace(true);
            for entry in entries.running.values() {
                entry.stop_queued(&EngineError::Closed);
            }
        }
    }

    pub(crate) fn stop_table(&self, table: &TableHistory, reason: &EngineError) {
        if let Ok(entries) = self.entries.lock() {
            for entry in entries.running.values().filter(|e| &e.table == table) {
                entry.stop_queued(reason);
            }
        }
    }

    /// Wait until every registration has ended. There is no time limit.
    pub(super) fn demand(&self) -> (watch::Receiver<usize>, watch::Receiver<usize>) {
        (self.running.subscribe(), self.queued.subscribe())
    }

    /// Wait for the last owner of one read, including any executor tasks.
    pub(super) async fn wait_for_removal(&self, id: QueryId) -> Result<(), EngineError> {
        // Subscribe before checking. Registration::drop removes the entry
        // before updating active, even if another read starts concurrently.
        let mut active = self.active.subscribe();
        loop {
            if !self
                .entries
                .lock()
                .map_err(|_| poisoned())?
                .running
                .contains_key(&id)
            {
                return Ok(());
            }
            active.changed().await.map_err(|_| EngineError::Closed)?;
        }
    }

    pub(crate) async fn drained(&self) {
        let mut active = self.active.subscribe();
        // The sender lives in `self`, so `wait_for` cannot observe a closed channel.
        let _ = active.wait_for(|active| *active == 0).await;
    }
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "query registry",
        reason: "a panic poisoned the registry lock".into(),
    }
}

struct Opened {
    objects: HashSet<Arc<crate::format::ObjectRef>>,
    charge: Arc<MemoryReservation>,
}

/// Shared by the query task and the result cursor. The last holder removes
/// the entry and records the query's metrics.
#[must_use]
pub(crate) struct Registration {
    unique_scan: std::sync::atomic::AtomicBool,
    /// The lock coordinates deduplication with EOS. Taking the set retires
    /// its charge even when other work still holds a registration reference.
    opened: std::sync::OnceLock<Mutex<Option<Opened>>>,
    bloom_reads: std::sync::OnceLock<watch::Sender<()>>,
    entry: Arc<Entry>,
    registry: Arc<Registry>,
    metrics: Arc<QueryMetrics>,
}

impl Registration {
    /// Each accepted pruning window keeps a receiver until its reads drain.
    /// Cancellation closes admission before the cursor waits for the last owner.
    pub(super) fn track_blooms(&self) -> watch::Receiver<()> {
        self.bloom_reads.get_or_init(Default::default).subscribe()
    }

    pub(super) async fn drain_blooms(&self) {
        if let Some(reads) = self.bloom_reads.get() {
            reads.closed().await;
        }
    }

    pub(in crate::query) fn read_owner(&self) -> super::sample::ReadOwner {
        self.metrics.owner
    }

    pub(super) fn register_spill(
        &self,
        path: &Path,
        file: Weak<dyn SpillFile>,
    ) -> Result<(), EngineError> {
        self.entry
            .spill
            .lock()
            .map_err(|_| poisoned())?
            .insert(path.to_owned(), file);
        Ok(())
    }

    pub(super) fn remove_spill(&self, path: &Path) {
        if let Ok(mut files) = self.entry.spill.lock() {
            files.remove(path);
        }
    }

    /// Complete after the registry seals. Cancellation safe; a late subscriber
    /// observes the retained value too.
    pub(crate) async fn sealed(&self) {
        let mut sealed = self.registry.sealed.subscribe();
        let _ = sealed.wait_for(|sealed| *sealed).await;
    }

    pub(crate) fn id(&self) -> QueryId {
        self.entry.id
    }

    pub(crate) fn memory(&self) -> &Arc<dyn MemoryPool> {
        &self.entry.memory
    }

    pub(in crate::query) fn record_partition(&self, polls: u64, active: u64, longest: u64) {
        self.metrics.partition(polls, active, longest);
    }

    pub(crate) fn record_admitted(&self, waited: Duration) {
        self.metrics.admitted(waited);
    }

    pub(super) fn record_selected(&self, files: usize) {
        self.metrics.record_selected(files);
    }

    pub(super) fn record_base_task(&self, first: bool) {
        self.metrics.record_base_task(first);
    }

    pub(super) fn record_tail_task(&self) {
        self.metrics.record_tail_task();
    }

    pub(super) fn record_footer_init(&self) {
        self.metrics.record_footer_init();
    }

    pub(super) fn incomplete_selection(&self) {
        self.metrics.incomplete();
    }

    /// A single traversal has one ObjectInput for each physical object.
    /// Recursive terms and aliases must share exact identities from first open.
    pub(super) fn classify_scans(&self, scans: usize, repeated: bool) {
        self.unique_scan
            .store(scans == 1 && !repeated, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn opened_count(&self) -> usize {
        self.opened.get().map_or(0, |opened| {
            let state = opened.lock().expect("opened objects");
            state.as_ref().map_or(0, |set| set.objects.len())
        })
    }

    pub(super) fn finish_scan(&self) -> Result<(), EngineError> {
        if !self.unique_scan.load(Ordering::Acquire) {
            let opened = self.opened.get_or_init(|| Mutex::new(None));
            let retired = opened.lock().map_err(|_| poisoned())?.take();
            drop(retired);
        }
        Ok(())
    }

    pub(crate) fn record_scan_file(
        &self,
        object: &Arc<crate::format::ObjectRef>,
    ) -> Result<(), EngineError> {
        if !self.unique_scan.load(Ordering::Acquire) {
            let opened = self.opened.get_or_init(|| {
                Mutex::new(Some(Opened {
                    objects: HashSet::new(),
                    charge: Arc::new(
                        MemoryConsumer::new("opened object identities").register(self.memory()),
                    ),
                }))
            });
            let charge = {
                let state = opened.lock().map_err(|_| poisoned())?;
                let Some(set) = state.as_ref() else {
                    return Err(EngineError::Cancelled);
                };
                if set.objects.contains(object) {
                    return Ok(());
                }
                set.charge.clone()
            };
            // Cover retained strings and the hash buckets during growth.
            let bytes = object.key().len()
                + object.version().len()
                + size_of::<crate::format::ObjectRef>()
                + 128;
            charge
                .try_grow(bytes)
                .map_err(super::error::from_datafusion)?;
            let first = {
                let mut state = opened.lock().map_err(|_| poisoned())?;
                let Some(set) = state.as_mut() else {
                    return Err(EngineError::Cancelled);
                };
                set.objects.insert(object.clone())
            };
            if !first {
                charge.shrink(bytes);
                return Ok(());
            }
        }
        self.metrics.scan_file();
        Ok(())
    }

    pub(crate) fn record_scan_bytes(&self, bytes: u64) {
        self.metrics.scan_bytes(bytes);
    }

    pub(super) fn record_scan_open(&self, input: ScanInput) {
        self.metrics.scan_open(input);
    }

    pub(super) fn record_read_retry(&self) {
        self.metrics.read_retry();
    }

    pub(crate) fn record_scan_segment_request(&self) {
        self.metrics.scan_segment_request();
    }

    pub(crate) fn record_tail_chunk(&self) {
        self.metrics.tail_chunk();
    }

    pub(crate) fn record_tail_stage1_survivors(&self, rows: u64) {
        self.metrics.tail_stage1_survivors(rows);
    }

    pub(crate) fn record_tail_dynamic_extract(&self, rows: u64) {
        self.metrics.tail_dynamic_extract(rows);
    }

    pub(crate) fn record_tail_poll_us(&self, micros: u64) {
        self.metrics.tail_poll_us(micros);
    }

    pub(crate) fn record_read_async_spawn_to_poll(&self, elapsed: Duration) {
        self.metrics
            .read_async_spawn_to_poll_us(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
    }

    pub(crate) fn record_read_blocking_queue(&self, elapsed: Duration) {
        self.metrics
            .read_blocking_queue_us(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
    }

    #[cfg(test)]
    pub(crate) fn metrics_sample(&self) -> ReadSample {
        self.metrics.sample()
    }

    pub(crate) fn cancel(&self) {
        self.entry.cancel.set(&EngineError::Cancelled);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.entry.cancel.watch.borrow().is_some()
    }

    /// The flag that this query's object reads check.
    pub(crate) fn reads(&self) -> &ReadCancellation {
        &self.entry.cancel.reads
    }

    /// Resolve when the query is cancelled. Cancellation safe.
    pub(crate) async fn cancelled(&self) {
        let mut cancel = self.entry.cancel.watch.subscribe();
        // The sender lives in the entry, which this registration holds.
        let _ = cancel.wait_for(Option::is_some).await;
    }

    pub(crate) fn stop_reason(&self) -> EngineError {
        self.entry
            .cancel
            .watch
            .borrow()
            .clone()
            .unwrap_or(EngineError::Cancelled)
    }

    pub(crate) fn start_running(&self) -> Result<(), EngineError> {
        let mut progress = self.entry.progress.lock().map_err(|_| poisoned())?;
        if self.is_cancelled() {
            return Err(self.stop_reason());
        }
        if progress.state == QueryState::Queued {
            #[cfg(test)]
            self.registry.executing.fetch_add(1, Ordering::AcqRel);
            self.registry.running.send_modify(|n| *n += 1);
            self.registry.queued.send_modify(|n| *n -= 1);
            progress.state = QueryState::Running;
        }
        Ok(())
    }

    fn finish_running(&self, progress: &mut Progress) {
        #[cfg(test)]
        if progress.state == QueryState::Running
            && self.registry.executing.fetch_sub(1, Ordering::AcqRel) == 1
        {
            self.registry.idle.notify_waiters();
        }
        match progress.state {
            QueryState::Queued => self.registry.queued.send_modify(|n| *n -= 1),
            QueryState::Running => self.registry.running.send_modify(|n| *n -= 1),
            QueryState::Finishing => {}
        }
        progress.state = QueryState::Finishing;
    }

    pub(crate) fn set_state(&self, state: QueryState) {
        debug_assert_eq!(state, QueryState::Finishing);
        if let Ok(mut progress) = self.entry.progress.lock() {
            self.finish_running(&mut progress);
        }
    }

    /// Record the first failure of this query and move it to `Finishing`.
    #[track_caller]
    pub(crate) fn fail(&self, path: &'static str, error: &EngineError) {
        self.entry.cancel.set(error);
        let error = self.stop_reason();
        if let Ok(mut progress) = self.entry.progress.lock() {
            self.finish_running(&mut progress);
            if progress.error.is_some() {
                return;
            }
            progress.error = Some(ErrorClass::of(&error));
        }
        crate::common::log::failure("kivodb::query", path, &self.entry.table, self.id(), &error);
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let error = {
            let lock = self.entry.progress.lock();
            let poisoned = lock.is_err();
            let mut progress = lock.unwrap_or_else(|e| e.into_inner());
            self.finish_running(&mut progress);
            if poisoned {
                Some(ErrorClass::Other)
            } else {
                // Cancellation can terminate the producer before forward
                // records a failure. Reconcile the first terminal reason once.
                if progress.error.is_none() {
                    progress.error = self
                        .entry
                        .cancel
                        .watch
                        .borrow()
                        .as_ref()
                        .map(ErrorClass::of);
                }
                progress.error
            }
        };
        // Publish the terminal counters before list and Close can observe removal.
        self.metrics.finished(self.entry.started.elapsed(), error);
        // A poisoned registry keeps its stale row. The counter lives outside
        // the lock, so Close still observes the end of this registration.
        let removed = self
            .registry
            .entries
            .lock()
            .ok()
            .and_then(|mut entries| entries.running.remove(&self.entry.id));
        drop(removed);
        self.registry
            .active
            .send_modify(|active| *active = active.saturating_sub(1));
    }
}

#[tokio::test]
async fn compaction_load_counts_running_once_and_releases_on_finish_error_or_drop() {
    for mode in 0..4 {
        let owner = crate::query::tests::registration();
        let registry = owner.registry.clone();
        assert_eq!(registry.active_queries(), 0);
        if mode == 0 {
            owner.cancel();
            assert!(owner.start_running().is_err());
            drop(owner);
            assert_eq!(registry.active_queries(), 0);
            continue;
        }
        owner.start_running().unwrap();
        assert_eq!(registry.active_queries(), 1);
        let mut wait = Box::pin(registry.foreground_idle());
        assert!(futures_util::poll!(&mut wait).is_pending());
        match mode {
            1 => owner.set_state(QueryState::Finishing),
            2 => {
                owner.cancel();
                owner.fail("cancel", &EngineError::Cancelled);
                owner.fail("duplicate", &EngineError::Cancelled);
            }
            _ => {}
        }
        if mode != 3 {
            assert_eq!(registry.active_queries(), 0);
        }
        drop(owner);
        assert!(futures_util::poll!(&mut wait).is_ready());
        assert_eq!(registry.active_queries(), 0);
    }
}

#[tokio::test]
async fn m9_terminal_cancellation_before_forward_failure() {
    let registration = crate::query::tests::registration();
    let metrics = registration.metrics.clone();
    registration.start_running().unwrap();
    registration.cancel();
    registration.set_state(QueryState::Finishing);
    drop(registration);
    let sample = metrics.sample();
    assert_eq!(sample.queries_total, 1);
    assert_eq!(sample.query_errors.cancelled, 1);
}
