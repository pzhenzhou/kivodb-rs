//! Coalesced maintenance turns and atomic queryable-prefix publication.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::{RunPin, Table};
use crate::api::{EngineError, LogIdentity};
use crate::common::identity::VersionStamp;
use crate::common::schema::TableDef;
use crate::index::{EncodedKey, IndexSnapshot, MemRef};
use crate::object_store::ObjectIdentity;

/// Fixed relation ownership at Q. Accessors expose contracts, not query execution.
#[derive(Clone)]
pub struct ReadView {
    pub(super) reader: Option<Arc<super::runs::ReaderLease>>,
    pub(crate) schema: Arc<TableDef>,
    pub(crate) history_format: Option<Arc<crate::storage::analytics::HistoryFormat>>,
    pub(crate) base: Option<ObjectIdentity>,
    pub(crate) protection: Option<Arc<crate::gc::Root>>,
    pub(crate) directories: Option<Arc<crate::index::base::DirectorySnapshot>>,
    pub(crate) resident: Option<Arc<crate::checkpoint::BaseState>>,
    pub(crate) epoch: u64,
    pub(crate) queryable: u64,
    pub(crate) roots: Arc<IndexSnapshot>,
    pub(crate) tail: RunPin,
}
impl ReadView {
    pub fn identity(&self) -> &LogIdentity {
        self.schema.identity()
    }

    pub fn directories(&self) -> Option<&Arc<crate::index::base::DirectorySnapshot>> {
        self.directories.as_ref()
    }

    pub fn history_format(&self) -> Option<&Arc<crate::storage::analytics::HistoryFormat>> {
        self.history_format.as_ref()
    }

    pub fn schema(&self) -> &Arc<TableDef> {
        &self.schema
    }

    /// The confirmed installed manifest. None only for a private, unbound runtime.
    pub fn base_manifest(&self) -> Option<&ObjectIdentity> {
        self.base.as_ref()
    }

    pub fn checkpoint(&self) -> u64 {
        self.directories.as_ref().map_or_else(
            || self.resident.as_ref().map_or(0, |b| b.manifest.target),
            |d| d.checkpoint,
        )
    }

    pub(crate) fn resident_base(&self) -> Option<&Arc<crate::checkpoint::BaseState>> {
        self.resident.as_ref()
    }

    pub fn queryable(&self) -> u64 {
        self.queryable
    }

    pub fn roots(&self) -> &IndexSnapshot {
        &self.roots
    }

    pub fn tail(&self) -> &RunPin {
        &self.tail
    }

    /// A base candidate is hidden by any tail mutation, including a tombstone.
    pub fn screens_base(&self, primary: &EncodedKey) -> bool {
        self.roots.primary().contains_key(primary)
    }

    /// Candidate screening uses this view only. Raw ingestion after Q is ineligible.
    pub fn contains_tail(
        &self,
        primary: &EncodedKey,
        stamp: VersionStamp,
        location: MemRef,
    ) -> bool {
        self.roots.primary().get(primary).is_some_and(|v| {
            v.stamp == stamp
                && v.location == Some(location)
                && v.kind == crate::wal::MutationKind::Put
        })
    }
}
#[derive(Clone, Debug, Default)]
pub struct IndexSample {
    pub failure_epoch: u64,
    pub failed_interval: Option<(u64, u64)>,
    pub failure_phase: Option<&'static str>,
    pub retry: super::RetrySample,
    pub notifications: u64,
    pub publications: u64,
    pub stale_builds: u64,
    pub revisions: u64,
    pub mutations: u64,
    pub input_bytes: u64,
    pub cpu: Duration,
    pub dispatch: Duration,
    pub publication: Duration,
    pub max_microbatch: usize,
    pub last_microbatch: usize,
    pub soft_overruns: u64,
    pub backlog_bytes: u64,
    pub oldest_unindexed_age: Duration,
}
pub(super) struct State {
    pub queryable_raw_bytes: u64,
    pub checkpoint_raw_bytes: u64,
    pub view: Arc<ReadView>,
    pub pause: Option<String>,
    pub failure: Option<EngineError>,
    pub retry: super::retry::Retry,
    pub sample: IndexSample,
}
impl State {
    pub fn new(
        schema: Arc<TableDef>,
        tail: RunPin,
        history_format: Option<Arc<crate::storage::analytics::HistoryFormat>>,
    ) -> Self {
        let roots = Arc::new(IndexSnapshot::empty(&schema));
        Self {
            queryable_raw_bytes: 0,
            checkpoint_raw_bytes: 0,
            view: Arc::new(ReadView {
                protection: None,
                reader: None,
                directories: history_format.as_ref().map(|format| {
                    Arc::new(crate::index::base::DirectorySnapshot {
                        identity: schema.identity().clone(),
                        manifest: None,
                        generation: 0,
                        checkpoint: 0,
                        primary: None,
                        exact: None,
                        files: None,
                        operations: None,
                        revisions: None,
                        format: format.clone(),
                        lease: None,
                    })
                }),
                history_format,
                schema,
                base: None,
                resident: None,
                epoch: 0,
                queryable: 0,
                roots,
                tail,
            }),
            pause: None,
            failure: None,
            retry: super::retry::Retry::default(),
            sample: IndexSample::default(),
        }
    }
}
#[derive(Default)]
struct Queue {
    ready: VecDeque<Arc<Table>>,
    workers: usize,
}
#[derive(Default)]
pub(super) struct Scheduler {
    pub(super) maintenance: Mutex<super::maintenance::Queue>,
    pub(super) checkpoints: Mutex<super::checkpointing::Queue>,
    queue: Mutex<Queue>,
}
impl Scheduler {
    #[cfg(test)]
    pub fn ready_len(&self) -> usize {
        self.queue.lock().unwrap().ready.len()
    }

    /// At most one slot per live history, including a running turn. The lifecycle
    /// holds a max_open_logs permit for each such history until its Close joins.
    pub fn request(self: &Arc<Self>, table: &Arc<Table>) {
        table.index_notifications.fetch_add(1, Ordering::Relaxed);
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire)
            || table.index_scheduled.swap(true, Ordering::AcqRel)
        {
            return;
        }
        table.index_idle.send_replace(false);
        queue.ready.push_back(table.clone());
        if queue.workers < table.service.config.write.index_workers {
            queue.workers += 1;
            let owner = self.clone();
            tokio::spawn(async move {
                owner.run().await;
            });
        }
    }

    async fn run(self: Arc<Self>) {
        loop {
            let table = {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                match q.ready.pop_front() {
                    Some(t) => t,
                    None => {
                        q.workers -= 1;
                        return;
                    }
                }
            };
            turn(&table).await;
            // Queue -> publication is the only scheduler lock order. I producers
            // notify after dropping publication. This closes the empty-queue race.
            let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
            if !table.index_stopped.load(Ordering::Acquire)
                && p.index.failure.is_none()
                && p.index.pause.is_none()
                && p.index.view.queryable < p.runs.ingested
            {
                queue.ready.push_back(table.clone());
            } else {
                table.index_scheduled.store(false, Ordering::Release);
                table.index_idle.send_replace(true);
            }
        }
    }
}

pub(super) async fn turn(table: &Arc<Table>) {
    if table.index_stopped.load(Ordering::Acquire) {
        return;
    }
    let captured = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.is_some()
            || (p.index.failure.is_some() && !p.index.retry.ready(Instant::now()))
            || p.index.view.queryable == p.runs.ingested
        {
            return;
        }
        let view = p.index.view.clone();
        let pin = p.runs.pin(
            table.definition.identity().clone(),
            view.queryable,
            p.runs.ingested,
        );
        (view, pin, p.runs.ingested)
    };
    let (previous, pin, captured_i) = captured;
    let pin = match pin {
        Ok(p) => p,
        Err(e) => {
            fail(table, e);
            return;
        }
    };
    let workspace = match table
        .service
        .q_workspace
        .borrow(table.service.config.write.index_workspace_bytes)
        .await
    {
        Ok(lease) => Arc::new(lease),
        Err(error) => {
            fail(table, error);
            return;
        }
    };
    let owner = table.clone();
    let old = previous.clone();
    let submitted = Instant::now();
    let deadline = submitted + table.service.config.checkpoint.retry_round_timeout;
    let work_lease = workspace.clone();
    let result = tokio::task::spawn_blocking(move || {
        let _workspace = work_lease;
        let dispatch = submitted.elapsed();
        #[cfg(test)]
        owner.index_hooks.before_build();
        #[cfg(test)]
        if let Some(error) = owner.index_hooks.error.lock().unwrap().take() {
            return Err(error);
        }
        let result = crate::index::snapshot::build(
            &old.roots,
            &old.schema,
            &pin,
            &owner.service.config.write,
            || owner.index_stopped.load(Ordering::Acquire) || Instant::now() >= deadline,
        );
        let result = match result {
            Err(EngineError::Closed) if !owner.index_stopped.load(Ordering::Acquire) => {
                Err(EngineError::MaintenanceDeadline { phase: "Q build" })
            }
            result => result,
        };
        result.map(|built| (built, dispatch))
    })
    .await;
    let (mut built, dispatch) = match result {
        Ok(Ok(b)) => b,
        Ok(Err(EngineError::Closed)) if table.index_stopped.load(Ordering::Acquire) => return,
        Ok(Err(e)) => {
            fail(table, e);
            return;
        }
        Err(e) => {
            fail(
                table,
                EngineError::ComponentFailed {
                    component: "index",
                    reason: e.to_string(),
                },
            );
            return;
        }
    };
    if let Some(directories) = &previous.directories {
        match resolve_base(
            table,
            &previous,
            directories.clone(),
            built,
            workspace,
            deadline,
        )
        .await
        {
            Ok(resolved) => built = resolved,
            Err(error) => {
                fail_at(table, error, Some(&previous), "Q lookup");
                return;
            }
        }
    }
    #[cfg(test)]
    if table.index_hooks.fail.swap(false, Ordering::AcqRel) {
        fail(
            table,
            EngineError::Corruption {
                reason: "injected field build failure".into(),
            },
        );
        let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        return;
    }
    match publish(table, &previous, captured_i, built, dispatch) {
        Ok(replaced) => {
            table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
            table.service.scheduler.request_maintenance(table);
            let _ = tokio::task::spawn_blocking(move || drop((replaced, previous))).await;
        }
        Err(rejected) => {
            let (error, built) = *rejected;
            if let Some(error) = error {
                fail(table, error);
            }
            let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        }
    }
}
pub(super) async fn resolve_base(
    table: &Arc<Table>,
    previous: &ReadView,
    snapshot: Arc<crate::index::base::DirectorySnapshot>,
    mut built: crate::index::snapshot::Built,
    workspace: Arc<crate::resources::Loan>,
    deadline: Instant,
) -> Result<crate::index::snapshot::Built, EngineError> {
    use crate::index::base::PkRequest;
    snapshot.validate(&previous.schema)?;
    let source = table
        .pk_source
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let limit = table.service.config.write.index_workspace_bytes;
    let schema = previous.schema.clone();
    let prior = previous.roots.clone();
    let layout = snapshot.format.layout().clone();
    let lease = workspace.clone();
    let (returned, requests) = tokio::task::spawn_blocking(move || {
        let _lease = lease;
        let codec = crate::index::KeyCodec::new(schema.limits());
        let mut requests = Vec::new();
        let mut bytes = 0u64;
        for (key, _) in built.roots.primary().iter() {
            if !prior.primary().contains_key(key) {
                bytes = bytes
                    .checked_add(key.as_bytes().len() as u64 + 64)
                    .filter(|n| *n <= limit)
                    .ok_or(EngineError::ResourceExhausted {
                        resource: "Q lookup requests",
                    })?;
                let physical = codec.physical_primary(&schema, &layout, key).map_err(|e| {
                    EngineError::Corruption {
                        reason: e.to_string(),
                    }
                })?;
                requests.push(physical);
            }
        }
        requests.sort();
        Ok::<_, EngineError>((built, requests))
    })
    .await
    .map_err(|e| EngineError::ComponentFailed {
        component: "Q lookup requests",
        reason: e.to_string(),
    })??;
    built = returned;
    for keys in requests.chunks(table.service.config.analytics_tree.keys_per_chunk) {
        if table.index_stopped.load(Ordering::Acquire) {
            return Err(EngineError::Closed);
        }
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline { phase: "Q lookup" });
        }
        let results = source
            .lookup_batch(PkRequest {
                snapshot: snapshot.clone(),
                keys: keys.to_vec(),
                output_bytes: limit,
                deadline: tokio::time::Instant::from_std(deadline),
                lease: workspace.clone(),
            })
            .await?;
        if results.len() != keys.len()
            || results
                .iter()
                .zip(keys)
                .any(|((key, _), wanted)| key != wanted)
        {
            return Err(EngineError::Corruption {
                reason: "PK lookup result association".into(),
            });
        }
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline { phase: "Q lookup" });
        }
        let schema = previous.schema.clone();
        let checkpoint = snapshot.checkpoint;
        let lease = workspace.clone();
        built = tokio::task::spawn_blocking(move || {
            let _lease = lease;
            for (_, value) in results {
                if let Some(location) = value {
                    if location.stamp.revision > checkpoint
                        || location.state.data().schema() != schema.fingerprint()
                        || matches!(
                            location.state.deleted().mode(),
                            crate::storage::analytics::SelectionMode::All
                        )
                    {
                        return Err(EngineError::Corruption {
                            reason: "PK lookup stamp/schema/deletion".into(),
                        });
                    }
                    built.roots.hide_base(&schema, &location)?;
                }
            }
            Ok(built)
        })
        .await
        .map_err(|e| EngineError::ComponentFailed {
            component: "Q overlay",
            reason: e.to_string(),
        })??;
    }
    Ok(built)
}

// Return all rejected owners to the caller for release outside the publication
// lock and on the blocking lane. No publication field is changed on rejection.
fn publish(
    table: &Table,
    previous: &ReadView,
    captured_i: u64,
    built: crate::index::snapshot::Built,
    dispatch: Duration,
) -> Result<Arc<ReadView>, Box<(Option<EngineError>, crate::index::snapshot::Built)>> {
    let publish_start = Instant::now();
    let replaced = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire)
            || p.index.pause.is_some()
            || !same_input(&p.index.view, previous)
            || built.through <= previous.queryable
            || built.through > captured_i
            || captured_i > p.runs.ingested
        {
            p.index.sample.stale_builds += 1;
            return Err(Box::new((None, built)));
        }
        let tail = match p.runs.pin(
            table.definition.identity().clone(),
            previous.checkpoint(),
            built.through,
        ) {
            Ok(p) => p,
            Err(e) => return Err(Box::new((Some(e), built))),
        };
        let view = Arc::new(ReadView {
            protection: previous.protection.clone(),
            reader: None,
            schema: previous.schema.clone(),
            history_format: previous.history_format.clone(),
            base: previous.base.clone(),
            directories: previous.directories.clone(),
            resident: previous.resident.clone(),
            epoch: previous.epoch + 1,
            queryable: built.through,
            roots: Arc::new(built.roots),
            tail,
        });
        if p.index
            .sample
            .failed_interval
            .is_none_or(|(_, end)| built.through >= end)
        {
            p.index.failure = None;
            p.index.sample.failure_phase = None;
            p.index.sample.failed_interval = None;
            p.index.retry.success();
        }
        let sample = &mut p.index.sample;
        sample.publications += 1;
        sample.revisions += built.revisions as u64;
        sample.mutations += built.rows;
        sample.input_bytes += built.bytes;
        sample.cpu += built.cpu;
        sample.dispatch += dispatch;
        sample.max_microbatch = sample.max_microbatch.max(built.revisions);
        sample.last_microbatch = built.revisions;
        sample.soft_overruns += u64::from(built.overrun);
        p.index.queryable_raw_bytes = p.runs.prefix_bytes(view.queryable());
        let old = std::mem::replace(&mut p.index.view, view);
        p.index.sample.publication += publish_start.elapsed();
        old
    };
    Ok(replaced)
}
fn same_input(current: &ReadView, expected: &ReadView) -> bool {
    current.identity() == expected.identity()
        && current.schema == expected.schema
        && current.base == expected.base
        && match (&current.directories, &expected.directories) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
        && current.epoch == expected.epoch
        && current.queryable == expected.queryable
}
fn fail(table: &Table, error: EngineError) {
    fail_at(table, error, None, "Q build");
}
fn fail_at(table: &Table, error: EngineError, expected: Option<&ReadView>, phase: &'static str) {
    let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    if expected.is_some_and(|view| !same_input(&p.index.view, view)) {
        p.index.sample.stale_builds += 1;
        return;
    }
    p.index.sample.failure_epoch = p.index.sample.failure_epoch.saturating_add(1);
    p.index.sample.failed_interval = Some((p.index.view.queryable + 1, p.runs.ingested));
    p.index.retry.fail(
        error.clone(),
        1,
        &table.service.config.checkpoint,
        Instant::now(),
    );
    p.index.failure = Some(error);
    p.index.sample.failure_phase = Some(phase);
    drop(p);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}

pub(super) fn channel() -> watch::Sender<u64> {
    watch::channel(0).0
}
pub(super) fn counter() -> AtomicU64 {
    AtomicU64::new(0)
}

/// Timer entry: a failure keeps admission closed until a complete Q publication.
pub(super) fn retry_due(table: &Table) -> bool {
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    p.index.pause.is_none() && p.index.failure.is_some() && p.index.retry.ready(Instant::now())
}
impl super::WriteTable {
    /// Retry a stopped resource/capability failure after the caller repairs its
    /// cause. Corruption requires fenced recovery. A running owner is coalesced.
    pub fn resume_indexing(&self) -> Result<(), EngineError> {
        let epoch = self.index_sample().failure_epoch;
        self.resume_indexing_at(epoch)
    }

    /// Resume only the failure observed by the caller. This does not clear the
    /// failed interval or change the outcome of an already completed waiter.
    pub fn resume_indexing_at(&self, expected_failure_epoch: u64) -> Result<(), EngineError> {
        {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
            if gate.closed {
                return Err(EngineError::Closed);
            }
            if gate.dropped {
                return Err(EngineError::Dropped);
            }
            let mut p = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if p.index.sample.failure_epoch != expected_failure_epoch {
                return Err(EngineError::Conflict {
                    reason: "stale indexing failure epoch".into(),
                });
            }
            if let Some(operation) = &gate.drop_pending {
                return Err(EngineError::DropPending {
                    operation: operation.clone(),
                });
            }
            if let Some(error) = &p.index.failure {
                if matches!(error, EngineError::Unsupported { .. })
                    && p.index.view.directories.is_some()
                    && !self
                        .inner
                        .pk_source
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .available()
                {
                    return Err(error.clone());
                }
                if !matches!(
                    error.retry_class(),
                    crate::api::RetryClass::Transient | crate::api::RetryClass::Capacity
                ) && !matches!(error, EngineError::Unsupported { .. })
                {
                    return Err(error.clone());
                }
                p.index.retry.stopped = false;
                p.index.retry.next = Instant::now();
            }
        }
        self.inner.service.scheduler.request(&self.inner);
        Ok(())
    }
}
