//! Service-owned Put-to-I execution and independent immutable Q publication.
mod analytics;
mod backlog;
mod checkpointing;
pub(crate) mod compaction;
pub use compaction::{PauseReason as CompactionPauseReason, Sample as CompactionSample};
mod garbage;
pub mod recovery;
pub use backlog::BacklogSample;
mod maintenance;
mod retry;
pub use maintenance::{MaintenanceSample, WalRetention};
pub use retry::RetrySample;
mod publication;
pub use publication::PublicationTicket;
mod indexing;
pub use checkpointing::{CheckpointSample, CheckpointTicket};
mod input;
pub(crate) mod operation_id;
pub use indexing::{IndexSample, ReadView};
mod runs;
mod worker;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use runs::RunStore;
pub use runs::{RawRecord, RunPin};
use tokio::sync::{Notify, Semaphore, mpsc, watch};

use crate::admission::PutAdmission;
use crate::api::*;
use crate::common::config::KivoConfig;
use crate::common::schema::TableDef;
use crate::wal::{WalExecutor, WalStore};

/// Phase totals for the last successful group. Backend contains write and sync.
#[derive(Clone, Debug, Default)]
pub struct WriteSample {
    pub preparation_queue: Duration,
    pub validation_digest: Duration,
    pub ipc: Duration,
    pub finalize_queue: Duration,
    pub finalization: Duration,
    pub group_wait: Duration,
    pub batch_wait: Duration,
    pub ingestion: Duration,
    pub wal: crate::wal::AppendTimings,
    pub requests: usize,
    pub rows: u64,
    pub encoded_bytes: u64,
}
#[cfg(not(test))]
type WriteClock = governor::clock::MonotonicClock;
#[cfg(test)]
type WriteClock = governor::clock::FakeRelativeClock;

pub(crate) struct WriteService {
    operation_ids: Arc<dyn operation_id::OperationIds>,
    config: KivoConfig,
    admission: PutAdmission<WriteClock>,
    #[cfg(test)]
    clock: WriteClock,
    checkpoint_space: Arc<Semaphore>,
    checkpoint_cpu: Arc<Semaphore>,
    compaction_space: Arc<Semaphore>,
    compaction_queue: Mutex<compaction::Queue>,
    compaction_workspace: Arc<crate::resources::ReservedPool>,
    pub(crate) protection: Arc<crate::gc::Registry>,
    resident_space: Arc<crate::resources::Pool>,
    resident_bases: Arc<crate::resources::Pool>,
    maintenance_cpu: Arc<Semaphore>,
    observation_slots: Arc<Semaphore>,
    pub(crate) resources: Arc<crate::resources::Ledger>,
    _completion: crate::resources::Lease,
    q_workspace: Arc<crate::resources::ReservedPool>,
    cpu: Arc<Semaphore>,
    finalizers: Arc<Semaphore>,
    failed: AtomicBool,
    scheduler: Arc<indexing::Scheduler>,
    health_changed: watch::Sender<u64>,
    store: Arc<WalStore>,
    pub(crate) wal: WalExecutor,
}
impl WriteService {
    pub(crate) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.health_changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    #[cfg(test)]
    pub(crate) fn new(store: Arc<WalStore>, config: &KivoConfig) -> Result<Arc<Self>, EngineError> {
        Self::new_with_ids(
            store,
            config,
            Arc::new(operation_id::TimeOrderedIds::new()?),
        )
    }

    pub(crate) fn new_with_ids(
        store: Arc<WalStore>,
        config: &KivoConfig,
        operation_ids: Arc<dyn operation_id::OperationIds>,
    ) -> Result<Arc<Self>, EngineError> {
        let maintenance =
            crate::common::config::MaintenanceLimits::for_config(config).map_err(input::invalid)?;
        if config.write.max_group_records > config.wal.max_group_records
            || config.write.max_group_encoded_bytes > config.wal.max_group_bytes
        {
            return Err(input::invalid("write group exceeds WAL limits"));
        }
        let clock = WriteClock::default();
        let handoff_floor = config
            .write
            .index_retained_global_bytes
            .checked_add(config.write.index_handoff_bytes)
            .and_then(|v| v.checked_add((config.wal.max_open_logs as u64).checked_mul(64 << 10)?))
            .ok_or_else(|| input::invalid("handoff capacity overflow"))?;
        if config.write.index_handoff_pool_bytes < handoff_floor {
            return Err(input::invalid(
                "handoff pool must cover retained generations, roots and one install",
            ));
        }
        let resources = Arc::new(crate::resources::Ledger::default());
        let q_workspace = config
            .write
            .index_workspace_bytes
            .checked_mul(config.write.index_workers as u64)
            .ok_or_else(|| input::invalid("Q workspace overflow"))?;
        let handoff_workspace = config
            .write
            .index_workspace_bytes
            .checked_mul(config.checkpoint.workers as u64)
            .ok_or_else(|| input::invalid("handoff workspace overflow"))?;
        let mut completion = resources.reserve(
            &mut resources.lock(),
            vec![
                crate::resources::Claim::global("Q workspace", q_workspace, q_workspace),
                crate::resources::Claim::global(
                    "checkpoint workspace",
                    maintenance.checkpoint_workspace_bytes * config.checkpoint.workers as u64,
                    maintenance.checkpoint_workspace_bytes * config.checkpoint.workers as u64,
                ),
                crate::resources::Claim::global(
                    "compaction workspace",
                    maintenance.compaction_workspace_bytes,
                    maintenance.compaction_workspace_bytes,
                ),
                crate::resources::Claim::global(
                    "checkpoint temporary files",
                    maintenance.total_temp_bytes - maintenance.compaction_temp_bytes,
                    maintenance.total_temp_bytes - maintenance.compaction_temp_bytes,
                ),
                crate::resources::Claim::global(
                    "compaction temporary files",
                    maintenance.compaction_temp_bytes,
                    maintenance.compaction_temp_bytes,
                ),
                crate::resources::Claim::global(
                    "handoff workspace",
                    handoff_workspace,
                    handoff_workspace,
                ),
            ],
            "service completion capacity",
        )?;
        Ok(Arc::new(Self {
            compaction_workspace: crate::resources::ReservedPool::new(
                completion.take("compaction workspace"),
                "compaction workspace",
            ),
            q_workspace: crate::resources::ReservedPool::new(
                completion.take("Q workspace"),
                "Q workspace",
            ),
            _completion: completion,
            operation_ids,
            config: config.clone(),
            admission: PutAdmission::with_clock(&config.write, clock.clone())
                .map_err(input::invalid)?,
            #[cfg(test)]
            clock,
            checkpoint_space: Arc::new(Semaphore::new(config.checkpoint.workers)),
            checkpoint_cpu: Arc::new(Semaphore::new(config.checkpoint.workers)),
            compaction_space: Arc::new(Semaphore::new(config.compaction.workers)),
            compaction_queue: Mutex::new(compaction::Queue::default()),
            protection: Arc::new(crate::gc::Registry::with_ledger(
                resources.clone(),
                config.gc.clone(),
            )),
            resident_bases: Arc::new(crate::resources::Pool::new(
                resources.clone(),
                "resident histories",
                config.checkpoint.resident_bytes / config.checkpoint.memory_bytes - 1,
            )),
            maintenance_cpu: Arc::new(Semaphore::new(config.checkpoint.workers)),
            observation_slots: Arc::new(Semaphore::new(config.checkpoint.workers)),
            resident_space: Arc::new(crate::resources::Pool::new(
                resources.clone(),
                "resident base",
                config.checkpoint.resident_bytes,
            )),
            resources: resources.clone(),
            cpu: Arc::new(Semaphore::new(config.write.prepare_workers)),
            finalizers: Arc::new(Semaphore::new(config.write.commit_workers)),
            failed: AtomicBool::new(false),
            scheduler: Arc::new(indexing::Scheduler::default()),
            health_changed: indexing::channel(),
            store: store.clone(),
            wal: WalExecutor::with_resources(store, &config.write, resources)
                .map_err(wal_rejected)?,
        }))
    }
}
struct Gate {
    active: bool,
    closed: bool,
    dropped: bool,
    drop_pending: Option<String>,
    sender: Option<mpsc::Sender<worker::Prepared>>,
    pending: HashMap<OperationId, watch::Sender<Option<Result<CommitResult, EngineError>>>>,
    accepted: usize,
    pending_bytes: u64,
}
struct PublicationState {
    runs: RunStore,
    last_write: WriteSample,
    index: indexing::State,
}

pub(crate) struct Table {
    gc_owner: Arc<crate::storage::analytics::file_write::Registry>,
    garbage: Mutex<garbage::State>,
    file_writers: Mutex<Vec<Arc<crate::storage::analytics::file_write::Registry>>>,
    definition: Arc<TableDef>,
    history_format: Option<Arc<crate::storage::analytics::HistoryFormat>>,
    backlog: Mutex<backlog::State>,
    readers: Arc<std::sync::atomic::AtomicUsize>,
    service: Arc<WriteService>,
    gate: Mutex<Gate>,
    publication: Mutex<PublicationState>,
    #[cfg(test)]
    analytics_full_rebases: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    analytics_overlay_rows: std::sync::atomic::AtomicU64,
    checkpoint: Mutex<checkpointing::State>,
    compaction: Mutex<Arc<compaction::State>>,
    checkpoint_idle: watch::Sender<bool>,
    maintenance: Mutex<maintenance::State>,
    maintenance_scheduled: AtomicBool,
    maintenance_idle: watch::Sender<bool>,
    timer_done: watch::Sender<bool>,
    index_scheduled: AtomicBool,
    index_stopped: AtomicBool,
    pk_source: Mutex<Arc<dyn crate::index::base::PkSnapshot>>,
    operation_source: Mutex<Option<Arc<dyn crate::index::base::OperationSource>>>,
    index_idle: watch::Sender<bool>,
    index_changed: watch::Sender<u64>,
    index_notifications: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    checkpoint_hooks: checkpoint_tests::Hooks,
    #[cfg(test)]
    publication_hooks: publication_tests::Hooks,
    #[cfg(test)]
    index_hooks: index_tests::Hooks,
    drained: Notify,
    worker_done: watch::Sender<bool>,
    close_done: watch::Sender<Option<CloseReport>>,
    closing: AtomicBool,
    #[cfg(test)]
    hooks: tests::Hooks,
}
/// Immutable history handle. Preparation completion order determines commit order.
#[derive(Clone)]
pub struct WriteTable {
    pub(crate) inner: Arc<Table>,
}
impl WriteTable {
    pub(crate) fn prepared(definition: Arc<TableDef>, service: Arc<WriteService>) -> Self {
        let (sender, receiver) = mpsc::channel(service.config.write.pending_capacity);
        let runs = RunStore::default();
        let pin = runs
            .pin(definition.identity().clone(), 0, 0)
            .expect("empty private pin");
        let history_format = crate::storage::analytics::HistoryFormat::from_definition(&definition)
            .expect("TableDef construction validates immutable history control")
            .map(Arc::new);
        let indexes = indexing::State::new(definition.clone(), pin, history_format.clone());
        let inner = Arc::new(Table {
            gc_owner: Arc::new(crate::storage::analytics::file_write::Registry::default()),
            garbage: Mutex::new(garbage::State::default()),
            history_format,
            file_writers: Mutex::new(Vec::new()),
            backlog: Mutex::new(backlog::State::default()),
            readers: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            definition,
            service,
            gate: Mutex::new(Gate {
                active: false,
                closed: false,
                dropped: false,
                drop_pending: None,
                sender: Some(sender),
                pending: HashMap::new(),
                accepted: 0,
                pending_bytes: 0,
            }),
            publication: Mutex::new(PublicationState {
                runs,
                last_write: WriteSample::default(),
                index: indexes,
            }),
            #[cfg(test)]
            analytics_full_rebases: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            analytics_overlay_rows: std::sync::atomic::AtomicU64::new(0),
            checkpoint: Mutex::new(checkpointing::State::default()),
            compaction: Mutex::new(Arc::new(compaction::State::default())),
            checkpoint_idle: watch::channel(true).0,
            maintenance: Mutex::new(maintenance::State::default()),
            maintenance_scheduled: AtomicBool::new(false),
            maintenance_idle: watch::channel(true).0,
            timer_done: watch::channel(true).0,
            index_scheduled: AtomicBool::new(false),
            index_stopped: AtomicBool::new(false),
            pk_source: Mutex::new(Arc::new(crate::index::base::UnavailablePkSnapshot)),
            operation_source: Mutex::new(None),
            index_idle: watch::channel(true).0,
            index_changed: indexing::channel(),
            index_notifications: indexing::counter(),
            #[cfg(test)]
            checkpoint_hooks: checkpoint_tests::Hooks::default(),
            #[cfg(test)]
            publication_hooks: publication_tests::Hooks::default(),
            #[cfg(test)]
            index_hooks: index_tests::Hooks::default(),
            drained: Notify::new(),
            worker_done: watch::channel(false).0,
            close_done: watch::channel(None).0,
            closing: AtomicBool::new(false),
            #[cfg(test)]
            hooks: tests::Hooks::default(),
        });
        let owner = inner.clone();
        tokio::spawn(async move {
            let child = owner.clone();
            if tokio::spawn(worker::run(child, receiver)).await.is_err() {
                owner.service.mark_failed();
            }
            owner.worker_done.send_replace(true);
        });
        Self { inner }
    }

    pub(crate) fn activate(&self) -> Result<(), EngineError> {
        let mut gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.closed {
            return Err(EngineError::Closed);
        }
        let first = !gate.active;
        gate.active = true;
        drop(gate);
        self.inner.service.scheduler.request(&self.inner);
        if first {
            maintenance::start_timer(&self.inner);
        }
        Ok(())
    }

    pub(crate) fn bind_base(&self, head: &crate::authority::Head) -> Result<(), EngineError> {
        let authority = head
            .bootstrap
            .as_ref()
            .ok_or_else(|| crate::checkpoint::corrupt("missing bootstrap authority"))?;
        let root = self.inner.service.protection.bootstrap(authority)?;
        if root.object() != &head.current.manifest {
            return Err(crate::checkpoint::corrupt("bootstrap head identity"));
        }
        self.inner
            .service
            .protection
            .authority(self.identity(), &root)?;
        let mut publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut view = (*publication.index.view).clone();
        view.base = Some(root.object().clone());
        view.protection = Some(root);
        view.epoch += 1;
        publication.index.view = Arc::new(view);
        Ok(())
    }

    pub(crate) fn seal(&self) {
        self.inner.gc_owner.seal();
        self.inner.index_stopped.store(true, Ordering::Release);
        self.inner
            .index_changed
            .send_modify(|n| *n = n.wrapping_add(1));
        self.inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed = true;
        for owner in self
            .inner
            .file_writers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            owner.seal();
        }
    }

    /// Exact immutable table/history identity; names cannot rebind this handle.
    pub fn identity(&self) -> &LogIdentity {
        self.inner.definition.identity()
    }

    /// Capture an ingestion interval. This does not expose a query capability.
    pub fn pin_ingested(&self, after: u64, through: u64) -> Result<RunPin, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if gate.closed {
            return Err(EngineError::Closed);
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        let mut pin = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .runs
            .pin(self.identity().clone(), after, through)?;
        pin.reader = Some(Arc::new(runs::ReaderLease::new(self.inner.readers.clone())));
        Ok(pin)
    }

    /// Pin the complete relation at Q. This does not execute a query.
    pub fn read_view(&self) -> Result<Arc<ReadView>, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        if !gate.active {
            return Err(EngineError::NotFound);
        }
        if gate.closed {
            return Err(EngineError::Closed);
        }
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut view = (*p.index.view).clone();
        let lease = Arc::new(runs::ReaderLease::new(self.inner.readers.clone()));
        view.tail.reader = Some(lease.clone());
        view.reader = Some(lease);
        Ok(Arc::new(view))
    }

    /// Cumulative index work plus current unindexed debt, enumerated outside locks.
    pub fn index_sample(&self) -> IndexSample {
        let (mut sample, pin) = {
            let p = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                {
                    let mut sample = p.index.sample.clone();
                    sample.retry = p.index.retry.snapshot();
                    sample
                },
                p.runs
                    .pin(
                        self.identity().clone(),
                        p.index.view.queryable,
                        p.runs.ingested,
                    )
                    .expect("publication bounds"),
            )
        };
        sample.notifications = self.inner.index_notifications.load(Ordering::Relaxed);
        for raw in pin.records() {
            sample.backlog_bytes = sample.backlog_bytes.saturating_add(raw.logical_bytes());
            sample.oldest_unindexed_age =
                sample.oldest_unindexed_age.max(raw.ingested_at.elapsed());
        }
        sample
    }

    /// Diagnostics for the most recent successful group, captured with I.
    pub fn last_write_sample(&self) -> WriteSample {
        self.inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_write
            .clone()
    }

    pub(crate) fn recovered_reclaim(&self, through: u64) {
        maintenance::recovered(&self.inner, through);
    }

    pub(crate) fn replay(&self, record: crate::wal::DecidedRecord) -> Result<(), EngineError> {
        // Called only on a private, inactive table during blocking recovery.
        if let crate::wal::RecordBody::Data {
            payload: Some(batch),
            mutations,
            request_digest,
            ..
        } = &record.body
        {
            let (_, checked, digest) = input::prepare(
                &self.inner.definition,
                batch.clone(),
                &self.inner.service.config.dynamic,
            )?;
            if checked != *mutations || digest != *request_digest {
                return Err(EngineError::Corruption {
                    reason: "recovered payload/key mismatch".into(),
                });
            }
        }
        if record.schema_version != self.inner.definition.schema_version() {
            return Err(EngineError::Unsupported {
                operation: "schema evolution replay",
            });
        }
        if let crate::wal::RecordBody::Schema { definition } = &record.body
            && serde_json::to_value(self.inner.definition.as_ref()).map_err(input::invalid)?
                != definition.definition
        {
            return Err(EngineError::Corruption {
                reason: "recovered schema mismatch".into(),
            });
        }
        let config = &self.inner.service.config;
        if record.revision > config.checkpoint.max_result_records as u64 {
            return Err(EngineError::CheckpointCapacity {
                resource: "result records",
                required: record.revision,
                limit: config.checkpoint.max_result_records as u64,
            });
        }
        let (raw, state, workspace) = match &record.body {
            crate::wal::RecordBody::Data {
                payload: Some(batch),
                mutations,
                ..
            } => {
                let raw = input::input_bytes(batch)
                    .saturating_add(2048)
                    .saturating_add(
                        mutations
                            .iter()
                            .map(|m| m.primary_key.capacity() as u64 + 128)
                            .sum::<u64>(),
                    );
                let (state, scratch) = input::index_cost(
                    &self.inner.definition,
                    batch,
                    config.write.index_retained_bytes,
                )?;
                (raw, state, scratch.saturating_add(raw))
            }
            _ => (2048, 4096, 4096),
        };
        if workspace > config.write.index_workspace_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "replay Q workspace",
            });
        }
        let mut lease = self.inner.service.resources.reserve(
            &mut self.inner.service.resources.lock(),
            vec![
                crate::resources::Claim::history(
                    "raw retained",
                    self.identity(),
                    raw,
                    config.write.retained_bytes,
                ),
                crate::resources::Claim::history(
                    "Q retained",
                    self.identity(),
                    state,
                    config.write.index_retained_bytes,
                ),
                crate::resources::Claim::global(
                    "Q retained",
                    state,
                    config.write.index_retained_global_bytes,
                ),
            ],
            "replay",
        )?;
        let reservation = runs::RevisionReservation {
            raw: Some(lease.take("raw retained")),
            q: Some(Arc::new(lease.take("Q retained"))),
            workspace,
        };
        self.inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .runs
            .append_reserved(
                self.identity(),
                record,
                self.inner.service.config.write.retained_bytes,
                reservation,
            )
    }

    fn available(&self) -> Result<(), EngineError> {
        let g = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &g)
    }
}
fn check_available(table: &Table, gate: &Gate) -> Result<(), EngineError> {
    if gate.dropped {
        return Err(EngineError::Dropped);
    }
    if let Some(operation) = &gate.drop_pending {
        return Err(EngineError::DropPending {
            operation: operation.clone(),
        });
    }
    if gate.closed {
        return Err(EngineError::Closed);
    }
    if !gate.active {
        return Err(EngineError::NotFound);
    }
    if table.service.failed.load(Ordering::Acquire) {
        return Err(failed());
    }
    if let Some(error) = &table
        .publication
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .index
        .failure
    {
        return Err(error.clone());
    }
    if let Some(error) = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .capacity_failure()
    {
        return Err(error);
    }
    Ok(())
}
fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "write",
        reason: "service requires recovery".into(),
    }
}
fn wal_rejected(e: crate::wal::WalError) -> EngineError {
    match e {
        crate::wal::WalError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "WAL preparation/dispatch",
        },
        crate::wal::WalError::Closed => EngineError::Closed,
        crate::wal::WalError::InvalidInput { reason } => input::invalid(reason),
        e => EngineError::ComponentFailed {
            component: "WAL",
            reason: e.to_string(),
        },
    }
}
struct Accepted {
    table: Arc<Table>,
    operation: OnceLock<OperationId>,
    completion: watch::Sender<Option<Result<CommitResult, EngineError>>>,
    lease: Mutex<crate::resources::Lease>,
    bytes: AtomicU64,
    q_workspace: AtomicU64,
    accepted: Instant,
    wal_started: Arc<AtomicBool>,
}
impl Accepted {
    fn operation(&self) -> &OperationId {
        // Only the admission owner can dispatch work, after installing the ID.
        self.operation
            .get()
            .expect("Accepted ID initialized before dispatch")
    }

    fn tighten(&self, bytes: u64) -> Result<(), EngineError> {
        let old = self.bytes.load(Ordering::Acquire);
        if bytes > old {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "prepare model bound",
                    history: Some(self.table.definition.identity().clone()),
                    required: bytes,
                    available: old,
                    limit: old,
                    phase: "prepare",
                },
            )));
        }
        self.lease
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .resize("accepted bytes", bytes, "prepare")?;
        self.bytes.store(bytes, Ordering::Release);
        self.table
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending_bytes -= old - bytes;
        Ok(())
    }

    fn finish(&self, result: Result<CommitResult, EngineError>) {
        self.completion.send_replace(Some(result));
    }
}
impl Drop for Accepted {
    fn drop(&mut self) {
        if self.completion.borrow().is_none() {
            self.table.service.mark_failed();
            let error = if self.wal_started.load(Ordering::Acquire) {
                EngineError::OutcomeUnknown {
                    identity: self.table.definition.identity().clone(),
                    operation: self.operation().clone(),
                    cause: UnknownCause::CompletionLost,
                }
            } else {
                failed()
            };
            self.completion.send_replace(Some(Err(error)));
        }
        // Drain is a release barrier, including the final accepted-work lease.
        if let Ok(lease) = self.lease.get_mut() {
            let empty = lease.take_many(&[]);
            drop(std::mem::replace(lease, empty));
        } else {
            self.table.service.mark_failed();
        }
        let mut gate = self.table.gate.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(operation) = self.operation.get() {
            gate.pending.remove(operation);
        }
        gate.accepted -= 1;
        gate.pending_bytes -= self.bytes.load(Ordering::Acquire);
        drop(gate);
        #[cfg(test)]
        self.table.hooks.accepted_at_drain.store(
            self.table.service.resources.used("accepted requests"),
            Ordering::Release,
        );
        self.table.drained.notify_one();
    }
}
impl Writer for WriteTable {
    fn submit_put(&self, input: Put) -> Result<PutTicket, EngineError> {
        let shape = input::shape(&input.records)?;
        let key_fields = self
            .inner
            .definition
            .keys()
            .iter()
            .map(|k| k.fields.len() as u64)
            .sum::<u64>();
        let bytes = shape.reservation(
            self.inner.definition.value_mode() == crate::common::schema::ValueMode::Dynamic,
            key_fields,
            self.inner.service.config.wal.max_record_bytes,
        );
        let fields = self
            .inner
            .definition
            .keys()
            .iter()
            .flat_map(|k| k.fields.iter())
            .collect::<std::collections::BTreeSet<_>>();
        let path_depth = fields.iter().map(|p| p.0.len() as u64).max().unwrap_or(1);
        let key_bound = shape
            .expanded
            .saturating_mul(key_fields + 3)
            .saturating_mul(2)
            .saturating_add(
                (input.records.num_rows() as u64)
                    .saturating_mul(key_fields + 3)
                    .saturating_mul(128),
            );
        let (q_state, q_work) = crate::common::config::index_revision_cost(
            input.records.num_rows() as u64,
            key_bound,
            fields.len() as u64,
            self.inner.definition.keys().len() as u64,
            path_depth,
            self.inner.service.config.write.index_retained_bytes,
        );
        let q_work = q_work.saturating_add(bytes);
        if q_work > self.inner.service.config.write.index_workspace_bytes {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "Q workspace",
                    history: Some(self.identity().clone()),
                    required: q_work,
                    available: self.inner.service.config.write.index_workspace_bytes,
                    limit: self.inner.service.config.write.index_workspace_bytes,
                    phase: "submit",
                },
            )));
        }
        let mut resources = self.inner.service.resources.lock();
        let mut gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        if input.records.num_rows() == 0 {
            return Err(input::invalid("empty Put batch"));
        }
        self.inner.service.admission.check()?;
        backlog::admit(self, &gate, bytes)?;
        let ingested = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .runs
            .ingested;
        let coverage = (self.inner.service.config.checkpoint.max_result_records as u64)
            .saturating_sub(ingested);
        let lease = self.inner.service.resources.reserve(
            &mut resources,
            vec![
                crate::resources::Claim::global(
                    "accepted requests",
                    1,
                    self.inner.service.config.write.queue_capacity as u64,
                ),
                crate::resources::Claim::global(
                    "accepted bytes",
                    bytes,
                    self.inner.service.config.write.accepted_bytes,
                ),
                crate::resources::Claim::history("revision coverage", self.identity(), 1, coverage),
                crate::resources::Claim::history(
                    "raw retained",
                    self.identity(),
                    bytes,
                    self.inner.service.config.write.retained_bytes,
                ),
                crate::resources::Claim::global(
                    "Q retained",
                    q_state,
                    self.inner.service.config.write.index_retained_global_bytes,
                ),
                crate::resources::Claim::history(
                    "Q retained",
                    self.identity(),
                    q_state,
                    self.inner.service.config.write.index_retained_bytes,
                ),
            ],
            "submit",
        )?;
        let (completion, receiver) = watch::channel(None);
        gate.accepted += 1;
        gate.pending_bytes += bytes;
        let accepted = Arc::new(Accepted {
            table: self.inner.clone(),
            operation: OnceLock::new(),
            completion,
            lease: Mutex::new(lease),
            bytes: AtomicU64::new(bytes),
            q_workspace: AtomicU64::new(q_work),
            accepted: Instant::now(),
            wal_started: Arc::new(AtomicBool::new(false)),
        });
        drop(gate);
        drop(resources);
        let operation = match self.inner.service.operation_ids.generate() {
            Ok(operation) => operation,
            Err(error) => {
                accepted.finish(Err(error.clone()));
                return Err(error);
            }
        };
        let mut gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.pending.contains_key(&operation) {
            let error = EngineError::Conflict {
                reason: "operation ID collision".into(),
            };
            drop(gate);
            accepted.finish(Err(error.clone()));
            return Err(error);
        }
        if accepted.operation.set(operation.clone()).is_err() {
            let error = failed();
            drop(gate);
            accepted.finish(Err(error.clone()));
            return Err(error);
        }
        gate.pending
            .insert(operation.clone(), accepted.completion.clone());
        drop(gate);
        worker::prepare(accepted, input.records);
        Ok(PutTicket {
            identity: self.identity().clone(),
            operation,
            completion: receiver,
        })
    }

    async fn exec(&self, _sql: String) -> Result<CommitResult, EngineError> {
        self.available()?;
        Err(EngineError::Unsupported {
            operation: "SQL write",
        })
    }
}
impl OperationTracker for WriteTable {
    async fn resolve_operation(&self, id: OperationId) -> Result<OperationResolution, EngineError> {
        // Capture the installed result root under the same lock as in-memory
        // results. Cleanup can remove covered results only after this handoff.
        let (snapshot, source, ingested) = {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
            let publication = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if gate.dropped {
                return Err(EngineError::Dropped);
            }
            let runs = &publication.runs;
            let state = if let Some(result) = runs.results.get(&id) {
                Some(OperationState::Committed(result.clone()))
            } else if self.inner.service.failed.load(Ordering::Acquire) {
                return Err(failed());
            } else if gate.pending.contains_key(&id) {
                Some(OperationState::Pending)
            } else {
                if !gate.active {
                    return Err(EngineError::NotFound);
                }
                None
            };
            let snapshot = publication
                .index
                .view
                .directories
                .clone()
                .filter(|d| d.checkpoint > 0);
            if state.is_some() || snapshot.is_none() {
                return Ok(OperationResolution {
                    identity: self.identity().clone(),
                    operation: id,
                    retained_from: u64::from(runs.ingested > 0),
                    retained_through: runs.ingested,
                    state: state.unwrap_or(OperationState::NotCommitted),
                });
            }
            let source = self
                .inner
                .operation_source
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or(EngineError::Unsupported {
                    operation: "analytics original result reader",
                })?;
            (snapshot.ok_or_else(failed)?, source, runs.ingested)
        };
        let bytes = snapshot.format.limits().result_segment.decoded;
        let lease = self.inner.service.resources.reserve(
            &mut self.inner.service.resources.lock(),
            vec![crate::resources::Claim::global(
                "result lookup",
                bytes,
                self.inner.service.config.write.index_workspace_bytes,
            )],
            "original operation lookup",
        )?;
        let record = source
            .lookup(crate::index::base::OperationRequest {
                snapshot: snapshot.clone(),
                operation: id.as_str().into(),
                output_bytes: bytes,
                deadline: tokio::time::Instant::now()
                    + self.inner.service.config.checkpoint.retry_round_timeout,
                lease: Arc::new(lease),
            })
            .await?;
        let state = if let Some(record) = record {
            if record.revision() > snapshot.checkpoint {
                return Err(EngineError::Corruption {
                    reason: "original result beyond capture".into(),
                });
            }
            let crate::storage::analytics::OriginalResult::Data {
                operation_id,
                request_digest,
                outcome,
            } = record.body()
            else {
                return Err(EngineError::Corruption {
                    reason: "operation points to schema result".into(),
                });
            };
            if operation_id != id.as_str() {
                return Err(EngineError::Corruption {
                    reason: "operation result identity".into(),
                });
            }
            OperationState::Committed(RetainedResult {
                result: CommitResult {
                    operation: id.clone(),
                    identity: self.identity().clone(),
                    original: outcome.clone(),
                },
                request_digest: *request_digest,
            })
        } else {
            OperationState::NotCommitted
        };
        Ok(OperationResolution {
            identity: self.identity().clone(),
            operation: id,
            retained_from: 1,
            retained_through: ingested,
            state,
        })
    }
}
impl QueryableTracker for WriteTable {
    fn progress(&self) -> Result<Progress, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let checkpoint = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Progress::new(
            self.identity().clone(),
            p.runs.ingested,
            p.index.view.queryable,
            p.index.view.checkpoint(),
            HealthSnapshot {
                write: self
                    .inner
                    .service
                    .failed
                    .load(Ordering::Acquire)
                    .then(failed),
                index: p.index.failure.clone(),
                checkpoint: checkpoint
                    .failure()
                    .or_else(|| maintenance::failure(&self.inner)),
            },
            checkpoint.phase(),
        )
    }

    async fn await_queryable(&self, target: RevisionToken) -> Result<RevisionToken, EngineError> {
        if self
            .inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped
        {
            return Err(EngineError::Dropped);
        }
        if target.identity != *self.identity() {
            return Err(input::invalid("cross-history barrier"));
        }
        let mut changed = self.inner.index_changed.subscribe();
        let mut health = self.inner.service.health_changed.subscribe();
        loop {
            {
                let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
                if gate.dropped {
                    return Err(EngineError::Dropped);
                }
                let p = self
                    .inner
                    .publication
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if p.index.view.queryable >= target.revision {
                    return Ok(target);
                }
                if let Some(error) = &self
                    .inner
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .blocked
                {
                    return Err(error.clone());
                }
                if let Some(error) = &p.index.failure {
                    return Err(error.clone());
                }
                if self.inner.index_stopped.load(Ordering::Acquire) {
                    return Err(EngineError::Closed);
                }
                if self.inner.service.failed.load(Ordering::Acquire) {
                    return Err(failed());
                }
            }
            tokio::select! {
                r = changed.changed() => r.map_err(|_| failed())?,
                r = health.changed() => r.map_err(|_| failed())?,
            }
        }
    }
}
impl CheckpointTracker for WriteTable {
    async fn await_checkpoint(&self, target: RevisionToken) -> Result<RevisionToken, EngineError> {
        if self
            .inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped
        {
            return Err(EngineError::Dropped);
        }
        if target.identity != *self.identity() {
            return Err(input::invalid("cross-history barrier"));
        }
        let mut changed = self.inner.index_changed.subscribe();
        let mut health = self.inner.service.health_changed.subscribe();
        loop {
            {
                let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
                if gate.dropped {
                    return Err(EngineError::Dropped);
                }
                let p = self
                    .inner
                    .publication
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if p.index.view.checkpoint() >= target.revision {
                    return Ok(target);
                }
                let s = self
                    .inner
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(e) = s
                    .blocked
                    .clone()
                    .or_else(|| s.failure())
                    .or_else(|| maintenance::failure(&self.inner))
                {
                    return Err(e);
                }
                if self.inner.service.failed.load(Ordering::Acquire) {
                    return Err(failed());
                }
                if target.revision > p.index.view.queryable
                    && let Some(e) = &p.index.failure
                {
                    return Err(e.clone());
                }
                if self.inner.index_stopped.load(Ordering::Acquire) {
                    return Err(EngineError::Closed);
                }
            }
            tokio::select! {
                r = changed.changed() => r.map_err(|_| failed())?,
                r = health.changed() => r.map_err(|_| failed())?,
            }
        }
    }
}
impl Reader for WriteTable {
    type Output = ();

    async fn query(&self, _sql: String) -> Result<(), EngineError> {
        self.available()?;
        Err(EngineError::Unsupported { operation: "query" })
    }
}
impl TableHandle for WriteTable {
    fn identity(&self) -> &LogIdentity {
        self.identity()
    }
}
impl ServiceLifecycle for WriteTable {
    async fn close(&self) -> Result<CloseReport, EngineError> {
        self.seal();
        self.inner.service.scheduler.stop_checkpoint(&self.inner);
        compaction::stop_queued(&self.inner);
        if !self.inner.closing.swap(true, Ordering::AcqRel) {
            let table = self.inner.clone();
            tokio::spawn(async move {
                loop {
                    let wait = table.drained.notified();
                    if table
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .accepted
                        == 0
                    {
                        break;
                    }
                    wait.await;
                }
                table
                    .gate
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .sender
                    .take();
                let mut done = table.worker_done.subscribe();
                while !*done.borrow_and_update() {
                    if done.changed().await.is_err() {
                        break;
                    }
                }
                let mut index_done = table.index_idle.subscribe();
                while !*index_done.borrow_and_update() {
                    if index_done.changed().await.is_err() {
                        break;
                    }
                }
                let mut checkpoint_done = table.checkpoint_idle.subscribe();
                while !*checkpoint_done.borrow_and_update() {
                    if checkpoint_done.changed().await.is_err() {
                        break;
                    }
                }
                for mut done in [
                    table.timer_done.subscribe(),
                    table.maintenance_idle.subscribe(),
                ] {
                    while !*done.borrow_and_update() {
                        if done.changed().await.is_err() {
                            break;
                        }
                    }
                }
                let compaction_failure = compaction::close_work(&table).await.err();
                let owners: Vec<_> = table
                    .file_writers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let mut file_failures: Vec<_> = compaction_failure.into_iter().collect();
                if let Err(error) = table.gc_owner.close().await {
                    file_failures.push(error);
                }
                if let Some(error) = table
                    .garbage
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retry
                    .sample
                    .failure
                    .clone()
                {
                    file_failures.push(error);
                }
                for owner in owners {
                    if let Err(error) = owner.close().await {
                        file_failures.push(error);
                    }
                }
                let cleanup_failure = checkpointing::cleanup(&table).await.err();
                let checkpoint_failure = table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .failure();
                let maintenance_failure = maintenance::failure(&table);
                let index_failure = table
                    .publication
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .index
                    .failure
                    .clone();
                let report = CloseReport {
                    failures: if table.service.failed.load(Ordering::Acquire) {
                        std::iter::once(failed())
                            .chain(index_failure)
                            .chain(checkpoint_failure)
                            .chain(cleanup_failure)
                            .chain(maintenance_failure)
                            .chain(file_failures)
                            .collect()
                    } else {
                        index_failure
                            .into_iter()
                            .chain(checkpoint_failure)
                            .chain(cleanup_failure)
                            .chain(maintenance_failure)
                            .chain(file_failures)
                            .collect()
                    },
                    ..CloseReport::default()
                };
                table.close_done.send_replace(Some(report));
            });
        }
        let mut done = self.inner.close_done.subscribe();
        loop {
            if let Some(report) = done.borrow_and_update().clone() {
                return Ok(report);
            }
            done.changed().await.map_err(|_| failed())?;
        }
    }
}
#[cfg(test)]
mod tests;

#[cfg(test)]
mod index_tests;
#[cfg(test)]
mod resource_tests;

#[cfg(test)]
mod checkpoint_tests;

#[cfg(test)]
mod publication_tests;

#[cfg(test)]
mod maintenance_tests;

#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
pub(crate) fn recovery_crashpoint(point: &str) {
    if std::env::var("KIVO_RECOVERY_CRASH").as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

impl WriteTable {
    pub(crate) fn begin_drop(&self, operation: String) -> Result<(), EngineError> {
        let mut g = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if g.closed {
            return Err(EngineError::Closed);
        }
        if g.dropped {
            return Err(EngineError::Dropped);
        }
        if g.drop_pending.as_ref().is_some_and(|id| id != &operation) {
            return Err(input::invalid("another DROP owns barrier"));
        }
        g.drop_pending = Some(operation);
        Ok(())
    }

    pub(crate) fn abort_drop(&self, operation: &str) {
        let mut g = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if !g.closed && !g.dropped && g.drop_pending.as_deref() == Some(operation) {
            g.drop_pending = None;
        }
    }

    pub(crate) fn commit_drop(&self) {
        self.inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped = true;
        self.seal();
    }

    pub(crate) fn retirement_ready(&self) -> bool {
        self.inner.readers.load(Ordering::Acquire) == 0 && maintenance::consumers_empty(&self.inner)
    }

    pub(crate) async fn detach_retired(&self) {
        let old = {
            let mut p = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let runs = RunStore::default();
            let pin = runs
                .pin(self.identity().clone(), 0, 0)
                .expect("empty detached state");
            let history_format = p.index.view.history_format.clone();
            std::mem::replace(
                &mut *p,
                PublicationState {
                    runs,
                    last_write: WriteSample::default(),
                    index: indexing::State::new(self.inner.definition.clone(), pin, history_format),
                },
            )
        };
        let _ = tokio::task::spawn_blocking(move || drop(old)).await;
    }
}

#[cfg(test)]
mod delivery_tests;

#[cfg(test)]
mod wal_concurrency_tests;

#[cfg(test)]
mod analytics_tests;

#[cfg(test)]
mod analytics_checkpoint_tests;

#[cfg(test)]
mod compaction_layout_tests;
