//! Table state, preparation, snapshots, replay, and accepted-request ownership.
use std::collections::HashMap;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use governor::clock;
use tokio::sync::{Notify, Semaphore, mpsc, watch};

use super::indexing::{IndexSample, ReadView};
use super::runs::{self, RunPin, RunStore};
use super::{
    backlog, checkpointing, compaction, garbage, indexing, input, maintenance, operation_id, worker,
};
#[cfg(test)]
use super::{checkpoint_tests, index_tests, publication_tests, tests};
use crate::admission::PutAdmission;
use crate::api::{CloseReport, CommitResult};
use crate::authority::Head;
use crate::common::config::KivoConfig;
use crate::common::identity::{LogIdentity, OperationId};
use crate::common::schema::TableDef;
use crate::domain::error::{EngineError, ResourceRejection, UnknownCause};
use crate::gc;
use crate::index::base::{OperationSource, PkSnapshot, UnavailablePkSnapshot};
use crate::query::{Increment, QueryMetrics, QueryService, QuerySnapshot, ReadSample, Visibility};
use crate::resources::{Claim, Lease, Ledger, ReservedPool};
use crate::storage::analytics::{HistoryFormat, file_write};
use crate::wal::{AppendTimings, DecidedRecord, RecordBody, WalError, WalExecutor, WalStore};

/// Phase totals for the last successful group. Backend contains write and sync.
#[derive(Clone, Debug, Default)]
pub struct WriteSample {
    /// Sum over the group's requests of the wait from acceptance to preparation.
    pub preparation_queue: Duration,
    /// Sum over the group's requests of input validation and digest time.
    pub validation_digest: Duration,
    /// Sum over the group's requests of IPC payload encoding and Q sizing.
    pub ipc: Duration,
    /// Wait for a finalizer slot before the group decision.
    pub finalize_queue: Duration,
    /// Time to select the group's requests and build its decision.
    pub finalization: Duration,
    /// Sum over the group's requests of the wait from ready to the decision.
    pub group_wait: Duration,
    /// Batch collection time when `wait_for_batch_on_idle` is set; zero otherwise.
    pub batch_wait: Duration,
    /// Time to publish the group at I after the durable WAL receipt.
    pub ingestion: Duration,
    /// WAL append phase timings from the receipt.
    pub wal: AppendTimings,
    /// Number of requests in the group.
    pub requests: usize,
    /// Number of rows in the group.
    pub rows: u64,
    /// Encoded WAL bytes of the group.
    pub encoded_bytes: u64,
}
#[cfg(not(test))]
pub(super) type WriteClock = clock::MonotonicClock;
#[cfg(test)]
pub(super) type WriteClock = clock::FakeRelativeClock;

pub(crate) struct WriteService {
    pub(in crate::write) executors: crate::runtime::Executors,
    /// Query registration, memory and the read-runtime entry of all tables.
    pub(in crate::write) queries: Arc<QueryService>,
    pub(super) exact_maintenance: super::exact::Coordinator,
    pub(crate) exact_resources: Arc<crate::directory::bbtree::ExactResources>,
    pub(crate) exact_work: Arc<Semaphore>,
    pub(super) operation_ids: Arc<dyn operation_id::OperationIds>,
    pub(super) config: KivoConfig,
    pub(super) admission: PutAdmission<WriteClock>,
    #[cfg(test)]
    pub(super) clock: WriteClock,
    pub(super) checkpoint_space: Arc<Semaphore>,
    pub(super) checkpoint_cpu: Arc<Semaphore>,
    pub(super) compaction_space: Arc<Semaphore>,
    pub(super) compaction_queue: Mutex<compaction::Queue>,
    pub(super) compaction_workspace: Arc<ReservedPool>,
    pub(in crate::write) protection: Arc<gc::Registry>,
    pub(crate) gc_client: Arc<crate::gc::Client>,
    pub(super) maintenance_cpu: Arc<Semaphore>,
    pub(super) observation_slots: Arc<Semaphore>,
    pub(crate) resources: Arc<Ledger>,
    pub(super) _completion: Lease,
    pub(super) q_workspace: Arc<ReservedPool>,
    /// Shared by analytics publications while they pause and rebase an index.
    pub(super) handoff_workspace: Arc<ReservedPool>,
    pub(super) checkpoint_workspace: Arc<ReservedPool>,
    pub(super) cpu: Arc<Semaphore>,
    pub(super) finalizers: Arc<Semaphore>,
    pub(super) failed: AtomicBool,
    pub(super) scheduler: Arc<indexing::Scheduler>,
    pub(super) health_changed: watch::Sender<u64>,
    pub(super) store: Arc<WalStore>,
    pub(in crate::write) wal: WalExecutor,
}
pub(super) struct Gate {
    pub(super) active: bool,
    pub(super) closed: bool,
    pub(super) dropped: bool,
    pub(super) drop_pending: Option<String>,
    pub(super) sender: Option<mpsc::Sender<worker::Work>>,
    pub(super) pending:
        HashMap<OperationId, watch::Sender<Option<Result<CommitResult, EngineError>>>>,
    pub(super) accepted: usize,
    pub(super) pending_bytes: u64,
}
pub(super) struct PublicationState {
    pub(super) runs: RunStore,
    pub(super) last_write: WriteSample,
    pub(super) index: indexing::State,
}

pub(crate) struct Table {
    pub(super) gc_owner: Arc<file_write::Registry>,
    pub(super) garbage: Mutex<garbage::State>,
    pub(super) file_writers: Mutex<Vec<Arc<file_write::Registry>>>,
    // These owners admit work only through the checkpoint scheduler. Close seals
    // them after accepted checkpoint work has finished issuing artifact jobs.
    pub(super) checkpoint_writers: Mutex<Vec<Arc<file_write::Registry>>>,
    pub(super) definition: Arc<TableDef>,
    pub(super) history_format: Option<Arc<HistoryFormat>>,
    pub(super) backlog: Mutex<backlog::State>,
    pub(super) readers: Arc<AtomicUsize>,
    pub(super) drop_started: watch::Sender<String>,
    pub(super) query_metrics: Arc<QueryMetrics>,
    pub(super) service: Arc<WriteService>,
    pub(super) gate: Mutex<Gate>,
    pub(super) publication: Mutex<PublicationState>,
    #[cfg(test)]
    pub(super) analytics_full_rebases: AtomicU64,
    #[cfg(test)]
    pub(super) analytics_overlay_rows: AtomicU64,
    pub(super) checkpoint: Mutex<checkpointing::State>,
    pub(super) compaction: Mutex<Arc<compaction::State>>,
    pub(super) checkpoint_idle: watch::Sender<bool>,
    pub(super) maintenance: Mutex<maintenance::State>,
    pub(super) maintenance_scheduled: AtomicBool,
    pub(super) maintenance_idle: watch::Sender<bool>,
    pub(super) timer_done: watch::Sender<bool>,
    pub(super) index_scheduled: AtomicBool,
    pub(super) index_stopped: AtomicBool,
    pub(super) pk_source: Mutex<Arc<dyn PkSnapshot>>,
    pub(super) operation_source: Mutex<Option<Arc<dyn OperationSource>>>,
    pub(super) index_idle: watch::Sender<bool>,
    pub(super) index_changed: watch::Sender<u64>,
    pub(super) index_notifications: AtomicU64,
    #[cfg(test)]
    pub(super) checkpoint_hooks: checkpoint_tests::Hooks,
    #[cfg(test)]
    pub(super) cleanup_hooks: checkpoint_tests::Hooks,
    #[cfg(test)]
    pub(super) publication_hooks: publication_tests::Hooks,
    #[cfg(test)]
    pub(super) index_hooks: index_tests::Hooks,
    pub(super) drained: Notify,
    pub(super) worker_done: watch::Sender<bool>,
    pub(super) close_done: watch::Sender<Option<CloseReport>>,
    pub(super) closing: AtomicBool,
    #[cfg(test)]
    pub(super) hooks: tests::Hooks,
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
        let history_format = HistoryFormat::from_definition(&definition)
            .expect("TableDef construction validates immutable history control")
            .map(Arc::new);
        let indexes = indexing::State::new(definition.clone(), pin, history_format.clone());
        let inner = Arc::new(Table {
            gc_owner: Arc::new(file_write::Registry::default()),
            garbage: Mutex::new(garbage::State::default()),
            history_format,
            file_writers: Mutex::new(Vec::new()),
            checkpoint_writers: Mutex::new(Vec::new()),
            backlog: Mutex::new(backlog::State::default()),
            readers: Arc::new(AtomicUsize::new(0)),
            query_metrics: Arc::default(),
            drop_started: watch::Sender::default(),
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
            analytics_full_rebases: AtomicU64::new(0),
            #[cfg(test)]
            analytics_overlay_rows: AtomicU64::new(0),
            checkpoint: Mutex::new(checkpointing::State::default()),
            compaction: Mutex::new(Arc::new(compaction::State::default())),
            checkpoint_idle: watch::channel(true).0,
            maintenance: Mutex::new(maintenance::State::default()),
            maintenance_scheduled: AtomicBool::new(false),
            maintenance_idle: watch::channel(true).0,
            timer_done: watch::channel(true).0,
            index_scheduled: AtomicBool::new(false),
            index_stopped: AtomicBool::new(false),
            pk_source: Mutex::new(Arc::new(UnavailablePkSnapshot)),
            operation_source: Mutex::new(None),
            index_idle: watch::channel(true).0,
            index_changed: indexing::channel(),
            index_notifications: indexing::counter(),
            #[cfg(test)]
            checkpoint_hooks: checkpoint_tests::Hooks::default(),
            #[cfg(test)]
            cleanup_hooks: checkpoint_tests::Hooks::default(),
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
        owner.service.executors.write.clone().spawn(async move {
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

    pub(crate) fn bind_base(&self, head: &Head) -> Result<(), EngineError> {
        let authority = head
            .bootstrap
            .as_ref()
            .ok_or_else(|| crate::checkpoint::corrupt("missing bootstrap authority"))?;
        let root = self.inner.service.protection.bootstrap(authority)?;
        if !root.matches_manifest(&head.current.manifest) {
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
        view.base = Some(head.current.manifest.clone());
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
        self.pin(Visibility::Indexed).map(|(view, _)| view)
    }

    /// Pin one query's relation (V3). A real-time capture also pins (Q, I]
    /// in the same publication lock. No I/O or decoding happens here (R2a).
    pub(crate) fn capture(&self, visibility: Visibility) -> Result<QuerySnapshot, EngineError> {
        let (view, delta) = self.pin(visibility)?;
        Ok(QuerySnapshot::new(view, delta.map(Increment::new)))
    }

    /// Cumulative read metrics of this table.
    pub fn read_sample(&self) -> ReadSample {
        self.inner.query_metrics.sample()
    }

    /// The view at Q and, for real-time visibility, the non-empty (Q, I] pin.
    /// Both carry one reader lease.
    fn pin(&self, visibility: Visibility) -> Result<(Arc<ReadView>, Option<RunPin>), EngineError> {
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
        self.pin_active_write(visibility)
    }

    // Accepted writes own their completion through Close. Capture under the
    // publication lock even when the foreground admission gate has sealed.
    pub(super) fn pin_active_write(
        &self,
        visibility: Visibility,
    ) -> Result<(Arc<ReadView>, Option<RunPin>), EngineError> {
        let p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut view = (*p.index.view).clone();
        let ingested = p.runs.ingested_revision();
        let delta = match visibility {
            Visibility::Indexed => None,
            Visibility::RealTime if view.queryable == ingested => None,
            Visibility::RealTime => Some(p.runs.pin(
                self.identity().clone(),
                view.queryable,
                ingested,
            )?),
        };
        let lease = Arc::new(runs::ReaderLease::new(self.inner.readers.clone()));
        view.tail.reader = Some(lease.clone());
        view.reader = Some(lease.clone());
        let delta = delta.map(|mut delta| {
            delta.reader = Some(lease);
            delta
        });
        Ok((Arc::new(view), delta))
    }

    /// Cumulative index work plus current unindexed debt, enumerated outside locks.
    pub fn index_sample(&self) -> IndexSample {
        let (mut sample, pin) = {
            let publication = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                {
                    let mut sample = publication.index.sample.clone();
                    sample.retry = publication.index.retry.snapshot();
                    sample
                },
                publication
                    .runs
                    .pin(
                        self.identity().clone(),
                        publication.index.view.queryable,
                        publication.runs.ingested_revision(),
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

    pub(crate) fn replay(&self, record: DecidedRecord) -> Result<(), EngineError> {
        // Called only on a private, inactive table during blocking recovery.
        if let RecordBody::Data {
            payload: Some(batch),
            mutations,
            request_digest,
            effect_digest,
            result,
            ..
        } = &record.body
        {
            let config = &self.inner.service.config;
            let workspace = config.write.index_workspace_bytes;
            if input::input_bytes(batch) > workspace {
                return Err(EngineError::ResourceExhausted {
                    resource: "replay validation workspace",
                });
            }
            let (checked, digest) =
                input::recovered_effects(&self.inner.definition, batch, &config.dynamic)?;
            if checked != *mutations
                || digest != *effect_digest.as_ref().unwrap_or(request_digest)
                || (effect_digest.is_some() && result.affected_rows != mutations.len() as u64)
            {
                return Err(EngineError::Corruption {
                    reason: "recovered payload/key mismatch".into(),
                });
            }
        }
        if let RecordBody::Data {
            payload: None,
            mutations,
            effect_digest: Some(effect),
            result,
            ..
        } = &record.body
            && (*effect != super::mutation::delete_digest(mutations)
                || result.affected_rows != mutations.len() as u64)
        {
            return Err(EngineError::Corruption {
                reason: "recovered deletion effect differs".into(),
            });
        }
        if record.schema_version != self.inner.definition.schema_version() {
            return Err(EngineError::Unsupported {
                operation: "schema evolution replay",
            });
        }
        if let RecordBody::Schema { definition } = &record.body
            && serde_json::to_value(self.inner.definition.as_ref()).map_err(input::invalid)?
                != definition.definition
        {
            return Err(EngineError::Corruption {
                reason: "recovered schema mismatch".into(),
            });
        }
        let config = &self.inner.service.config;
        let (raw, state, workspace) = match &record.body {
            RecordBody::Data {
                payload, mutations, ..
            } => {
                let raw = payload
                    .as_ref()
                    .map_or(0, input::input_bytes)
                    .saturating_add(2048)
                    .saturating_add(mutations.iter().fold(0_u64, |bytes, mutation| {
                        bytes
                            .saturating_add(mutation.primary_key.capacity() as u64)
                            .saturating_add(128)
                    }));
                let (state, scratch) = if let Some(batch) = payload {
                    input::index_cost(
                        &self.inner.definition,
                        batch,
                        config.write.index_retained_bytes,
                    )?
                } else {
                    input::delete_index_cost(mutations, config.write.index_retained_bytes)
                };
                (raw, state, scratch.saturating_add(raw))
            }
            RecordBody::Schema { .. } => (2048, 4096, 4096),
        };
        if workspace > config.write.index_workspace_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "replay Q workspace",
            });
        }
        let mut lease = self.inner.service.resources.reserve(
            &mut self.inner.service.resources.lock(),
            vec![
                Claim::history(
                    "raw retained",
                    self.identity(),
                    raw,
                    config.write.retained_bytes,
                ),
                Claim::history(
                    "Q retained",
                    self.identity(),
                    state,
                    config.write.index_retained_bytes,
                ),
                Claim::global(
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

    pub(super) fn available(&self) -> Result<(), EngineError> {
        let g = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &g)
    }

    pub fn backlog_sample(&self) -> backlog::BacklogSample {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        let b = self.inner.backlog.lock().unwrap_or_else(|e| e.into_inner());
        b.sample(gate.pending_bytes)
    }

    pub(super) fn admit_backlog(&self, gate: &Gate, charge: u64) -> Result<(), EngineError> {
        let cfg = &self.inner.service.config;
        if !cfg.backlog.enabled {
            return Ok(());
        }
        let m = maintenance::admission_sample(&self.inner);
        let outcome = self
            .inner
            .backlog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit(
                cfg,
                gate.pending_bytes,
                charge,
                m.uncheckpointed_bytes,
                m.retained_view_bytes,
            );
        match outcome {
            backlog::AdmitOutcome::Allowed => Ok(()),
            backlog::AdmitOutcome::Paused { reason } => {
                self.inner
                    .service
                    .scheduler
                    .request_maintenance(&self.inner);
                Err(EngineError::Backlog { reason })
            }
            backlog::AdmitOutcome::Rejected(error) => Err(error),
        }
    }

    /// Private protocol nodes borrow pre-reserved maintenance capacity, so a full
    /// Q retained budget cannot prevent checkpoint completion.
    pub(crate) fn reserve_checkpoint_nodes(
        &self,
        limits: &crate::common::config::AnalyticsFormatLimits,
    ) -> Result<crate::storage::analytics::tree::NodeReservation, EngineError> {
        let node_bytes = crate::common::config::index_node_charge(limits.directory_page.decoded)
            .map_err(input::invalid)?;
        Ok(
            crate::storage::analytics::tree::NodeReservation::checkpoint(
                self.identity().clone(),
                node_bytes,
                self.inner.service.checkpoint_workspace.clone(),
            ),
        )
    }

    pub(crate) fn compaction_config(&self) -> crate::common::config::CompactionConfig {
        self.inner.service.config.compaction.clone()
    }

    pub(crate) fn reserve_compaction_workspace(
        &self,
    ) -> Result<crate::resources::Retained, EngineError> {
        let config = &self.inner.service.config.compaction;
        if !config.enabled {
            // Runtime activation has no startup pool. Charge the workspace to
            // the same remaining maintenance budget as catalog and retry state.
            return compaction::accounting(&self.inner)?
                .reserve(config.memory_bytes)
                .map(crate::resources::Retained::from_arc);
        }
        self.inner
            .service
            .compaction_workspace
            .try_borrow(config.memory_bytes)
            .map(crate::resources::Retained::new)
    }

    /// The checkpoint scheduler has accepted this work. Close drains that owner;
    /// it must not revoke its ability to protect newly constructed artifacts.
    pub(crate) fn new_output(&self) -> Result<Arc<crate::protection::Output>, EngineError> {
        crate::protection::Output::open(&self.inner.service.protection)
    }
}

impl WriteService {
    pub(crate) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.health_changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(crate) async fn open_query_storage(&self) -> Result<(), EngineError> {
        self.queries.open_spill().await?;
        self.queries.open_cache().await?;
        Ok(())
    }

    pub(crate) fn query_cache_sample(&self) -> crate::query::CacheSample {
        self.queries.cache_sample()
    }

    pub(crate) fn list_queries(&self) -> Result<Vec<crate::query::QueryInfo>, EngineError> {
        self.queries.list()
    }

    pub(crate) fn cancel_query(&self, id: crate::query::QueryId) -> Result<(), EngineError> {
        self.queries.cancel(id)
    }

    pub(crate) fn seal_queries(&self) {
        self.queries.seal();
    }

    pub(crate) async fn queries_drained(&self) {
        self.queries.drained().await;
    }

    pub(super) async fn execute_query(
        &self,
        definition: Arc<TableDef>,
        metrics: Arc<QueryMetrics>,
        request: crate::query::QueryRequest,
        drop_started: watch::Receiver<String>,
        capture: impl Fn(Visibility) -> Result<QuerySnapshot, EngineError> + Send + Sync + 'static,
    ) -> Result<crate::query::QueryCursor, EngineError> {
        self.queries
            .query(definition, metrics, request, drop_started, capture)
            .await
    }

    pub(super) fn stop_table_queries(&self, identity: &LogIdentity, error: &EngineError) {
        self.queries.stop_table(identity, error);
    }

    pub(super) async fn lookup_mutation_rows(
        &self,
        snapshot: QuerySnapshot,
        keys: Vec<crate::index::EncodedKey>,
        fetch_rows: bool,
    ) -> Result<crate::query::MutationRows, EngineError> {
        self.queries.mutation_rows(snapshot, keys, fetch_rows).await
    }
}
pub(super) fn check_available(table: &Table, gate: &Gate) -> Result<(), EngineError> {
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
        .publication_failure()
    {
        return Err(error);
    }
    Ok(())
}
pub(super) fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "write",
        reason: "service requires recovery".into(),
    }
}
pub(super) fn wal_rejected(e: WalError) -> EngineError {
    match e {
        WalError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "WAL preparation/dispatch",
        },
        WalError::Closed => EngineError::Closed,
        WalError::InvalidInput { reason } => input::invalid(reason),
        e => EngineError::ComponentFailed {
            component: "WAL",
            reason: e.to_string(),
        },
    }
}
#[must_use]
pub(super) struct Accepted {
    pub(super) table: Arc<Table>,
    pub(super) operation: OnceLock<OperationId>,
    pub(super) completion: watch::Sender<Option<Result<CommitResult, EngineError>>>,
    pub(super) lease: Mutex<Lease>,
    pub(super) bytes: AtomicU64,
    pub(super) q_workspace: AtomicU64,
    pub(super) accepted: Instant,
    pub(super) wal_started: Arc<AtomicBool>,
}
impl Accepted {
    pub(super) fn operation(&self) -> &OperationId {
        // Only the admission owner can dispatch work, after installing the ID.
        self.operation
            .get()
            .expect("Accepted ID initialized before dispatch")
    }

    pub(super) fn tighten(&self, bytes: u64) -> Result<(), EngineError> {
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

    pub(super) fn finish(&self, result: Result<CommitResult, EngineError>) {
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
            drop(mem::replace(lease, empty));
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
