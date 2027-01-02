//! Shared core table/service state and request ownership.
use std::collections::BTreeMap;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use governor::clock;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};

use super::checkpoint_state::CheckpointState;
use super::compaction_state::{
    CommitLimits, Queue as CompactionQueue, State as CompactionState, Work as CompactionWork,
};
use super::lanes::{
    CheckpointHost, CheckpointLane, ExactCoordinator, GarbageState, Gate as GenericGate, IndexHost,
    IndexLane, IndexState, MaintenanceHost, MaintenanceLane, ServiceHealth,
};
use super::maintenance_state::{MaintenanceSample, MaintenanceState};
use super::runs::{self, RunPin, RunStore};
use super::{backlog, failed, input, operation_id};
#[cfg(test)]
use super::{checkpoint_tests, index_tests, publication_tests, tests};
use crate::admission::PutAdmission;
use crate::api::{CloseReport, CommitResult};
use crate::checkpoint::compaction::catalog::{Accounting, Catalog, FileChange, Generation};
use crate::common::config::KivoConfig;
use crate::common::identity::{CommitPoint, OperationId, TableHistory};
use crate::common::schema::TableDef;
use crate::domain::error::{EngineError, UnknownCause};
use crate::domain::record::RemapDemand;
use crate::format::zonemap::Snapshot;
use crate::gc;
use crate::index::base::{OperationSource, PkSnapshot};
use crate::query::{QueryMetrics, QueryService, QuerySnapshot, Visibility};
use crate::resources::volume::Volume;
use crate::resources::write_credit::{self, GrowthTier, WriteCreditWaiter};
use crate::resources::{Lease, Ledger, ReservedPool, Retained};
use crate::storage::analytics::{HistoryFormat, file_write};
use crate::visibility::ReadView;
use crate::wal::{AppendTimings, PutPayload, WalError, WalExecutor, WalStore};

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

/// Cumulative write-path stage counters for one table (microseconds for timings).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteTotals {
    pub put_groups: u64,
    pub put_requests: u64,
    pub mutation_requests: u64,
    pub put_prepare_queue_us: u64,
    pub put_prepare_cpu_us: u64,
    pub put_commit_queue_us: u64,
    pub commit_decide_us: u64,
    pub wal_append_us: u64,
    pub wal_sync_us: u64,
    pub wal_sync_calls: u64,
    pub mutation_queue_us: u64,
    pub mutation_prepare_us: u64,
    pub mutation_lookup_us: u64,
    pub mutation_merge_us: u64,
    pub mutation_relookups: u64,
    pub mutation_base_files: u64,
    pub mutation_base_rows: u64,
}

#[derive(Default)]
pub(in crate::write) struct WriteTotalsCounters {
    put_groups: AtomicU64,
    put_requests: AtomicU64,
    mutation_requests: AtomicU64,
    put_prepare_queue_us: AtomicU64,
    put_prepare_cpu_us: AtomicU64,
    put_commit_queue_us: AtomicU64,
    commit_decide_us: AtomicU64,
    wal_append_us: AtomicU64,
    wal_sync_us: AtomicU64,
    wal_sync_calls: AtomicU64,
    mutation_queue_us: AtomicU64,
    mutation_prepare_us: AtomicU64,
    mutation_lookup_us: AtomicU64,
    mutation_merge_us: AtomicU64,
    mutation_relookups: AtomicU64,
    mutation_base_files: AtomicU64,
    mutation_base_rows: AtomicU64,
}

fn duration_us(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

impl WriteTotalsCounters {
    pub(in crate::write) fn record_commit(
        &self,
        puts: &PutCommitSample,
        sample: &WriteSample,
        wal_append: Duration,
    ) {
        if puts.requests > 0 {
            self.put_groups.fetch_add(1, Ordering::Relaxed);
            self.put_requests
                .fetch_add(puts.requests as u64, Ordering::Relaxed);
            self.put_prepare_queue_us
                .fetch_add(duration_us(puts.preparation_queue), Ordering::Relaxed);
            self.put_prepare_cpu_us
                .fetch_add(duration_us(puts.preparation), Ordering::Relaxed);
            self.put_commit_queue_us
                .fetch_add(duration_us(puts.group_wait), Ordering::Relaxed);
        }
        self.commit_decide_us.fetch_add(
            duration_us(sample.finalize_queue.saturating_add(sample.finalization)),
            Ordering::Relaxed,
        );
        self.wal_append_us
            .fetch_add(duration_us(wal_append), Ordering::Relaxed);
        self.wal_sync_us
            .fetch_add(duration_us(sample.wal.sync), Ordering::Relaxed);
        self.wal_sync_calls
            .fetch_add(sample.wal.sync_calls, Ordering::Relaxed);
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::write) fn record_mutation(
        &self,
        queue: Duration,
        commit_loop: Duration,
        lookup: Duration,
        merge: Duration,
        relookups: u64,
        base_files: u64,
        base_rows: u64,
    ) {
        self.mutation_requests.fetch_add(1, Ordering::Relaxed);
        self.mutation_queue_us
            .fetch_add(duration_us(queue), Ordering::Relaxed);
        self.mutation_prepare_us
            .fetch_add(duration_us(commit_loop), Ordering::Relaxed);
        self.mutation_lookup_us
            .fetch_add(duration_us(lookup), Ordering::Relaxed);
        self.mutation_merge_us
            .fetch_add(duration_us(merge), Ordering::Relaxed);
        self.mutation_relookups
            .fetch_add(relookups, Ordering::Relaxed);
        self.mutation_base_files
            .fetch_add(base_files, Ordering::Relaxed);
        self.mutation_base_rows
            .fetch_add(base_rows, Ordering::Relaxed);
    }

    pub(in crate::write) fn snapshot(&self) -> WriteTotals {
        WriteTotals {
            put_groups: self.put_groups.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            mutation_requests: self.mutation_requests.load(Ordering::Relaxed),
            put_prepare_queue_us: self.put_prepare_queue_us.load(Ordering::Relaxed),
            put_prepare_cpu_us: self.put_prepare_cpu_us.load(Ordering::Relaxed),
            put_commit_queue_us: self.put_commit_queue_us.load(Ordering::Relaxed),
            commit_decide_us: self.commit_decide_us.load(Ordering::Relaxed),
            wal_append_us: self.wal_append_us.load(Ordering::Relaxed),
            wal_sync_us: self.wal_sync_us.load(Ordering::Relaxed),
            wal_sync_calls: self.wal_sync_calls.load(Ordering::Relaxed),
            mutation_queue_us: self.mutation_queue_us.load(Ordering::Relaxed),
            mutation_prepare_us: self.mutation_prepare_us.load(Ordering::Relaxed),
            mutation_lookup_us: self.mutation_lookup_us.load(Ordering::Relaxed),
            mutation_merge_us: self.mutation_merge_us.load(Ordering::Relaxed),
            mutation_relookups: self.mutation_relookups.load(Ordering::Relaxed),
            mutation_base_files: self.mutation_base_files.load(Ordering::Relaxed),
            mutation_base_rows: self.mutation_base_rows.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
pub(in crate::write) struct CheckpointTimings {
    pub(in crate::write) cut_endpoint_us: AtomicU64,
    pub(in crate::write) prepare_columns_us: AtomicU64,
    pub(in crate::write) sort_winners_us: AtomicU64,
    pub(in crate::write) data_encode_us: AtomicU64,
    pub(in crate::write) upload_files_us: AtomicU64,
    pub(in crate::write) freeze_us: AtomicU64,
    pub(in crate::write) compaction_queue_us: AtomicU64,
    pub(in crate::write) physical_remap_us: AtomicU64,
    pub(in crate::write) current_cas_us: AtomicU64,
    pub(in crate::write) local_switch_us: AtomicU64,
    pub(in crate::write) advancing_index_pause_count: AtomicU64,
    pub(in crate::write) advancing_index_pause_total_us: AtomicU64,
    pub(in crate::write) advancing_index_pause_max_us: AtomicU64,
    pub(in crate::write) catch_up_switch_races: AtomicU64,
    pub(in crate::write) priority_pool_pressure_count: AtomicU64,
    pub(in crate::write) priority_delta_revisions_total: AtomicU64,
    pub(in crate::write) priority_delta_revisions_max: AtomicU64,
    pub(in crate::write) priority_lookup_us: AtomicU64,
    pub(in crate::write) priority_rebind_us: AtomicU64,
    pub(in crate::write) priority_cpu_queue_us: AtomicU64,
    pub(in crate::write) priority_release_roots_us: AtomicU64,
    pub(in crate::write) overlay_rebase_us: AtomicU64,
    pub(in crate::write) exact_prepare_us: AtomicU64,
    pub(in crate::write) exact_shard_upload_us: AtomicU64,
    pub(in crate::write) exact_install_us: AtomicU64,
    pub(in crate::write) exact_shards_rewritten: AtomicU64,
    pub(in crate::write) exact_shard_max_upload_us: AtomicU64,
    pub(in crate::write) exact_shard_max_bytes: AtomicU64,
    pub(in crate::write) exact_shard_total_bytes: AtomicU64,
}

impl CheckpointTimings {
    pub(in crate::write) fn record_advancing_pause(&self, elapsed: Duration) {
        let us = duration_us(elapsed);
        self.advancing_index_pause_count
            .fetch_add(1, Ordering::Relaxed);
        self.advancing_index_pause_total_us
            .fetch_add(us, Ordering::Relaxed);
        self.advancing_index_pause_max_us
            .fetch_max(us, Ordering::Relaxed);
    }

    pub(in crate::write) fn record_priority(&self, delta: u64, pool_pressure: bool) {
        if pool_pressure {
            self.priority_pool_pressure_count
                .fetch_add(1, Ordering::Relaxed);
        }
        self.priority_delta_revisions_total
            .fetch_add(delta, Ordering::Relaxed);
        self.priority_delta_revisions_max
            .fetch_max(delta, Ordering::Relaxed);
    }

    pub(in crate::write) fn publication_times(&self) -> [u64; 3] {
        [
            &self.physical_remap_us,
            &self.current_cas_us,
            &self.local_switch_us,
        ]
        .map(|counter| counter.load(Ordering::Relaxed))
    }

    pub(in crate::write) fn apply(&self, sample: &mut super::checkpoint_state::CheckpointSample) {
        sample.cut_endpoint = Duration::from_micros(self.cut_endpoint_us.load(Ordering::Relaxed));
        sample.prepare_columns =
            Duration::from_micros(self.prepare_columns_us.load(Ordering::Relaxed));
        sample.sort_winners = Duration::from_micros(self.sort_winners_us.load(Ordering::Relaxed));
        sample.data_encode = Duration::from_micros(self.data_encode_us.load(Ordering::Relaxed));
        sample.upload_files = Duration::from_micros(self.upload_files_us.load(Ordering::Relaxed));
        sample.freeze = Duration::from_micros(self.freeze_us.load(Ordering::Relaxed));
        sample.compaction_queue =
            Duration::from_micros(self.compaction_queue_us.load(Ordering::Relaxed));
        sample.physical_remap =
            Duration::from_micros(self.physical_remap_us.load(Ordering::Relaxed));
        sample.current_cas = Duration::from_micros(self.current_cas_us.load(Ordering::Relaxed));
        sample.local_switch = Duration::from_micros(self.local_switch_us.load(Ordering::Relaxed));
        sample.advancing_index_pause_count =
            self.advancing_index_pause_count.load(Ordering::Relaxed);
        sample.advancing_index_pause_total_us =
            self.advancing_index_pause_total_us.load(Ordering::Relaxed);
        sample.advancing_index_pause_max_us =
            self.advancing_index_pause_max_us.load(Ordering::Relaxed);
        sample.catch_up_switch_races = self.catch_up_switch_races.load(Ordering::Relaxed);
        sample.priority_pool_pressure_count =
            self.priority_pool_pressure_count.load(Ordering::Relaxed);
        sample.priority_delta_revisions_total =
            self.priority_delta_revisions_total.load(Ordering::Relaxed);
        sample.priority_delta_revisions_max =
            self.priority_delta_revisions_max.load(Ordering::Relaxed);
        sample.priority_lookup_us = self.priority_lookup_us.load(Ordering::Relaxed);
        sample.priority_rebind_us = self.priority_rebind_us.load(Ordering::Relaxed);
        sample.priority_cpu_queue_us = self.priority_cpu_queue_us.load(Ordering::Relaxed);
        sample.priority_release_roots_us = self.priority_release_roots_us.load(Ordering::Relaxed);
        sample.overlay_rebase =
            Duration::from_micros(self.overlay_rebase_us.load(Ordering::Relaxed));
        sample.exact_prepare = Duration::from_micros(self.exact_prepare_us.load(Ordering::Relaxed));
        sample.exact_shard_upload =
            Duration::from_micros(self.exact_shard_upload_us.load(Ordering::Relaxed));
        sample.exact_install = Duration::from_micros(self.exact_install_us.load(Ordering::Relaxed));
        sample.exact_shards_rewritten = self.exact_shards_rewritten.load(Ordering::Relaxed);
        sample.exact_shard_max_upload =
            Duration::from_micros(self.exact_shard_max_upload_us.load(Ordering::Relaxed));
        sample.exact_shard_max_bytes = self.exact_shard_max_bytes.load(Ordering::Relaxed);
        sample.exact_shard_total_bytes = self.exact_shard_total_bytes.load(Ordering::Relaxed);
    }
}

#[cfg(not(test))]
pub(in crate::write) type WriteClock = clock::MonotonicClock;
#[cfg(test)]
pub(in crate::write) type WriteClock = clock::FakeRelativeClock;

pub(in crate::write) type Gate = GenericGate<Work>;

/// Shared service runtime context with no upward orchestration dependencies.
pub(crate) struct ServiceCore {
    pub(in crate::write) maintenance_volume: Option<Arc<Volume>>,
    pub(in crate::write) pressure: crate::resources::pressure::Pressure,
    pub(in crate::write) executors: crate::runtime::Executors,
    /// Query registration, memory and the read-runtime entry of all tables.
    pub(in crate::write) queries: Arc<QueryService>,
    pub(in crate::write) exact_maintenance: ExactCoordinator<Table>,
    pub(crate) exact_resources: Arc<crate::directory::bbtree::ExactResources>,
    pub(crate) exact_work: Arc<Semaphore>,
    /// Bounds index-side exact and uncovered PK lookups. Lookups read pinned,
    /// immutable directories and data files, so they do not wait for
    /// `exact_work`, which serializes directory construction and installation.
    pub(in crate::write) exact_lookups: Arc<Semaphore>,
    pub(in crate::write) operation_ids: Arc<dyn operation_id::OperationIds>,
    pub(in crate::write) config: KivoConfig,
    pub(in crate::write) admission: PutAdmission<WriteClock>,
    #[cfg(test)]
    pub(in crate::write) clock: WriteClock,
    pub(in crate::write) checkpoint_space: Arc<Semaphore>,
    pub(in crate::write) checkpoint_cpu: Arc<Semaphore>,
    pub(in crate::write) compaction_space: Arc<Semaphore>,
    pub(in crate::write) compaction_queue: Mutex<CompactionQueue<Table>>,
    pub(in crate::write) compaction_workspace: Arc<ReservedPool>,
    pub(in crate::write) protection: Arc<gc::Registry>,
    pub(crate) gc_client: Arc<crate::gc::Client>,
    pub(in crate::write) maintenance_cpu: Arc<Semaphore>,
    pub(in crate::write) observation_slots: Arc<Semaphore>,
    pub(crate) resources: Arc<Ledger>,
    pub(in crate::write) _completion: Lease,
    pub(in crate::write) q_workspace: Arc<ReservedPool>,
    /// Shared by analytics publications while they pause and rebase an index.
    pub(in crate::write) handoff_workspace: Arc<ReservedPool>,
    pub(in crate::write) checkpoint_workspace: Arc<ReservedPool>,
    /// Isolated workspace pool for background directory tree lookups and builds.
    pub(in crate::write) directory_workspace: Arc<ReservedPool>,
    pub(in crate::write) cpu: Arc<Semaphore>,
    pub(in crate::write) finalizers: Arc<Semaphore>,
    pub(in crate::write) health: Arc<ServiceHealth>,
    pub(in crate::write) index_lane: IndexLane<Table>,
    pub(in crate::write) checkpoint_lane: CheckpointLane<Table>,
    pub(in crate::write) maintenance_lane: MaintenanceLane<Table>,
    pub(in crate::write) store: Arc<WalStore>,
    pub(in crate::write) wal: WalExecutor,
}

pub(in crate::write) fn poisoned(table: &Table) -> EngineError {
    mark_service_failed(&table.service);
    failed()
}

pub(in crate::write) fn mark_service_failed(service: &ServiceCore) {
    service.health.mark_failed();
}

pub(in crate::write) async fn execute_query(
    service: &ServiceCore,
    definition: Arc<TableDef>,
    metrics: Arc<QueryMetrics>,
    request: crate::query::QueryRequest,
    drop_started: watch::Receiver<String>,
    capture: impl Fn(Visibility) -> Result<QuerySnapshot, EngineError> + Send + Sync + 'static,
) -> Result<crate::query::QueryCursor, EngineError> {
    service
        .queries
        .query(definition, metrics, request, drop_started, capture)
        .await
}

pub(in crate::write) fn stop_table_queries(
    service: &ServiceCore,
    identity: &TableHistory,
    error: &EngineError,
) {
    service.queries.stop_table(identity, error);
}

/// Put-only totals are separate from the public whole-group sample.
#[derive(Default)]
pub(in crate::write) struct PutCommitSample {
    pub(in crate::write) requests: usize,
    pub(in crate::write) preparation_queue: Duration,
    pub(in crate::write) preparation: Duration,
    pub(in crate::write) group_wait: Duration,
}

/// Deferred conflict checks are commit work, not queue residence.
pub(in crate::write) struct MutationTiming {
    ready: Instant,
    checks: Duration,
}

impl MutationTiming {
    pub(in crate::write) fn new(ready: Instant) -> Self {
        Self {
            ready,
            checks: Duration::ZERO,
        }
    }

    pub(in crate::write) fn record_checks(&mut self, elapsed: Duration) {
        self.checks += elapsed;
    }

    pub(in crate::write) fn queue_wait(&self, started: Instant) -> Duration {
        started
            .saturating_duration_since(self.ready)
            .saturating_sub(self.checks)
    }

    pub(in crate::write) fn residence(&self, elapsed: Duration) -> Duration {
        self.checks.saturating_add(elapsed)
    }
}

pub(in crate::write) enum Work {
    Put(Box<Prepared>),
    Mutation(Box<PrefetchedMutation>),
}

/// Partial mutation rows read at `observed` = I0 outside the commit owner.
pub(in crate::write) struct PrefetchedMutation {
    pub(in crate::write) accepted: Arc<Accepted>,
    pub(in crate::write) distinct: Arc<BTreeMap<crate::index::EncodedKey, usize>>,
    pub(in crate::write) digest: [u8; 32],
    pub(in crate::write) found: crate::query::MutationRows,
    pub(in crate::write) lookup_elapsed: Duration,
    pub(in crate::write) timing: MutationTiming,
}

pub(in crate::write) struct Prepared {
    pub(in crate::write) member_cells: usize,
    pub(in crate::write) accepted: Arc<Accepted>,
    pub(in crate::write) size_hint: u64,
    pub(in crate::write) payload: PutPayload,
    pub(in crate::write) ready: tokio::time::Instant,
    pub(in crate::write) sample: WriteSample,
}

pub(in crate::write) struct PublicationState {
    pub(in crate::write) runs: RunStore,
    pub(in crate::write) last_write: WriteSample,
    pub(in crate::write) index: IndexState,
}

pub(crate) struct Table {
    pub(in crate::write) gc_owner: Arc<file_write::Registry>,
    pub(in crate::write) garbage: Mutex<GarbageState>,
    pub(in crate::write) file_writers: Mutex<Vec<Arc<file_write::Registry>>>,
    // These owners admit work only through the checkpoint scheduler. Close seals
    // them after accepted checkpoint work has finished issuing artifact jobs.
    pub(in crate::write) checkpoint_writers: Mutex<Vec<Arc<file_write::Registry>>>,
    pub(in crate::write) definition: Arc<TableDef>,
    pub(in crate::write) history_format: Option<Arc<HistoryFormat>>,
    pub(in crate::write) backlog: Mutex<backlog::State>,
    pub(in crate::write) readers: Arc<AtomicUsize>,
    pub(in crate::write) drop_started: watch::Sender<String>,
    pub(in crate::write) query_metrics: Arc<QueryMetrics>,
    pub(in crate::write) service: Arc<ServiceCore>,
    pub(in crate::write) gate: Mutex<Gate>,
    pub(in crate::write) publication: Mutex<PublicationState>,
    #[cfg(test)]
    pub(in crate::write) analytics_full_rebases: AtomicU64,
    #[cfg(test)]
    pub(in crate::write) analytics_overlay_rows: AtomicU64,
    pub(in crate::write) checkpoint: Mutex<CheckpointState>,
    pub(in crate::write) compaction: Mutex<Arc<CompactionState>>,
    pub(in crate::write) checkpoint_idle: watch::Sender<bool>,
    /// Independently owned tasks must drain even if the round mutex is poisoned.
    pub(in crate::write) checkpoint_tasks: watch::Sender<usize>,
    pub(in crate::write) maintenance: Mutex<MaintenanceState>,
    pub(in crate::write) credit_pressure_generation: AtomicU64,
    pub(in crate::write) maintenance_scheduled: AtomicBool,
    pub(in crate::write) maintenance_idle: watch::Sender<bool>,
    pub(in crate::write) timer_done: watch::Sender<bool>,
    pub(in crate::write) index_scheduled: AtomicBool,
    pub(in crate::write) index_stopped: AtomicBool,
    pub(in crate::write) pk_source: Mutex<Arc<dyn PkSnapshot>>,
    pub(in crate::write) operation_source: Mutex<Option<Arc<dyn OperationSource>>>,
    pub(in crate::write) index_idle: watch::Sender<bool>,
    pub(in crate::write) index_changed: watch::Sender<u64>,
    pub(in crate::write) index_notifications: AtomicU64,
    pub(in crate::write) index_base_lookup_us: AtomicU64,
    pub(in crate::write) exact_work_wait_us: Arc<AtomicU64>,
    pub(in crate::write) write_totals: WriteTotalsCounters,
    pub(in crate::write) checkpoint_timings: CheckpointTimings,
    #[cfg(test)]
    pub(in crate::write) checkpoint_hooks: checkpoint_tests::Hooks,
    #[cfg(test)]
    pub(in crate::write) cleanup_hooks: checkpoint_tests::Hooks,
    #[cfg(test)]
    pub(in crate::write) publication_hooks: publication_tests::Hooks,
    #[cfg(test)]
    pub(in crate::write) index_hooks: index_tests::Hooks,
    pub(in crate::write) drained: Notify,
    pub(in crate::write) worker_done: watch::Sender<bool>,
    pub(in crate::write) close_done: watch::Sender<Option<CloseReport>>,
    pub(in crate::write) closing: AtomicBool,
    #[cfg(test)]
    pub(in crate::write) hooks: tests::Hooks,
}

impl IndexHost for Table {
    fn note_index_notification(&self) {
        self.index_notifications.fetch_add(1, Ordering::Relaxed);
    }

    fn try_claim_index(&self) -> bool {
        if self.index_stopped.load(Ordering::Acquire)
            || self.index_scheduled.swap(true, Ordering::AcqRel)
        {
            return false;
        }
        self.index_idle.send_replace(false);
        true
    }

    fn index_workers_limit(&self) -> usize {
        self.service.config.write.index_workers
    }

    fn spawn_index_worker(&self, fut: BoxFuture<'static, ()>) {
        self.service.executors.index.spawn(fut);
    }

    fn should_continue_indexing(&self) -> bool {
        let p = self.publication.lock().unwrap_or_else(|e| e.into_inner());
        !self.index_stopped.load(Ordering::Acquire)
            && p.index.failure.is_none()
            && p.index.pause.is_none()
            && p.index.view.indexed_csn < p.runs.committed_csn()
    }

    fn release_index(&self) {
        self.index_scheduled.store(false, Ordering::Release);
        self.index_idle.send_replace(true);
    }
}

#[must_use]
pub(in crate::write) struct CheckpointTask(watch::Sender<usize>);

impl Drop for CheckpointTask {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}

impl Table {
    /// Called before spawn under lane or gate admission, or by the close owner.
    pub(in crate::write) fn checkpoint_task(&self) -> CheckpointTask {
        self.checkpoint_tasks.send_modify(|count| *count += 1);
        CheckpointTask(self.checkpoint_tasks.clone())
    }

    pub(in crate::write) async fn drain_checkpoint_tasks(&self) {
        let mut tasks = self.checkpoint_tasks.subscribe();
        let _ = tasks.wait_for(|count| *count == 0).await;
    }
}

impl CheckpointHost for Table {
    fn is_stopped(&self) -> bool {
        self.index_stopped.load(Ordering::Acquire)
    }

    fn cancel_queued_checkpoint(&self) {
        match self.checkpoint.lock() {
            Ok(mut state) => state.cancel_queued(&self.checkpoint_idle),
            Err(_) => self.service.health.mark_failed(),
        }
    }

    fn checkpoint_workers_limit(&self) -> usize {
        self.service.config.checkpoint.workers
    }

    fn try_acquire_checkpoint_space(&self) -> Option<OwnedSemaphorePermit> {
        self.service
            .checkpoint_space
            .clone()
            .try_acquire_owned()
            .ok()
    }

    fn take_queued_checkpoint(&self) -> Option<crate::checkpoint::build::Input> {
        match self.checkpoint.lock() {
            Ok(mut state) => Some(state.take_queued_build(&self.checkpoint_idle)),
            Err(_) => {
                self.service.health.mark_failed();
                None
            }
        }
    }

    fn spawn_checkpoint_worker(&self, fut: BoxFuture<'static, ()>) {
        let task = self.checkpoint_task();
        self.service.executors.checkpoint.clone().spawn(async move {
            let _task = task;
            fut.await;
        });
    }
}

impl MaintenanceHost for Table {
    fn is_stopped(&self) -> bool {
        self.index_stopped.load(Ordering::Acquire)
    }

    fn try_claim_maintenance(&self) -> bool {
        if self.index_stopped.load(Ordering::Acquire)
            || self.maintenance_scheduled.swap(true, Ordering::AcqRel)
        {
            return false;
        }
        self.maintenance_idle.send_replace(false);
        self.maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enqueue_turn(Instant::now());
        true
    }

    fn maintenance_workers_limit(&self) -> usize {
        self.service.config.checkpoint.workers
    }

    fn spawn_maintenance_worker(&self, fut: BoxFuture<'static, ()>) {
        self.service.executors.checkpoint.spawn(fut);
    }

    fn begin_maintenance_turn(&self) {
        self.maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .begin_turn();
    }

    fn on_maintenance_turn_done(&self, panicked: bool) {
        if panicked {
            self.service.health.mark_failed();
        }
        // Barriers observe terminal maintenance failures through health.
        if self
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_failure()
            .is_some()
        {
            self.service.health.notify_change();
        }
    }

    fn release_maintenance(&self) {
        self.maintenance_scheduled.store(false, Ordering::Release);
        self.maintenance_idle.send_replace(true);
    }
}

#[must_use]
pub(in crate::write) struct Accepted {
    pub(in crate::write) _demand: crate::resources::pressure::Demand,
    pub(in crate::write) table: Arc<Table>,
    pub(in crate::write) operation: OnceLock<OperationId>,
    pub(in crate::write) completion: watch::Sender<Option<Result<CommitResult, EngineError>>>,
    pub(in crate::write) lease: Lease,
    pub(in crate::write) bytes: AtomicU64,
    pub(in crate::write) q_workspace: AtomicU64,
    pub(in crate::write) remap: RemapDemand,
    pub(in crate::write) accepted: Instant,
    pub(in crate::write) wal_started: Arc<AtomicBool>,
}

impl Accepted {
    pub(in crate::write) fn operation(&self) -> &OperationId {
        // Only the admission owner can dispatch work, after installing the ID.
        self.operation
            .get()
            .expect("Accepted ID initialized before dispatch")
    }

    pub(in crate::write) fn tighten(&self, bytes: u64) -> Result<(), EngineError> {
        let old = self.bytes.load(Ordering::Acquire);
        if bytes == old {
            return Ok(());
        }
        self.lease.resize("accepted bytes", bytes, "prepare")?;
        let mut gate = self.table.gate.lock().map_err(|_| {
            self.table.service.health.mark_failed();
            failed()
        })?;
        if bytes < old {
            gate.pending_bytes -= old - bytes;
        } else {
            let pending = gate.pending_bytes.saturating_add(bytes - old);
            let backlog = &self.table.service.config.backlog;
            if backlog.enabled && pending > backlog.pending_bytes {
                // Drop subtracts the original pending bytes and releases the resized lease.
                return Err(EngineError::Backlog {
                    reason: "prepare accepted headroom",
                });
            }
            gate.pending_bytes = pending;
        }
        self.bytes.store(bytes, Ordering::Release);
        Ok(())
    }

    pub(in crate::write) fn settle_retained(
        &self,
        raw: u64,
        state: u64,
        tier: GrowthTier,
        timeout: Duration,
    ) -> Result<Option<WriteCreditWaiter>, EngineError> {
        write_credit::resize_retained(&self.lease, raw, state, tier, timeout)
    }

    // Tickets can disappear before the worker ends. Only the completion owner
    // sees every terminal failure, including failures with no observer.
    #[track_caller]
    pub(in crate::write) fn fail(&self, path: &'static str, error: EngineError) {
        crate::common::log::failure(
            "kivodb::write",
            path,
            self.table.definition.identity(),
            self.operation.get().map_or("unassigned", |id| id.as_str()),
            &error,
        );
        self.finish(Err(error));
    }

    pub(in crate::write) fn finish(&self, result: Result<CommitResult, EngineError>) {
        self.completion.send_replace(Some(result));
    }
}

impl Drop for Accepted {
    fn drop(&mut self) {
        if self.completion.borrow().is_none() {
            self.table.service.health.mark_failed();
            let error = if self.wal_started.load(Ordering::Acquire) {
                EngineError::OutcomeUnknown {
                    identity: self.table.definition.identity().clone(),
                    operation: self.operation().clone(),
                    cause: UnknownCause::CompletionLost,
                }
            } else {
                failed()
            };
            self.fail("Accepted::drop", error);
        }
        // Drain is a release barrier, including the final accepted-work lease.
        let empty = Lease::from_reserved(self.table.service.resources.clone(), Vec::new());
        drop(mem::replace(&mut self.lease, empty));
        let mut gate = self.table.gate.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(operation) = self.operation.get() {
            gate.pending.remove(operation);
        }
        gate.accepted -= 1;
        gate.pending_remap = gate
            .pending_remap
            .checked_sub(self.remap)
            .expect("accepted remap demand");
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

pub(in crate::write) fn check_available(table: &Table, gate: &Gate) -> Result<(), EngineError> {
    gate.check_lifecycle()?;
    if !gate.active {
        return Err(EngineError::NotFound);
    }
    if table.service.health.is_failed() {
        return Err(failed());
    }
    if let Some(error) = &table
        .publication
        .lock()
        .map_err(|_| poisoned(table))?
        .index
        .failure
    {
        return Err(error.clone());
    }
    if let Some(error) = table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .publication_failure()
    {
        return Err(error);
    }
    Ok(())
}

pub(in crate::write) fn available(table: &Table) -> Result<(), EngineError> {
    let gate = table.gate.lock().map_err(|_| poisoned(table))?;
    check_available(table, &gate)
}

pub(in crate::write) fn wal_rejected(e: WalError) -> EngineError {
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

/// Accepted writes own their completion through Close. Capture under the
/// publication lock even when the foreground admission gate has sealed.
pub(in crate::write) fn pin_active_write(
    table: &Table,
    visibility: Visibility,
) -> Result<(Arc<ReadView>, Option<RunPin>), EngineError> {
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let mut view = (*p.index.view).clone();
    let committed = p.runs.committed_csn();
    let delta = match visibility {
        Visibility::Indexed => None,
        Visibility::RealTime if view.indexed_csn == committed => None,
        Visibility::RealTime => Some(p.runs.pin(
            table.definition.identity().clone(),
            view.indexed_csn,
            committed,
        )?),
    };
    let lease = Arc::new(runs::ReaderLease::new(table.readers.clone()));
    view.tail.reader = Some(lease.clone());
    view.reader = Some(lease.clone());
    let delta = delta.map(|mut delta| {
        delta.reader = Some(lease);
        delta
    });
    Ok((Arc::new(view), delta))
}

/// Fixed-size admission snapshot under the publication lock; no diagnostic enumeration.
pub(in crate::write) fn admission_sample(table: &Table) -> MaintenanceSample {
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    let m = table.maintenance.lock().unwrap_or_else(|e| e.into_inner());
    MaintenanceSample {
        uncheckpointed_bytes: p.runs.total_raw_bytes - p.index.checkpoint_raw_bytes,
        index_backlog_bytes: p.runs.total_raw_bytes - p.index.indexed_raw_bytes,
        result_bytes: p.runs.result_bytes,
        retained_view_bytes: m.retained_debt(),
        ..MaintenanceSample::default()
    }
}

/// Coalesce a full maintenance request through the captured I.
pub(in crate::write) fn request_maintenance(
    table: &Arc<Table>,
) -> Result<CommitPoint, EngineError> {
    available(table)?;
    let p = table.publication.lock().map_err(|_| poisoned(table))?;
    let point = CommitPoint {
        history: table.definition.identity().clone(),
        csn: p.runs.committed_csn(),
    };
    let mut m = table.maintenance.lock().map_err(|_| poisoned(table))?;
    m.request_drain(p.index.view.checkpoint_csn(), point.csn, Instant::now());
    drop(m);
    drop(p);
    if compaction_lock(table)?.enabled(&table.service.config.compaction) {
        compaction_update(table, |state| {
            state.wake_search();
            Ok(())
        })?;
    }
    table.service.maintenance_lane.request(table);
    Ok(point)
}

pub(in crate::write) fn exact_rewrite_requested(table: &Table) -> Result<bool, EngineError> {
    table
        .service
        .exact_maintenance
        .requested(table.definition.identity())
}

pub(in crate::write) fn index_metadata_requested(
    table: &Table,
    view: &ReadView,
) -> Result<bool, EngineError> {
    if exact_rewrite_requested(table)? {
        return Ok(true);
    }
    view.directories()
        .and_then(|snapshot| snapshot.files.as_ref())
        .map_or(Ok(false), |files| {
            files
                .has_uncovered_files()
                .map_err(crate::checkpoint::corrupt)
        })
}

pub(in crate::write) fn request_exact_rewrite(
    table: &Table,
    identity: &TableHistory,
) -> Result<(), EngineError> {
    let target = table.service.exact_maintenance.mark_requested(identity)?;
    request_maintenance(&target)?;
    Ok(())
}

/// The checkpoint scheduler has accepted this work. Close drains that owner;
/// it must not revoke its ability to protect newly constructed artifacts.
pub(in crate::write) fn new_output(
    table: &Table,
) -> Result<Arc<crate::protection::Output>, EngineError> {
    crate::protection::Output::open(&table.service.protection)
}

/// Private protocol nodes borrow pre-reserved maintenance capacity, so a full
/// Q retained budget cannot prevent checkpoint completion.
pub(in crate::write) fn reserve_checkpoint_nodes(
    table: &Table,
    limits: &crate::common::config::AnalyticsFormatLimits,
) -> Result<crate::storage::analytics::tree::NodeReservation, EngineError> {
    let node_bytes = crate::common::config::index_node_charge(limits.directory_page.decoded)
        .map_err(input::invalid)?;
    Ok(
        crate::storage::analytics::tree::NodeReservation::checkpoint(
            table.definition.identity().clone(),
            node_bytes,
            table.service.checkpoint_workspace.clone(),
        ),
    )
}

/// Capture immutable compaction policy state. Data-sized work runs after releasing the lock.
pub(crate) fn compaction_lock(table: &Table) -> Result<Arc<CompactionState>, EngineError> {
    table
        .compaction
        .lock()
        .map(|state| state.clone())
        .map_err(|_| {
            table.service.health.mark_failed();
            EngineError::ComponentFailed {
                component: "compaction",
                reason: "poisoned state".into(),
            }
        })
}

pub(in crate::write) fn compaction_update<T>(
    table: &Table,
    change: impl Fn(&mut CompactionState) -> Result<T, EngineError>,
) -> Result<T, EngineError> {
    loop {
        let previous = compaction_lock(table)?;
        let mut next = previous.as_ref().clone();
        // Changes may reserve quota, compare layouts, or retire retained descriptors.
        // All of these operations occur outside the publication critical section.
        let result = change(&mut next);
        let next = Arc::new(next);
        let old = {
            let mut current = table.compaction.lock().map_err(|_| {
                table.service.health.mark_failed();
                EngineError::ComponentFailed {
                    component: "compaction",
                    reason: "poisoned state".into(),
                }
            })?;
            if !Arc::ptr_eq(&current, &previous) {
                continue;
            }
            mem::replace(&mut *current, next)
        };
        drop(old);
        return result;
    }
}

pub(in crate::write) fn compaction_work(
    table: &Table,
) -> Result<Arc<Mutex<CompactionWork>>, EngineError> {
    Ok(compaction_lock(table)?.work_handle())
}

pub(in crate::write) fn compaction_accounting(
    table: &Table,
) -> Result<Arc<Accounting>, EngineError> {
    let limits = table
        .service
        .config
        .maintenance_limits()
        .map_err(input::invalid)?;
    Ok(Arc::new(Accounting {
        ledger: table.service.resources.clone(),
        limit: table
            .service
            .config
            .write
            .maintenance_bytes
            .saturating_sub(limits.total_workspace_bytes),
    }))
}

pub(in crate::write) fn reserve_compaction_workspace(
    table: &Table,
) -> Result<Retained, EngineError> {
    let config = &table.service.config.compaction;
    if !config.enabled {
        // Runtime activation has no startup pool. Charge the workspace to
        // the same remaining maintenance budget as catalog and retry state.
        return compaction_accounting(table)?
            .reserve(config.memory_bytes)
            .map(Retained::from_arc);
    }
    table
        .service
        .compaction_workspace
        .try_borrow(config.memory_bytes)
        .map(Retained::new)
}

pub(in crate::write) fn check_compaction_enabled(table: &Table) -> Result<(), EngineError> {
    if compaction_lock(table)?.enabled(&table.service.config.compaction) {
        Ok(())
    } else {
        Err(EngineError::Closed)
    }
}

pub(in crate::write) fn compaction_commit_limits(
    table: &Table,
) -> Result<CommitLimits, EngineError> {
    let config = &table.service.config.compaction;
    Ok(compaction_lock(table)?.commit_limits(config))
}

pub(in crate::write) fn prepare_compaction_catalog(
    table: &Table,
    parent: &crate::directory::DirectorySnapshot,
    generation: u64,
    files: &Arc<Snapshot>,
    changes: &[FileChange],
    known: impl Fn(&crate::format::page::FileKey, u64, u32) -> Option<bool>,
) -> Option<Result<Arc<Catalog>, EngineError>> {
    let previous = match compaction_lock(table) {
        Ok(state) => state.active_catalog(),
        Err(error) => return Some(Err(error)),
    };
    // The first cut has the complete file set. Seed the catalog here so that
    // locally produced bounds survive until the first selection. Never infer
    // completeness from a partial change set after recovery.
    let previous = match previous {
        Some(catalog) => catalog,
        None if parent.files.as_ref().is_none_or(|s| s.directory.is_empty()) => {
            let account = match compaction_accounting(table) {
                Ok(a) => a,
                Err(error) => return Some(Err(error)),
            };
            Arc::new(Catalog::empty(
                parent.identity.clone(),
                Generation(parent.generation),
                table.service.config.checkpoint.rows_per_file,
                Some(account),
            ))
        }
        None => return None,
    };
    if previous.generation != Generation(parent.generation) {
        return Some(Err(crate::checkpoint::corrupt("catalog parent mismatch")));
    }
    let settings = &table.service.config.compaction;
    let paged = || {
        let mut next = (*previous).clone();
        next.generation = Generation(generation);
        next.bind(files.clone(), !changes.is_empty());
        Some(Ok(Arc::new(next)))
    };
    if previous.paged() || files.directory.len() > Catalog::window_size(settings) {
        return paged();
    }
    match previous.apply(Generation(generation), changes, settings.catalog_bytes) {
        Ok(mut catalog) => {
            catalog.update_ordinals(&previous, changes, &table.definition, known);
            catalog.prepare_debt(settings);
            Some(Ok(Arc::new(catalog)))
        }
        Err(EngineError::ResourceExhausted {
            resource: "compaction catalog",
        }) if files.directory.len() > 1 => paged(),
        Err(error) => Some(Err(error)),
    }
}

pub(super) fn checkpoint_debt(table: &Table) -> Result<(u64, u64, u64, u64), EngineError> {
    let p = table.publication.lock().map_err(|_| failed())?;
    let c = p.index.view.checkpoint_csn();
    let i = p.runs.committed_csn();
    Ok((
        c,
        p.index.view.indexed_csn(),
        p.runs.prefix_bytes(i) - p.runs.prefix_bytes(c),
        p.runs.prefix_mutations(i) - p.runs.prefix_mutations(c),
    ))
}

pub(super) struct CheckpointPressure {
    pub(super) backlog: bool,
    pub(super) credit: bool,
}

pub(super) fn checkpoint_pressure(table: &Table) -> Result<CheckpointPressure, EngineError> {
    let selected = table.credit_pressure_generation.load(Ordering::Acquire);
    let credit = table
        .service
        .resources
        .credit_pressure(table.definition.identity(), selected);
    let backlog = table
        .backlog
        .lock()
        .map_err(|_| failed())?
        .needs_checkpoint(&table.service.config);
    Ok(CheckpointPressure { backlog, credit })
}
