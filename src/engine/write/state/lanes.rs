//! Per-lane schedulers, service health, gate, and leaf subsystem state.
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};

use super::retry::{Retry, RetrySample};
use super::runs::RunPin;
use crate::api::CommitResult;
use crate::common::identity::{CommitSeq, OperationId, TableHistory};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::record::RemapDemand;
use crate::gc::{GcReport, GraphSource};
use crate::index::IndexSnapshot;
use crate::object_store::MaintenanceObjects;
use crate::visibility::ReadView;

/// Service-wide terminal failure flag and change broadcast.
pub(in crate::write) struct ServiceHealth {
    failed: AtomicBool,
    changed: watch::Sender<u64>,
}

impl Default for ServiceHealth {
    fn default() -> Self {
        Self {
            failed: AtomicBool::new(false),
            changed: watch::channel(0).0,
        }
    }
}

impl ServiceHealth {
    pub(in crate::write) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(in crate::write) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(in crate::write) fn notify_change(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(in crate::write) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }
}

/// One monotone suffix allowance. Waiting submitters retain only a
/// receiver, so retiring the publication owner wakes all of them.
pub(in crate::write) struct PhysicalSuffix {
    pub pricing: crate::index::snapshot::remap::RemapPricing,
    pub remaining: std::sync::atomic::AtomicU64,
    pub retired: watch::Sender<()>,
}

/// Foreground admission and close gate, parameterized over the worker item type.
pub(in crate::write) struct Gate<W> {
    pub(in crate::write) active: bool,
    pub(in crate::write) closed: bool,
    pub(in crate::write) dropped: bool,
    pub(in crate::write) drop_pending: Option<String>,
    pub(in crate::write) sender: Option<mpsc::Sender<W>>,
    pub(in crate::write) pending:
        HashMap<OperationId, watch::Sender<Option<Result<CommitResult, EngineError>>>>,
    pub(in crate::write) accepted: usize,
    pub(in crate::write) pending_bytes: u64,
    pub(in crate::write) pending_remap: RemapDemand,
    /// The pending publication owns the strong reference until it is resolved.
    pub(in crate::write) suffix: Weak<PhysicalSuffix>,
}

impl<W> Gate<W> {
    pub(in crate::write) fn check_lifecycle(&self) -> Result<(), EngineError> {
        if self.dropped {
            return Err(EngineError::Dropped);
        }
        if let Some(operation) = &self.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        if self.closed {
            return Err(EngineError::Closed);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct IndexSample {
    /// Cumulative member map COW bytes charged at Q publication.
    pub member_map_bytes: u64,
    pub failure_epoch: u64,
    pub failed_interval: Option<(u64, u64)>,
    pub failure_phase: Option<&'static str>,
    pub retry: RetrySample,
    pub notifications: u64,
    pub publications: u64,
    pub stale_builds: u64,
    pub revisions: u64,
    pub mutations: u64,
    pub input_bytes: u64,
    pub cpu: Duration,
    pub dispatch: Duration,
    pub base_lookup: Duration,
    pub exact_work_wait: Duration,
    pub publication: Duration,
    pub max_microbatch: usize,
    pub last_microbatch: usize,
    pub soft_overruns: u64,
    pub backlog_bytes: u64,
    pub oldest_unindexed_age: Duration,
}

/// Zero-copy incremental checkpoint boundary captured at `batch_bytes` / `batch_rows`.
#[derive(Clone)]
pub(in crate::write) struct CheckpointAnchor {
    pub indexed_csn: CommitSeq,
}

#[derive(Clone, Copy)]
pub(in crate::write) enum PauseKind {
    AdvancingPriority,
    PhysicalRewrite,
    LegacySameC,
}

/// Fix Q for a local priority attempt or a same-C publication.
#[derive(Clone)]
pub(in crate::write) struct IndexPause {
    pub kind: PauseKind,
    pub started_at: Instant,
    pub id: String,
}
#[cfg(test)]
impl From<&str> for IndexPause {
    fn from(id: &str) -> Self {
        Self {
            kind: PauseKind::LegacySameC,
            started_at: Instant::now(),
            id: id.to_owned(),
        }
    }
}

pub(in crate::write) struct IndexState {
    pub indexed_raw_bytes: u64,
    pub checkpoint_raw_bytes: u64,
    pub view: Arc<ReadView>,
    pub anchor_epoch: u64,
    /// Target and row-only placement for an unpublished capacity retry.
    pub retry_cut: Option<(u64, bool)>,
    pub anchors: VecDeque<CheckpointAnchor>,
    pub anchor_raw_bytes: u64,
    pub anchor_rows: u64,
    pub pause: Option<IndexPause>,
    pub failure: Option<EngineError>,
    pub retry: Retry,
    pub sample: IndexSample,
}

impl IndexState {
    pub fn new(
        schema: Arc<TableDef>,
        tail: RunPin,
        history_format: Option<Arc<crate::storage::analytics::HistoryFormat>>,
    ) -> Self {
        let roots = Arc::new(IndexSnapshot::empty(&schema));
        Self {
            indexed_raw_bytes: 0,
            checkpoint_raw_bytes: 0,
            view: Arc::new(ReadView {
                protection: None,
                reader: None,
                directories: history_format.as_ref().map(|format| {
                    Arc::new(crate::directory::DirectorySnapshot {
                        identity: schema.identity().clone(),
                        manifest: None,
                        generation: 0,
                        checkpoint: 0,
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
                view_generation: 0,
                indexed_csn: 0,
                roots,
                tail,
            }),
            anchor_epoch: 0,
            retry_cut: None,
            anchors: VecDeque::new(),
            anchor_raw_bytes: 0,
            anchor_rows: 0,
            pause: None,
            failure: None,
            retry: Retry::default(),
            sample: IndexSample::default(),
        }
    }
}

#[derive(Clone)]
pub(in crate::write) struct GarbageReaders {
    pub(in crate::write) objects: Arc<dyn MaintenanceObjects>,
    pub(in crate::write) graph: Arc<dyn GraphSource>,
}

#[derive(Default)]
pub(in crate::write) struct GarbageState {
    pub(in crate::write) readers: Option<GarbageReaders>,
    pub(in crate::write) active: bool,
    pub(in crate::write) report: Option<GcReport>,
    pub(in crate::write) retry: Retry,
    pub(in crate::write) last: Option<Instant>,
}

struct ExactRegistryState<T> {
    tables: HashMap<TableHistory, Weak<T>>,
    requested: HashSet<TableHistory>,
}

impl<T> Default for ExactRegistryState<T> {
    fn default() -> Self {
        Self {
            tables: HashMap::new(),
            requested: HashSet::new(),
        }
    }
}

pub(in crate::write) struct ExactCoordinator<T>(Mutex<ExactRegistryState<T>>);

impl<T> Default for ExactCoordinator<T> {
    fn default() -> Self {
        Self(Mutex::new(ExactRegistryState::default()))
    }
}

impl<T> ExactCoordinator<T> {
    pub fn register(&self, identity: TableHistory, table: &Arc<T>) -> Result<(), EngineError> {
        let mut state = self.0.lock().map_err(|_| EngineError::ComponentFailed {
            component: "write",
            reason: "service requires recovery".into(),
        })?;
        state.tables.retain(|_, table| table.strong_count() != 0);
        state.tables.insert(identity, Arc::downgrade(table));
        Ok(())
    }

    pub fn requested(&self, identity: &TableHistory) -> Result<bool, EngineError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "write",
                reason: "service requires recovery".into(),
            })?
            .requested
            .contains(identity))
    }

    pub fn mark_requested(&self, identity: &TableHistory) -> Result<Arc<T>, EngineError> {
        let mut state = self.0.lock().map_err(|_| EngineError::ComponentFailed {
            component: "write",
            reason: "service requires recovery".into(),
        })?;
        let table = state
            .tables
            .get(identity)
            .and_then(Weak::upgrade)
            .ok_or(EngineError::Closed)?;
        state.requested.insert(identity.clone());
        Ok(table)
    }

    pub fn installed(&self, view: &ReadView) -> Result<(), EngineError> {
        let rewritten = view
            .directories()
            .and_then(|snapshot| snapshot.exact.as_ref())
            .is_some_and(|directory| {
                crate::directory::checkpoint::fully_rewritten(directory.as_ref())
            });
        if rewritten {
            self.0
                .lock()
                .map_err(|_| EngineError::ComponentFailed {
                    component: "write",
                    reason: "service requires recovery".into(),
                })?
                .requested
                .remove(view.identity());
        }
        Ok(())
    }
}

struct LaneQueue<T> {
    ready: VecDeque<Arc<T>>,
    workers: usize,
}

impl<T> Default for LaneQueue<T> {
    fn default() -> Self {
        Self {
            ready: VecDeque::new(),
            workers: 0,
        }
    }
}

pub(in crate::write) trait IndexHost: Send + Sync + 'static {
    fn note_index_notification(&self);
    fn try_claim_index(&self) -> bool;
    fn index_workers_limit(&self) -> usize;
    fn spawn_index_worker(&self, fut: BoxFuture<'static, ()>);
    fn should_continue_indexing(&self) -> bool;
    fn release_index(&self);
}

type TurnFn<T> = Arc<dyn Fn(Arc<T>) -> BoxFuture<'static, ()> + Send + Sync>;

type CheckpointFn<T> = Arc<
    dyn Fn(Arc<T>, crate::checkpoint::build::Input, OwnedSemaphorePermit) -> BoxFuture<'static, ()>
        + Send
        + Sync,
>;

struct IndexLaneInner<T> {
    queue: Mutex<LaneQueue<T>>,
    turn: TurnFn<T>,
}

/// Independent foreground Q-indexing lane scheduler.
pub(in crate::write) struct IndexLane<T>(Arc<IndexLaneInner<T>>);

impl<T: IndexHost> IndexLane<T> {
    pub(in crate::write) fn new(turn: TurnFn<T>) -> Self {
        Self(Arc::new(IndexLaneInner {
            queue: Mutex::new(LaneQueue::default()),
            turn,
        }))
    }

    #[cfg(test)]
    pub fn ready_len(&self) -> usize {
        self.0.queue.lock().unwrap().ready.len()
    }

    /// At most one slot per live history, including a running turn. The lifecycle
    /// holds a max_open_logs permit for each such history until its Close joins.
    pub fn request(&self, table: &Arc<T>) {
        table.note_index_notification();
        let mut queue = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        if !table.try_claim_index() {
            return;
        }
        queue.ready.push_back(table.clone());
        if queue.workers < table.index_workers_limit() {
            queue.workers += 1;
            let owner = self.0.clone();
            table.spawn_index_worker(Box::pin(async move {
                Self::run(owner).await;
            }));
        }
    }

    async fn run(owner: Arc<IndexLaneInner<T>>) {
        loop {
            let table = {
                let mut q = owner.queue.lock().unwrap_or_else(|e| e.into_inner());
                match q.ready.pop_front() {
                    Some(t) => t,
                    None => {
                        q.workers -= 1;
                        return;
                    }
                }
            };
            (owner.turn)(table.clone()).await;
            // Queue -> publication is the only scheduler lock order. I producers
            // notify after dropping publication. This closes the empty-queue race.
            let mut queue = owner.queue.lock().unwrap_or_else(|e| e.into_inner());
            if table.should_continue_indexing() {
                queue.ready.push_back(table.clone());
            } else {
                table.release_index();
            }
        }
    }
}

pub(in crate::write) trait CheckpointHost: Send + Sync + 'static {
    fn is_stopped(&self) -> bool;
    fn cancel_queued_checkpoint(&self);
    fn checkpoint_workers_limit(&self) -> usize;
    fn try_acquire_checkpoint_space(&self) -> Option<OwnedSemaphorePermit>;
    fn take_queued_checkpoint(&self) -> Option<crate::checkpoint::build::Input>;
    fn spawn_checkpoint_worker(&self, fut: BoxFuture<'static, ()>);
}

struct CheckpointLaneInner<T> {
    queue: Mutex<LaneQueue<T>>,
    turn: CheckpointFn<T>,
}

/// Independent checkpoint build lane scheduler.
pub(in crate::write) struct CheckpointLane<T>(Arc<CheckpointLaneInner<T>>);

impl<T: CheckpointHost> CheckpointLane<T> {
    pub(in crate::write) fn new(turn: CheckpointFn<T>) -> Self {
        Self(Arc::new(CheckpointLaneInner {
            queue: Mutex::new(LaneQueue::default()),
            turn,
        }))
    }

    pub(in crate::write) fn request(&self, table: &Arc<T>) {
        let mut queue = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        if table.is_stopped() {
            table.cancel_queued_checkpoint();
            return;
        }
        queue.ready.push_back(table.clone());
        drop(queue);
        Self::kick_inner(&self.0);
    }

    pub(in crate::write) fn kick(&self) {
        Self::kick_inner(&self.0);
    }

    fn kick_inner(owner: &Arc<CheckpointLaneInner<T>>) {
        let mut queue = owner.queue.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let Some(table) = queue.ready.front() else {
                return;
            };
            if queue.workers >= table.checkpoint_workers_limit() {
                return;
            }
            let Some(permit) = table.try_acquire_checkpoint_space() else {
                return;
            };
            let table = queue.ready.pop_front().expect("queue front");
            let Some(input) = table.take_queued_checkpoint() else {
                continue;
            };
            queue.workers += 1;
            let lane = owner.clone();
            let turn = owner.turn.clone();
            let host = table.clone();
            host.spawn_checkpoint_worker(Box::pin(async move {
                turn(table, input, permit).await;
                let mut q = lane.queue.lock().unwrap_or_else(|e| e.into_inner());
                q.workers -= 1;
                drop(q);
                Self::kick_inner(&lane);
            }));
        }
    }

    pub(in crate::write) fn stop(&self, table: &Arc<T>) {
        let mut q = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        q.ready.retain(|t| !Arc::ptr_eq(t, table));
        table.cancel_queued_checkpoint();
    }
}

pub(in crate::write) trait MaintenanceHost: Send + Sync + 'static {
    fn is_stopped(&self) -> bool;
    fn try_claim_maintenance(&self) -> bool;
    fn maintenance_workers_limit(&self) -> usize;
    fn spawn_maintenance_worker(&self, fut: BoxFuture<'static, ()>);
    fn begin_maintenance_turn(&self);
    fn on_maintenance_turn_done(&self, panicked: bool);
    fn release_maintenance(&self);
}

struct MaintenanceLaneInner<T> {
    queue: Mutex<LaneQueue<T>>,
    turn: TurnFn<T>,
}

/// Independent automatic maintenance turn lane scheduler.
pub(in crate::write) struct MaintenanceLane<T>(Arc<MaintenanceLaneInner<T>>);

impl<T: MaintenanceHost> MaintenanceLane<T> {
    pub(in crate::write) fn new(turn: TurnFn<T>) -> Self {
        Self(Arc::new(MaintenanceLaneInner {
            queue: Mutex::new(LaneQueue::default()),
            turn,
        }))
    }

    pub(in crate::write) fn request(&self, table: &Arc<T>) {
        let mut q = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        if !table.try_claim_maintenance() {
            return;
        }
        q.ready.push_back(table.clone());
        if q.workers < table.maintenance_workers_limit() {
            q.workers += 1;
            let owner = self.0.clone();
            table.spawn_maintenance_worker(Box::pin(async move {
                Self::run(owner).await;
            }));
        }
    }

    async fn run(owner: Arc<MaintenanceLaneInner<T>>) {
        loop {
            let table = {
                let mut q = owner.queue.lock().unwrap_or_else(|e| e.into_inner());
                match q.ready.pop_front() {
                    Some(t) => t,
                    None => {
                        q.workers -= 1;
                        return;
                    }
                }
            };
            table.begin_maintenance_turn();
            let lane = owner.clone();
            let turn = owner.turn.clone();
            tokio::spawn(async move {
                let mut panicked = false;
                if !table.is_stopped() {
                    let child = table.clone();
                    if tokio::spawn(async move { turn(child).await })
                        .await
                        .is_err()
                    {
                        panicked = true;
                    }
                }
                table.on_maintenance_turn_done(panicked);
                let _q = lane.queue.lock().unwrap_or_else(|e| e.into_inner());
                table.release_maintenance();
            });
        }
    }
}
