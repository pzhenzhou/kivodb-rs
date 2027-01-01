//! Owned bounded CPU work and parallel physical turns across ready histories.
//! A history has at most one accepted decided group. Its commit owner must also
//! wait for ingestion before deciding another group; this component supplies no I.
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use super::prepared::{PreparedAppend, PreparedGroup};
use super::store::EnteredAppend;
use super::*;
use crate::common::config::{WalConfig, WalExecutionLimits, WriteConfig};

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error(transparent)]
    Append(#[from] AppendError),
    /// The supervisor failed the executor. This is not an ordinary append error.
    #[error("fatal WAL worker failure in {phase}: {reason}")]
    WorkerFailed { phase: &'static str, reason: String },
}
#[derive(Debug)]
pub struct MeasuredReceipt {
    pub receipt: DurableReceipt,
    pub timings: AppendTimings,
}
/// Dropping this observer cannot revoke accepted work or release its budgets.
pub struct PendingAppend {
    wait: oneshot::Receiver<Result<MeasuredReceipt, ExecutionError>>,
}
impl PendingAppend {
    pub async fn wait(self) -> Result<MeasuredReceipt, ExecutionError> {
        self.wait.await.unwrap_or_else(|e| {
            Err(ExecutionError::WorkerFailed {
                phase: "owner",
                reason: e.to_string(),
            })
        })
    }
}
/// An observer of accepted maintenance. Dropping it cannot revoke the command.
pub(crate) struct PendingWalMaintenance {
    wait: oneshot::Receiver<Result<PurgeReport, WalError>>,
}
impl PendingWalMaintenance {
    pub(crate) async fn wait(self) -> Result<PurgeReport, WalError> {
        self.wait.await.map_err(|_| WalError::Failed)?
    }
}
/// Only Busy is safe to reschedule without consuming an execution attempt.
pub(crate) enum MaintenanceAdmission {
    Busy,
    Rejected(WalError),
}
impl From<WalError> for MaintenanceAdmission {
    fn from(error: WalError) -> Self {
        Self::Rejected(error)
    }
}
struct Admission {
    sender: Option<mpsc::Sender<Command>>,
    histories: HashSet<TableHistory>,
    maintenance: HashSet<TableHistory>,
}
struct Control {
    gate: Mutex<Admission>,
    maintenance_changed: watch::Sender<u64>,
    capacity_changed: watch::Sender<u64>,
    // FIFO admission turn; it does not hold bytes or a physical worker.
    encoded_waiters: tokio::sync::Mutex<()>,
    #[cfg(test)]
    maintenance_busy: AtomicU64,
    failed: AtomicBool,
    prepared: AtomicU64,
    finalized: AtomicU64,
    done: watch::Sender<Option<Result<(), Arc<WalError>>>>,
}
#[derive(Clone)]
pub struct WalExecutor {
    control: Arc<Control>,
    store: Arc<WalStore>,
    config: WalConfig,
    limits: WalExecutionLimits,
    resources: Arc<crate::resources::Ledger>,
}
struct Reservation {
    control: Arc<Control>,
    identity: TableHistory,
    lease: Option<crate::resources::Lease>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut gate = self.control.gate.lock().unwrap_or_else(|e| e.into_inner());
        gate.histories.remove(&self.identity);
        drop(gate);
        drop(self.lease.take());
        self.control
            .capacity_changed
            .send_modify(|n| *n = n.wrapping_add(1));
    }
}
struct AcceptedWork {
    entered: EnteredAppend,
    reservation: Reservation,
}
struct Job {
    group: Option<AppendGroup>,
    encoded: Option<PreparedAppend>,
    work: Arc<AcceptedWork>,
    reply: oneshot::Sender<Result<MeasuredReceipt, ExecutionError>>,
    accepted: Instant,
    ready: Instant,
    timings: AppendTimings,
}
enum Command {
    Append(Box<Job>),
    Maintenance(MaintenanceJob),
}
enum Maintenance {
    Create(SchemaDefinition),
    Abandon(NewHistory),
    Reclaim(ReclaimBoundary),
    Retire,
}
struct MaintenanceJob {
    identity: TableHistory,
    operation: Maintenance,
    control: Arc<Control>,
    reply: Option<oneshot::Sender<Result<PurgeReport, WalError>>>,
}
impl Drop for MaintenanceJob {
    fn drop(&mut self) {
        self.control
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .maintenance
            .remove(&self.identity);
        self.control
            .maintenance_changed
            .send_modify(|n| *n = n.wrapping_add(1));
    }
}
struct Ready {
    job: Job,
    bytes: Result<PreparedAppend, ExecutionError>,
}
fn reject(error: WalError) -> ExecutionError {
    AppendError::Rejected {
        source: Box::new(error),
    }
    .into()
}
/// Encoded Engine groups already own their envelope allocation. Reserve five
/// further copies for backend framing, LogBatch encoding and write buffers.
/// Per-entry and identity metadata have separate bounds. This preserves the
/// former six-copy model while charging actual group length rather than a cap.
fn encoded_wal_bytes(bytes: u64, records: usize, identity_bytes: u64) -> u64 {
    bytes
        .saturating_mul(5)
        .saturating_add((records as u64).saturating_mul(256))
        .saturating_add(identity_bytes.saturating_mul(4))
        .saturating_add(4096)
}

fn capacity(resource: &'static str, requested: u64, limit: u64) -> WalError {
    WalError::ResourceExhausted {
        resource,
        requested,
        limit,
    }
}

impl WalExecutor {
    /// Construct once on a running Tokio runtime, after startup recovery. This
    /// executor owns explicit WAL close. Do not bypass its runtime write queue.
    pub fn new(store: Arc<WalStore>, write: &WriteConfig) -> Result<Self, WalError> {
        let executor = tokio::runtime::Handle::try_current()
            .map_err(|e| super::codec::invalid(e.to_string()))?;
        Self::with_resources(
            store,
            write,
            Arc::new(crate::resources::Ledger::default()),
            executor,
        )
    }

    pub(crate) fn with_resources(
        store: Arc<WalStore>,
        write: &WriteConfig,
        resources: Arc<crate::resources::Ledger>,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, WalError> {
        // Validate before permanently claiming the store's single executor.
        let config = store.execution_config();
        let limits = WalExecutionLimits::derive(&config, write)
            .map_err(|e| super::codec::invalid(e.to_string()))?;
        store.claim_executor()?;
        let (sender, receiver) = mpsc::channel(limits.queued_groups.saturating_mul(2));
        let control = Arc::new(Control {
            gate: Mutex::new(Admission {
                sender: Some(sender),
                histories: HashSet::new(),
                maintenance: HashSet::new(),
            }),
            maintenance_changed: watch::channel(0).0,
            capacity_changed: watch::channel(0).0,
            encoded_waiters: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            maintenance_busy: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            prepared: AtomicU64::new(0),
            finalized: AtomicU64::new(0),
            done: watch::channel(None).0,
        });
        let result = Self {
            control: control.clone(),
            store: store.clone(),
            config: config.clone(),
            limits: limits.clone(),
            resources,
        };
        executor.spawn(async move {
            let owner = tokio::spawn(run(
                store.clone(),
                control.clone(),
                receiver,
                config,
                limits,
            ));
            let result = match owner.await {
                Ok(result) => result,
                Err(_) => {
                    control.failed.store(true, Ordering::Release);
                    control
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .sender
                        .take();
                    store.fail_executor();
                    let _ = tokio::task::spawn_blocking(move || store.close()).await;
                    Err(Arc::new(WalError::Failed))
                }
            };
            control.done.send_replace(Some(result));
        });
        Ok(result)
    }

    /// Nonwaiting admission. A full budget or a second decided group for the
    /// same history is rejected before acceptance. No automatic logical retries.
    pub fn submit(&self, group: AppendGroup) -> Result<PendingAppend, WalError> {
        let bytes = charge(&group, &self.config)?;
        self.enqueue(
            group.identity.clone(),
            &mut Some(group),
            &mut None,
            bytes,
            &[],
        )
    }

    /// Engine owns all waiters through its bounded Accepted slots and bytes.
    /// FIFO admission keeps later small groups behind the current large group.
    pub(crate) async fn submit_encoded(
        &self,
        records: Vec<super::EncodedPut>,
        started: &[Arc<AtomicBool>],
    ) -> Result<PendingAppend, WalError> {
        let encoded = super::prepared::group(records, &self.config)?;
        let identity = encoded.identity.clone();
        let bytes = encoded_wal_bytes(
            encoded.encoded_bytes,
            encoded.entries.len(),
            (identity.table_id.len() + identity.history_id.len()) as u64,
        );
        if bytes > self.limits.buffer_bytes {
            return Err(capacity("executor bytes", bytes, self.limits.buffer_bytes));
        }
        let mut encoded = Some(encoded);
        let _turn = self.control.encoded_waiters.lock().await;
        let mut changed = self.control.capacity_changed.subscribe();
        loop {
            changed.borrow_and_update();
            match self.enqueue(identity.clone(), &mut None, &mut encoded, bytes, started) {
                Ok(observer) => return Ok(observer),
                Err(WalError::ResourceExhausted {
                    resource: "WAL bytes" | "WAL groups",
                    ..
                }) => {
                    changed.changed().await.map_err(|_| WalError::Closed)?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn enqueue(
        &self,
        identity: TableHistory,
        group: &mut Option<AppendGroup>,
        encoded: &mut Option<PreparedAppend>,
        bytes: u64,
        started: &[Arc<AtomicBool>],
    ) -> Result<PendingAppend, WalError> {
        let mut resources = self.resources.lock();
        let mut gate = self.control.gate.lock().map_err(|_| WalError::Failed)?;
        if gate.sender.is_none() {
            return Err(WalError::Closed);
        }
        if self.control.failed.load(Ordering::Acquire) || self.store.is_failed() {
            return Err(WalError::Failed);
        }
        if gate.histories.contains(&identity) {
            return Err(WalError::Conflict {
                reason: "history already has a decided group".into(),
            });
        }
        let lease = self
            .resources
            .reserve(
                &mut resources,
                vec![
                    crate::resources::Claim::global(
                        "WAL groups",
                        1,
                        self.limits.queued_groups as u64,
                    ),
                    crate::resources::Claim::global("WAL bytes", bytes, self.limits.buffer_bytes),
                ],
                "WAL admission",
            )
            .map_err(|error| match error {
                crate::domain::error::EngineError::ReservationRejected(rejected) => {
                    capacity(rejected.dimension, rejected.required, rejected.limit)
                }
                _ => WalError::Failed,
            })?;
        gate.histories.insert(identity.clone());
        let sender = gate.sender.as_ref().expect("admission checked").clone();
        let reservation = Reservation {
            control: self.control.clone(),
            identity: identity.clone(),
            lease: Some(lease),
        };
        // Store admission can fail. Its rollback must run outside both locks.
        drop(gate);
        drop(resources);
        let entered = self.store.admit_append(&identity)?;
        let (reply, wait) = oneshot::channel();
        let now = Instant::now();
        let job = Job {
            work: Arc::new(AcceptedWork {
                entered,
                reservation,
            }),
            group: group.take(),
            encoded: encoded.take(),
            reply,
            accepted: now,
            ready: now,
            timings: AppendTimings::default(),
        };
        // No await separates the outcome boundary from dispatch. The caller
        // still owns Accepted until the returned observer has completed.
        for flag in started {
            flag.store(true, Ordering::Release);
        }
        if sender.try_send(Command::Append(Box::new(job))).is_err() {
            for flag in started {
                flag.store(false, Ordering::Release);
            }
            return Err(WalError::Closed);
        }
        Ok(PendingAppend { wait })
    }

    #[cfg(test)]
    pub(crate) fn maintenance_busy_count(&self) -> u64 {
        self.control.maintenance_busy.load(Ordering::Acquire)
    }

    pub(crate) fn maintenance_changes(&self) -> watch::Receiver<u64> {
        self.control.maintenance_changed.subscribe()
    }

    pub(crate) async fn create_history(
        &self,
        identity: TableHistory,
        schema: SchemaDefinition,
    ) -> Result<NewHistory, WalError> {
        self.try_maintenance(identity.clone(), Maintenance::Create(schema.clone()))
            .map_err(|e| match e {
                MaintenanceAdmission::Busy => {
                    capacity("maintenance groups", 1, self.limits.queued_groups as u64)
                }
                MaintenanceAdmission::Rejected(e) => e,
            })?
            .wait()
            .await?;
        self.store.unpublished(identity, schema)
    }

    pub(crate) async fn abandon(&self, history: &NewHistory) -> Result<(), WalError> {
        let mut capacity = self.maintenance_changes();
        loop {
            match self.try_maintenance(
                history.identity.clone(),
                Maintenance::Abandon(history.clone()),
            ) {
                Ok(job) => return job.wait().await.map(|_| ()),
                Err(MaintenanceAdmission::Busy) => {
                    capacity.changed().await.map_err(|_| WalError::Closed)?;
                }
                Err(MaintenanceAdmission::Rejected(error)) => return Err(error),
            }
        }
    }

    pub(crate) fn try_reclaim(
        &self,
        boundary: ReclaimBoundary,
    ) -> Result<PendingWalMaintenance, MaintenanceAdmission> {
        self.try_maintenance(
            boundary.safe_through.history.clone(),
            Maintenance::Reclaim(boundary),
        )
    }

    pub(crate) fn try_retire(
        &self,
        identity: TableHistory,
    ) -> Result<PendingWalMaintenance, MaintenanceAdmission> {
        self.try_maintenance(identity, Maintenance::Retire)
    }

    #[cfg(test)]
    pub(crate) async fn reclaim_and_purge(
        &self,
        boundary: ReclaimBoundary,
    ) -> Result<PurgeReport, WalError> {
        self.try_reclaim(boundary)
            .map_err(|e| match e {
                MaintenanceAdmission::Busy => {
                    capacity("maintenance groups", 1, self.limits.queued_groups as u64)
                }
                MaintenanceAdmission::Rejected(e) => e,
            })?
            .wait()
            .await
    }

    #[cfg(test)]
    pub(crate) async fn retire_and_purge(&self, identity: TableHistory) -> Result<(), WalError> {
        self.try_retire(identity)
            .map_err(|e| match e {
                MaintenanceAdmission::Busy => {
                    capacity("maintenance groups", 1, self.limits.queued_groups as u64)
                }
                MaintenanceAdmission::Rejected(e) => e,
            })?
            .wait()
            .await
            .map(|_| ())
    }

    fn try_maintenance(
        &self,
        identity: TableHistory,
        operation: Maintenance,
    ) -> Result<PendingWalMaintenance, MaintenanceAdmission> {
        let wait = {
            let mut gate = self.control.gate.lock().map_err(|_| WalError::Failed)?;
            let sender = gate.sender.as_ref().ok_or(WalError::Closed)?.clone();
            if self.control.failed.load(Ordering::Acquire) || self.store.is_failed() {
                return Err(WalError::Failed.into());
            }
            if gate.maintenance.len() >= self.limits.queued_groups {
                #[cfg(test)]
                self.control
                    .maintenance_busy
                    .fetch_add(1, Ordering::Relaxed);
                return Err(MaintenanceAdmission::Busy);
            }
            if !gate.maintenance.insert(identity.clone()) {
                #[cfg(test)]
                self.control
                    .maintenance_busy
                    .fetch_add(1, Ordering::Relaxed);
                return Err(MaintenanceAdmission::Busy);
            }
            let (reply, wait) = oneshot::channel();
            let job = MaintenanceJob {
                identity,
                operation,
                control: self.control.clone(),
                reply: Some(reply),
            };
            drop(gate);
            sender
                .try_send(Command::Maintenance(job))
                .map_err(|e| match e {
                    mpsc::error::TrySendError::Full(_) => MaintenanceAdmission::Busy,
                    mpsc::error::TrySendError::Closed(_) => {
                        MaintenanceAdmission::Rejected(WalError::Failed)
                    }
                })?;
            wait
        };
        Ok(PendingWalMaintenance { wait })
    }

    /// Number of completed CPU phases; useful for progress and overlap evidence.
    pub fn completed_phases(&self) -> (u64, u64) {
        (
            self.control.prepared.load(Ordering::Acquire),
            self.control.finalized.load(Ordering::Acquire),
        )
    }

    /// Seal admission and join every CPU/physical task before closing storage.
    /// Cancellation of a close observer does not cancel the coordinator.
    pub async fn close(&self) -> Result<(), Arc<WalError>> {
        self.control
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sender
            .take();
        self.control
            .capacity_changed
            .send_modify(|n| *n = n.wrapping_add(1));
        let mut done = self.control.done.subscribe();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            done.changed()
                .await
                .map_err(|_| Arc::new(WalError::Failed))?;
        }
    }
}
async fn encode(
    mut job: Job,
    prepare: Arc<Semaphore>,
    finalize: Arc<Semaphore>,
    config: WalConfig,
) -> Ready {
    if let Some(encoded) = job.encoded.take() {
        job.ready = Instant::now();
        return Ready {
            job,
            bytes: Ok(encoded),
        };
    }
    let bytes = async {
        let permit = prepare
            .acquire_owned()
            .await
            .map_err(|_| reject(WalError::Closed))?;
        job.timings.prepare_queue = job.accepted.elapsed();
        let input = job.group.take().expect("accepted group");
        let start = Instant::now();
        let prepared = PreparedGroup::new(input, &config);
        job.timings.prepare = start.elapsed();
        drop(permit);
        let prepared = prepared.map_err(reject)?;
        job.work
            .reservation
            .control
            .prepared
            .fetch_add(1, Ordering::Release);
        let start = Instant::now();
        let permit = finalize
            .acquire_owned()
            .await
            .map_err(|_| reject(WalError::Closed))?;
        job.timings.finalize_queue = start.elapsed();
        let start = Instant::now();
        let output = prepared.finalize();
        job.timings.finalize = start.elapsed();
        drop(permit);
        let output = output.map_err(reject)?;
        Ok(output)
    }
    .await;
    job.ready = Instant::now();
    Ready { job, bytes }
}
fn finish(job: Job, result: Result<MeasuredReceipt, ExecutionError>) {
    let Job { reply, work, .. } = job;
    drop(work);
    let _ = reply.send(result);
}
async fn run(
    store: Arc<WalStore>,
    control: Arc<Control>,
    mut receiver: mpsc::Receiver<Command>,
    config: WalConfig,
    limits: WalExecutionLimits,
) -> Result<(), Arc<WalError>> {
    let prepare = Arc::new(Semaphore::new(limits.prepare_workers));
    let finalize = Arc::new(Semaphore::new(limits.finalize_workers));
    let mut cpu = JoinSet::new();
    let mut physical = JoinSet::new();
    let mut maintenance = JoinSet::new();
    let mut busy = HashSet::<TableHistory>::new();
    let mut ready = VecDeque::<Ready>::new();
    let mut pending = VecDeque::<MaintenanceJob>::new();
    let mut receiving = true;
    loop {
        // Reserve the maintenance lane before foreground dispatch. Busy histories
        // are skipped without consuming a worker or preventing other histories.
        if maintenance.is_empty()
            && let Some(index) = pending.iter().position(|j| {
                if busy.contains(&j.identity) {
                    return false;
                }
                // Closing a backend requires draining even an
                // accepted append that is still encoding and holds admission.
                !matches!(j.operation, Maintenance::Retire | Maintenance::Abandon(_))
                    || !control
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .histories
                        .contains(&j.identity)
            })
        {
            let mut job = pending.remove(index).expect("selected maintenance");
            busy.insert(job.identity.clone());
            let store = store.clone();
            let control = control.clone();
            maintenance.spawn(async move {
                let identity = job.identity.clone();
                let child = store.clone();
                let outcome = tokio::task::spawn_blocking(move || {
                    let result = (|| {
                        if child.is_failed() {
                            return Err(WalError::Failed);
                        }
                        match &job.operation {
                            Maintenance::Create(schema) => {
                                child.create_managed(job.identity.clone(), schema.clone())?;
                            }
                            Maintenance::Abandon(history) => {
                                child.abandon_managed(history)?;
                            }
                            Maintenance::Reclaim(boundary) => {
                                child.reclaim_managed(boundary.clone())?;
                                return child.purge_managed(&job.identity);
                            }
                            Maintenance::Retire => {
                                child.retire_managed(job.identity.clone())?;
                                return child.purge_managed(&job.identity);
                            }
                        }
                        Ok(PurgeReport {
                            observed_bytes_before: 0,
                            observed_bytes_after: 0,
                        })
                    })();
                    let reply = job.reply.take();
                    drop(job);
                    if let Some(reply) = reply {
                        let _ = reply.send(result);
                    }
                })
                .await;
                if outcome.is_err() {
                    store.fail_executor();
                    control.failed.store(true, Ordering::Release);
                }
                identity
            });
        }
        while physical.len() < limits.physical_workers {
            let Some(index) = ready
                .iter()
                .position(|r| !busy.contains(&r.job.work.reservation.identity))
            else {
                break;
            };
            let Ready { mut job, bytes } = ready.remove(index).expect("selected append");
            let bytes = match bytes {
                Err(error) => {
                    finish(job, Err(error));
                    continue;
                }
                Ok(_) if store.is_failed() || control.failed.load(Ordering::Acquire) => {
                    finish(job, Err(reject(WalError::Failed)));
                    continue;
                }
                Ok(bytes) => bytes,
            };
            let identity = job.work.reservation.identity.clone();
            busy.insert(identity.clone());
            let store = store.clone();
            let control = control.clone();
            physical.spawn(async move {
                let child = store.clone();
                let outcome = tokio::task::spawn_blocking(move || {
                    job.timings.dispatch_queue = job.ready.elapsed();
                    super::measure::reset();
                    let result = child.append_prepared(&job.work.entered, bytes);
                    let mut measured = super::measure::take();
                    measured.prepare_queue = job.timings.prepare_queue;
                    measured.prepare = job.timings.prepare;
                    measured.finalize_queue = job.timings.finalize_queue;
                    measured.finalize = job.timings.finalize;
                    measured.dispatch_queue = job.timings.dispatch_queue;
                    finish(
                        job,
                        result
                            .map(|receipt| MeasuredReceipt {
                                receipt,
                                timings: measured,
                            })
                            .map_err(ExecutionError::from),
                    );
                })
                .await;
                if outcome.is_err() {
                    store.fail_executor();
                    control.failed.store(true, Ordering::Release);
                }
                identity
            });
        }
        if !receiving
            && cpu.is_empty()
            && physical.is_empty()
            && maintenance.is_empty()
            && ready.is_empty()
            && pending.is_empty()
        {
            break;
        }
        tokio::select! {
            command = receiver.recv(), if receiving => match command {
                Some(Command::Append(job)) => { cpu.spawn(encode(*job, prepare.clone(), finalize.clone(), config.clone())); }
                Some(Command::Maintenance(job)) => pending.push_back(job),
                None => receiving = false,
            },
            result = cpu.join_next(), if !cpu.is_empty() => match result {
                Some(Ok(result)) => {
                    if let Err(error) = result.bytes {
                        if matches!(error, ExecutionError::WorkerFailed { .. }) { store.fail_executor(); control.failed.store(true, Ordering::Release); }
                        finish(result.job, Err(error));
                    } else { control.finalized.fetch_add(1, Ordering::Release); ready.push_back(result); }
                }
                _ => { store.fail_executor(); control.failed.store(true, Ordering::Release); }
            },
            result = physical.join_next(), if !physical.is_empty() => match result {
                Some(Ok(identity)) => { busy.remove(&identity); }
                _ => { store.fail_executor(); control.failed.store(true, Ordering::Release); }
            },
            result = maintenance.join_next(), if !maintenance.is_empty() => match result {
                Some(Ok(identity)) => { busy.remove(&identity); }
                _ => { store.fail_executor(); control.failed.store(true, Ordering::Release); }
            },
        }
    }
    let failed = control.failed.load(Ordering::Acquire);
    let closed = tokio::task::spawn_blocking(move || store.close())
        .await
        .map_err(|_| Arc::new(WalError::Failed))?
        .map_err(Arc::new);
    closed?;
    if failed {
        Err(Arc::new(WalError::Failed))
    } else {
        Ok(())
    }
}

fn charge(group: &AppendGroup, config: &WalConfig) -> Result<u64, WalError> {
    super::codec::identity(&group.identity)?;
    super::codec::limit(
        "group records",
        group.records.len() as u64,
        config.max_group_records as u64,
    )?;
    if group.records.is_empty() {
        return Err(super::codec::invalid("empty append group"));
    }
    // Reserve output/envelope plus backend framing at their configured ceiling.
    // Retained Arrow allocations and heap input are charged conservatively;
    // shared buffers can be counted twice. This is not a process RSS limit.
    let mut bytes = 0_u64;
    bytes = bytes.saturating_add(
        group.identity.table_id.capacity() as u64 + group.identity.history_id.capacity() as u64,
    );
    bytes = bytes
        .saturating_add((group.records.capacity() * std::mem::size_of::<CommitRecord>()) as u64);
    for record in &group.records {
        match &record.body {
            CommitBody::Data {
                operation_id,
                mutations,
                payload,
                ..
            } => {
                super::codec::limit(
                    "mutations",
                    mutations.len() as u64,
                    config.max_mutations as u64,
                )?;
                bytes = bytes.saturating_add(operation_id.capacity() as u64);
                bytes = bytes.saturating_add(
                    (mutations.capacity() * std::mem::size_of::<Mutation>()) as u64,
                );
                for mutation in mutations {
                    bytes = bytes.saturating_add(mutation.primary_key.capacity() as u64);
                }
                if let Some(batch) = payload {
                    bytes = bytes.saturating_add(batch.get_array_memory_size() as u64);
                    bytes = bytes.saturating_add(batch.schema_ref().fields().size() as u64);
                    for (key, value) in batch.schema_ref().metadata() {
                        bytes = bytes
                            .saturating_add(key.capacity() as u64 + value.capacity() as u64 + 64);
                    }
                }
            }
            CommitBody::Schema { definition } => {
                let mut pending = vec![&definition.definition];
                while let Some(value) = pending.pop() {
                    bytes = bytes.saturating_add(std::mem::size_of::<serde_json::Value>() as u64);
                    match value {
                        serde_json::Value::String(v) => {
                            bytes = bytes.saturating_add(v.capacity() as u64)
                        }
                        serde_json::Value::Array(v) => pending.extend(v),
                        serde_json::Value::Object(v) => {
                            for (k, v) in v {
                                bytes = bytes.saturating_add(k.capacity() as u64 + 64);
                                pending.push(v);
                            }
                        }
                        _ => {}
                    }
                    if bytes > config.max_buffer_bytes {
                        break;
                    }
                }
            }
        }
    }
    // Six group ceilings cover retained IPC, contiguous envelopes, framing
    // and bounded control metadata. Double input charge covers schema bindings.
    bytes = bytes
        .saturating_mul(2)
        .saturating_add(config.max_group_bytes.saturating_mul(6));
    super::codec::limit("executor bytes", bytes, config.max_buffer_bytes)?;
    Ok(bytes)
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod tests;
