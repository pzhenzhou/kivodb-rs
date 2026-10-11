//! Owned bounded CPU work followed by one FIFO turn among ready histories.
//! A history has at most one accepted decided group. Its commit owner must also
//! wait for ingestion before deciding another group; this component supplies no I.
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use super::store::{EnteredAppend, PreparedAppend, PreparedGroup};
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
pub struct AppendTicket {
    wait: oneshot::Receiver<Result<MeasuredReceipt, ExecutionError>>,
}
impl AppendTicket {
    pub async fn wait(self) -> Result<MeasuredReceipt, ExecutionError> {
        self.wait.await.unwrap_or_else(|e| {
            Err(ExecutionError::WorkerFailed {
                phase: "owner",
                reason: e.to_string(),
            })
        })
    }
}
struct Admission {
    sender: Option<mpsc::Sender<Job>>,
    histories: HashSet<LogIdentity>,
    bytes: u64,
}
struct Control {
    gate: Mutex<Admission>,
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
}
struct Reservation {
    control: Arc<Control>,
    identity: LogIdentity,
    bytes: u64,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut gate = self.control.gate.lock().unwrap_or_else(|e| e.into_inner());
        gate.histories.remove(&self.identity);
        gate.bytes -= self.bytes;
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
        tokio::runtime::Handle::try_current().map_err(|e| super::codec::invalid(e.to_string()))?;
        // Validate before permanently claiming the store's single executor.
        let config = store.execution_config();
        let limits = WalExecutionLimits::derive(&config, write)
            .map_err(|e| super::codec::invalid(e.to_string()))?;
        store.claim_executor()?;
        let (sender, receiver) = mpsc::channel(limits.queued_groups);
        let control = Arc::new(Control {
            gate: Mutex::new(Admission {
                sender: Some(sender),
                histories: HashSet::new(),
                bytes: 0,
            }),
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
        };
        tokio::spawn(async move {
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
    pub fn submit(&self, group: AppendGroup) -> Result<AppendTicket, WalError> {
        let bytes = charge(&group, &self.config)?;
        self.enqueue(group.identity.clone(), Some(group), None, bytes)
    }

    pub(crate) fn submit_encoded(
        &self,
        records: Vec<super::EncodedPut>,
    ) -> Result<AppendTicket, WalError> {
        let encoded = super::prepared::group(records, &self.config)?;
        let bytes = self.config.max_group_bytes.saturating_mul(6);
        self.enqueue(encoded.identity.clone(), None, Some(encoded), bytes)
    }

    fn enqueue(
        &self,
        identity: LogIdentity,
        group: Option<AppendGroup>,
        encoded: Option<PreparedAppend>,
        bytes: u64,
    ) -> Result<AppendTicket, WalError> {
        let mut gate = self.control.gate.lock().map_err(|_| WalError::Failed)?;
        if gate.sender.is_none() {
            return Err(WalError::Closed);
        }
        if self.control.failed.load(Ordering::Acquire) {
            return Err(WalError::Failed);
        }
        if gate.histories.contains(&identity) {
            return Err(WalError::Conflict {
                reason: "history already has a decided group".into(),
            });
        }
        if gate.histories.len() >= self.limits.queued_groups {
            return Err(capacity(
                "executor groups",
                gate.histories.len() as u64 + 1,
                self.limits.queued_groups as u64,
            ));
        }
        let total = gate
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| super::codec::invalid("execution byte overflow"))?;
        if total > self.limits.buffer_bytes {
            return Err(capacity("executor bytes", total, self.limits.buffer_bytes));
        }
        let entered = self.store.admit_append()?;
        let (reply, wait) = oneshot::channel();
        gate.bytes = total;
        gate.histories.insert(identity.clone());
        let now = Instant::now();
        let job = Job {
            work: Arc::new(AcceptedWork {
                entered,
                reservation: Reservation {
                    control: self.control.clone(),
                    identity: identity.clone(),
                    bytes,
                },
            }),
            group,
            encoded,
            reply,
            accepted: now,
            ready: now,
            timings: AppendTimings::default(),
        };
        let sender = gate.sender.as_ref().expect("admission checked").clone();
        // Release the gate before a rejected send can drop its reservation.
        drop(gate);
        sender.try_send(job).map_err(|_| WalError::Closed)?;
        Ok(AppendTicket { wait })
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
        let work = job.work.clone();
        let (prepared, elapsed, queued) = tokio::task::spawn_blocking(move || {
            let _work = work;
            let _permit = permit;
            let queued = start.elapsed();
            let run = Instant::now();
            let result = PreparedGroup::new(input, &config);
            (result, run.elapsed(), queued)
        })
        .await
        .map_err(|e| ExecutionError::WorkerFailed {
            phase: "prepare",
            reason: e.to_string(),
        })?;
        let prepared = prepared.map_err(reject)?;
        job.timings.prepare = elapsed;
        job.timings.prepare_queue += queued;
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
        let work = job.work.clone();
        let (output, elapsed, queued) = tokio::task::spawn_blocking(move || {
            let _work = work;
            let _permit = permit;
            let queued = start.elapsed();
            let run = Instant::now();
            let result = prepared.finalize();
            (result, run.elapsed(), queued)
        })
        .await
        .map_err(|e| ExecutionError::WorkerFailed {
            phase: "finalize",
            reason: e.to_string(),
        })?;
        let output = output.map_err(reject)?;
        job.timings.finalize = elapsed;
        job.timings.finalize_queue += queued;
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
    mut receiver: mpsc::Receiver<Job>,
    config: WalConfig,
    limits: WalExecutionLimits,
) -> Result<(), Arc<WalError>> {
    let prepare = Arc::new(Semaphore::new(limits.prepare_workers));
    let finalize = Arc::new(Semaphore::new(limits.finalize_workers));
    let mut cpu = JoinSet::new();
    let mut physical = JoinSet::new();
    let mut ready = VecDeque::<Ready>::new();
    let mut receiving = true;
    let mut physical_turn = 0_u64;
    loop {
        if physical.is_empty()
            && let Some(next) = ready.pop_front()
        {
            let Ready { mut job, bytes } = next;
            match bytes {
                Err(error) => {
                    if matches!(error, ExecutionError::WorkerFailed { .. }) {
                        store.fail_executor();
                        control.failed.store(true, Ordering::Release);
                    }
                    finish(job, Err(error));
                }
                Ok(_) if control.failed.load(Ordering::Acquire) => {
                    finish(job, Err(reject(WalError::Failed)))
                }
                Ok(bytes) => {
                    physical_turn += 1;
                    job.timings.physical_turn = physical_turn;
                    let store = store.clone();
                    let control = control.clone();
                    job.timings.dispatch_queue = job.ready.elapsed();
                    physical.spawn(async move {
                        // The blocking job owns all lifetime/budget guards until actual return.
                        let reply_job = tokio::task::spawn_blocking(move || {
                            job.timings.dispatch_queue = job.ready.elapsed();
                            super::measure::reset();
                            let result = store.append_prepared(&job.work.entered, bytes);
                            let mut measured = super::measure::take();
                            measured.physical_turn = job.timings.physical_turn;
                            measured.prepare_queue = job.timings.prepare_queue;
                            measured.prepare = job.timings.prepare;
                            measured.finalize_queue = job.timings.finalize_queue;
                            measured.finalize = job.timings.finalize;
                            measured.dispatch_queue = job.timings.dispatch_queue;
                            let result = result
                                .map(|receipt| MeasuredReceipt {
                                    receipt,
                                    timings: measured,
                                })
                                .map_err(ExecutionError::from);
                            finish(job, result);
                        })
                        .await;
                        if reply_job.is_err() {
                            control.failed.store(true, Ordering::Release);
                        }
                    });
                }
            }
            continue;
        }
        if !receiving && cpu.is_empty() && physical.is_empty() && ready.is_empty() {
            break;
        }
        tokio::select! {
            command = receiver.recv(), if receiving => match command {
                Some(job) => { cpu.spawn(encode(job, prepare.clone(), finalize.clone(), config.clone())); }
                None => receiving = false,
            },
            result = cpu.join_next(), if !cpu.is_empty() => match result {
                Some(Ok(result)) => {
                    if let Err(error) = result.bytes {
                        if matches!(error, ExecutionError::WorkerFailed { .. }) {
                            store.fail_executor();
                            control.failed.store(true, Ordering::Release);
                        }
                        finish(result.job, Err(error));
                    } else {
                        control.finalized.fetch_add(1, Ordering::Release);
                        ready.push_back(result);
                    }
                },
                _ => { store.fail_executor(); control.failed.store(true, Ordering::Release); },
            },
            result = physical.join_next(), if !physical.is_empty() => {
                if matches!(result, Some(Err(_))) { control.failed.store(true, Ordering::Release); }
            }
        }
    }
    let result = tokio::task::spawn_blocking(move || store.close())
        .await
        .map_err(|_| Arc::new(WalError::Failed))?
        .map_err(Arc::new);
    if control.failed.load(Ordering::Acquire) {
        Err(Arc::new(WalError::Failed))
    } else {
        result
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
        group.identity.table_id.capacity() as u64 + group.identity.history_epoch.capacity() as u64,
    );
    bytes = bytes
        .saturating_add((group.records.capacity() * std::mem::size_of::<DecidedRecord>()) as u64);
    for record in &group.records {
        match &record.body {
            RecordBody::Data {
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
            RecordBody::Schema { definition } => {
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
