//! Checkpoint lane of the shared maintenance scheduler. CPU and local ownership
//! have distinct lifetimes; LocalReady retains a temporary-space reservation.
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::{OwnedSemaphorePermit, watch};

use super::indexing::Scheduler;
use super::{Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
use crate::checkpoint::{self, LocalReady, Utilization};

#[derive(Clone, Debug)]
pub struct CheckpointSample {
    pub phase: CheckpointPhase,
    pub last_remote_error: Option<EngineError>,
    pub builds: u64,
    pub local_read_bytes: u64,
    pub cleaned_bytes: u64,
    pub upload_attempt_bytes: u64,
    pub build_queue: std::time::Duration,
    pub upload_cpu_queue: std::time::Duration,
    pub prepare_install_cpu_queue: std::time::Duration,
    pub publication_id: Option<String>,
    pub publication_age: Option<std::time::Duration>,
    pub attempts: u64,
    pub pause_age: Option<std::time::Duration>,
    pub target: Option<RevisionToken>,
    pub waiting_for_workspace: bool,
    pub utilization: Utilization,
    pub failure: Option<EngineError>,
    pub local_directory: Option<std::path::PathBuf>,
    pub cleanup_debt_bytes: u64,
    pub cleanup_failure: Option<EngineError>,
    pub manifest: Option<checkpoint::Manifest>,
}
/// Cancellation drops only observation. Build and cleanup remain service-owned.
#[derive(Clone)]
pub struct CheckpointTicket {
    completion: watch::Receiver<Option<Result<LocalReady, EngineError>>>,
}
impl CheckpointTicket {
    pub async fn wait(mut self) -> Result<LocalReady, EngineError> {
        loop {
            if let Some(result) = self.completion.borrow_and_update().clone() {
                return result;
            }
            self.completion
                .changed()
                .await
                .map_err(|_| super::failed())?;
        }
    }
}
pub(super) struct State {
    pub(super) last_remote_error: Option<EngineError>,
    pub(super) builds: u64,
    pub(super) local_read_bytes: u64,
    pub(super) cleaned_bytes: u64,
    pub(super) upload_attempt_bytes: u64,
    pub(super) round_deadline: Option<tokio::time::Instant>,
    pub(super) queued_at: Option<std::time::Instant>,
    pub(super) build_queue: std::time::Duration,
    pub(super) upload_cpu_queue: std::time::Duration,
    pub(super) prepare_install_cpu_queue: std::time::Duration,
    pub(super) used: bool,
    pub(super) upload_diagnostic: Option<super::publication::OrphanDiagnostic>,
    pub(super) last_orphan: Option<super::publication::OrphanDiagnostic>,
    pub(super) orphan_rounds: u64,
    pub(super) possible_orphan_bytes: u64,
    pub(super) cas_may_have_started: bool,
    pub(super) paused_at: Option<std::time::Instant>,
    pub(super) started: Option<std::time::Instant>,
    pub(super) attempts: u64,
    pub(super) remote: Option<Arc<super::publication::Remote>>,
    pub(super) head: Option<crate::authority::Head>,
    pub(super) pending: Option<Arc<super::publication::Pending>>,
    pub(super) blocked: Option<EngineError>,
    pub(super) published: watch::Sender<Option<Result<RevisionToken, EngineError>>>,
    pub(super) phase: CheckpointPhase,
    pub(super) input: Option<checkpoint::build::Input>,
    pub(super) compacting: bool,
    pub(super) compaction_readers: Option<crate::checkpoint::compaction::Readers>,
    pub(super) active: bool,
    pub(super) cleaning: bool,
    pub(super) target: Option<RevisionToken>,
    pub(super) completion: watch::Sender<Option<Result<LocalReady, EngineError>>>,
    pub(super) bundle: Option<checkpoint::Bundle>,
    pub(super) analytics_backend: Option<Arc<dyn checkpoint::analytics::Backend>>,
    pub(super) analytics_bundle: Option<checkpoint::analytics::Bundle>,
    pub(super) debt: Option<checkpoint::build::Directory>,
    pub(super) failure: Option<EngineError>,
    pub(super) cleanup_failure: Option<EngineError>,
    pub(super) utilization: Utilization,
}
impl Default for State {
    fn default() -> Self {
        Self {
            last_remote_error: None,
            builds: 0,
            local_read_bytes: 0,
            cleaned_bytes: 0,
            upload_attempt_bytes: 0,
            round_deadline: None,
            queued_at: None,
            build_queue: std::time::Duration::ZERO,
            upload_cpu_queue: std::time::Duration::ZERO,
            prepare_install_cpu_queue: std::time::Duration::ZERO,
            used: false,
            upload_diagnostic: None,
            last_orphan: None,
            orphan_rounds: 0,
            possible_orphan_bytes: 0,
            cas_may_have_started: false,
            started: None,
            paused_at: None,
            attempts: 0,
            remote: None,
            head: None,
            pending: None,
            blocked: None,
            published: watch::channel(None).0,
            phase: CheckpointPhase::Idle,
            input: None,
            compacting: false,
            compaction_readers: None,
            active: false,
            cleaning: false,
            target: None,
            completion: watch::channel(None).0,
            bundle: None,
            analytics_backend: None,
            analytics_bundle: None,
            debt: None,
            failure: None,
            cleanup_failure: None,
            utilization: Utilization::default(),
        }
    }
}
impl State {
    pub fn capacity_failure(&self) -> Option<EngineError> {
        self.blocked.clone().or_else(|| {
            self.failure
                .as_ref()
                .filter(|e| !self.compacting && matches!(e, EngineError::CheckpointCapacity { .. }))
                .cloned()
        })
    }

    pub fn phase(&self) -> CheckpointPhase {
        self.phase
    }

    pub fn failure(&self) -> Option<EngineError> {
        self.blocked
            .clone()
            .or_else(|| self.failure.clone())
            .or_else(|| self.cleanup_failure.clone())
    }
}
#[derive(Default)]
pub(super) struct Queue {
    ready: VecDeque<Arc<Table>>,
    workers: usize,
}
impl WriteTable {
    /// Capture T=Q once. Repeated requests coalesce through LocalReady. This
    /// method neither waits for I nor publishes remote checkpoint authority.
    pub fn request_checkpoint(&self) -> Result<CheckpointTicket, EngineError> {
        self.request_build(false)
    }

    /// Build a physical rewrite at fixed C. Publication uses the same owner as
    /// flush. Disabling compaction leaves logical visibility unchanged.
    pub fn request_compaction(&self) -> Result<CheckpointTicket, EngineError> {
        if self.check_compaction_enabled().is_err() {
            return Err(EngineError::Unsupported {
                operation: "compaction disabled",
            });
        }
        self.request_build(true)
    }

    fn request_build(&self, compacting: bool) -> Result<CheckpointTicket, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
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
        let input = {
            let p = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let view = if compacting {
                let mut view = (*p.2.view).clone();
                if view.history_format().is_none() || view.checkpoint() == 0 {
                    return Err(EngineError::Unsupported {
                        operation: "compaction requires analytics base",
                    });
                }
                view.queryable = view.checkpoint();
                view.tail = p.0.pin(
                    view.identity().clone(),
                    view.checkpoint(),
                    view.checkpoint(),
                )?;
                view.roots = Arc::new(crate::index::IndexSnapshot::empty(&self.inner.definition));
                Arc::new(view)
            } else {
                p.2.view.clone()
            };
            let records =
                p.0.pin(view.identity().clone(), view.checkpoint(), view.queryable())?;
            checkpoint::build::Input { view, records }
        };
        let view = &input.view;
        let mut state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(error) = state.capacity_failure() {
            return Err(error);
        }
        if compacting
            && state.phase == CheckpointPhase::Idle
            && let Some(error) = &state.failure
        {
            if !matches!(error, EngineError::Unsupported { .. })
                && !matches!(
                    error.retry_class(),
                    crate::api::RetryClass::Capacity | crate::api::RetryClass::Transient
                )
            {
                return Err(error.clone());
            }
            self.inner
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checkpoint_retry
                .success();
        }
        if state.debt.is_some() || state.cleaning {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup debt",
            });
        }
        if state.phase != CheckpointPhase::Idle {
            if compacting != state.compacting {
                return Err(EngineError::Conflict {
                    reason: "another maintenance proposal owns publication".into(),
                });
            }
            return Ok(CheckpointTicket {
                completion: state.completion.subscribe(),
            });
        }
        let target = RevisionToken {
            identity: view.identity().clone(),
            revision: view.queryable(),
        };
        if compacting {
            self.inner
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .last_compaction = std::time::Instant::now();
        }
        state.compacting = compacting;
        state.target = Some(target.clone());
        state.failure = None;
        state.utilization = Utilization::default();
        state.completion = watch::channel(None).0;
        let ticket = CheckpointTicket {
            completion: state.completion.subscribe(),
        };
        if !compacting && target.revision == view.checkpoint() {
            state.completion.send_replace(Some(Ok(LocalReady {
                compaction: None,
                target,
                publication: None,
                utilization: Utilization::default(),
            })));
            return Ok(ticket);
        }
        state.round_deadline = Some(
            tokio::time::Instant::now() + self.inner.service.config.checkpoint.retry_round_timeout,
        );
        state.queued_at = Some(std::time::Instant::now());
        state.phase = if compacting {
            CheckpointPhase::Checking
        } else {
            CheckpointPhase::Build
        };
        self.inner.checkpoint_idle.send_replace(false);
        if compacting {
            state.active = true;
            let table = self.inner.clone();
            tokio::spawn(async move {
                let owner = table.clone();
                if let Err(error) =
                    tokio::spawn(super::compaction::check_and_queue(owner, input)).await
                {
                    table.service.mark_failed();
                    super::compaction::complete_check(&table, Err(checkpoint::worker_error(error)));
                }
            });
        } else {
            state.input = Some(input);
        }
        drop(state);
        drop(gate);
        if !compacting {
            self.inner.service.scheduler.request_checkpoint(&self.inner);
        }
        Ok(ticket)
    }

    pub fn checkpoint_sample(&self) -> CheckpointSample {
        let state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        CheckpointSample {
            last_remote_error: state.last_remote_error.clone(),
            builds: state.builds,
            local_read_bytes: state.local_read_bytes,
            cleaned_bytes: state.cleaned_bytes,
            upload_attempt_bytes: state.upload_attempt_bytes,
            phase: state.phase,
            build_queue: state.build_queue,
            upload_cpu_queue: state.upload_cpu_queue,
            prepare_install_cpu_queue: state.prepare_install_cpu_queue,
            publication_id: state
                .bundle
                .as_ref()
                .map(|b| b.manifest.publication.clone())
                .or_else(|| {
                    state
                        .analytics_bundle
                        .as_ref()
                        .and_then(|b| b.report.publication.clone())
                }),
            publication_age: state.started.map(|s| s.elapsed()),
            pause_age: state.paused_at.map(|s| s.elapsed()),
            attempts: state.attempts,
            target: state.target.clone(),
            waiting_for_workspace: state.input.is_some() && !state.active,
            utilization: state.utilization.clone(),
            failure: state.failure(),
            local_directory: state
                .bundle
                .as_ref()
                .map(|b| b.directory.path.clone())
                .or_else(|| {
                    state
                        .analytics_bundle
                        .as_ref()
                        .map(|b| b.directory.path.clone())
                })
                .or_else(|| state.debt.as_ref().map(|d| d.path.clone())),
            manifest: state.bundle.as_ref().map(|b| b.manifest.clone()),
            cleanup_failure: state.cleanup_failure.clone(),
            cleanup_debt_bytes: state.debt.as_ref().map_or(0, |d| d.bytes),
        }
    }

    /// Discard only a completed local proposal. A failed cleanup keeps its
    /// reservation and visible debt. This never permits WAL reclamation.
    pub async fn discard_local_checkpoint(&self) -> Result<(), EngineError> {
        let mut idle = self.inner.checkpoint_idle.subscribe();
        let task = {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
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
            match begin_cleanup(&self.inner) {
                Ok(directory) => {
                    let owner = self.inner.clone();
                    Some(tokio::spawn(async move {
                        finish_cleanup(&owner, directory).await
                    }))
                }
                Err(EngineError::ResourceExhausted {
                    resource: "checkpoint cleanup in progress",
                }) => None,
                Err(e) => return Err(e),
            }
        };
        if let Some(task) = task {
            return task.await.map_err(checkpoint::worker_error)?;
        }
        loop {
            idle.borrow_and_update();
            {
                let s = self
                    .inner
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !s.cleaning {
                    return s.cleanup_failure.clone().map_or(Ok(()), Err);
                }
            }
            idle.changed().await.map_err(checkpoint::worker_error)?;
        }
    }
}
impl Scheduler {
    pub(super) fn request_checkpoint(self: &Arc<Self>, table: &Arc<Table>) {
        let mut queue = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        if table.index_stopped.load(Ordering::Acquire) {
            cancel_queued(table);
            return;
        }
        queue.ready.push_back(table.clone());
        drop(queue);
        self.kick_checkpoint();
    }

    fn kick_checkpoint(self: &Arc<Self>) {
        let mut queue = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let Some(table) = queue.ready.front() else {
                return;
            };
            if queue.workers >= table.service.config.checkpoint.workers {
                return;
            }
            let Ok(permit) = table.service.checkpoint_space.clone().try_acquire_owned() else {
                return;
            };
            let table = queue.ready.pop_front().expect("queue front");
            let input = {
                let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
                state.active = true;
                state.input.take().expect("queued input")
            };
            queue.workers += 1;
            let scheduler = self.clone();
            tokio::spawn(async move {
                turn(&table, input, permit).await;
                let mut q = scheduler
                    .checkpoints
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                q.workers -= 1;
                drop(q);
                scheduler.kick_checkpoint();
            });
        }
    }

    pub(super) fn stop_checkpoint(self: &Arc<Self>, table: &Arc<Table>) {
        let mut q = self.checkpoints.lock().unwrap_or_else(|e| e.into_inner());
        q.ready.retain(|t| !Arc::ptr_eq(t, table));
        cancel_queued(table);
    }
}
fn cancel_queued(table: &Table) {
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    if state.input.take().is_some() {
        state.phase = CheckpointPhase::Idle;
        state
            .completion
            .send_replace(Some(Err(EngineError::Closed)));
        table.checkpoint_idle.send_replace(true);
    }
}
pub(super) async fn turn(
    table: &Arc<Table>,
    input: checkpoint::build::Input,
    permit: OwnedSemaphorePermit,
) {
    let (compacting, readers) = {
        let state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        (state.compacting, state.compaction_readers.clone())
    };
    let mut config = table.service.config.checkpoint.clone();
    if compacting {
        config.memory_bytes = table.service.config.compaction.memory_bytes;
        config.temp_bytes = table.service.config.compaction.temp_bytes;
        config.max_files = table.service.config.compaction.max_output_files;
        config.rows_per_file = table.service.config.compaction.target_rows;
        config.max_object_bytes = table.service.config.compaction.target_bytes as usize;
    }
    #[cfg(test)]
    let hooks = table.clone();
    let cpu = table
        .service
        .checkpoint_cpu
        .clone()
        .acquire_owned()
        .await
        .expect("checkpoint CPU pool open");
    {
        let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.builds += 1;
        if let Some(queued) = state.queued_at.take() {
            state.build_queue += queued.elapsed();
        }
    }
    if input.view.history_format().is_some() {
        let backend = table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .analytics_backend
            .clone();
        let directory = checkpoint::build::Directory::reserved(
            std::path::PathBuf::from(&config.directory).join(crate::common::identity::fresh_id()),
            permit,
        );
        let built = if let Some(backend) = backend {
            if compacting {
                drop(cpu);
                backend.compact(input, directory, config, readers).await
            } else {
                drop(cpu);
                backend.build(input, directory, config).await
            }
        } else {
            drop(cpu);
            Err(checkpoint::build::Failure {
                error: EngineError::Unsupported {
                    operation: "analytics checkpoint dependencies",
                },
                debt: None,
                cleanup_failure: None,
                utilization: Utilization::default(),
            })
        };
        if compacting {
            let candidate = super::compaction::lock(table)
                .ok()
                .and_then(|state| state.candidate.clone());
            if let Some(candidate) = candidate {
                let error = built.as_ref().err().map(|failure| &failure.error);
                if super::compaction::finished(table, &candidate, error).is_err() {
                    table.service.mark_failed();
                }
            }
        }
        let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.active = false;
        match built {
            Ok(bundle) => {
                state.phase = CheckpointPhase::LocalReady;
                state.utilization = bundle.report.utilization.clone();
                state
                    .completion
                    .send_replace(Some(Ok(bundle.report.clone())));
                state.analytics_bundle = Some(bundle);
            }
            Err(failure)
                if compacting
                    && matches!(failure.error, EngineError::NotFound)
                    && failure.cleanup_failure.is_none() =>
            {
                state.phase = CheckpointPhase::Idle;
                state.compacting = false;
                state.failure = None;
                state.completion.send_replace(Some(Ok(LocalReady {
                    compaction: None,
                    target: state.target.clone().expect("accepted compaction target"),
                    publication: None,
                    utilization: Utilization::default(),
                })));
            }
            Err(failure) => {
                state.phase = CheckpointPhase::Idle;
                state.failure = Some(failure.error.clone());
                state.debt = failure.debt;
                state.cleanup_failure = failure.cleanup_failure;
                state.completion.send_replace(Some(Err(failure.error)));
            }
        }
        table.checkpoint_idle.send_replace(true);
        return;
    }
    let built = tokio::task::spawn_blocking(move || {
        let _cpu = cpu;
        #[cfg(test)]
        hooks.checkpoint_hooks.before_build();
        checkpoint::build(input, config, permit)
    })
    .await;
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    state.active = false;
    match built {
        Ok(Ok(bundle)) => {
            state.phase = CheckpointPhase::LocalReady;
            state.utilization = bundle.report.utilization.clone();
            state
                .completion
                .send_replace(Some(Ok(bundle.report.clone())));
            state.bundle = Some(bundle);
        }
        Ok(Err(failure)) => {
            state.phase = CheckpointPhase::Idle;
            state.utilization = failure.utilization;
            state.failure = Some(failure.error.clone());
            state.debt = failure.debt;
            state.cleanup_failure = failure.cleanup_failure;
            state.completion.send_replace(Some(Err(failure.error)));
        }
        Err(e) => {
            let error = checkpoint::worker_error(format!("checkpoint worker lost: {e}"));
            state.phase = CheckpointPhase::Idle;
            state.failure = Some(error.clone());
            state.completion.send_replace(Some(Err(error)));
            table.service.mark_failed();
        }
    }
    table.checkpoint_idle.send_replace(true);
}
pub(super) async fn cleanup(table: &Arc<Table>) -> Result<(), EngineError> {
    let directory = begin_cleanup(table)?;
    finish_cleanup(table, directory).await
}
struct Cleanup {
    directory: Option<checkpoint::build::Directory>,
    proposal: Option<Arc<dyn checkpoint::analytics::Proposal>>,
}
fn begin_cleanup(table: &Table) -> Result<Cleanup, EngineError> {
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(pending) = &state.pending {
        return Err(EngineError::PublicationUnknown {
            identity: table.definition.identity().clone(),
            publication_id: pending.id.clone(),
        });
    }
    if state.cleaning {
        return Err(EngineError::ResourceExhausted {
            resource: "checkpoint cleanup in progress",
        });
    }
    if state.active || state.input.is_some() {
        return Err(EngineError::ResourceExhausted {
            resource: "checkpoint work in progress",
        });
    }
    state.cleaning = true;
    table.checkpoint_idle.send_replace(false);
    let analytics = state.analytics_bundle.take();
    let (analytics_directory, proposal) =
        analytics.map_or((None, None), |b| (Some(b.directory), Some(b.proposal)));
    Ok(Cleanup {
        directory: state
            .bundle
            .take()
            .map(|b| b.directory)
            .or(analytics_directory)
            .or_else(|| state.debt.take()),
        proposal,
    })
}

async fn finish_cleanup(table: &Arc<Table>, cleanup: Cleanup) -> Result<(), EngineError> {
    let Cleanup {
        mut directory,
        proposal,
    } = cleanup;
    let cleanup_bytes = directory.as_ref().map_or(0, |d| d.bytes);
    let result = tokio::task::spawn_blocking(move || {
        drop(proposal);
        let outcome = directory.as_mut().map_or(Ok(()), |d| d.cleanup());
        (outcome, directory)
    })
    .await;
    let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    state.cleaning = false;
    let outcome = match result {
        Ok((outcome, directory)) => {
            if outcome.is_err() {
                state.debt = directory;
            }
            outcome
        }
        Err(e) => {
            table.service.mark_failed();
            Err(checkpoint::worker_error(e))
        }
    };
    state.cleanup_failure = outcome.as_ref().err().cloned();
    if outcome.is_ok() {
        state.cleaned_bytes = state.cleaned_bytes.saturating_add(cleanup_bytes);
        state.phase = CheckpointPhase::Idle;
        state.used = false;
        state.started = None;
        state.paused_at = None;
    }
    table.checkpoint_idle.send_replace(true);
    let compacting = state.compacting;
    drop(state);
    if compacting && outcome.is_ok() {
        super::compaction::settled(table)?;
    }
    table.service.scheduler.kick_checkpoint();
    outcome
}
