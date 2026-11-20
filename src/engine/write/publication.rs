//! One service-owned checkpoint publication. Retry windows retain the exact CAS
//! and prepared installation; neither observers nor transport own this protocol.
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, watch};

use super::checkpointing::Step;
use super::{ReadView, Table, WriteTable, checkpointing, compaction};
use crate::authority::{Current, Head};
use crate::checkpoint::compaction::catalog::Catalog;
use crate::common::identity::{LogIdentity, RevisionToken};
use crate::common::metrics;
use crate::domain::error::{EngineError, RemotePhase, RetryClass};
use crate::object_store::control::{self, ControlBounds, ControlError};
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion,
    ReadTarget, WriteCondition,
};
use crate::resources::WorkLimit;

type IoFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, ObjectError>> + Send + 'a>>;
/// Erased checkpoint consumer boundary. Composition supplies the concrete store.
trait Objects: Send + Sync {
    fn read(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, Object>;
    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity>;
}
impl<O: MetadataObjects> Objects for O {
    fn read(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, Object> {
        Box::pin(MetadataObjects::read(self, target, limit))
    }

    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity> {
        Box::pin(MetadataObjects::put(self, key, bytes, condition))
    }
}
/// Control-object bounds of checkpoint publication. Composition derives them
/// once from configuration; publication code never reads Catalog limits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RemoteBounds {
    pub control: ControlBounds,
    pub operation_timeout: std::time::Duration,
}
impl RemoteBounds {
    /// Deadline of one remote operation that starts now.
    pub fn deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.operation_timeout
    }

    /// The same bounds with one request per resolution round. The caller owns
    /// the retry loop and its shared allowance.
    pub fn single_attempt(&self) -> ControlBounds {
        ControlBounds {
            attempts: 1,
            ..self.control
        }
    }
}
pub(super) struct Remote {
    objects: Arc<dyn Objects>,
    pub(super) bounds: RemoteBounds,
}
impl MetadataObjects for Remote {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.objects.read(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.objects.put(key, bytes, condition).await
    }

    async fn close(&self) {} // Composition closes the shared adapter after all owners drain.
}
/// Bounded latest completed pre-CAS round; these objects are possible orphans.
#[derive(Clone, Debug)]
pub struct OrphanDiagnostic {
    pub identity: LogIdentity,
    pub publication_id: String,
    pub prefix: String,
    pub attempted_objects: usize,
    pub possible_bytes: u64,
    pub last_key: String,
    pub outcome_unknown: bool,
}
pub(super) struct Pending {
    pub id: String,
    original: Head,
    current: Current,
    bytes: ObjectBytes,
    prepared: Arc<ReadView>,
    catalog: Option<Result<Arc<Catalog>, EngineError>>,
    pause: String,
    fence: Mutex<Option<FenceAttempt>>,
}
#[derive(Clone)]
struct FenceAttempt {
    current: Current,
    bytes: ObjectBytes,
    version: ObjectVersion,
}
/// Dropping this observer cannot stop upload, resolution, or installation.
#[must_use]
#[derive(Clone)]
pub struct PublicationTicket {
    /// Identity of the publication. Tickets that join it report the same value.
    pub publication_id: String,
    completion: watch::Receiver<Option<Result<RevisionToken, EngineError>>>,
}
impl PublicationTicket {
    /// Wait for the publication result: the checkpoint revision or its error.
    /// Returns the component failure error when the owner ends without a result.
    pub async fn wait(mut self) -> Result<RevisionToken, EngineError> {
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
impl WriteTable {
    pub(crate) fn bind_remote<O: MetadataObjects>(
        &self,
        objects: Arc<O>,
        bounds: RemoteBounds,
        head: Head,
    ) {
        let mut checkpoint_state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        checkpoint_state.remote = Some(Arc::new(Remote { objects, bounds }));
        checkpoint_state.head = Some(head.clone());
        drop(checkpoint_state);
        let mut publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(directories) = &publication.index.view.directories {
            let mut view = (*publication.index.view).clone();
            let mut directories = (**directories).clone();
            directories.generation = head.current.generation;
            view.directories = Some(Arc::new(directories));
            view.epoch += 1;
            publication.index.view = Arc::new(view);
        }
    }

    /// Publish the already frozen LocalReady proposal. No new target is captured.
    /// This is explicit maintenance; it does not enable automatic checkpoints.
    pub fn publish_checkpoint(&self) -> Result<PublicationTicket, EngineError> {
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
        let mut checkpoint_state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        compaction::handoff(&self.inner, &mut checkpoint_state)?;
        if !self.inner.service.config.checkpoint.publish {
            return Err(EngineError::Unsupported {
                operation: "checkpoint publication disabled",
            });
        }
        if let Some(error) = &checkpoint_state.blocked {
            return Err(error.clone());
        }
        checkpoint_state.check_publishable()?;
        let remote = checkpoint_state
            .remote
            .clone()
            .ok_or(EngineError::Unsupported {
                operation: "unbound checkpoint objects",
            })?;
        let head = checkpoint_state.head.clone().ok_or_else(super::failed)?;
        let analytics = checkpoint_state.bundle().map(|b| b.proposal.clone());
        let id = checkpoint_state
            .bundle()
            .and_then(|b| b.report.publication.clone())
            .ok_or_else(super::failed)?;
        if checkpoint_state
            .round_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            let e = EngineError::MaintenanceDeadline { phase: "upload" };
            checkpoint_state.outcome.failure = Some(e.clone());
            return Err(e);
        }
        checkpoint_state.begin_publication(&self.inner)?;
        checkpoint_state.cas_may_have_started = false;
        checkpoint_state.attempts = 0;
        checkpoint_state.outcome.failure = None;
        checkpoint_state.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.clone(),
            completion: checkpoint_state.published.subscribe(),
        };
        let table = self.inner.clone();
        self.inner
            .service
            .scheduler
            .publication(self.inner.clone(), async move {
                start_analytics(
                    &table,
                    &remote,
                    head,
                    id,
                    analytics.ok_or_else(super::failed)?,
                )
                .await
            });
        Ok(ticket)
    }

    /// Start one bounded resolution window for the exact retained publication.
    pub fn resume_publication(
        &self,
        publication_id: &str,
    ) -> Result<PublicationTicket, EngineError> {
        self.resume(publication_id, false)
    }

    /// Resolve the retained proposal, then conditionally fence only its exact
    /// original parent. Automatic maintenance uses this same live-history owner.
    /// Concurrent calls join the active round and cannot reset its budget.
    /// A confirmed fence excludes delayed CAS attempts; it does not advance C.
    /// This is not general nonempty-base startup or permission to retry Put.
    pub fn recover_publication(
        &self,
        publication_id: &str,
    ) -> Result<PublicationTicket, EngineError> {
        self.resume(publication_id, true)
    }

    fn resume(&self, id: &str, fence: bool) -> Result<PublicationTicket, EngineError> {
        if self.inner.service.failed.load(Ordering::Acquire) {
            return Err(super::failed());
        }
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
        let mut checkpoint_state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let pending = checkpoint_state
            .pending
            .clone()
            .filter(|p| p.id == id)
            .ok_or_else(|| EngineError::Conflict {
                reason: "no exact pending publication".into(),
            })?;
        if checkpoint_state.active() {
            return Ok(PublicationTicket {
                publication_id: id.into(),
                completion: checkpoint_state.published.subscribe(),
            });
        }
        if let Some(e) = &checkpoint_state.blocked
            && !matches!(e, EngineError::PublicationUnknown { .. })
        {
            return Err(e.clone());
        }
        let remote = checkpoint_state.remote.clone().ok_or_else(super::failed)?;
        checkpoint_state.begin_resolution(&self.inner)?;
        checkpoint_state.attempts = 0;
        checkpoint_state.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.into(),
            completion: checkpoint_state.published.subscribe(),
        };
        let table = self.inner.clone();
        self.inner
            .service
            .scheduler
            .publication(self.inner.clone(), async move {
                if fence {
                    fenced(&table, &remote, pending).await
                } else {
                    resolve(
                        &table,
                        &remote,
                        pending,
                        true,
                        tokio::time::Instant::now()
                            + table.service.config.checkpoint.retry_round_timeout,
                        table.service.config.checkpoint.retry_attempts,
                    )
                    .await
                }
            });
        Ok(ticket)
    }
}
/// Record the step of the running publication task.
fn phase(table: &Table, step: Step) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_step(step);
}
fn error(e: impl Display) -> EngineError {
    EngineError::ComponentFailed {
        component: "checkpoint publication",
        reason: e.to_string(),
    }
}
fn unknown(table: &Table, id: &str) -> EngineError {
    EngineError::PublicationUnknown {
        identity: table.definition.identity().clone(),
        publication_id: id.into(),
    }
}
fn block(table: &Table, e: EngineError) {
    // Same gate as submission: no operation ID can be allocated after this block.
    let _gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .blocked = Some(e);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}
fn finish(table: &Arc<Table>, result: Result<RevisionToken, EngineError>) {
    let mut checkpoint_state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    let mut diagnostic = None;
    if result.is_err() && !checkpoint_state.cas_may_have_started {
        if let Some(mut orphan) = checkpoint_state.upload_diagnostic.take() {
            orphan.outcome_unknown = matches!(
                &result,
                Err(EngineError::RemotePublication {
                    source: ObjectError::OutcomeUnknown(_)
                        | ObjectError::Unclassified { writing: true, .. },
                    ..
                })
            );
            checkpoint_state.stats.orphan_rounds =
                checkpoint_state.stats.orphan_rounds.saturating_add(1);
            checkpoint_state.stats.possible_orphan_bytes = checkpoint_state
                .stats
                .possible_orphan_bytes
                .saturating_add(orphan.possible_bytes);
            diagnostic = Some((orphan.clone(), checkpoint_state.stats.last_orphan.is_some()));
            checkpoint_state.stats.last_orphan = Some(orphan);
        }
    } else {
        checkpoint_state.upload_diagnostic = None;
    }
    let pending = checkpoint_state.pending.is_some();
    let attempts = checkpoint_state.attempts as usize;
    let failure = result.as_ref().err().cloned();
    checkpoint_state.outcome.failure = if failure
        .as_ref()
        .is_some_and(|e| e.retry_class() == RetryClass::Lifecycle)
    {
        checkpoint_state
            .pending
            .as_ref()
            .map(|p| unknown(table, &p.id))
    } else {
        failure.clone()
    };
    // A failed compaction proposal is cleaned at once; the bundle decides
    // `compacting` before and after the round ends.
    let compaction_failure =
        if checkpoint_state.compacting() && !pending && checkpoint_state.blocked.is_none() {
            failure.clone()
        } else {
            None
        };
    let cleanup =
        checkpoint_state.end_publication(table, result.is_err(), compaction_failure.is_some());
    super::maintenance::publication_finished(table, pending, failure, attempts);
    let published = checkpoint_state.published.clone();
    drop(checkpoint_state);
    if let Some(error) = &compaction_failure
        && let Ok(policy) = compaction::lock(table)
        && let Some(candidate) = &policy.candidate
        && compaction::finished(table, candidate, Some(error)).is_err()
    {
        table.service.mark_failed();
    }
    published.send_replace(Some(result));
    if let Some(cleanup) = cleanup {
        let table = table.clone();
        table
            .service
            .executors
            .checkpoint
            .clone()
            .spawn(async move {
                let _ = checkpointing::finish_cleanup(&table, cleanup).await;
            });
    }
    if let Some((orphan, evicted)) = diagnostic {
        use std::io::Write;
        let logged = writeln!(std::io::stderr(), "checkpoint_orphan history={:?} publication={} prefix={} last_key={} objects={} possible_bytes={} unknown={}", orphan.identity, orphan.publication_id, orphan.prefix, orphan.last_key, orphan.attempted_objects, orphan.possible_bytes, orphan.outcome_unknown).is_ok();
        metrics::orphan_round(orphan.possible_bytes, evicted, logged);
    }
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}
async fn cpu(table: &Table) -> Result<OwnedSemaphorePermit, EngineError> {
    let queued = std::time::Instant::now();
    let permit = table
        .service
        .checkpoint_cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(error)?;
    let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    match s.step() {
        Some(Step::Upload) => s.stats.upload_cpu_queue += queued.elapsed(),
        Some(Step::PrepareInstall) => s.stats.prepare_install_cpu_queue += queued.elapsed(),
        _ => {}
    }
    Ok(permit)
}

/// One owner shares a deadline and retry allowance across the immutable objects.
#[allow(clippy::too_many_arguments)]
async fn upload(
    table: &Table,
    remote: &Remote,
    key: ObjectKey,
    bytes: ObjectBytes,
    bounds: &ControlBounds,
    deadline: tokio::time::Instant,
    remaining: &mut usize,
    phase: RemotePhase,
    publication: &str,
    work: Option<&WorkLimit>,
) -> Result<ObjectIdentity, EngineError> {
    if *remaining == 0 || tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "immutable upload",
        });
    }
    {
        let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(d) = &mut s.upload_diagnostic {
            d.attempted_objects += 1;
            d.possible_bytes = d.possible_bytes.saturating_add(bytes.len() as u64);
            d.last_key = key.as_str().into();
        }
    }
    let mut last = ControlError::OutcomeUnknown {
        key: key.as_str().into(),
    };
    while *remaining > 0 && tokio::time::Instant::now() < deadline {
        if let Some(work) = work {
            work.charge(bytes.len() as u64)?;
        }
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stats
            .upload_attempt_bytes += bytes.len() as u64;
        match control::immutable(remote, key.clone(), bytes.clone(), bounds, deadline).await {
            Ok(id) => return Ok(id),
            Err(e) => {
                table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .attempts += 1;
                *remaining -= 1;
                let retryable = matches!(
                    e,
                    ControlError::OutcomeUnknown { .. }
                        | ControlError::Object(ObjectError::Transient(_))
                );
                last = e;
                if !retryable {
                    break;
                }
            }
        }
    }
    let source = match remote_error(last) {
        EngineError::Object(source) => source,
        error => return Err(error),
    };
    Err(EngineError::RemotePublication {
        identity: Arc::new(table.definition.identity().clone()),
        publication_id: publication.into(),
        phase,
        key: key.as_str().into(),
        cas_may_have_started: table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cas_may_have_started,
        source,
    })
}

/// Freeze the analytics graph, then enter the same CURRENT/fence owner as the
/// legacy writer. A new base is never authoritative before `install` succeeds.
mod analytics;

use analytics::start_analytics;
use current::{fenced, resolve};
use install::install;
pub(super) use install::remote_error;

mod current;
mod install;
