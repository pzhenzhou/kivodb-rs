//! One service-owned checkpoint publication. Retry windows retain the exact CAS
//! and prepared installation; neither observers nor transport own this protocol.
use std::fmt::Display;
use std::future::Future;
use std::mem;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task;

use super::{ReadView, Table, WriteTable, checkpointing, compaction};
use crate::api::{
    CheckpointPhase, EngineError, LogIdentity, RemotePhase, RetryClass, RevisionToken,
};
use crate::authority::{Current, Head};
use crate::catalog::persistence::{self as io, Limits};
use crate::catalog::{CatalogError, MetadataObjects};
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::{self, Manifest};
use crate::common;
use crate::common::metrics;
use crate::object_store::{
    Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion, ReadTarget,
    WriteCondition, digest,
};
use crate::resources::{Claim, Lease, WorkLimit};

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
pub(super) struct Remote {
    objects: Arc<dyn Objects>,
    pub(super) limits: Limits,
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
/// Remote envelope binds every descriptor to a fixed adapter identity.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RemoteManifest {
    format: u32,
    proposal: Manifest,
    objects: Vec<ObjectIdentity>,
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
        limits: Limits,
        head: Head,
    ) {
        let mut checkpoint_state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        checkpoint_state.remote = Some(Arc::new(Remote { objects, limits }));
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
        if checkpoint_state.active
            || checkpoint_state.pending.is_some()
            || checkpoint_state.cleaning
            || checkpoint_state.used
        {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint publication owner",
            });
        }
        if checkpoint_state.phase != CheckpointPhase::LocalReady {
            return Err(EngineError::InvalidInput {
                reason: "checkpoint is not LocalReady".into(),
            });
        }
        let remote = checkpoint_state
            .remote
            .clone()
            .ok_or(EngineError::Unsupported {
                operation: "unbound checkpoint objects",
            })?;
        let head = checkpoint_state.head.clone().ok_or_else(super::failed)?;
        let analytics = checkpoint_state
            .analytics_bundle
            .as_ref()
            .map(|b| b.proposal.clone());
        let legacy = checkpoint_state
            .bundle
            .as_ref()
            .map(|b| (b.manifest.clone(), b.directory.path.clone()));
        let id = checkpoint_state
            .analytics_bundle
            .as_ref()
            .and_then(|b| b.report.publication.clone())
            .or_else(|| legacy.as_ref().map(|(m, _)| m.publication.clone()))
            .ok_or_else(super::failed)?;
        if checkpoint_state
            .round_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            let e = EngineError::MaintenanceDeadline { phase: "upload" };
            checkpoint_state.failure = Some(e.clone());
            return Err(e);
        }
        checkpoint_state.active = true;
        checkpoint_state.used = true;
        checkpoint_state.cas_may_have_started = false;
        checkpoint_state.started = Some(std::time::Instant::now());
        checkpoint_state.attempts = 0;
        checkpoint_state.phase = CheckpointPhase::Upload;
        checkpoint_state.failure = None;
        checkpoint_state.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.clone(),
            completion: checkpoint_state.published.subscribe(),
        };
        self.inner.checkpoint_idle.send_replace(false);
        let table = self.inner.clone();
        self.inner
            .service
            .scheduler
            .publication(self.inner.clone(), async move {
                if let Some(proposal) = analytics {
                    start_analytics(&table, &remote, head, id, proposal).await
                } else {
                    let (manifest, path) = legacy.ok_or_else(super::failed)?;
                    start(&table, &remote, head, manifest, path).await
                }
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
        if checkpoint_state.active {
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
        checkpoint_state.attempts = 0;
        checkpoint_state.active = true;
        checkpoint_state.phase = CheckpointPhase::Resolve;
        checkpoint_state.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.into(),
            completion: checkpoint_state.published.subscribe(),
        };
        self.inner.checkpoint_idle.send_replace(false);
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
fn phase(table: &Table, phase: CheckpointPhase) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .phase = phase;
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
    checkpoint_state.active = false;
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
            checkpoint_state.orphan_rounds = checkpoint_state.orphan_rounds.saturating_add(1);
            checkpoint_state.possible_orphan_bytes = checkpoint_state
                .possible_orphan_bytes
                .saturating_add(orphan.possible_bytes);
            diagnostic = Some((orphan.clone(), checkpoint_state.last_orphan.is_some()));
            checkpoint_state.last_orphan = Some(orphan);
        }
    } else {
        checkpoint_state.upload_diagnostic = None;
    }
    let pending = checkpoint_state.pending.is_some();
    let attempts = checkpoint_state.attempts as usize;
    let failure = result.as_ref().err().cloned();
    checkpoint_state.failure = if failure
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
    if checkpoint_state.pending.is_none() && result.is_err() {
        checkpoint_state.phase = CheckpointPhase::LocalReady;
    }
    let compaction_failure =
        if checkpoint_state.compacting() && !pending && checkpoint_state.blocked.is_none() {
            failure.clone()
        } else {
            None
        };
    let cleanup = compaction_failure
        .as_ref()
        .map(|_| checkpointing::take_cleanup(table, &mut checkpoint_state));
    super::maintenance::publication_finished(table, pending, failure, attempts);
    let published = checkpoint_state.published.clone();
    table.checkpoint_idle.send_replace(cleanup.is_none());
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
        tokio::spawn(async move {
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
fn base_admission(table: &Table) -> Result<Arc<Lease>, EngineError> {
    let current = table
        .publication
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .index
        .view
        .resident_base()
        .and_then(|b| b._admission.clone());
    if let Some(current) = current {
        return Ok(current);
    }
    table
        .service
        .resident_bases
        .clone()
        .try_acquire_owned()
        .map(Arc::new)
}

async fn start(
    table: &Arc<Table>,
    remote: &Remote,
    head: Head,
    manifest: Manifest,
    path: PathBuf,
) -> Result<RevisionToken, EngineError> {
    if manifest.parent.as_ref() != Some(&head.current.manifest)
        || manifest.history != head.current.history
        || manifest.generation != head.current.generation + 1
        || manifest.target <= head.current.checkpoint
    {
        return Err(checkpoint::corrupt("checkpoint parent authority"));
    }
    hook(table, CheckpointPhase::Upload).await;
    let checkpoint_config = table.service.config.checkpoint.clone();
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let upload_deadline = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .round_deadline
        .unwrap_or_else(|| tokio::time::Instant::now() + checkpoint_config.retry_round_timeout);
    let mut remaining = checkpoint_config.retry_attempts;
    let admission = base_admission(table)?;
    // Reserve resident handoff before taking the Q pause. Old views retain their
    // own reservation; failure cannot revoke them to make space.
    let lease = Arc::new(
        table
            .service
            .resident_space
            .clone()
            .try_acquire_many_owned(checkpoint_config.memory_bytes as u32)?,
    );
    let prefix = format!(
        "rust-v1/tables/{}/{}/artifacts/{}",
        manifest.history.table_id, manifest.history.history_epoch, manifest.publication
    );
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .upload_diagnostic = Some(OrphanDiagnostic {
        identity: manifest.history.clone(),
        publication_id: manifest.publication.clone(),
        prefix: prefix.clone(),
        attempted_objects: 0,
        possible_bytes: 0,
        last_key: String::new(),
        outcome_unknown: false,
    });
    let mut objects = Vec::with_capacity(manifest.artifacts.len());

    for a in &manifest.artifacts {
        let permit = cpu(table).await?;
        let file = path.join(&a.name);
        let expected = a.clone();
        let limit = checkpoint_config.max_object_bytes;
        let bytes = task::spawn_blocking(move || {
            let _permit = permit;
            let bytes = checkpoint::read_local(&file, limit as u64)?;
            if bytes.len() as u64 != expected.bytes || digest(&bytes) != expected.sha256 {
                return Err(checkpoint::corrupt("upload source changed"));
            }
            ObjectBytes::new(bytes, limit).map_err(error)
        })
        .await
        .map_err(error)??;
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .local_read_bytes += bytes.len() as u64;
        let key = ObjectKey::new(format!("{prefix}/{}", a.name)).map_err(error)?;
        objects.push(
            upload(
                table,
                remote,
                key,
                bytes,
                &limits,
                upload_deadline,
                &mut remaining,
                RemotePhase::Artifact,
                &manifest.publication,
                None,
            )
            .await?,
        );
    }
    let envelope = RemoteManifest {
        format: 1,
        proposal: manifest.clone(),
        objects: objects.clone(),
    };
    let permit = cpu(table).await?;
    let limit = checkpoint_config.max_manifest_bytes;
    let bytes = task::spawn_blocking(move || {
        let _permit = permit;
        io::encode(&envelope, limit).map_err(|e| match e {
            CatalogError::ResourceExhausted => EngineError::CheckpointCapacity {
                resource: "remote manifest bytes",
                required: limit as u64 + 1,
                limit: limit as u64,
            },
            e => remote_error(e),
        })
    })
    .await
    .map_err(error)??;
    let manifest_id = upload(
        table,
        remote,
        crate::authority::manifest_key(&manifest.history, &manifest.publication).map_err(error)?,
        bytes,
        &limits,
        upload_deadline,
        &mut remaining,
        RemotePhase::RemoteManifest,
        &manifest.publication,
        None,
    )
    .await?;
    if tokio::time::Instant::now() >= upload_deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "prepare install",
        });
    }
    phase(table, CheckpointPhase::PrepareInstall);
    let permit = cpu(table).await?;
    let config = checkpoint_config.clone();
    let schema_limits = table.definition.limits().clone();
    let base = task::spawn_blocking(move || {
        let _permit = permit;
        let mut base =
            checkpoint::load_resident(&path, manifest, objects, &config, &schema_limits, lease)?;
        base._admission = Some(admission);
        Ok::<_, EngineError>(base)
    })
    .await
    .map_err(error)??;
    let handoff = table.service.resources.reserve(
        &mut table.service.resources.lock(),
        vec![Claim::global(
            "index handoff",
            table.service.config.write.index_handoff_bytes,
            table.service.config.write.index_handoff_pool_bytes,
        )],
        "before Q pause",
    )?;
    let pause = common::identity::fresh_id();
    let (previous, old) = {
        let mut publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if publication.index.pause.is_some()
            || publication.index.view.base.as_ref() != Some(&head.current.manifest)
        {
            return Err(checkpoint::corrupt("stale install parent"));
        }
        let mut view = (*publication.index.view).clone();
        view.epoch += 1;
        let previous = Arc::new(view);
        let old = mem::replace(&mut publication.index.view, previous.clone());
        publication.index.pause = Some(pause.clone());
        (previous, old)
    };
    drop(old);
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .paused_at = Some(std::time::Instant::now());
    hook(table, CheckpointPhase::PrepareInstall).await;
    let result = prepare(
        table,
        previous,
        Arc::new(base),
        manifest_id,
        &pause,
        handoff,
    )
    .await;
    let prepared = match result {
        Ok(view) => view,
        Err(e) => {
            unpause(table, &pause);
            return Err(e);
        }
    };
    let current = Current {
        format: 1,
        index_format: None,
        history: head.current.history.clone(),
        generation: head.current.generation + 1,
        checkpoint: prepared.checkpoint(),
        publication: prepared
            .resident
            .as_ref()
            .expect("prepared base")
            .manifest
            .publication
            .clone(),
        fence: head.current.fence.clone(),
        manifest: prepared.base.clone().expect("prepared identity"),
    };
    let bytes = match io::encode(&current, 64 << 10) {
        Ok(b) => b,
        Err(e) => {
            unpause(table, &pause);
            return Err(error(e));
        }
    };
    let pending = Arc::new(Pending {
        id: current.publication.clone(),
        catalog: None,
        original: head,
        current,
        bytes,
        prepared,
        pause,
        fence: Mutex::new(None),
    });
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pending = Some(pending.clone());
    phase(table, CheckpointPhase::Publish);
    hook(table, CheckpointPhase::Publish).await;
    #[cfg(test)]
    super::recovery_crashpoint("before_cas");
    resolve(table, remote, pending, false, upload_deadline, remaining).await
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
    match s.phase {
        CheckpointPhase::Upload => s.upload_cpu_queue += queued.elapsed(),
        CheckpointPhase::PrepareInstall => s.prepare_install_cpu_queue += queued.elapsed(),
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
    limits: &Limits,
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
    let mut last = CatalogError::OutcomeUnknown {
        operation: key.as_str().into(),
    };
    while *remaining > 0 && tokio::time::Instant::now() < deadline {
        if let Some(work) = work {
            work.charge(bytes.len() as u64)?;
        }
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upload_attempt_bytes += bytes.len() as u64;
        match io::immutable(remote, key.clone(), bytes.clone(), limits, deadline).await {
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
                    CatalogError::OutcomeUnknown { .. }
                        | CatalogError::Object(ObjectError::Transient(_))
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
use current::{fenced, prepare, resolve};
pub(super) use install::remote_error;
use install::{hook, install, unpause};

mod current;
mod install;
