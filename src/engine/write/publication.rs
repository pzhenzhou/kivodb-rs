//! One service-owned checkpoint publication. Retry windows retain the exact CAS
//! and prepared installation; neither observers nor transport own this protocol.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::watch;

use super::{ReadView, Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RemotePhase, RevisionToken};
use crate::authority::{Current, Head};
use crate::catalog::persistence::{self as io, Limits};
use crate::catalog::{CatalogError, MetadataObjects};
use crate::checkpoint::{self, Manifest};
use crate::index::IndexSnapshot;
use crate::object_store::*;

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
    pub identity: crate::api::LogIdentity,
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
    catalog: Option<Result<Arc<crate::checkpoint::compaction::catalog::Catalog>, EngineError>>,
    pause: String,
    fence: std::sync::Mutex<Option<FenceAttempt>>,
}
#[derive(Clone)]
struct FenceAttempt {
    current: Current,
    bytes: ObjectBytes,
    version: ObjectVersion,
}
/// Dropping this observer cannot stop upload, resolution, or installation.
#[derive(Clone)]
pub struct PublicationTicket {
    pub publication_id: String,
    completion: watch::Receiver<Option<Result<RevisionToken, EngineError>>>,
}
impl PublicationTicket {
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
        let mut s = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.remote = Some(Arc::new(Remote { objects, limits }));
        s.head = Some(head.clone());
        drop(s);
        let mut p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(directories) = &p.index.view.directories {
            let mut view = (*p.index.view).clone();
            let mut directories = (**directories).clone();
            directories.generation = head.current.generation;
            view.directories = Some(Arc::new(directories));
            view.epoch += 1;
            p.index.view = Arc::new(view);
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
        let mut s = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        super::compaction::handoff(&self.inner, &mut s)?;
        if !self.inner.service.config.checkpoint.publish {
            return Err(EngineError::Unsupported {
                operation: "checkpoint publication disabled",
            });
        }
        if let Some(error) = &s.blocked {
            return Err(error.clone());
        }
        if s.active || s.pending.is_some() || s.cleaning || s.used {
            return Err(EngineError::ResourceExhausted {
                resource: "checkpoint publication owner",
            });
        }
        if s.phase != CheckpointPhase::LocalReady {
            return Err(EngineError::InvalidInput {
                reason: "checkpoint is not LocalReady".into(),
            });
        }
        let remote = s.remote.clone().ok_or(EngineError::Unsupported {
            operation: "unbound checkpoint objects",
        })?;
        let head = s.head.clone().ok_or_else(super::failed)?;
        let analytics = s.analytics_bundle.as_ref().map(|b| b.proposal.clone());
        let legacy = s
            .bundle
            .as_ref()
            .map(|b| (b.manifest.clone(), b.directory.path.clone()));
        let id = s
            .analytics_bundle
            .as_ref()
            .and_then(|b| b.report.publication.clone())
            .or_else(|| legacy.as_ref().map(|(m, _)| m.publication.clone()))
            .ok_or_else(super::failed)?;
        if s.round_deadline
            .is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            let e = EngineError::MaintenanceDeadline { phase: "upload" };
            s.failure = Some(e.clone());
            return Err(e);
        }
        s.active = true;
        s.used = true;
        s.cas_may_have_started = false;
        s.started = Some(std::time::Instant::now());
        s.attempts = 0;
        s.phase = CheckpointPhase::Upload;
        s.failure = None;
        s.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.clone(),
            completion: s.published.subscribe(),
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
        if self
            .inner
            .service
            .failed
            .load(std::sync::atomic::Ordering::Acquire)
        {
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
        let mut s = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let pending =
            s.pending
                .clone()
                .filter(|p| p.id == id)
                .ok_or_else(|| EngineError::Conflict {
                    reason: "no exact pending publication".into(),
                })?;
        if s.active {
            return Ok(PublicationTicket {
                publication_id: id.into(),
                completion: s.published.subscribe(),
            });
        }
        if let Some(e) = &s.blocked
            && !matches!(e, EngineError::PublicationUnknown { .. })
        {
            return Err(e.clone());
        }
        let remote = s.remote.clone().ok_or_else(super::failed)?;
        s.attempts = 0;
        s.active = true;
        s.phase = CheckpointPhase::Resolve;
        s.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id.into(),
            completion: s.published.subscribe(),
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
fn error(e: impl std::fmt::Display) -> EngineError {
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
    let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    s.active = false;
    let mut diagnostic = None;
    if result.is_err() && !s.cas_may_have_started {
        if let Some(mut orphan) = s.upload_diagnostic.take() {
            orphan.outcome_unknown = matches!(
                &result,
                Err(EngineError::RemotePublication {
                    source: ObjectError::OutcomeUnknown(_)
                        | ObjectError::Unclassified { writing: true, .. },
                    ..
                })
            );
            s.orphan_rounds = s.orphan_rounds.saturating_add(1);
            s.possible_orphan_bytes = s
                .possible_orphan_bytes
                .saturating_add(orphan.possible_bytes);
            diagnostic = Some((orphan.clone(), s.last_orphan.is_some()));
            s.last_orphan = Some(orphan);
        }
    } else {
        s.upload_diagnostic = None;
    }
    let pending = s.pending.is_some();
    let attempts = s.attempts as usize;
    let failure = result.as_ref().err().cloned();
    s.failure = if failure
        .as_ref()
        .is_some_and(|e| e.retry_class() == crate::api::RetryClass::Lifecycle)
    {
        s.pending.as_ref().map(|p| unknown(table, &p.id))
    } else {
        failure.clone()
    };
    if s.pending.is_none() && result.is_err() {
        s.phase = CheckpointPhase::LocalReady;
    }
    let compaction_failure = if s.compacting() && !pending && s.blocked.is_none() {
        failure.clone()
    } else {
        None
    };
    let cleanup = compaction_failure
        .as_ref()
        .map(|_| super::checkpointing::take_cleanup(table, &mut s));
    super::maintenance::publication_finished(table, pending, failure, attempts);
    let published = s.published.clone();
    table.checkpoint_idle.send_replace(cleanup.is_none());
    drop(s);
    if let Some(error) = &compaction_failure
        && let Ok(policy) = super::compaction::lock(table)
        && let Some(candidate) = &policy.candidate
        && super::compaction::finished(table, candidate, Some(error)).is_err()
    {
        table.service.mark_failed();
    }
    published.send_replace(Some(result));
    if let Some(cleanup) = cleanup {
        let table = table.clone();
        tokio::spawn(async move {
            let _ = super::checkpointing::finish_cleanup(&table, cleanup).await;
        });
    }
    if let Some((orphan, evicted)) = diagnostic {
        use std::io::Write;
        let logged = writeln!(std::io::stderr(), "checkpoint_orphan history={:?} publication={} prefix={} last_key={} objects={} possible_bytes={} unknown={}", orphan.identity, orphan.publication_id, orphan.prefix, orphan.last_key, orphan.attempted_objects, orphan.possible_bytes, orphan.outcome_unknown).is_ok();
        crate::common::metrics::orphan_round(orphan.possible_bytes, evicted, logged);
    }
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}
fn base_admission(table: &Table) -> Result<Arc<crate::resources::Lease>, EngineError> {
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
    path: std::path::PathBuf,
) -> Result<RevisionToken, EngineError> {
    if manifest.parent.as_ref() != Some(&head.current.manifest)
        || manifest.history != head.current.history
        || manifest.generation != head.current.generation + 1
        || manifest.target <= head.current.checkpoint
    {
        return Err(checkpoint::corrupt("checkpoint parent authority"));
    }
    hook(table, CheckpointPhase::Upload).await;
    let c = table.service.config.checkpoint.clone();
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let upload_deadline = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .round_deadline
        .unwrap_or_else(|| tokio::time::Instant::now() + c.retry_round_timeout);
    let mut remaining = c.retry_attempts;
    let admission = base_admission(table)?;
    // Reserve resident handoff before taking the Q pause. Old views retain their
    // own reservation; failure cannot revoke them to make space.
    let lease = Arc::new(
        table
            .service
            .resident_space
            .clone()
            .try_acquire_many_owned(c.memory_bytes as u32)?,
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
        let limit = c.max_object_bytes;
        let bytes = tokio::task::spawn_blocking(move || {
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
    let limit = c.max_manifest_bytes;
    let bytes = tokio::task::spawn_blocking(move || {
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
    let config = c.clone();
    let schema_limits = table.definition.limits().clone();
    let base = tokio::task::spawn_blocking(move || {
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
        vec![crate::resources::Claim::global(
            "index handoff",
            table.service.config.write.index_handoff_bytes,
            table.service.config.write.index_handoff_pool_bytes,
        )],
        "before Q pause",
    )?;
    let pause = crate::common::identity::fresh_id();
    let (previous, old) = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.is_some() || p.index.view.base.as_ref() != Some(&head.current.manifest) {
            return Err(checkpoint::corrupt("stale install parent"));
        }
        let mut view = (*p.index.view).clone();
        view.epoch += 1;
        let previous = Arc::new(view);
        let old = std::mem::replace(&mut p.index.view, previous.clone());
        p.index.pause = Some(pause.clone());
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
        fence: std::sync::Mutex::new(None),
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
async fn prepare(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    base: Arc<checkpoint::BaseState>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: crate::resources::Lease,
) -> Result<Arc<ReadView>, EngineError> {
    let mut idle = table.index_idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(error)?;
    }
    let pin = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_deref() != Some(pause) {
            return Err(checkpoint::corrupt("lost Q pause"));
        }
        p.runs.pin(
            table.definition.identity().clone(),
            base.manifest.target,
            previous.queryable,
        )?
    };
    let permit = cpu(table).await?;
    let config = table.service.config.write.clone();
    let definition = table.definition.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut roots = IndexSnapshot::empty(&definition);
        let mut through = pin.interval().0;
        while through < pin.interval().1 {
            let next = pin.subinterval(through, pin.interval().1)?;
            let built =
                crate::index::snapshot::build(&roots, &definition, &next, &config, || false)?;
            if built.through <= through {
                return Err(checkpoint::corrupt("survivor build made no progress"));
            }
            through = built.through;
            roots = built.roots;
        }
        roots.adopt_handoff(handoff)?;
        Ok(Arc::new(ReadView {
            protection: previous.protection.clone(),
            history_format: previous.history_format.clone(),
            directories: previous.directories.clone(),
            reader: None,
            schema: previous.schema.clone(),
            base: Some(manifest),
            resident: Some(base),
            epoch: previous.epoch + 1,
            queryable: previous.queryable,
            roots: Arc::new(roots),
            tail: pin,
        }))
    })
    .await
    .map_err(error)?
}
async fn resolve(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
    mut uncertain: bool,
    deadline: tokio::time::Instant,
    attempts: usize,
) -> Result<RevisionToken, EngineError> {
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..attempts {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        // The gate orders first dispatch against DROP. Once admitted here, a
        // later DROP must drain the original CAS and its resolution responsibility.
        let admission = {
            let gate = table.gate.lock().map_err(|_| super::failed())?;
            let mut state = table.checkpoint.lock().map_err(|_| super::failed())?;
            if !state.cas_may_have_started && gate.dropped {
                Err(EngineError::Dropped)
            } else if !state.cas_may_have_started && gate.drop_pending.is_some() {
                Err(EngineError::DropPending {
                    operation: gate.drop_pending.clone().expect("pending DROP"),
                })
            } else {
                state.attempts += 1;
                state.cas_may_have_started = true;
                Ok(())
            }
        };
        if let Err(error) = admission {
            let discarded = table
                .checkpoint
                .lock()
                .map_err(|_| super::failed())?
                .pending
                .take();
            unpause(table, &pending.pause);
            drop(discarded);
            return Err(error);
        }
        let outcome = io::put(
            remote,
            key.clone(),
            pending.bytes.clone(),
            WriteCondition::IfVersion(pending.original.version.clone()),
            &limits,
            deadline,
        )
        .await;
        if let Err(source) = &outcome {
            remember_current_error(table, &pending, &key, source.clone());
        }
        match outcome {
            Ok(identity) => {
                return install(
                    table,
                    &pending,
                    Head {
                        bootstrap: None,
                        current: pending.current.clone(),
                        version: identity.version,
                    },
                )
                .await;
            }
            Err(ObjectError::OutcomeUnknown(_)) => {
                if table
                    .checkpoint
                    .lock()
                    .map_err(|_| super::failed())?
                    .compacting()
                {
                    super::compaction::record_commit(table, true)?;
                }
                uncertain = true;
                phase(table, CheckpointPhase::Resolve);
                block(table, unknown(table, &pending.id));
            }
            Err(e @ ObjectError::Unclassified { writing: true, .. }) => {
                let e = EngineError::Object(e);
                block(table, e.clone());
                return Err(e);
            }
            Err(e) if !uncertain => {
                let divergent = matches!(e, ObjectError::PreconditionFailed);
                let failure = EngineError::Object(e);
                if divergent {
                    block(table, failure.clone());
                }
                let discarded = table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pending
                    .take();
                unpause(table, &pending.pause);
                drop(discarded);
                return Err(failure);
            }
            Err(_) => {}
        }
        if let Ok(object) = io::read(
            remote,
            ReadTarget::Latest(key.clone()),
            64 << 10,
            &limits,
            deadline,
        )
        .await
            && object.bytes.as_slice() == pending.bytes.as_slice()
        {
            return install(
                table,
                &pending,
                Head {
                    bootstrap: None,
                    current: pending.current.clone(),
                    version: object.identity.version,
                },
            )
            .await;
        }
        // Old CURRENT and retry precondition failures prove nothing about the
        // original attempt. No new condition or proposal is constructed here.
    }
    // Expiry before the first dispatch creates no uncertain remote effect.
    // The retained flag also protects resumed rounds whose prior CAS is unknown.
    let never_dispatched = !table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cas_may_have_started;
    if !uncertain && never_dispatched {
        let discarded = table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .take();
        unpause(table, &pending.pause);
        drop(discarded);
        return Err(EngineError::MaintenanceDeadline {
            phase: "CURRENT CAS",
        });
    }
    let e = unknown(table, &pending.id);
    block(table, e.clone());
    phase(table, CheckpointPhase::Resolve);
    Err(e)
}
async fn fenced(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
) -> Result<RevisionToken, EngineError> {
    let deadline =
        tokio::time::Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..table.service.config.checkpoint.retry_attempts {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        fence_owner(table, &pending)?;
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .attempts += 1;
        // Non-fenced resolution is first, and uses the same round as the fence.
        let observed = match io::read(
            remote,
            ReadTarget::Latest(key.clone()),
            64 << 10,
            &limits,
            deadline,
        )
        .await
        {
            Ok(o) => o,
            Err(e) => {
                let e = remote_error(e);
                if !matches!(e.retry_class(), crate::api::RetryClass::Transient) {
                    block(table, e.clone());
                    return Err(e);
                }
                continue;
            }
        };
        let current: Current =
            io::decode(observed.bytes.as_slice(), 64 << 10).map_err(remote_error)?;
        if current.fence.is_empty() {
            return Err(checkpoint::corrupt("empty CURRENT fence"));
        }
        if current == pending.current {
            return install(
                table,
                &pending,
                Head {
                    bootstrap: None,
                    current,
                    version: observed.identity.version,
                },
            )
            .await;
        }
        if !same_pointer(&current, &pending.original.current) {
            let e = checkpoint::corrupt("divergent CURRENT requires database recovery");
            block(table, e.clone());
            return Err(e);
        }
        let prior = pending
            .fence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(attempt) = &prior
            && observed.bytes.as_slice() == attempt.bytes.as_slice()
        {
            return excluded(
                table,
                &pending,
                Head {
                    bootstrap: None,
                    current,
                    version: observed.identity.version,
                },
            );
        }
        // The original parent is known and immutable. A different fence token
        // that is not our retained attempt belongs to another authority owner.
        if current != pending.original.current {
            let e = checkpoint::corrupt("foreign fence requires database recovery");
            block(table, e.clone());
            return Err(e);
        }
        fence_owner(table, &pending)?;
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let attempt = match prior {
            Some(attempt) => attempt,
            None => {
                let mut current = current;
                current.fence = crate::common::identity::fresh_id();
                let attempt = FenceAttempt {
                    bytes: io::encode(&current, 64 << 10).map_err(remote_error)?,
                    current,
                    version: observed.identity.version,
                };
                // Retain bytes and condition before dispatch, including lost responses.
                *pending.fence.lock().unwrap_or_else(|e| e.into_inner()) = Some(attempt.clone());
                attempt
            }
        };
        match io::put(
            remote,
            key.clone(),
            attempt.bytes.clone(),
            WriteCondition::IfVersion(attempt.version.clone()),
            &limits,
            deadline,
        )
        .await
        {
            Ok(id) => {
                return excluded(
                    table,
                    &pending,
                    Head {
                        bootstrap: None,
                        current: attempt.current,
                        version: id.version,
                    },
                );
            }
            Err(source @ (ObjectError::OutcomeUnknown(_) | ObjectError::PreconditionFailed)) => {
                remember_current_error(table, &pending, &key, source);
            }
            Err(e) => {
                let e = EngineError::Object(e);
                block(table, e.clone());
                return Err(e);
            }
        }
    }
    let e = unknown(table, &pending.id);
    block(table, e.clone());
    Err(e)
}
fn remember_current_error(table: &Table, pending: &Pending, key: &ObjectKey, source: ObjectError) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .last_remote_error = Some(EngineError::RemotePublication {
        identity: Arc::new(pending.current.history.clone()),
        publication_id: pending.id.clone(),
        phase: RemotePhase::CurrentCas,
        key: key.as_str().into(),
        cas_may_have_started: true,
        source,
    });
}
fn fence_owner(table: &Table, pending: &Pending) -> Result<(), EngineError> {
    if table
        .service
        .failed
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return Err(super::failed());
    }
    let gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
    if gate.closed {
        return Err(EngineError::Closed);
    }
    if gate.dropped {
        return Err(EngineError::Dropped);
    }
    if let Some(operation) = &gate.drop_pending {
        return Err(EngineError::DropPending {
            operation: operation.clone(),
        });
    }
    let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    if p.index.pause.as_ref() != Some(&pending.pause)
        || p.index.view.base.as_ref() != Some(&pending.original.current.manifest)
        || p.index.view.queryable != pending.prepared.queryable
        || p.index.view.epoch.checked_add(1) != Some(pending.prepared.epoch)
    {
        return Err(checkpoint::corrupt(
            "pending publication lost installation ownership",
        ));
    }
    Ok(())
}
fn excluded(
    table: &Arc<Table>,
    pending: &Pending,
    head: Head,
) -> Result<RevisionToken, EngineError> {
    fence_owner(table, pending)?;
    {
        let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        s.head = Some(head);
        s.pending = None;
        s.blocked = None;
    }
    unpause(table, &pending.pause);
    Err(EngineError::PublicationExcluded {
        publication_id: pending.id.clone(),
    })
}
fn same_pointer(a: &Current, b: &Current) -> bool {
    a.format == b.format
        && a.index_format == b.index_format
        && a.history == b.history
        && a.generation == b.generation
        && a.checkpoint == b.checkpoint
        && a.publication == b.publication
        && a.manifest == b.manifest
}
async fn install(
    table: &Arc<Table>,
    pending: &Pending,
    head: Head,
) -> Result<RevisionToken, EngineError> {
    #[cfg(test)]
    super::recovery_crashpoint("after_cas");
    phase(table, CheckpointPhase::Install);
    hook(table, CheckpointPhase::Install).await;
    // Upload attempt bytes of this compaction publication; the writer resets
    // them when each build starts.
    let uploaded = table
        .checkpoint
        .lock()
        .map_err(|_| super::failed())?
        .analytics_bundle
        .as_ref()
        .filter(|bundle| bundle.proposal.physical_rewrite())
        .map(|bundle| bundle.proposal.stats().attempt_bytes);
    let old = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_ref() != Some(&pending.pause)
            || p.index.view.base.as_ref() != Some(&pending.original.current.manifest)
            || p.index.view.queryable != pending.prepared.queryable
            || p.index.view.epoch.checked_add(1) != Some(pending.prepared.epoch)
        {
            drop(p);
            let e =
                error("confirmed checkpoint lost installation ownership; fenced recovery required");
            block(table, e.clone());
            return Err(e);
        }
        let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        p.index.checkpoint_raw_bytes = p.runs.prefix_bytes(pending.current.checkpoint);
        if head.current.index_format.is_some() {
            let root = pending
                .prepared
                .protection
                .as_ref()
                .ok_or_else(|| error("prepared analytics root capability missing"))?;
            if root.object() != &head.current.manifest {
                return Err(error("prepared root differs from confirmed head"));
            }
            table
                .service
                .protection
                .authority(&head.current.history, root)?;
        } else {
            table.service.protection.legacy_authority(&head)?;
        }
        let old = std::mem::replace(&mut p.index.view, pending.prepared.clone());
        p.index.pause = None;
        s.head = Some(head);
        s.paused_at = None;
        s.pending = None;
        s.blocked = None;
        // Charge retired owners atomically with the new visible base.
        super::maintenance::installed(table, &old, pending.current.checkpoint);
        // I, the complete result root, and accepted membership are untouched.
        old
    };
    // Catalog is advisory: a capacity failure pauses compaction, never flush.
    super::compaction::installed(
        table,
        pending.catalog.clone(),
        pending.current.checkpoint > old.checkpoint(),
        uploaded,
    )?;
    #[cfg(test)]
    super::recovery_crashpoint("after_install");
    drop(old);
    table.service.scheduler.request(table);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    Ok(RevisionToken {
        identity: pending.current.history.clone(),
        revision: pending.current.checkpoint,
    })
}
fn unpause(table: &Arc<Table>, pause: &str) {
    {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_deref() != Some(pause) {
            return;
        }
        p.index.pause = None;
    }
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .paused_at = None;
    table.service.scheduler.request(table);
}

async fn hook(_table: &Table, _phase: CheckpointPhase) {
    #[cfg(test)]
    _table.publication_hooks.at(_phase).await;
}

impl WriteTable {
    /// Load and verify the fenced checkpoint before private tail replay.
    pub(crate) async fn recover_base(
        &self,
    ) -> Result<Option<Arc<checkpoint::BaseState>>, EngineError> {
        let (head, remote) = {
            let s = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                s.head.clone().ok_or_else(super::failed)?,
                s.remote.clone().ok_or_else(super::failed)?,
            )
        };
        if head.current.checkpoint == 0 {
            return Ok(None);
        }
        let c = self.inner.service.config.checkpoint.clone();
        let admission = base_admission(&self.inner)?;
        let lease = Arc::new(
            self.inner
                .service
                .resident_space
                .clone()
                .try_acquire_many_owned(c.memory_bytes as u32)?,
        );
        let space = self
            .inner
            .service
            .checkpoint_space
            .clone()
            .acquire_owned()
            .await
            .map_err(error)?;
        let object = io::read(
            remote.as_ref(),
            ReadTarget::Pinned(head.current.manifest.clone()),
            c.max_manifest_bytes,
            &remote.limits,
            remote.limits.deadline(),
        )
        .await
        .map_err(remote_error)?;
        let envelope: RemoteManifest =
            io::decode(object.bytes.as_slice(), c.max_manifest_bytes).map_err(remote_error)?;
        let m = &envelope.proposal;
        if m.validate(&c, self.inner.definition.limits())? != *self.inner.definition {
            return Err(checkpoint::corrupt("checkpoint Catalog schema mismatch"));
        }
        if envelope.format != 1
            || m.history != head.current.history
            || m.generation != head.current.generation
            || m.target != head.current.checkpoint
            || m.publication != head.current.publication
            || envelope.objects.len() != m.artifacts.len()
            || m.parent.is_none()
        {
            return Err(checkpoint::corrupt("remote checkpoint envelope identity"));
        }
        let path = std::path::PathBuf::from(&c.directory).join(crate::common::identity::fresh_id());
        let directory = checkpoint::build::Directory::reserved(path.clone(), space);
        {
            let mut s = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.bundle = Some(checkpoint::Bundle {
                manifest: m.clone(),
                directory,
                report: checkpoint::LocalReady {
                    compaction: None,
                    target: RevisionToken {
                        identity: m.history.clone(),
                        revision: m.target,
                    },
                    publication: Some(m.publication.clone()),
                    utilization: Default::default(),
                },
            });
        }
        let prefix = format!(
            "rust-v1/tables/{}/{}/artifacts/{}",
            m.history.table_id, m.history.history_epoch, m.publication
        );
        let deadline = remote.limits.deadline();
        for (a, identity) in m.artifacts.iter().zip(&envelope.objects) {
            if identity.key.as_str() != format!("{prefix}/{}", a.name)
                || identity.length != a.bytes
                || identity.sha256 != a.sha256
            {
                return Err(checkpoint::corrupt("remote artifact descriptor identity"));
            }
            let object = io::read(
                remote.as_ref(),
                ReadTarget::Pinned(identity.clone()),
                c.max_object_bytes,
                &remote.limits,
                deadline,
            )
            .await
            .map_err(remote_error)?;
            self.save_recovery_file(path.join(&a.name), object.bytes, c.temp_bytes)
                .await?;
        }
        let bytes = ObjectBytes::new(
            m.encode(&c, self.inner.definition.limits())?,
            c.max_manifest_bytes,
        )
        .map_err(error)?;
        self.save_recovery_file(path.join("manifest.json"), bytes, c.temp_bytes)
            .await?;
        let permit = self
            .inner
            .service
            .checkpoint_cpu
            .clone()
            .acquire_owned()
            .await
            .map_err(error)?;
        let schema_limits = self.inner.definition.limits().clone();
        let base = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut base = checkpoint::load_resident(
                &path,
                envelope.proposal,
                envelope.objects,
                &c,
                &schema_limits,
                lease,
            )?;
            base._admission = Some(admission);
            Ok::<_, EngineError>(base)
        })
        .await
        .map_err(error)??;
        super::checkpointing::cleanup(&self.inner).await?;
        Ok(Some(Arc::new(base)))
    }

    async fn save_recovery_file(
        &self,
        path: std::path::PathBuf,
        bytes: ObjectBytes,
        limit: u64,
    ) -> Result<(), EngineError> {
        {
            let mut s = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let b = s.bundle.as_mut().ok_or_else(super::failed)?;
            let charge = b.directory.bytes.saturating_add(bytes.len() as u64);
            checkpoint::bound("recovery temporary bytes", charge, limit)?;
            b.directory.bytes = charge;
        }
        let permit = self
            .inner
            .service
            .checkpoint_cpu
            .clone()
            .acquire_owned()
            .await
            .map_err(error)?;
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let _permit = permit;
            std::fs::create_dir_all(path.parent().ok_or_else(super::failed)?).map_err(error)?;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(error)?;
            file.write_all(bytes.as_slice()).map_err(error)
        })
        .await
        .map_err(error)?
    }

    pub(crate) fn restore_checkpoint(
        &self,
        base: Arc<checkpoint::BaseState>,
    ) -> Result<(), EngineError> {
        // Startup owns this inactive history. Construct charged results outside
        // the publication lock, then install the complete private store.
        let mut restored = super::RunStore::default();
        restored.restore_results(
            &base,
            self.inner.service.config.write.retained_bytes,
            &self.inner.service.resources,
        )?;
        let mut p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if p.runs.ingested != 0 || !p.runs.results.is_empty() {
            return Err(checkpoint::corrupt(
                "baseline must precede private WAL replay",
            ));
        }
        p.runs = restored;
        let view = Arc::new(ReadView {
            protection: p.index.view.protection.clone(),
            history_format: p.index.view.history_format.clone(),
            directories: p.index.view.directories.clone(),
            reader: None,
            schema: self.inner.definition.clone(),
            base: p.index.view.base.clone(),
            epoch: p.index.view.epoch + 1,
            queryable: base.manifest.target,
            roots: Arc::new(IndexSnapshot::empty(&self.inner.definition)),
            tail: p.runs.pin(
                self.identity().clone(),
                base.manifest.target,
                base.manifest.target,
            )?,
            resident: Some(base),
        });
        let old = std::mem::replace(&mut p.index.view, view);
        drop(p);
        drop(old);
        Ok(())
    }
}

pub(super) fn remote_error(e: CatalogError) -> EngineError {
    match e {
        CatalogError::OutcomeUnknown { operation } => {
            EngineError::Object(ObjectError::OutcomeUnknown(operation))
        }
        CatalogError::InvalidInput(reason) => EngineError::InvalidInput { reason },
        CatalogError::Unsupported(_) => EngineError::Unsupported {
            operation: "checkpoint remote metadata",
        },
        CatalogError::Object(e) => EngineError::Object(e),
        CatalogError::Corruption(reason) => EngineError::Corruption { reason },
        CatalogError::Conflict(reason) => EngineError::Conflict { reason },
        CatalogError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "checkpoint remote metadata",
        },
        e => error(e),
    }
}

impl super::indexing::Scheduler {
    /// LocalReady already owns one of the finite checkpoint reservations. A
    /// publication occupies no CPU slot while it waits for the object store.
    fn publication(
        &self,
        table: Arc<Table>,
        work: impl Future<Output = Result<RevisionToken, EngineError>> + Send + 'static,
    ) {
        tokio::spawn(async move {
            let (compacting, resolving) = {
                let state = table.checkpoint.lock().expect("publication state");
                (state.compacting(), state.pending.is_some())
            };
            if compacting && !resolving {
                let _ = super::compaction::begin_commit(&table);
            }
            let result = match tokio::spawn(work).await {
                Ok(result) => result,
                Err(e) => {
                    table.service.mark_failed();
                    let failure =
                        error(format!("publication owner failed; recovery required: {e}"));
                    block(&table, failure.clone());
                    Err(failure)
                }
            };
            if compacting {
                let unresolved = table
                    .checkpoint
                    .lock()
                    .expect("publication state")
                    .pending
                    .is_some();
                let _ = super::compaction::end_commit(&table, unresolved);
            }
            finish(&table, result);
        });
    }
}

async fn cpu(table: &Table) -> Result<tokio::sync::OwnedSemaphorePermit, EngineError> {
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
    work: Option<&crate::resources::WorkLimit>,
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
async fn start_analytics(
    table: &Arc<Table>,
    remote: &Remote,
    head: Head,
    id: String,
    proposal: Arc<dyn checkpoint::analytics::Proposal>,
) -> Result<RevisionToken, EngineError> {
    let capture = proposal.view();
    if (!proposal.physical_rewrite()
        && (capture.base_manifest() != Some(&head.current.manifest)
            || capture.checkpoint() != head.current.checkpoint))
        || capture.queryable() < capture.checkpoint()
        || (capture.queryable() == capture.checkpoint() && !proposal.physical_rewrite())
    {
        return Err(checkpoint::corrupt("analytics publication parent"));
    }
    if !table
        .pk_source
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .available()
    {
        return Err(EngineError::Unsupported {
            operation: "analytics PK reader",
        });
    }
    let c = &table.service.config.checkpoint;
    let deadline = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .round_deadline
        .ok_or_else(super::failed)?;
    hook(table, CheckpointPhase::Upload).await;
    let permit = cpu(table).await?;
    let runtime = tokio::runtime::Handle::current();
    let head_view = table
        .publication
        .lock()
        .map_err(|_| super::failed())?
        .index
        .view
        .clone();
    if head_view.base_manifest() != Some(&head.current.manifest)
        || head_view.identity() != &head.current.history
    {
        return Err(checkpoint::corrupt("compaction publication head changed"));
    }
    let build = proposal.clone();
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        runtime.block_on(build.freeze(head_view, deadline))
    })
    .await
    .map_err(error)?;
    let stats = proposal.stats();
    {
        let mut state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.local_read_bytes += stats.read_bytes;
        state.upload_attempt_bytes += stats.attempt_bytes;
        state.upload_diagnostic = Some(OrphanDiagnostic {
            identity: head.current.history.clone(),
            publication_id: id.clone(),
            prefix: format!("rust-analytics-1/checkpoint/{id}"),
            attempted_objects: stats.objects,
            possible_bytes: stats.bytes,
            last_key: stats.last_key.clone(),
            outcome_unknown: false,
        });
    }
    let mut frozen = result.map_err(|failure| match failure {
        EngineError::Object(source) => EngineError::RemotePublication {
            identity: Arc::new(head.current.history.clone()),
            publication_id: id.clone(),
            phase: RemotePhase::Artifact,
            key: stats.last_key,
            cas_may_have_started: false,
            source,
        },
        e => e,
    })?;
    if frozen.snapshot.generation != head.current.generation + 1
        || frozen.snapshot.identity != head.current.history
        || frozen.snapshot.checkpoint
            != if proposal.physical_rewrite() {
                head.current.checkpoint
            } else {
                capture.queryable()
            }
    {
        return Err(checkpoint::corrupt("analytics frozen capture"));
    }
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let mut remaining = c.retry_attempts;
    let key =
        ObjectKey::new(format!("rust-analytics-1/checkpoint/{id}/manifest.json")).map_err(error)?;
    let manifest = upload(
        table,
        remote,
        key,
        frozen.bytes,
        &limits,
        deadline,
        &mut remaining,
        RemotePhase::RemoteManifest,
        &id,
        frozen.upload_work.as_deref(),
    )
    .await?;
    frozen.snapshot.manifest = Some(Arc::new(
        crate::storage::analytics::ObjectRef::new(
            manifest.key.as_str().into(),
            manifest.version.0.clone(),
            manifest.length,
            manifest.sha256,
            crate::storage::analytics::ObjectKind::Manifest,
        )
        .map_err(checkpoint::corrupt)?,
    ));
    frozen.snapshot.validate(&table.definition)?;
    let pin = frozen.construction.adopt(manifest.clone())?;
    frozen.snapshot.lease = Some(Arc::new((frozen.snapshot.lease.take(), pin.clone())));
    // The fixed reservation covers every admitted survivor, including work
    // accepted while artifact upload ran. Configuration proves R <= this cap.
    let handoff = table.service.resources.reserve(
        &mut table.service.resources.lock(),
        vec![crate::resources::Claim::global(
            "index handoff",
            table.service.config.write.index_handoff_bytes,
            table.service.config.write.index_handoff_pool_bytes,
        )],
        "before analytics Q pause",
    )?;
    let workspace = Arc::new(
        table
            .service
            .q_workspace
            .borrow(table.service.config.write.index_workspace_bytes)
            .await?,
    );
    if tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "analytics prepare",
        });
    }
    let pause = crate::common::identity::fresh_id();
    let (previous, old) = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.is_some() || p.index.view.base.as_ref() != Some(&head.current.manifest) {
            return Err(checkpoint::corrupt("stale analytics parent"));
        }
        let mut view = (*p.index.view).clone();
        view.epoch += 1;
        let previous = Arc::new(view);
        let old = std::mem::replace(&mut p.index.view, previous.clone());
        p.index.pause = Some(pause.clone());
        (previous, old)
    };
    drop(old);
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .paused_at = Some(std::time::Instant::now());
    phase(table, CheckpointPhase::PrepareInstall);
    hook(table, CheckpointPhase::PrepareInstall).await;
    let prepared = match prepare_analytics(
        table,
        previous,
        Arc::new(frozen.snapshot),
        manifest.clone(),
        &pause,
        handoff,
        workspace,
        deadline,
        frozen.relocation,
    )
    .await
    {
        Ok(view) => {
            let mut view = (*view).clone();
            view.protection = Some(pin);
            Arc::new(view)
        }
        Err(error) => {
            unpause(table, &pause);
            return Err(error);
        }
    };
    let current = Current {
        format: head.current.format,
        index_format: head.current.index_format.clone(),
        history: head.current.history.clone(),
        generation: head.current.generation + 1,
        checkpoint: prepared.checkpoint(),
        publication: id.clone(),
        fence: head.current.fence.clone(),
        manifest,
    };
    let bytes = match io::encode(&current, 64 << 10) {
        Ok(bytes) => bytes,
        Err(error) => {
            unpause(table, &pause);
            return Err(remote_error(error));
        }
    };
    let pending = Arc::new(Pending {
        catalog: frozen.catalog,
        id,
        original: head,
        current,
        bytes,
        prepared,
        pause,
        fence: std::sync::Mutex::new(None),
    });
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pending = Some(pending.clone());
    phase(table, CheckpointPhase::Publish);
    hook(table, CheckpointPhase::Publish).await;
    resolve(table, remote, pending, false, deadline, remaining).await
}
#[allow(clippy::too_many_arguments)]
async fn prepare_analytics(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    snapshot: Arc<crate::index::base::DirectorySnapshot>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: crate::resources::Lease,
    workspace: Arc<crate::resources::Loan>,
    deadline: tokio::time::Instant,
    relocation: Option<checkpoint::analytics::Relocation>,
) -> Result<Arc<ReadView>, EngineError> {
    let mut idle = table.index_idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(error)?;
    }
    let pin = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_deref() != Some(pause) {
            return Err(checkpoint::corrupt("lost analytics pause"));
        }
        p.runs.pin(
            table.definition.identity().clone(),
            snapshot.checkpoint,
            previous.queryable,
        )?
    };
    if let Some(relocation) = relocation {
        let roots = previous.roots.clone();
        let schema = previous.schema.clone();
        let permit = cpu(table).await?;
        let limit = table.service.config.compaction.memory_bytes;
        let (roots, rows) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _workspace = workspace;
            let mut readers = Vec::with_capacity(relocation.mapping.inputs.len());
            for index in 0..relocation.mapping.inputs.len() {
                readers.push(None);
                // Open lazily: an untouched input does not require mapping I/O.
                if roots.base_overlay().contains_key(
                    &crate::storage::analytics::page::FileKey::from_file(
                        relocation.mapping.inputs[index].data(),
                    ),
                ) {
                    let mut reader = relocation.mapping.open(index)?;
                    reader.work = Some(relocation.page_work.clone());
                    readers[index] = Some(reader);
                }
            }
            roots.remap_overlay(
                &schema,
                &relocation.mapping.inputs,
                &relocation.outputs,
                |input, old| {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(EngineError::MaintenanceDeadline {
                            phase: "compaction overlay",
                        });
                    }
                    let position = readers[input]
                        .as_mut()
                        .ok_or_else(|| checkpoint::corrupt("missing overlay mapping reader"))?
                        .lookup(old)?;
                    if relocation
                        .deleted
                        .get(position.output)
                        .is_none_or(|deleted| deleted.contains(position.ordinal))
                    {
                        return Err(checkpoint::corrupt(
                            "compaction overlay maps deleted output",
                        ));
                    }
                    Ok((position.output, position.ordinal))
                },
                handoff,
                limit,
            )
        })
        .await
        .map_err(error)??;
        #[cfg(test)]
        table
            .analytics_overlay_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        let _ = rows;
        return Ok(Arc::new(ReadView {
            protection: previous.protection.clone(),
            reader: None,
            schema: previous.schema.clone(),
            history_format: previous.history_format.clone(),
            base: Some(manifest),
            directories: Some(snapshot),
            resident: None,
            epoch: previous.epoch + 1,
            queryable: previous.queryable,
            roots: Arc::new(roots),
            tail: pin,
        }));
    }
    #[cfg(test)]
    table
        .analytics_full_rebases
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut roots = IndexSnapshot::empty(&table.definition);
    let mut through = pin.interval().0;
    while through < pin.interval().1 {
        let next = pin.subinterval(through, pin.interval().1)?;
        let old_roots = Arc::new(roots);
        let input = old_roots.clone();
        let definition = table.definition.clone();
        let config = table.service.config.write.clone();
        let lease = workspace.clone();
        let permit = cpu(table).await?;
        let built = tokio::task::spawn_blocking(move || {
            let _cpu = permit;
            let _lease = lease;
            crate::index::snapshot::build(&input, &definition, &next, &config, || false)
        })
        .await
        .map_err(error)??;
        if built.through <= through {
            return Err(checkpoint::corrupt("analytics survivor progress"));
        }
        let prior = ReadView {
            protection: previous.protection.clone(),
            reader: None,
            schema: previous.schema.clone(),
            history_format: previous.history_format.clone(),
            base: Some(manifest.clone()),
            directories: Some(snapshot.clone()),
            resident: None,
            epoch: previous.epoch,
            queryable: through,
            roots: old_roots,
            tail: pin.clone(),
        };
        let built = super::indexing::resolve_base(
            table,
            &prior,
            snapshot.clone(),
            built,
            workspace.clone(),
            deadline.into_std(),
        )
        .await?;
        through = built.through;
        roots = built.roots;
    }
    roots.adopt_handoff(handoff)?;
    if tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "analytics survivor rebase",
        });
    }
    Ok(Arc::new(ReadView {
        protection: previous.protection.clone(),
        reader: None,
        schema: previous.schema.clone(),
        history_format: previous.history_format.clone(),
        base: Some(manifest),
        directories: Some(snapshot),
        resident: None,
        epoch: previous.epoch + 1,
        queryable: previous.queryable,
        roots: Arc::new(roots),
        tail: pin,
    }))
}
