//! One service-owned checkpoint publication. Retry windows retain the exact CAS
//! and prepared installation; neither observers nor transport own this protocol.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::watch;

use super::{ReadView, Table, WriteTable};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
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
    limits: Limits,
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
pub(super) struct Pending {
    pub id: String,
    original: Head,
    current: Current,
    bytes: ObjectBytes,
    prepared: Arc<ReadView>,
    pause: String,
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
        s.head = Some(head);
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
        let bundle = s.bundle.as_ref().ok_or_else(super::failed)?;
        let manifest = bundle.manifest.clone();
        let path = bundle.directory.path.clone();
        let id = manifest.publication.clone();
        s.active = true;
        s.used = true;
        s.started = Some(std::time::Instant::now());
        s.attempts = 0;
        s.phase = CheckpointPhase::Upload;
        s.failure = None;
        s.published = watch::channel(None).0;
        let ticket = PublicationTicket {
            publication_id: id,
            completion: s.published.subscribe(),
        };
        self.inner.checkpoint_idle.send_replace(false);
        let table = self.inner.clone();
        self.inner
            .service
            .scheduler
            .publication(self.inner.clone(), async move {
                start(&table, &remote, head, manifest, path).await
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

    /// Fence the observed CURRENT before deciding this retained proposal. A
    /// confirmed fence makes delayed original CAS attempts obsolete. This is a
    /// recovery entry for this live history, not general nonempty-base startup.
    pub fn recover_publication(
        &self,
        publication_id: &str,
    ) -> Result<PublicationTicket, EngineError> {
        self.resume(publication_id, true)
    }

    fn resume(&self, id: &str, fence: bool) -> Result<PublicationTicket, EngineError> {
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
        let remote = s.remote.clone().ok_or_else(super::failed)?;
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
                    resolve(&table, &remote, pending, true).await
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
    s.failure = result.as_ref().err().cloned();
    if s.pending.is_none() && result.is_err() {
        s.phase = CheckpointPhase::LocalReady;
    }
    s.published.send_replace(Some(result));
    table.checkpoint_idle.send_replace(true);
    drop(s);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}
fn base_admission(table: &Table) -> Result<Arc<tokio::sync::OwnedSemaphorePermit>, EngineError> {
    let current = table
        .publication
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .2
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
        .map_err(|_| EngineError::ResourceExhausted {
            resource: "checkpoint resident base admission",
        })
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
    let admission = base_admission(table)?;
    // Reserve resident handoff before taking the Q pause. Old views retain their
    // own reservation; failure cannot revoke them to make space.
    let lease = Arc::new(
        table
            .service
            .resident_space
            .clone()
            .try_acquire_many_owned(c.memory_bytes as u32)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "checkpoint resident ownership",
            })?,
    );
    let prefix = format!(
        "rust-v1/tables/{}/{}/artifacts/{}",
        manifest.history.table_id, manifest.history.history_epoch, manifest.publication
    );
    let mut objects = Vec::with_capacity(manifest.artifacts.len());
    let upload_deadline = remote.limits.deadline();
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
        let key = ObjectKey::new(format!("{prefix}/{}", a.name)).map_err(error)?;
        objects.push(
            io::immutable(remote, key, bytes, &remote.limits, upload_deadline)
                .await
                .map_err(remote_error)?,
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
    let manifest_id = io::immutable(
        remote,
        crate::authority::manifest_key(&manifest.history, &manifest.publication).map_err(error)?,
        bytes,
        &remote.limits,
        upload_deadline,
    )
    .await
    .map_err(remote_error)?;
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
    let pause = crate::common::identity::fresh_id();
    let (previous, old) = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.2.pause.is_some() || p.2.view.base.as_ref() != Some(&head.current.manifest) {
            return Err(checkpoint::corrupt("stale install parent"));
        }
        let mut view = (*p.2.view).clone();
        view.epoch += 1;
        let previous = Arc::new(view);
        let old = std::mem::replace(&mut p.2.view, previous.clone());
        p.2.pause = Some(pause.clone());
        (previous, old)
    };
    drop(old);
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .paused_at = Some(std::time::Instant::now());
    hook(table, CheckpointPhase::PrepareInstall).await;
    let result = prepare(table, previous, Arc::new(base), manifest_id, &pause).await;
    let prepared = match result {
        Ok(view) => view,
        Err(e) => {
            unpause(table, &pause);
            return Err(e);
        }
    };
    let current = Current {
        format: 1,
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
        original: head,
        current,
        bytes,
        prepared,
        pause,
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
    resolve(table, remote, pending, false).await
}
async fn prepare(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    base: Arc<checkpoint::BaseState>,
    manifest: ObjectIdentity,
    pause: &str,
) -> Result<Arc<ReadView>, EngineError> {
    let mut idle = table.index_idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(error)?;
    }
    let pin = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.2.pause.as_deref() != Some(pause) {
            return Err(checkpoint::corrupt("lost Q pause"));
        }
        p.0.pin(
            table.definition.identity().clone(),
            base.manifest.target,
            previous.queryable,
        )?
    };
    let permit = cpu(table).await?;
    let mut config = table.service.config.write.clone();
    config.index_workspace_bytes = table
        .service
        .config
        .checkpoint
        .memory_bytes
        .saturating_sub(base.bytes);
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
        Ok(Arc::new(ReadView {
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
) -> Result<RevisionToken, EngineError> {
    let deadline = remote.limits.deadline();
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..remote.limits.objects.resolution_attempts {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .attempts += 1;
        match io::put(
            remote,
            key.clone(),
            pending.bytes.clone(),
            WriteCondition::IfVersion(pending.original.version.clone()),
            &remote.limits,
            deadline,
        )
        .await
        {
            Ok(identity) => {
                return install(
                    table,
                    &pending,
                    Head {
                        current: pending.current.clone(),
                        version: identity.version,
                    },
                )
                .await;
            }
            Err(ObjectError::OutcomeUnknown(_)) => {
                uncertain = true;
                phase(table, CheckpointPhase::Resolve);
                block(table, unknown(table, &pending.id));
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
            &remote.limits,
            deadline,
        )
        .await
            && object.bytes.as_slice() == pending.bytes.as_slice()
        {
            return install(
                table,
                &pending,
                Head {
                    current: pending.current.clone(),
                    version: object.identity.version,
                },
            )
            .await;
        }
        // Old CURRENT and retry precondition failures prove nothing about the
        // original attempt. No new condition or proposal is constructed here.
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
    let deadline = remote.limits.deadline();
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..remote.limits.objects.resolution_attempts {
        let observed = match io::read(
            remote,
            ReadTarget::Latest(key.clone()),
            64 << 10,
            &remote.limits,
            deadline,
        )
        .await
        {
            Ok(o) => o,
            Err(_) => continue,
        };
        let mut current: Current =
            io::decode(observed.bytes.as_slice(), 64 << 10).map_err(remote_error)?;
        let committed = same_pointer(&current, &pending.current);
        if !committed && !same_pointer(&current, &pending.original.current) {
            let e = error("divergent CURRENT requires database recovery");
            block(table, e.clone());
            return Err(e);
        }
        current.fence = crate::common::identity::fresh_id();
        let bytes = io::encode(&current, 64 << 10).map_err(remote_error)?;
        let confirmed = match io::put(
            remote,
            key.clone(),
            bytes.clone(),
            WriteCondition::IfVersion(observed.identity.version),
            &remote.limits,
            deadline,
        )
        .await
        {
            Ok(id) => Some(id),
            Err(ObjectError::OutcomeUnknown(_)) => io::read(
                remote,
                ReadTarget::Latest(key.clone()),
                64 << 10,
                &remote.limits,
                deadline,
            )
            .await
            .ok()
            .filter(|o| o.bytes.as_slice() == bytes.as_slice())
            .map(|o| o.identity),
            Err(_) => None,
        };
        if let Some(id) = confirmed {
            let head = Head {
                current,
                version: id.version,
            };
            if committed {
                return install(table, &pending, head).await;
            }
            {
                let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
                s.head = Some(head);
                s.pending = None;
                s.blocked = None;
            }
            unpause(table, &pending.pause);
            return Err(EngineError::Conflict {
                reason: "fence confirmed original publication did not commit".into(),
            });
        }
    }
    Err(unknown(table, &pending.id))
}
fn same_pointer(a: &Current, b: &Current) -> bool {
    a.format == b.format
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
    let old = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.2.pause.as_ref() != Some(&pending.pause)
            || p.2.view.base.as_ref() != Some(&pending.original.current.manifest)
            || p.2.view.queryable != pending.prepared.queryable
            || p.2.view.epoch.checked_add(1) != Some(pending.prepared.epoch)
        {
            drop(p);
            let e =
                error("confirmed checkpoint lost installation ownership; fenced recovery required");
            block(table, e.clone());
            return Err(e);
        }
        let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        p.2.checkpoint_raw_bytes = p.0.prefix_bytes(pending.current.checkpoint);
        let old = std::mem::replace(&mut p.2.view, pending.prepared.clone());
        p.2.pause = None;
        s.head = Some(head);
        s.paused_at = None;
        s.pending = None;
        s.blocked = None;
        // Charge retired owners atomically with the new visible base.
        super::maintenance::installed(table, &old, pending.current.checkpoint);
        // I, the complete result root, and accepted membership are untouched.
        old
    };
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
        if p.2.pause.as_deref() != Some(pause) {
            return;
        }
        p.2.pause = None;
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
                .try_acquire_many_owned(c.memory_bytes as u32)
                .map_err(|_| EngineError::ResourceExhausted {
                    resource: "checkpoint recovery resident ownership",
                })?,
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
        let mut p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if p.0.ingested != 0 || !p.0.results.is_empty() {
            return Err(checkpoint::corrupt(
                "baseline must precede private WAL replay",
            ));
        }
        p.0.restore_results(&base, self.inner.service.config.write.retained_bytes)?;
        let view = Arc::new(ReadView {
            reader: None,
            schema: self.inner.definition.clone(),
            base: p.2.view.base.clone(),
            epoch: p.2.view.epoch + 1,
            queryable: base.manifest.target,
            roots: Arc::new(IndexSnapshot::empty(&self.inner.definition)),
            tail: p.0.pin(
                self.identity().clone(),
                base.manifest.target,
                base.manifest.target,
            )?,
            resident: Some(base),
        });
        let old = std::mem::replace(&mut p.2.view, view);
        drop(p);
        drop(old);
        Ok(())
    }
}

fn remote_error(e: CatalogError) -> EngineError {
    match e {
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
