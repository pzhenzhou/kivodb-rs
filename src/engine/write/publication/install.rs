//! Confirmed checkpoint installation and restored runtime state.
use std::fs::OpenOptions;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, mem};

use tokio::task;

use super::super::indexing::Scheduler;
use super::super::{RunStore, checkpointing, maintenance};
use super::{Pending, RemoteManifest, base_admission, block, error, finish, phase};
use crate::api::{CheckpointPhase, EngineError, RevisionToken};
use crate::authority::Head;
use crate::catalog::{CatalogError, persistence as io};
use crate::index::IndexSnapshot;
use crate::object_store::{ObjectBytes, ObjectError, ReadTarget};
use crate::write::{ReadView, Table, WriteTable};
use crate::{checkpoint, common};

pub(super) async fn install(
    table: &Arc<Table>,
    pending: &Pending,
    head: Head,
) -> Result<RevisionToken, EngineError> {
    #[cfg(test)]
    super::super::recovery_crashpoint("after_cas");
    phase(table, CheckpointPhase::Install);
    hook(table, CheckpointPhase::Install).await;
    // Upload attempt bytes of this compaction publication; the writer resets
    // them when each build starts.
    let uploaded = table
        .checkpoint
        .lock()
        .map_err(|_| super::super::failed())?
        .analytics_bundle
        .as_ref()
        .filter(|bundle| bundle.proposal.physical_rewrite())
        .map(|bundle| bundle.proposal.stats().attempt_bytes);
    super::super::exact::install_local(table, &pending.prepared).await?;
    let old = {
        let mut publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if publication.index.pause.as_ref() != Some(&pending.pause)
            || publication.index.view.base.as_ref() != Some(&pending.original.current.manifest)
            || publication.index.view.queryable != pending.prepared.queryable
            || publication.index.view.epoch.checked_add(1) != Some(pending.prepared.epoch)
        {
            drop(publication);
            let e =
                error("confirmed checkpoint lost installation ownership; fenced recovery required");
            block(table, e.clone());
            return Err(e);
        }
        let mut checkpoint_state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        publication.index.checkpoint_raw_bytes =
            publication.runs.prefix_bytes(pending.current.checkpoint);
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
        let old = mem::replace(&mut publication.index.view, pending.prepared.clone());
        publication.index.pause = None;
        checkpoint_state.head = Some(head);
        checkpoint_state.paused_at = None;
        checkpoint_state.pending = None;
        checkpoint_state.blocked = None;
        // Charge retired owners atomically with the new visible base.
        maintenance::installed(table, &old, pending.current.checkpoint);
        // I, the complete result root, and accepted membership are untouched.
        old
    };
    table
        .service
        .exact_maintenance
        .installed(&pending.prepared)?;
    // Catalog is advisory: a capacity failure pauses compaction, never flush.
    super::super::compaction::installed(
        table,
        pending.catalog.clone(),
        pending.current.checkpoint > old.checkpoint(),
        uploaded,
    )?;
    #[cfg(test)]
    super::super::recovery_crashpoint("after_install");
    drop(old);
    table.service.scheduler.request(table);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    Ok(RevisionToken {
        identity: pending.current.history.clone(),
        revision: pending.current.checkpoint,
    })
}
pub(super) fn unpause(table: &Arc<Table>, pause: &str) {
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

pub(super) async fn hook(_table: &Table, _phase: CheckpointPhase) {
    #[cfg(test)]
    _table.publication_hooks.at(_phase).await;
}

impl WriteTable {
    /// Load and verify the fenced checkpoint before private tail replay.
    pub(crate) async fn recover_base(
        &self,
    ) -> Result<Option<Arc<checkpoint::BaseState>>, EngineError> {
        let (head, remote) = {
            let checkpoint_state = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                checkpoint_state
                    .head
                    .clone()
                    .ok_or_else(super::super::failed)?,
                checkpoint_state
                    .remote
                    .clone()
                    .ok_or_else(super::super::failed)?,
            )
        };
        if head.current.checkpoint == 0 {
            return Ok(None);
        }
        let config = self.inner.service.config.checkpoint.clone();
        let admission = base_admission(&self.inner)?;
        let lease = Arc::new(
            self.inner
                .service
                .resident_space
                .clone()
                .try_acquire_many_owned(config.memory_bytes as u32)?,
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
            config.max_manifest_bytes,
            &remote.limits,
            remote.limits.deadline(),
        )
        .await
        .map_err(remote_error)?;
        let envelope: RemoteManifest =
            io::decode(object.bytes.as_slice(), config.max_manifest_bytes).map_err(remote_error)?;
        let proposal = &envelope.proposal;
        if proposal.validate(&config, self.inner.definition.limits())? != *self.inner.definition {
            return Err(checkpoint::corrupt("checkpoint Catalog schema mismatch"));
        }
        if envelope.format != 1
            || proposal.history != head.current.history
            || proposal.generation != head.current.generation
            || proposal.target != head.current.checkpoint
            || proposal.publication != head.current.publication
            || envelope.objects.len() != proposal.artifacts.len()
            || proposal.parent.is_none()
        {
            return Err(checkpoint::corrupt("remote checkpoint envelope identity"));
        }
        let path = PathBuf::from(&config.directory).join(common::identity::fresh_id());
        let directory = checkpoint::build::Directory::reserved(path.clone(), space);
        {
            let mut s = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.bundle = Some(checkpoint::Bundle {
                manifest: proposal.clone(),
                directory,
                report: checkpoint::LocalReady {
                    compaction: None,
                    target: RevisionToken {
                        identity: proposal.history.clone(),
                        revision: proposal.target,
                    },
                    publication: Some(proposal.publication.clone()),
                    utilization: Default::default(),
                },
            });
        }
        let prefix = format!(
            "rust-v1/tables/{}/{}/artifacts/{}",
            proposal.history.table_id, proposal.history.history_epoch, proposal.publication
        );
        let deadline = remote.limits.deadline();
        for (a, identity) in proposal.artifacts.iter().zip(&envelope.objects) {
            if identity.key.as_str() != format!("{prefix}/{}", a.name)
                || identity.length != a.bytes
                || identity.sha256 != a.sha256
            {
                return Err(checkpoint::corrupt("remote artifact descriptor identity"));
            }
            let object = io::read(
                remote.as_ref(),
                ReadTarget::Pinned(identity.clone()),
                config.max_object_bytes,
                &remote.limits,
                deadline,
            )
            .await
            .map_err(remote_error)?;
            self.save_recovery_file(path.join(&a.name), object.bytes, config.temp_bytes)
                .await?;
        }
        let bytes = ObjectBytes::new(
            proposal.encode(&config, self.inner.definition.limits())?,
            config.max_manifest_bytes,
        )
        .map_err(error)?;
        self.save_recovery_file(path.join("manifest.json"), bytes, config.temp_bytes)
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
        let base = task::spawn_blocking(move || {
            let _permit = permit;
            let mut base = checkpoint::load_resident(
                &path,
                envelope.proposal,
                envelope.objects,
                &config,
                &schema_limits,
                lease,
            )?;
            base._admission = Some(admission);
            Ok::<_, EngineError>(base)
        })
        .await
        .map_err(error)??;
        checkpointing::cleanup(&self.inner).await?;
        Ok(Some(Arc::new(base)))
    }

    async fn save_recovery_file(
        &self,
        path: PathBuf,
        bytes: ObjectBytes,
        limit: u64,
    ) -> Result<(), EngineError> {
        {
            let mut s = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let b = s.bundle.as_mut().ok_or_else(super::super::failed)?;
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
        task::spawn_blocking(move || {
            use std::io::Write;
            let _permit = permit;
            fs::create_dir_all(path.parent().ok_or_else(super::super::failed)?).map_err(error)?;
            let mut file = OpenOptions::new()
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
        let mut restored = RunStore::default();
        restored.restore_results(
            &base,
            self.inner.service.config.write.retained_bytes,
            &self.inner.service.resources,
        )?;
        let mut publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if publication.runs.ingested != 0 || !publication.runs.results.is_empty() {
            return Err(checkpoint::corrupt(
                "baseline must precede private WAL replay",
            ));
        }
        publication.runs = restored;
        let view = Arc::new(ReadView {
            protection: publication.index.view.protection.clone(),
            history_format: publication.index.view.history_format.clone(),
            directories: publication.index.view.directories.clone(),
            reader: None,
            schema: self.inner.definition.clone(),
            base: publication.index.view.base.clone(),
            epoch: publication.index.view.epoch + 1,
            queryable: base.manifest.target,
            roots: Arc::new(IndexSnapshot::empty(&self.inner.definition)),
            tail: publication.runs.pin(
                self.identity().clone(),
                base.manifest.target,
                base.manifest.target,
            )?,
            resident: Some(base),
        });
        let old = mem::replace(&mut publication.index.view, view);
        drop(publication);
        drop(old);
        Ok(())
    }
}

pub(in crate::write) fn remote_error(e: CatalogError) -> EngineError {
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

impl Scheduler {
    /// LocalReady already owns one of the finite checkpoint reservations. A
    /// publication occupies no CPU slot while it waits for the object store.
    pub(super) fn publication(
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
                let _ = super::super::compaction::begin_commit(&table);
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
                let _ = super::super::compaction::end_commit(&table, unresolved);
            }
            finish(&table, result);
        });
    }
}
