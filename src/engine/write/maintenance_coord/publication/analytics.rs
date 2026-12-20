//! Analytics proposal publication adapters.
use std::mem;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use tokio::task;

use super::current::resolve;
use super::install::{hook, unpause};
use super::{PendingPublication, Remote, cpu, error, upload};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::{CommitPoint, CommitSeq};
use crate::directory::DirectorySnapshot;
use crate::domain::error::{EngineError, RemotePhase};
use crate::format::page::FileKey;
use crate::index::IndexSnapshot;
use crate::object_store::{ObjectIdentity, ObjectKey, control};
use crate::resources::{Claim, Lease, Loan, Retained};
use crate::storage::analytics::{ObjectKind, ObjectRef};
use crate::visibility::ReadView;
use crate::write::checkpoint_state::{CatchUp, InstallMode, Step, UploadEvent, remote_error};
use crate::write::proposal::{Proposal, ProposalMode, Relocation};
use crate::write::table_core::Table;
use crate::write::{failed, indexing};
use crate::{checkpoint, common};

pub(super) async fn start_analytics(
    table: &Arc<Table>,
    remote: &Remote,
    head: Head,
    id: String,
    proposal: Arc<dyn Proposal>,
) -> Result<CommitPoint, EngineError> {
    let capture = proposal.view().clone();
    let ordinal = proposal.mode() == ProposalMode::OrdinalMaintenance;
    let physical_rewrite = proposal.mode() == ProposalMode::PhysicalRewrite;
    if ordinal
        && (capture.identity() != &head.current.history
            || capture.base_manifest() != Some(&head.current.manifest)
            || capture.checkpoint_csn() != head.current.checkpoint
            || capture.indexed_csn() != head.current.checkpoint
            || capture
                .directories()
                .is_none_or(|v| v.generation != head.current.generation))
    {
        return Err(EngineError::CompactionNoBenefit);
    }
    if (!proposal.compacting()
        && (capture.base_manifest() != Some(&head.current.manifest)
            || capture.checkpoint_csn() != head.current.checkpoint))
        || capture.indexed_csn() < capture.checkpoint_csn()
        || (capture.indexed_csn() == capture.checkpoint_csn()
            && !proposal.compacting()
            && !capture
                .directories()
                .and_then(|snapshot| snapshot.files.as_ref())
                .map_or(Ok(false), |files| {
                    files.has_uncovered_files().map_err(checkpoint::corrupt)
                })?
            && !table
                .service
                .exact_maintenance
                .requested(capture.identity())?)
    {
        return Err(checkpoint::corrupt("analytics publication parent"));
    }
    if !table.pk_source.lock().map_err(|_| failed())?.available() {
        return Err(EngineError::Unsupported {
            operation: "analytics PK reader",
        });
    }
    let config = &table.service.config.checkpoint;
    let deadline = table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .require_round_deadline()?;
    hook(table, CheckpointPhase::Upload).await;
    let permit = cpu(table).await?;
    let head_view = table
        .publication
        .lock()
        .map_err(|_| failed())?
        .index
        .view
        .clone();
    if head_view.base_manifest() != Some(&head.current.manifest)
        || head_view.identity() != &head.current.history
    {
        return Err(checkpoint::corrupt("compaction publication head changed"));
    }
    let build = proposal.clone();
    let result = task::spawn(async move {
        let _permit = permit;
        build.freeze(head_view, deadline).await
    })
    .await
    .map_err(error)?;
    let stats = proposal.stats();
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .record_upload(UploadEvent::Frozen(&stats, &head.current.history, &id));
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
    table
        .checkpoint
        .lock()
        .map_err(|_| checkpoint::corrupt("publication state poisoned"))?
        .verify_freeze_owner(&proposal, &id)?;
    if head.current.generation.checked_add(1) != Some(frozen.snapshot.generation)
        || physical_rewrite != frozen.relocation.is_some()
        || frozen.snapshot.identity != head.current.history
        || frozen.snapshot.checkpoint
            != if physical_rewrite {
                head.current.checkpoint
            } else {
                capture.indexed_csn()
            }
    {
        return Err(checkpoint::corrupt("analytics frozen capture"));
    }
    frozen.snapshot.validate_pk_coverage()?;
    let mut remaining = config.retry_attempts;
    let key =
        ObjectKey::new(format!("rust-analytics-1/checkpoint/{id}/manifest.json")).map_err(error)?;
    let manifest = upload(
        table,
        remote,
        key,
        frozen.bytes,
        deadline,
        &mut remaining,
        RemotePhase::RemoteManifest,
        &id,
        frozen.upload_work.as_deref(),
    )
    .await?;
    frozen.snapshot.manifest = Some(Arc::new(
        ObjectRef::new(
            manifest.key.as_str().into(),
            manifest.version.0.clone(),
            manifest.length,
            manifest.sha256,
            ObjectKind::Manifest,
        )
        .map_err(checkpoint::corrupt)?,
    ));
    frozen.snapshot.validate(&table.definition)?;
    let pin = frozen.construction.adopt(manifest.clone())?;
    frozen.snapshot.lease = Some(Retained::new((frozen.snapshot.lease.take(), pin.clone())));
    drop(frozen.construction);
    drop(proposal);
    let (prepared, mode) = if ordinal {
        table
            .checkpoint
            .lock()
            .map_err(|_| failed())?
            .set_step(Step::PrepareInstall);
        hook(table, CheckpointPhase::PrepareInstall).await;
        // Only the new base participates in the switch. Q can move until then.
        let template = ReadView {
            directories: Some(Arc::new(frozen.snapshot)),
            base: Some(manifest.clone()),
            protection: Some(pin),
            reader: None,
            ..capture.as_ref().clone()
        };
        (Arc::new(template), InstallMode::OrdinalMaintenance)
    } else {
        // Handoff work borrows only the reserved maintenance workspace.
        let workspace = Arc::new(
            tokio::time::timeout_at(
                deadline,
                table
                    .service
                    .handoff_workspace
                    .borrow(table.service.config.write.index_workspace_bytes),
            )
            .await
            .map_err(|_| EngineError::MaintenanceDeadline {
                phase: "analytics prepare",
            })??,
        );
        if tokio::time::Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "analytics prepare",
            });
        }
        let snapshot = Arc::new(frozen.snapshot);
        let advancing = snapshot.checkpoint > head.current.checkpoint;
        let write = &table.service.config.write;
        // Compaction owns its relocation estimate. For advancing checkpoints,
        // protect the frozen shape before any irreversible remote operation.
        let completion = if advancing {
            IndexSnapshot::completion_bytes(
                write,
                snapshot.files.as_ref().map_or(0, |f| f.directory.len()),
            )?
        } else {
            write.index_handoff_bytes
        };
        let mut handoff = table.service.resources.reserve(
            &mut table.service.resources.lock(),
            vec![Claim::global(
                "index handoff",
                completion,
                write.index_handoff_pool_bytes,
            )],
            "before analytics handoff",
        )?;
        if advancing {
            table
                .checkpoint
                .lock()
                .map_err(|_| failed())?
                .set_step(Step::PrepareInstall);
            hook(table, CheckpointPhase::PrepareInstall).await;
            let seed = pre_resolve_survivors(table, &head, &snapshot, &workspace, deadline).await?;
            let target = snapshot.checkpoint;
            let (completed_h, mut roots, mask_bytes) = seed.map_or_else(
                || (target, IndexSnapshot::empty(&table.definition), 0),
                |s| (s.indexed_csn, s.resolved, s.mask_bytes),
            );
            let tail = capture.tail().subinterval(target, target)?;
            let template = ReadView {
                protection: Some(pin),
                reader: None,
                schema: capture.schema.clone(),
                history_format: capture.history_format.clone(),
                base: Some(manifest.clone()),
                directories: Some(snapshot),
                view_generation: 0,
                indexed_csn: target,
                roots: Arc::new(IndexSnapshot::empty(&table.definition)),
                tail,
            };
            drop(workspace);
            roots.fund_handoff(&mut handoff, mask_bytes)?;
            let state = CatchUp {
                completed_h,
                roots: Arc::new(roots),
                work: None,
                handoff,
                mask_bytes,
            };
            (
                Arc::new(template),
                InstallMode::Advancing(Box::new(Mutex::new(Some(state)))),
            )
        } else {
            let pause = common::identity::fresh_id();
            let (previous, old) = {
                let mut publication = table.publication.lock().map_err(|_| failed())?;
                if publication.index.pause.is_some()
                    || publication.index.view.base.as_ref() != Some(&head.current.manifest)
                {
                    return Err(checkpoint::corrupt("stale analytics parent"));
                }
                let mut checkpoint = table.checkpoint.lock().map_err(|_| failed())?;
                let mut view = (*publication.index.view).clone();
                view.view_generation = view.view_generation.checked_add(1).ok_or_else(failed)?;
                let previous = Arc::new(view);
                let old = mem::replace(&mut publication.index.view, previous.clone());
                #[cfg(test)]
                table
                    .publication_hooks
                    .pause_acquisitions
                    .fetch_add(1, Ordering::Relaxed);
                publication.index.pause = Some(crate::write::lanes::IndexPause {
                    physical_rewrite,
                    started_at: std::time::Instant::now(),
                    id: pause.clone(),
                });
                checkpoint.set_step(Step::PrepareInstall);
                (previous, old)
            };
            drop(old);
            hook(table, CheckpointPhase::PrepareInstall).await;
            let prepared = match prepare_analytics(
                table,
                previous,
                snapshot,
                manifest.clone(),
                &pause,
                handoff,
                workspace,
                deadline,
                frozen.relocation,
            )
            .await
            {
                Ok(mut view) => {
                    view.protection = Some(pin);
                    Arc::new(view)
                }
                Err(error) => {
                    unpause(table, &pause);
                    return Err(error);
                }
            };
            if tokio::time::Instant::now() >= deadline {
                unpause(table, &pause);
                return Err(EngineError::MaintenanceDeadline {
                    phase: "analytics prepare",
                });
            }
            (prepared, InstallMode::Paused(pause))
        }
    };
    drop(capture);
    if tokio::time::Instant::now() >= deadline {
        if let Some(owner) = mode.pause() {
            unpause(table, owner);
        }
        return Err(EngineError::MaintenanceDeadline {
            phase: "analytics prepare",
        });
    }
    let current = Current {
        format: head.current.format,
        index_format: head.current.index_format.clone(),
        history: head.current.history.clone(),
        generation: head.current.generation + 1,
        checkpoint: prepared.checkpoint_csn(),
        publication: id.clone(),
        fence: head.current.fence.clone(),
        manifest,
    };
    let bytes = match control::encode(&current, CURRENT_POINTER_BYTES) {
        Ok(bytes) => bytes,
        Err(error) => {
            if let Some(owner) = mode.pause() {
                unpause(table, owner);
            }
            return Err(remote_error(error));
        }
    };
    let authority = table
        .service
        .protection
        .prepare_authority(&current, prepared.protection.as_deref())
        .inspect_err(|_| {
            if let Some(owner) = mode.pause() {
                unpause(table, owner);
            }
        })?;
    let pending = Arc::new(PendingPublication {
        confirmed: Default::default(),
        authority,
        mode,
        catalog: frozen.catalog,
        original: head,
        current,
        bytes,
        prepared,
        fence: Mutex::new(None),
    });
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .set_pending_and_publish(pending.clone());
    hook(table, CheckpointPhase::Publish).await;
    #[cfg(test)]
    crate::write::recovery_crashpoint("before_cas");
    resolve(table, remote, pending, false, deadline, remaining).await
}
struct PreResolvedSurvivors {
    indexed_csn: CommitSeq,
    resolved: IndexSnapshot,
    mask_bytes: u64,
}

/// Seed one private endpoint against the new base before CAS. Q stays live.
async fn pre_resolve_survivors(
    table: &Arc<Table>,
    head: &Head,
    snapshot: &Arc<DirectorySnapshot>,
    workspace: &Arc<Loan>,
    deadline: tokio::time::Instant,
) -> Result<Option<PreResolvedSurvivors>, EngineError> {
    let pre_view = {
        let publication = table.publication.lock().map_err(|_| failed())?;
        if publication.index.pause.is_some()
            || publication.index.view.base.as_ref() != Some(&head.current.manifest)
        {
            return Err(checkpoint::corrupt("stale analytics parent"));
        }
        let view = publication.index.view.clone();
        if view.indexed_csn <= snapshot.checkpoint {
            return Ok(None);
        }
        view
    };
    let indexed_csn = pre_view.indexed_csn;
    let source = pre_view.roots.clone();
    let checkpoint = snapshot.checkpoint;
    let schema = pre_view.schema.clone();
    let pin = pre_view
        .tail()
        .subinterval(checkpoint, pre_view.indexed_csn())?;
    let dirs = snapshot.clone();
    let limit = table.service.config.write.index_workspace_bytes;
    let mut rebased = super::on_cpu(table, move || {
        let mut roots = source.rebase_survivors(checkpoint);
        roots.rebind(
            &schema,
            &dirs,
            &pin,
            pre_view.roots(),
            pre_view.directories().map(AsRef::as_ref),
            limit,
        )?;
        Ok::<_, EngineError>(roots)
    })
    .await??;
    let mask_bytes = indexing::resolve_base(
        table,
        crate::index::snapshot::BaseInput::Rebased,
        snapshot.clone(),
        &mut rebased,
        workspace.clone(),
        deadline.into_std(),
    )
    .await?;
    Ok(Some(PreResolvedSurvivors {
        indexed_csn,
        resolved: rebased,
        mask_bytes,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn prepare_analytics(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    snapshot: Arc<DirectorySnapshot>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: Lease,
    workspace: Arc<Loan>,
    deadline: tokio::time::Instant,
    relocation: Option<Relocation>,
) -> Result<ReadView, EngineError> {
    let mut idle = table.index_idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(error)?;
    }
    let pin = {
        let p = table.publication.lock().map_err(|_| failed())?;
        if p.index.pause.as_ref().map(|owner| owner.id.as_str()) != Some(pause) {
            return Err(checkpoint::corrupt("lost analytics pause"));
        }
        p.runs.pin(
            table.definition.identity().clone(),
            snapshot.checkpoint,
            previous.indexed_csn,
        )?
    };
    let roots = if let Some(relocation) = relocation {
        let roots = previous.roots.clone();
        let schema = previous.schema.clone();
        let permit = cpu(table).await?;
        let limit = table.service.config.compaction.memory_bytes;
        let (roots, rows) =
            task::spawn_blocking(move || {
                let _permit = permit;
                let _workspace = workspace;
                let mut readers = Vec::with_capacity(relocation.mapping.inputs.len());
                for index in 0..relocation.mapping.inputs.len() {
                    readers.push(None);
                    // Open lazily: an untouched input does not require mapping I/O.
                    if roots
                        .overlay_for(&FileKey::from_file(relocation.mapping.inputs[index].data()))
                        .is_some()
                        || roots.updates().contains(&crate::index::Container::Base(
                            FileKey::from_file(relocation.mapping.inputs[index].data()),
                        ))
                    {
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
                            .is_none_or(|deleted| deleted.binary_search(&position.ordinal).is_ok())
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
            .fetch_add(rows, Ordering::Relaxed);
        #[cfg(not(test))]
        let _ = rows;
        Arc::new(roots)
    } else {
        // Same-C coverage preserves physical positions and tail ownership.
        #[cfg(test)]
        table.analytics_full_rebases.fetch_add(1, Ordering::Relaxed);
        previous.roots.clone()
    };
    Ok(ReadView {
        protection: None,
        reader: None,
        schema: previous.schema.clone(),
        history_format: previous.history_format.clone(),
        base: Some(manifest),
        directories: Some(snapshot),
        view_generation: previous.view_generation.checked_add(1).ok_or_else(failed)?,
        indexed_csn: previous.indexed_csn,
        roots,
        tail: pin,
    })
}
