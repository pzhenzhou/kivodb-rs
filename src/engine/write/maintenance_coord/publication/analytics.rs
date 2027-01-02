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
use crate::index::IndexSnapshot;
use crate::object_store::{ObjectIdentity, ObjectKey, control};
use crate::resources::{Claim, Lease, Loan, Retained};
use crate::storage::analytics::{ObjectKind, ObjectRef};
use crate::visibility::ReadView;
use crate::write::checkpoint_state::{CatchUp, InstallMode, Step, UploadEvent, remote_error};
use crate::write::lanes::{IndexPause, PauseKind};
use crate::write::proposal::{Proposal, ProposalMode};
use crate::write::table_core::Table;
use crate::write::{failed, indexing};
use crate::{checkpoint, common};

/// Freeze drives remote requests. Charge only the polls that execute work.
async fn with_cpu<T>(
    table: &Table,
    work: impl Future<Output = Result<T, EngineError>>,
) -> Result<T, EngineError> {
    let mut work = std::pin::pin!(work);
    let mut acquire = std::pin::pin!(cpu(table));
    std::future::poll_fn(|cx| {
        let _permit = std::task::ready!(acquire.as_mut().poll(cx))?;
        let result = work.as_mut().poll(cx);
        if result.is_pending() {
            acquire.set(cpu(table));
        }
        result
    })
    .await
}

pub(super) async fn start_analytics(
    table: &Arc<Table>,
    remote: &Remote,
    head: Head,
    id: String,
    proposal: Arc<dyn Proposal>,
) -> Result<CommitPoint, EngineError> {
    let capture = proposal.view().clone();
    let carry = matches!(
        proposal.mode(),
        ProposalMode::OrdinalMaintenance | ProposalMode::DirectRetirement
    );
    let physical_rewrite = proposal.mode() == ProposalMode::PhysicalRewrite;
    if carry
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
    let deadline = if physical_rewrite {
        deadline.min(tokio::time::Instant::now() + crate::write::proposal::PHYSICAL_LANE)
    } else {
        deadline
    };
    hook(table, CheckpointPhase::Upload).await;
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
    let owner = table.clone();
    let result =
        task::spawn(async move { with_cpu(&owner, build.freeze(head_view, deadline)).await }).await;
    let stats = proposal.stats();
    // A reversible handoff retains the cumulative writer. Only the final
    // freeze contributes its upload totals to checkpoint statistics.
    if let Ok(Err(
        e @ EngineError::ResourceExhausted {
            resource: "physical catch-up required" | "physical exact rollover",
        },
    )) = &result
    {
        return Err(e.clone());
    }
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .record_upload(UploadEvent::Frozen(&stats, &head.current.history, &id));
    // Freeze can reject a stale plan after uploading its immutable objects.
    // Snapshot cumulative writer counters before propagating any failure.
    if proposal.compacting() {
        crate::write::table_core::compaction_update(table, |state| {
            state.record_uploads(Some(&id), &stats);
            Ok(())
        })?;
    }
    let mut frozen = result.map_err(error)?.map_err(|failure| match failure {
        EngineError::Object(source) => EngineError::RemotePublication {
            identity: Arc::new(head.current.history.clone()),
            publication_id: id.clone(),
            phase: RemotePhase::Artifact,
            key: stats.last_key.clone(),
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
    let manifest_size = frozen.bytes.len() as u64;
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
    .await;
    // Only failed dispatches consume the retry allowance. Deadline and quota
    // refusals before a put do not count as attempts.
    let attempts = config.retry_attempts - remaining + usize::from(manifest.is_ok());
    let manifest_attempt_bytes = manifest_size.saturating_mul(attempts as u64);
    if proposal.compacting() {
        crate::write::table_core::compaction_update(table, |state| {
            state.record_manifest(&id, attempts as u64, manifest_attempt_bytes);
            if manifest.is_err() {
                return Ok(());
            }
            state.reconcile(
                &id,
                &stats,
                manifest_attempt_bytes,
                table.checkpoint_timings.publication_times(),
            )
        })?;
    }
    let manifest = manifest?;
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
    let installation =
        crate::write::exact::stage(table, &frozen.snapshot, physical_rewrite).await?;
    let (prepared, mode) = if carry {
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
        (Arc::new(template), InstallMode::Carry)
    } else if let Some(relocation) = frozen.relocation {
        table
            .checkpoint
            .lock()
            .map_err(|_| failed())?
            .set_step(Step::PrepareInstall);
        hook(table, CheckpointPhase::PrepareInstall).await;
        let template = ReadView {
            directories: Some(Arc::new(frozen.snapshot)),
            base: Some(manifest.clone()),
            protection: Some(pin),
            reader: None,
            ..capture.as_ref().clone()
        };
        let (prepared, physical) = super::physical::prepare(table, relocation, template).await?;
        (prepared, InstallMode::Physical(Box::new(physical)))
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
        let (completion, file_capacity) = if advancing {
            IndexSnapshot::completion_bytes(
                write,
                snapshot.files.as_ref().map_or(0, |f| f.directory.len()),
            )?
        } else {
            (write.index_handoff_bytes, 0)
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
            let suffix = if snapshot
                .files
                .as_ref()
                .is_some_and(|files| files.directory.len() as u64 > file_capacity)
            {
                let remaining = file_capacity
                    .checked_sub(roots.overlays().len() as u64)
                    .ok_or(EngineError::ResourceExhausted {
                        resource: "checkpoint completion",
                    })?;
                Some(super::physical::reserve_suffix(
                    table,
                    &capture,
                    completed_h,
                    remaining,
                    crate::index::snapshot::remap::RemapPricing::Advancing,
                )?)
            } else {
                None
            };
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
                _suffix: suffix,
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
                publication.index.pause = Some(IndexPause {
                    kind: if physical_rewrite {
                        PauseKind::PhysicalRewrite
                    } else {
                        PauseKind::LegacySameC
                    },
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
        installation,
        mode,
        catalog: frozen.catalog,
        manifest_attempt_bytes,
        original: head,
        current,
        bytes,
        prepared,
        fence: Default::default(),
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

async fn prepare_analytics(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    snapshot: Arc<DirectorySnapshot>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: Lease,
    workspace: Arc<Loan>,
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
    drop((workspace, handoff));
    #[cfg(test)]
    table.analytics_full_rebases.fetch_add(1, Ordering::Relaxed);
    let roots = previous.roots.clone();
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

#[tokio::test(start_paused = true)]
async fn m9_s1a_remote_wait_returns_compute_permit() {
    use crate::api::ServiceLifecycle;
    use crate::write::tests::{config, fixture};
    let dir = tempfile::tempdir().unwrap();
    let (_wal, _service, tables) = fixture(&config(&dir), &["cpu"]).await;
    let table = &tables[0].inner;
    let slots = &table.service.checkpoint_cpu;
    let before = slots.available_permits();
    let (send, wait) = tokio::sync::oneshot::channel();
    let mut freeze = Box::pin(with_cpu(table, async {
        assert_eq!(slots.available_permits(), before - 1);
        wait.await.unwrap();
        assert_eq!(slots.available_permits(), before - 1);
        Ok(())
    }));
    assert!(futures_util::poll!(&mut freeze).is_pending());
    assert_eq!(slots.available_permits(), before);
    send.send(()).unwrap();
    freeze.await.unwrap();
    assert_eq!(slots.available_permits(), before);
    tables[0].close().await.unwrap();
}
