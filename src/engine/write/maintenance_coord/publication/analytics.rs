//! Analytics proposal publication adapters.
use std::mem;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use tokio::task;

use super::super::checkpoint_state::remote_error;
use super::super::indexing;
use super::super::proposal::{Proposal, Relocation};
use super::super::table_core::{Table, failed};
use super::current::resolve;
use super::install::{hook, unpause};
use super::{Pending, Remote, cpu, error, upload};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::RevisionToken;
use crate::directory::DirectorySnapshot;
use crate::domain::error::{EngineError, RemotePhase};
use crate::format::page::FileKey;
use crate::index::IndexSnapshot;
use crate::object_store::{ObjectIdentity, ObjectKey, control};
use crate::resources::{Claim, Lease, Loan, Retained};
use crate::storage::analytics::{ObjectKind, ObjectRef};
use crate::visibility::ReadView;
use crate::{checkpoint, common};

pub(super) async fn start_analytics(
    table: &Arc<Table>,
    remote: &Remote,
    head: Head,
    id: String,
    proposal: Arc<dyn Proposal>,
) -> Result<RevisionToken, EngineError> {
    let capture = proposal.view();
    if (!proposal.physical_rewrite()
        && (capture.base_manifest() != Some(&head.current.manifest)
            || capture.checkpoint() != head.current.checkpoint))
        || capture.queryable() < capture.checkpoint()
        || (capture.queryable() == capture.checkpoint()
            && !proposal.physical_rewrite()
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
    let config = &table.service.config.checkpoint;
    let deadline = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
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
        .unwrap_or_else(|e| e.into_inner())
        .record_freeze_stats(&stats, &head.current.history, &id);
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
    // The index turn must be able to finish while this publication waits for idle.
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
    // The fixed reservation covers every admitted survivor, including work
    // accepted while artifact upload ran. Configuration proves R <= this cap.
    let handoff = table.service.resources.reserve(
        &mut table.service.resources.lock(),
        vec![Claim::global(
            "index handoff",
            table.service.config.write.index_handoff_bytes,
            table.service.config.write.index_handoff_pool_bytes,
        )],
        "before analytics Q pause",
    )?;
    let snapshot = Arc::new(frozen.snapshot);
    let mut anchors = super::anchors::PreparedAnchors::default();
    anchors.prepare(table, snapshot.checkpoint).await?;
    let retired_data = frozen
        .relocation
        .as_ref()
        .map(|r| {
            r.mapping
                .inputs
                .iter()
                .map(|f| {
                    let object = f.data().data();
                    (*object.digest(), object.length())
                })
                .collect()
        })
        .unwrap_or_default();
    let pre_resolved = if frozen.relocation.is_none() {
        pre_resolve_survivors(table, &head, &snapshot, &manifest, &workspace, deadline).await?
    } else {
        None
    };
    if tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "analytics prepare",
        });
    }
    let pause = common::identity::fresh_id();
    let (previous, old) = {
        let mut publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if publication.index.pause.is_some()
            || publication.index.view.base.as_ref() != Some(&head.current.manifest)
        {
            return Err(checkpoint::corrupt("stale analytics parent"));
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
        .mark_paused();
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
        pre_resolved,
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
    if let Err(error) = anchors.prepare(table, prepared.checkpoint()).await {
        unpause(table, &pause);
        return Err(error);
    }
    if tokio::time::Instant::now() >= deadline {
        unpause(table, &pause);
        return Err(EngineError::MaintenanceDeadline {
            phase: "analytics prepare",
        });
    }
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
    let bytes = match control::encode(&current, CURRENT_POINTER_BYTES) {
        Ok(bytes) => bytes,
        Err(error) => {
            unpause(table, &pause);
            return Err(remote_error(error));
        }
    };
    let pending = Arc::new(Pending {
        retired_data,
        catalog: frozen.catalog,
        id,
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
        .set_pending_and_publish(pending.clone());
    hook(table, CheckpointPhase::Publish).await;
    #[cfg(test)]
    super::super::recovery_crashpoint("before_cas");
    let result = resolve(table, remote, pending, false, &anchors, deadline, remaining).await;
    if !anchors.is_empty() {
        super::release_roots(table, anchors).await;
    }
    result
}
pub(super) struct PreResolvedSurvivors {
    queryable: u64,
    source_roots: Arc<IndexSnapshot>,
    resolved: IndexSnapshot,
    overlay_bytes: u64,
}

/// Phase 1 of survivor rebase: resolve all currently-indexed survivors above
/// `snapshot.checkpoint` against the immutable new base BEFORE setting
/// `publication.index.pause`, so `Q` continues advancing uninterrupted.
async fn pre_resolve_survivors(
    table: &Arc<Table>,
    head: &Head,
    snapshot: &Arc<DirectorySnapshot>,
    manifest: &ObjectIdentity,
    workspace: &Arc<Loan>,
    deadline: tokio::time::Instant,
) -> Result<Option<PreResolvedSurvivors>, EngineError> {
    let (pre_view, pre_pin) = {
        let publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if publication.index.pause.is_some()
            || publication.index.view.base.as_ref() != Some(&head.current.manifest)
        {
            return Err(checkpoint::corrupt("stale analytics parent"));
        }
        let view = publication.index.view.clone();
        if view.queryable <= snapshot.checkpoint {
            return Ok(None);
        }
        let pin = publication.runs.pin(
            table.definition.identity().clone(),
            snapshot.checkpoint,
            view.queryable,
        )?;
        (view, pin)
    };
    let source = pre_view.roots.clone();
    let checkpoint = snapshot.checkpoint;
    let rebased = super::on_cpu(table, move || source.rebase_survivors(checkpoint)).await?;
    if rebased.primary().is_empty() {
        return Ok(None);
    }
    let prior = ReadView {
        protection: pre_view.protection.clone(),
        reader: None,
        schema: pre_view.schema.clone(),
        history_format: pre_view.history_format.clone(),
        base: Some(manifest.clone()),
        directories: Some(snapshot.clone()),
        epoch: pre_view.epoch,
        queryable: snapshot.checkpoint,
        roots: Arc::new(IndexSnapshot::empty(&table.definition)),
        tail: pre_pin,
    };
    let built = crate::index::snapshot::Built::from_rebased(rebased, pre_view.queryable);
    let resolved = indexing::resolve_base(
        table,
        &prior,
        snapshot.clone(),
        built,
        workspace.clone(),
        deadline.into_std(),
    )
    .await?;
    Ok(Some(PreResolvedSurvivors {
        queryable: pre_view.queryable,
        source_roots: pre_view.roots.clone(),
        resolved: resolved.roots,
        overlay_bytes: resolved.overlay_bytes,
    }))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_analytics(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    snapshot: Arc<DirectorySnapshot>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: Lease,
    workspace: Arc<Loan>,
    deadline: tokio::time::Instant,
    relocation: Option<Relocation>,
    pre_resolved: Option<PreResolvedSurvivors>,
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
        let (roots, rows) = task::spawn_blocking(move || {
            let _permit = permit;
            let _workspace = workspace;
            let mut readers = Vec::with_capacity(relocation.mapping.inputs.len());
            for index in 0..relocation.mapping.inputs.len() {
                readers.push(None);
                // Open lazily: an untouched input does not require mapping I/O.
                if roots
                    .base_overlay()
                    .contains_key(&FileKey::from_file(relocation.mapping.inputs[index].data()))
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
        return Ok(Arc::new(ReadView {
            protection: previous.protection.clone(),
            reader: None,
            schema: previous.schema.clone(),
            history_format: previous.history_format.clone(),
            base: Some(manifest),
            directories: Some(snapshot),
            epoch: previous.epoch + 1,
            queryable: previous.queryable,
            roots: Arc::new(roots),
            tail: pin,
        }));
    }
    #[cfg(test)]
    table.analytics_full_rebases.fetch_add(1, Ordering::Relaxed);
    let (mut roots, overlay_bytes) = match pre_resolved {
        Some(pre)
            if previous.queryable == pre.queryable
                && Arc::ptr_eq(&previous.roots, &pre.source_roots) =>
        {
            (pre.resolved, pre.overlay_bytes)
        }
        Some(pre) => {
            let change = if previous.queryable > pre.queryable
                && previous.queryable - pre.queryable
                    <= table.service.config.write.index_max_revisions as u64
            {
                Some(pin.subinterval(pre.queryable, previous.queryable)?)
            } else {
                None
            };
            let source = previous.roots.clone();
            let through = previous.queryable;
            let checkpoint = snapshot.checkpoint;
            let limit = table.service.config.write.index_workspace_bytes;
            let (built, prepared) = super::on_cpu(table, move || {
                let advanced = match change {
                    Some(delta) => pre.resolved.advance_survivors(&source, &delta, limit)?,
                    None => None,
                };
                let built = advanced.unwrap_or_else(|| {
                    let mut roots = source.rebase_survivors(checkpoint);
                    roots.inherit_overlay(&pre.resolved);
                    crate::index::snapshot::Built::from_rebased(roots, through)
                });
                Ok::<_, EngineError>((built, pre.resolved))
            })
            .await??;
            if built.roots.primary().is_empty() {
                (built.roots, 0)
            } else {
                let prior = ReadView {
                    protection: previous.protection.clone(),
                    reader: None,
                    schema: previous.schema.clone(),
                    history_format: previous.history_format.clone(),
                    base: Some(manifest.clone()),
                    directories: Some(snapshot.clone()),
                    epoch: previous.epoch,
                    queryable: pre.queryable,
                    roots: Arc::new(prepared),
                    tail: pin.clone(),
                };
                let resolved = indexing::resolve_base(
                    table,
                    &prior,
                    snapshot.clone(),
                    built,
                    workspace.clone(),
                    deadline.into_std(),
                )
                .await?;
                (
                    resolved.roots,
                    pre.overlay_bytes.saturating_add(resolved.overlay_bytes),
                )
            }
        }
        None => {
            let source = previous.roots.clone();
            let checkpoint = snapshot.checkpoint;
            let rebased = super::on_cpu(table, move || source.rebase_survivors(checkpoint)).await?;
            if rebased.primary().is_empty() {
                (rebased, 0)
            } else {
                let prior = ReadView {
                    protection: previous.protection.clone(),
                    reader: None,
                    schema: previous.schema.clone(),
                    history_format: previous.history_format.clone(),
                    base: Some(manifest.clone()),
                    directories: Some(snapshot.clone()),
                    epoch: previous.epoch,
                    queryable: snapshot.checkpoint,
                    roots: Arc::new(IndexSnapshot::empty(&table.definition)),
                    tail: pin.clone(),
                };
                let built =
                    crate::index::snapshot::Built::from_rebased(rebased, previous.queryable);
                let resolved = indexing::resolve_base(
                    table,
                    &prior,
                    snapshot.clone(),
                    built,
                    workspace.clone(),
                    deadline.into_std(),
                )
                .await?;
                (resolved.roots, resolved.overlay_bytes)
            }
        }
    };
    roots.adopt_overlay_handoff(handoff, overlay_bytes)?;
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
        epoch: previous.epoch + 1,
        queryable: previous.queryable,
        roots: Arc::new(roots),
        tail: pin,
    }))
}
