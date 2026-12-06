//! Confirmed checkpoint installation and restored runtime state.
use std::future::Future;
use std::mem;
use std::sync::Arc;

use tokio::time::Instant;

use super::super::checkpoint_state::Step;
use super::super::table_core::{Table, compaction_update, failed, mark_service_failed};
use super::{Pending, block, error, finish, phase};
use crate::api::CheckpointPhase;
use crate::authority::Head;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;

pub(super) async fn install(
    table: &Arc<Table>,
    pending: &Pending,
    anchors: &super::anchors::PreparedAnchors,
    head: Head,
) -> Result<RevisionToken, EngineError> {
    #[cfg(test)]
    super::super::recovery_crashpoint("after_cas");
    phase(table, Step::Install);
    hook(table, CheckpointPhase::Install).await;
    // Upload attempt bytes of this compaction publication; the writer resets
    // them when each build starts.
    let uploaded = table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .compaction_uploaded_bytes();
    if let Some(directory) = pending.prepared.directories() {
        directory.validate_pk_coverage()?;
    }
    super::super::exact::install_local(table, &pending.prepared).await?;
    let mut retired = Vec::new();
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
            if !root.matches_manifest(&head.current.manifest) {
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
        let new_checkpoint = pending.current.checkpoint;
        while publication
            .index
            .anchors
            .front()
            .is_some_and(|anchor| anchor.queryable <= new_checkpoint)
        {
            retired.extend(publication.index.anchors.pop_front().map(|a| a.roots));
        }
        for anchor in &mut publication.index.anchors {
            if let Some(ready) = anchors.get(anchor) {
                retired.push(mem::replace(&mut anchor.roots, ready));
            } else {
                // Preserve the original one-at-a-time memory bound when the
                // optional shadow reservation was unavailable.
                anchor.roots = Arc::new(anchor.roots.rebase_survivors(new_checkpoint));
            }
        }
        let cp_cfg = &table.service.config.checkpoint;
        while let Some(front) = publication.index.anchors.front() {
            let span_bytes = publication
                .runs
                .prefix_bytes(front.queryable)
                .saturating_sub(publication.index.checkpoint_raw_bytes);
            let span_rows = front.roots.primary().len() as u64;
            if span_bytes < cp_cfg.batch_bytes && span_rows < cp_cfg.batch_rows {
                retired.extend(publication.index.anchors.pop_front().map(|a| a.roots));
            } else {
                break;
            }
        }
        if publication.index.anchors.is_empty() {
            publication.index.anchor_raw_bytes = publication
                .index
                .queryable_raw_bytes
                .saturating_sub(publication.index.checkpoint_raw_bytes);
            publication.index.anchor_rows = publication.index.view.roots.primary().len() as u64;
        }
        publication.index.pause = None;
        checkpoint_state.complete_install(
            head,
            #[cfg(test)]
            uploaded,
            #[cfg(test)]
            pending,
            #[cfg(test)]
            &old,
        );
        // Charge retired owners atomically with the new visible base.
        table
            .maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_installed(&old, pending.current.checkpoint);
        // I, the complete result root, and accepted membership are untouched.
        old
    };
    table
        .service
        .exact_maintenance
        .installed(&pending.prepared)?;
    // Catalog is advisory: a capacity failure pauses compaction, never flush.
    let flushed = pending.current.checkpoint > old.checkpoint();
    let catalog = pending.catalog.clone();
    compaction_update(table, |state| {
        state.record_installed(
            &catalog,
            flushed,
            uploaded,
            &table.service.config.compaction,
        )
    })?;
    #[cfg(test)]
    super::super::recovery_crashpoint("after_install");
    table.service.index_lane.request(table);
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    if !pending.retired_data.is_empty() {
        table
            .service
            .queries
            .read_cache()
            .retire_data(&pending.retired_data);
    }
    // The service-owned publication joins reclamation before its ticket resolves.
    // The next Q can publish while retired trees release their nodes.
    super::release_roots(table, (old, retired)).await;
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
        .clear_paused();
    table.service.index_lane.request(table);
}

pub(super) async fn hook(_table: &Table, _phase: CheckpointPhase) {
    #[cfg(test)]
    _table.publication_hooks.at(_phase).await;
}

/// LocalReady already owns one of the finite checkpoint reservations. A
/// publication occupies no CPU slot while it waits for the object store.
pub(super) fn spawn_publication(
    table: Arc<Table>,
    work: impl Future<Output = Result<RevisionToken, EngineError>> + Send + 'static,
) {
    table
        .service
        .executors
        .checkpoint
        .clone()
        .spawn(async move {
            let (compacting, resolving) = table
                .checkpoint
                .lock()
                .expect("publication state")
                .publication_task_flags();
            if compacting && !resolving {
                let _ = compaction_update(&table, |state| {
                    state.commit_start(Instant::now());
                    Ok(())
                });
            }
            let result = match tokio::spawn(work).await {
                Ok(result) => result,
                Err(e) => {
                    mark_service_failed(&table.service);
                    let failure =
                        error(format!("publication owner failed; recovery required: {e}"));
                    block(&table, failure.clone());
                    Err(failure)
                }
            };
            if compacting {
                let (_, unresolved) = table
                    .checkpoint
                    .lock()
                    .expect("publication state")
                    .publication_task_flags();
                let _ = compaction_update(&table, |state| {
                    state.end_commit(Instant::now(), unresolved, &table.service.config.compaction);
                    Ok(())
                });
            }
            finish(&table, result);
        });
}
