//! Confirmed checkpoint installation and restored runtime state.
use std::future::Future;
use std::mem;
use std::sync::Arc;

use tokio::time::Instant;

use super::{PendingPublication, block, error, finish};
use crate::api::CheckpointPhase;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;
use crate::write::failed;
use crate::write::table_core::{Table, compaction_update, mark_service_failed};

pub(super) fn owns_parent(
    index: &crate::write::lanes::IndexState,
    pending: &PendingPublication,
) -> bool {
    let view = &index.view;
    let original = &pending.original.current;
    view.base.as_ref() == Some(&original.manifest)
        && view.identity() == &original.history
        && view.schema == pending.prepared.schema
        && view.checkpoint() == original.checkpoint
        && pending.current.checkpoint == pending.prepared.checkpoint()
        && match pending.mode.pause() {
            Some(id) => {
                index.pause.as_ref().is_some_and(|p| p.id == id)
                    && view.queryable == pending.prepared.queryable
                    && view.epoch.checked_add(1) == Some(pending.prepared.epoch)
            }
            None => index.pause.is_none() && pending.current.checkpoint > original.checkpoint,
        }
}

pub(super) enum Attempt {
    Busy,
    Race,
    Done(RevisionToken),
}

pub(super) struct Candidate {
    pub view: Arc<crate::visibility::ReadView>,
    pub anchors: super::anchors::Prepared,
    pub lease_bytes: u64,
}

/// All fallible checks precede the swap. Return retired owners to the
/// async caller. Destruction can re-enter protection or the resource ledger.
pub(super) async fn switch(
    table: &Arc<Table>,
    pending: &PendingPublication,
    candidate: Candidate,
) -> Result<Attempt, EngineError> {
    #[cfg(test)]
    if table
        .publication_hooks
        .busy
        .fetch_update(
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
            |n| n.checked_sub(1),
        )
        .is_ok()
    {
        return Ok(Attempt::Busy);
    }
    let local = pending.confirmed.get().ok_or_else(failed)?;
    let head = local.head.clone();
    let prepared = candidate.view;
    let mut anchors = candidate.anchors;
    let (old, retired, released_keys, uploaded, previous_head) = {
        let mut p = match table.publication.try_lock() {
            Ok(p) => p,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(Attempt::Busy),
            Err(_) => return Err(failed()),
        };
        if !owns_parent(&p.index, pending) {
            return Err(crate::checkpoint::corrupt(
                "confirmed publication lost parent",
            ));
        }
        if p.index.view.queryable != prepared.queryable
            || p.index.view.epoch.checked_add(1) != Some(prepared.epoch)
            || p.index.anchor_epoch != anchors.epoch
        {
            return Ok(Attempt::Race);
        }
        let mut state = table.checkpoint.lock().map_err(|_| failed())?;
        if !state.owns(pending) || state.publication_failure().is_some() {
            return Err(crate::checkpoint::corrupt(
                "confirmed publication lost owner",
            ));
        }
        let uploaded = state.compaction_uploaded_bytes();
        let mut maintenance = table.maintenance.lock().map_err(|_| failed())?;
        let checkpoint_bytes = p.runs.prefix_bytes(pending.current.checkpoint);
        let removed = p
            .index
            .view
            .roots
            .primary()
            .len()
            .checked_sub(prepared.roots.primary().len())
            .ok_or_else(failed)? as u64;
        let (retired, old) = table.service.protection.transfer(
            &pending.authority,
            &pending.original.current.manifest,
            || {
                let index = &mut p.index;
                index.checkpoint_raw_bytes = checkpoint_bytes;
                mem::swap(&mut index.anchors, &mut anchors.remaining);
                index.anchor_epoch = index.anchor_epoch.wrapping_add(1);
                if index.anchors.is_empty() {
                    index.anchor_raw_bytes =
                        index.queryable_raw_bytes.saturating_sub(checkpoint_bytes);
                    index.anchor_rows = prepared.roots.primary().len() as u64;
                }
                index.pause = None;
                mem::replace(&mut index.view, prepared.clone())
            },
        )?;
        let released = crate::write::suffix::installed(&mut p.index, removed);
        let previous_head = state.complete_install(
            head,
            #[cfg(test)]
            uploaded,
            #[cfg(test)]
            pending,
            #[cfg(test)]
            &old,
        );
        maintenance.record_installed(&old, pending.current.checkpoint);
        (old, retired, released, uploaded, previous_head)
    };
    table.service.protection.notify_transfer();
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    table.service.index_lane.request(table);
    table.service.maintenance_lane.request(table);
    drop((released_keys, retired, previous_head));
    if pending.mode.pause().is_none() {
        prepared.roots.commit_handoff(candidate.lease_bytes);
    }
    if prepared.queryable() == pending.current.checkpoint || !crate::write::suffix::excess(table) {
        crate::write::suffix::release_drain(table);
    }
    #[cfg(test)]
    crate::write::recovery_crashpoint("after_install");
    let flushed = pending.current.checkpoint > old.checkpoint();
    let exact = table.service.exact_maintenance.installed(&prepared);
    #[cfg(test)]
    let exact = exact.and_then(|()| {
        if table
            .publication_hooks
            .advisory
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(failed());
        }
        Ok(())
    });
    let policy = compaction_update(table, |state| {
        state.record_installed(
            &pending.catalog,
            flushed,
            uploaded,
            &table.service.config.compaction,
        )
    });
    for error in [exact, policy].into_iter().filter_map(Result::err) {
        crate::common::log::failure(
            "kivodb::write",
            "publication::install",
            table.definition.identity(),
            "installed checkpoint advisory",
            &error,
        );
        if let Ok(mut state) = table.checkpoint.lock() {
            state.record_advisory_failure(error);
        }
    }
    super::release_roots(table, (old, anchors)).await;
    Ok(Attempt::Done(RevisionToken {
        identity: pending.current.history.clone(),
        revision: pending.current.checkpoint,
    }))
}

pub(super) fn unpause(table: &Arc<Table>, pause: &str) {
    {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_ref().map(|owner| owner.id.as_str()) != Some(pause) {
            return;
        }
        p.index.pause = None;
    }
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
            finish(&table, result).await;
        });
}
