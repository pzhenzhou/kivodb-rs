//! Confirmed checkpoint installation and restored runtime state.
use std::future::Future;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{PendingPublication, block, error, finish};
use crate::api::CheckpointPhase;
use crate::common::identity::CommitPoint;
use crate::domain::error::EngineError;
use crate::write::checkpoint_state::InstallMode;
use crate::write::failed;
use crate::write::lanes::{IndexState, PauseKind};
use crate::write::table_core::{Table, compaction_update, mark_service_failed};

pub(super) fn owns_parent(index: &IndexState, pending: &PendingPublication) -> bool {
    let view = &index.view;
    let original = &pending.original.current;
    view.base.as_ref() == Some(&original.manifest)
        && view.identity() == &original.history
        && view.schema == pending.prepared.schema
        && view.checkpoint_csn() == original.checkpoint
        && pending.current.checkpoint == pending.prepared.checkpoint_csn()
        && match pending.mode.pause() {
            Some(id) => {
                index.pause.as_ref().is_some_and(|p| p.id == id)
                    && view.indexed_csn == pending.prepared.indexed_csn
                    && view.view_generation.checked_add(1) == Some(pending.prepared.view_generation)
            }
            None if matches!(pending.mode, InstallMode::Carry | InstallMode::Physical(_)) => {
                index.pause.is_none()
                    && pending.current.checkpoint == original.checkpoint
                    && view
                        .directories()
                        .is_some_and(|v| v.generation == original.generation)
                    && original.generation.checked_add(1) == Some(pending.current.generation)
            }
            None => {
                index
                    .pause
                    .as_ref()
                    .is_none_or(|pause| pause.id == pending.current.publication)
                    && pending.current.checkpoint > original.checkpoint
            }
        }
}

pub(super) enum Attempt {
    Busy,
    Race,
    Done(CommitPoint),
}

pub(super) struct Candidate {
    pub view: Arc<crate::visibility::ReadView>,
    pub anchors: Option<super::anchors::Prepared>,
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
    let carry = matches!(pending.mode, InstallMode::Carry);
    let mut prepared = candidate.view;
    let mut anchors = candidate.anchors;
    let mut released = None;
    let (old, retired, uploaded, previous_head) = {
        let mut p = match table.publication.try_lock() {
            Ok(p) => p,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(Attempt::Busy),
            Err(_) => return Err(failed()),
        };
        let _timer =
            crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.local_switch_us);
        if !owns_parent(&p.index, pending) {
            return Err(crate::checkpoint::corrupt(
                "confirmed publication lost parent",
            ));
        }
        if carry {
            // Both carry modes preserve every surviving Base ordinal. Take the
            // latest roots and run pin together under the publication lock.
            let live = &p.index.view;
            prepared = Arc::new(crate::visibility::ReadView {
                directories: pending.prepared.directories.clone(),
                base: pending.prepared.base.clone(),
                protection: pending.prepared.protection.clone(),
                view_generation: live.view_generation.checked_add(1).ok_or_else(failed)?,
                ..live.as_ref().clone()
            });
        } else if p.index.view.indexed_csn != prepared.indexed_csn
            || p.index.view.view_generation.checked_add(1) != Some(prepared.view_generation)
            || anchors
                .as_ref()
                .is_none_or(|a| p.index.anchor_epoch != a.epoch)
        {
            return Ok(Attempt::Race);
        }
        let mut state = table.checkpoint.lock().map_err(|_| failed())?;
        if !state.owns(pending) || state.publication_failure().is_some() {
            return Err(crate::checkpoint::corrupt(
                "confirmed publication lost owner",
            ));
        }
        let uploaded = state
            .compaction_uploaded_bytes()
            .map(|n| n.saturating_add(pending.manifest_attempt_bytes));
        let mut maintenance = table.maintenance.lock().map_err(|_| failed())?;
        let (retired, old) = table.service.protection.transfer(
            &pending.authority,
            &pending.original.current.manifest,
            || {
                let publication = &mut *p;
                let index = &mut publication.index;
                if let Some(anchors) = &mut anchors {
                    let checkpoint_bytes =
                        publication.runs.prefix_bytes(pending.current.checkpoint);
                    let remaining_rows = publication.runs.prefix_mutations(prepared.indexed_csn())
                        - publication
                            .runs
                            .prefix_mutations(pending.current.checkpoint);
                    if pending.current.checkpoint > index.view.checkpoint_csn() {
                        index.retry_cut = None;
                    }
                    index.checkpoint_raw_bytes = checkpoint_bytes;
                    mem::swap(&mut index.anchors, &mut anchors.remaining);
                    index.anchor_epoch = index.anchor_epoch.wrapping_add(1);
                    if index.anchors.is_empty() {
                        index.anchor_raw_bytes =
                            index.indexed_raw_bytes.saturating_sub(checkpoint_bytes);
                        index.anchor_rows = remaining_rows;
                    }
                    released = release_pause(table, index);
                }
                mem::replace(&mut index.view, prepared.clone())
            },
        )?;
        let previous_head = state.complete_install(
            head,
            #[cfg(test)]
            uploaded,
            #[cfg(test)]
            pending,
            #[cfg(test)]
            &old,
        );
        maintenance.authority_resolved();
        if !carry {
            maintenance.record_installed(&old, pending.current.checkpoint);
        }
        (old, retired, uploaded, previous_head)
    };
    if let InstallMode::Physical(physical) = &pending.mode {
        super::physical::installed(physical, &prepared);
    }
    table.service.protection.notify_transfer();
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    table.service.index_lane.request(table);
    table.service.maintenance_lane.request(table);
    drop((retired, previous_head));
    #[cfg(test)]
    crate::write::recovery_crashpoint("after_install");
    let flushed = pending.current.checkpoint > old.checkpoint_csn();
    let exact = if carry {
        Ok(())
    } else {
        table.service.exact_maintenance.installed(&prepared)
    };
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
        state.record_switch(
            &pending.current.publication,
            table.checkpoint_timings.publication_times(),
        );
        if let Some(elapsed) = released {
            state.release_pause(elapsed);
        }
        let ordinal = carry && state.building_ordinal();
        if ordinal {
            state.installed_ordinal(&table.service.config.compaction, uploaded)?;
        }
        state.record_installed(
            &pending.catalog,
            flushed,
            uploaded.filter(|_| !ordinal),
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
    Ok(Attempt::Done(CommitPoint {
        history: pending.current.history.clone(),
        csn: pending.current.checkpoint,
    }))
}

/// Consume each pause once under the publication lock. Only physical rewrites
/// contribute to the compaction lifecycle after the lock is released.
fn release_pause(table: &Table, index: &mut IndexState) -> Option<Duration> {
    let pause = index.pause.take()?;
    let elapsed = pause.started_at.elapsed();
    match pause.kind {
        PauseKind::AdvancingPriority => {
            table.checkpoint_timings.record_advancing_pause(elapsed);
            None
        }
        PauseKind::PhysicalRewrite => Some(elapsed),
        PauseKind::LegacySameC => None,
    }
}

pub(super) fn unpause(table: &Arc<Table>, pause: &str) {
    let released = {
        let mut p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_ref().map(|owner| owner.id.as_str()) != Some(pause) {
            return;
        }
        release_pause(table, &mut p.index)
    };
    table.service.index_lane.request(table);
    if let Some(elapsed) = released
        && compaction_update(table, |state| {
            state.release_pause(elapsed);
            Ok(())
        })
        .is_err()
    {
        mark_service_failed(&table.service);
    }
}

pub(super) async fn hook(_table: &Table, _phase: CheckpointPhase) {
    #[cfg(test)]
    _table.publication_hooks.at(_phase).await;
}

/// LocalReady already owns one of the finite checkpoint reservations. A
/// publication occupies no CPU slot while it waits for the object store.
pub(super) fn spawn_publication(
    table: Arc<Table>,
    work: impl Future<Output = Result<CommitPoint, EngineError>> + Send + 'static,
) {
    let task = table.checkpoint_task();
    table
        .service
        .executors
        .checkpoint
        .clone()
        .spawn(async move {
            let _task = task;
            let (compacting, resolving) = match table.checkpoint.lock() {
                Ok(state) => state.publication_task_flags(),
                Err(_) => return mark_service_failed(&table.service),
            };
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
                let (_, unresolved) = match table.checkpoint.lock() {
                    Ok(state) => state.publication_task_flags(),
                    Err(_) => return mark_service_failed(&table.service),
                };
                let _ = compaction_update(&table, |state| {
                    state.end_commit(Instant::now(), unresolved, &table.service.config.compaction);
                    Ok(())
                });
            }
            finish(&table, result).await;
        });
}
