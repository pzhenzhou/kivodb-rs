//! Confirmed checkpoint installation and restored runtime state.
use std::future::Future;
use std::mem;
use std::sync::Arc;

use super::super::checkpointing::Step;
use super::super::indexing::Scheduler;
use super::super::maintenance;
use super::{Pending, block, error, finish, phase};
use crate::api::CheckpointPhase;
use crate::authority::Head;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;
use crate::object_store::ObjectError;
use crate::object_store::control::ControlError;
use crate::write::Table;

pub(super) async fn install(
    table: &Arc<Table>,
    pending: &Pending,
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
        .map_err(|_| super::super::failed())?
        .bundle()
        .filter(|bundle| bundle.proposal.physical_rewrite())
        .map(|bundle| bundle.proposal.stats().attempt_bytes);
    if let Some(directory) = pending.prepared.directories() {
        directory.validate_pk_coverage()?;
    }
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
        #[cfg(test)]
        if uploaded.is_some()
            && let Some(window) = &mut checkpoint_state.stats.install_window
        {
            window.record(
                &pending.original.current,
                &old,
                &pending.current,
                &pending.prepared,
            );
        }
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

/// Map a control-object outcome of checkpoint publication to `EngineError`.
pub(in crate::write) fn remote_error(e: ControlError) -> EngineError {
    match e {
        ControlError::Object(e) => EngineError::Object(e),
        ControlError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "checkpoint remote metadata",
        },
        ControlError::InvalidInput(reason) => EngineError::InvalidInput { reason },
        ControlError::Corruption(reason) => EngineError::Corruption { reason },
        ControlError::Conflict(reason) => EngineError::Conflict { reason },
        ControlError::OutcomeUnknown { key } => {
            EngineError::Object(ObjectError::OutcomeUnknown(key))
        }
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
        table
            .service
            .executors
            .checkpoint
            .clone()
            .spawn(async move {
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
