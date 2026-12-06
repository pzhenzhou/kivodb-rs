//! CURRENT writes, conflict fencing, and unknown-outcome resolution.
use std::sync::Arc;

use tokio::time::Instant;

use super::super::checkpoint_state::{Step, remote_error};
use super::super::table_core::{Table, compaction_update, failed};
use super::install::unpause;
use super::{FenceAttempt, Pending, Remote, block, error, install, phase, unknown};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::RevisionToken;
use crate::domain::error::{EngineError, RetryClass};
use crate::object_store::{ObjectError, ObjectKey, WriteCondition, control};
use crate::{checkpoint, common};

pub(super) async fn resolve(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
    mut uncertain: bool,
    anchors: &super::anchors::PreparedAnchors,
    deadline: Instant,
    attempts: usize,
) -> Result<RevisionToken, EngineError> {
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..attempts {
        if Instant::now() >= deadline {
            break;
        }
        // The gate orders first dispatch against DROP. Once admitted here, a
        // later DROP must drain the original CAS and its resolution responsibility.
        let admission = {
            let gate = table.gate.lock().map_err(|_| failed())?;
            table
                .checkpoint
                .lock()
                .map_err(|_| failed())?
                .admit_cas_attempt(gate.dropped, gate.drop_pending.as_deref())
        };
        if let Err((error, discarded)) = admission {
            unpause(table, &pending.pause);
            drop(discarded);
            return Err(error);
        }
        let outcome = remote
            .put_conditional(
                key.clone(),
                pending.bytes.clone(),
                WriteCondition::IfVersion(pending.original.version.clone()),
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
                    anchors,
                    Head {
                        bootstrap: None,
                        current: pending.current.clone(),
                        version: identity.version,
                    },
                )
                .await;
            }
            Err(ObjectError::OutcomeUnknown(_)) => {
                if table.checkpoint.lock().map_err(|_| failed())?.compacting() {
                    compaction_update(table, |state| {
                        state.commit_observe(
                            Instant::now(),
                            true,
                            &table.service.config.compaction,
                        );
                        Ok(())
                    })?;
                }
                uncertain = true;
                phase(table, Step::Resolve);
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
                let discarded = {
                    let _gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
                    table
                        .checkpoint
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .abort_pre_uncertain_cas(
                            divergent.then(|| failure.clone()),
                            &table.index_changed,
                        )
                };
                unpause(table, &pending.pause);
                drop(discarded);
                return Err(failure);
            }
            Err(_) => {}
        }
        if let Ok(object) = remote
            .read_latest(key.clone(), CURRENT_POINTER_BYTES, deadline)
            .await
            && object.bytes.as_slice() == pending.bytes.as_slice()
        {
            return install(
                table,
                &pending,
                anchors,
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
    let discarded = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .discard_if_never_dispatched(uncertain);
    if let Some(discarded) = discarded {
        unpause(table, &pending.pause);
        drop(discarded);
        return Err(EngineError::MaintenanceDeadline {
            phase: "CURRENT CAS",
        });
    }
    let e = unknown(table, &pending.id);
    block(table, e.clone());
    phase(table, Step::Resolve);
    Err(e)
}

pub(super) async fn fenced(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
) -> Result<RevisionToken, EngineError> {
    super::install::hook(table, CheckpointPhase::Resolve).await;
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..table.service.config.checkpoint.retry_attempts {
        if Instant::now() >= deadline {
            break;
        }
        fence_owner(table, &pending)?;
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_fence_attempt();
        // Non-fenced resolution is first, and uses the same round as the fence.
        let observed = match remote
            .read_latest(key.clone(), CURRENT_POINTER_BYTES, deadline)
            .await
        {
            Ok(o) => o,
            Err(e) => {
                let e = EngineError::Object(e);
                if !matches!(e.retry_class(), RetryClass::Transient) {
                    block(table, e.clone());
                    return Err(e);
                }
                continue;
            }
        };
        let current: Current = control::decode(observed.bytes.as_slice(), CURRENT_POINTER_BYTES)
            .map_err(remote_error)?;
        if current.fence.is_empty() {
            return Err(checkpoint::corrupt("empty CURRENT fence"));
        }
        if current == pending.current {
            return install(
                table,
                &pending,
                &super::anchors::PreparedAnchors::default(),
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
        if Instant::now() >= deadline {
            break;
        }
        let attempt = match prior {
            Some(attempt) => attempt,
            None => {
                let mut current = current;
                current.fence = common::identity::fresh_id();
                let attempt = FenceAttempt {
                    bytes: control::encode(&current, CURRENT_POINTER_BYTES)
                        .map_err(remote_error)?,
                    current,
                    version: observed.identity.version,
                };
                // Retain bytes and condition before dispatch, including lost responses.
                *pending.fence.lock().unwrap_or_else(|e| e.into_inner()) = Some(attempt.clone());
                attempt
            }
        };
        match remote
            .put_conditional(
                key.clone(),
                attempt.bytes.clone(),
                WriteCondition::IfVersion(attempt.version.clone()),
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

pub(super) fn remember_current_error(
    table: &Table,
    pending: &Pending,
    key: &ObjectKey,
    source: ObjectError,
) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_current_error(pending, key, source);
}

pub(super) fn fence_owner(table: &Table, pending: &Pending) -> Result<(), EngineError> {
    if table.service.health.is_failed() {
        return Err(failed());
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

pub(super) fn excluded(
    table: &Arc<Table>,
    pending: &Pending,
    head: Head,
) -> Result<RevisionToken, EngineError> {
    fence_owner(table, pending)?;
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_excluded(head);
    unpause(table, &pending.pause);
    Err(EngineError::PublicationExcluded {
        publication_id: pending.id.clone(),
    })
}

pub(super) fn same_pointer(a: &Current, b: &Current) -> bool {
    a.format == b.format
        && a.index_format == b.index_format
        && a.history == b.history
        && a.generation == b.generation
        && a.checkpoint == b.checkpoint
        && a.publication == b.publication
        && a.manifest == b.manifest
}
