//! CURRENT writes, conflict fencing, and unknown-outcome resolution.
use std::sync::Arc;

use tokio::time::Instant;

use super::install::{owns_parent, unpause};
use super::{FenceAttempt, PendingPublication, Remote, block, error, phase, unknown};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::CommitPoint;
use crate::domain::error::{EngineError, RetryClass};
use crate::object_store::{ObjectError, ObjectKey, WriteCondition, control};
use crate::write::checkpoint_state::{Step, remote_error};
use crate::write::failed;
use crate::write::table_core::{Table, compaction_update};
use crate::{checkpoint, common};

async fn install(
    table: &Arc<Table>,
    pending: &PendingPublication,
    head: Head,
) -> Result<CommitPoint, EngineError> {
    let bundle = {
        let _gate = table.gate.lock().map_err(|_| failed())?;
        let mut state = table.checkpoint.lock().map_err(|_| failed())?;
        state.confirm(pending, head)?
    };
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
    #[cfg(test)]
    crate::write::recovery_crashpoint("after_cas");
    if let Some(bundle) = bundle {
        super::continuation::release_build(table, bundle).await?;
    }
    super::continuation::drive(
        table,
        pending,
        pending.confirmed.get().ok_or_else(failed)?.confirmed_at,
    )
    .await
}

pub(super) async fn resolve(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<PendingPublication>,
    mut uncertain: bool,
    deadline: Instant,
    attempts: usize,
) -> Result<CommitPoint, EngineError> {
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..attempts {
        if Instant::now() >= deadline {
            break;
        }
        // The gate orders first dispatch against DROP. Once admitted here, a
        // later DROP must drain the original CAS and its resolution responsibility.
        if table.service.health.is_failed() || pending.confirmed.get().is_some() {
            return Err(failed());
        }
        let admission = {
            let gate = table.gate.lock().map_err(|_| failed())?;
            let publication = table.publication.lock().map_err(|_| failed())?;
            let mut state = table.checkpoint.lock().map_err(|_| failed())?;
            if !state.owns(&pending) || !owns_parent(&publication.index, &pending) {
                return Err(checkpoint::corrupt("lost CURRENT dispatch owner"));
            }
            state.admit_cas_attempt(gate.dropped, gate.drop_pending.as_deref())
        };
        if let Err((error, discarded)) = admission {
            if let Some(pause) = pending.mode.pause() {
                unpause(table, pause);
            }
            drop(discarded);
            return Err(error);
        }
        let timer =
            crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.current_cas_us);
        let outcome = remote
            .put_conditional(
                key.clone(),
                pending.bytes.clone(),
                WriteCondition::IfVersion(pending.original.version.clone()),
                deadline,
            )
            .await;
        drop(timer);
        if let Err(source) = &outcome {
            remember_current_error(table, &pending, &key, source.clone());
        }
        match outcome {
            Ok(identity) => {
                return install(
                    table,
                    &pending,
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
                block(table, unknown(table, &pending.current.publication));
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
                if let Some(pause) = pending.mode.pause() {
                    unpause(table, pause);
                }
                drop(discarded);
                return Err(failure);
            }
            Err(_) => {}
        }
        if let Ok(object) = remote
            .read_latest(key.clone(), CURRENT_POINTER_BYTES, deadline)
            .await
            && object.bytes.as_slice() == pending.bytes.as_slice()
            && matches!(
                observe(object.bytes.as_slice(), &pending.current, &pending.bytes)?,
                Observation::Proposal
            )
        {
            return install(
                table,
                &pending,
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
        if let Some(pause) = pending.mode.pause() {
            unpause(table, pause);
        }
        drop(discarded);
        return Err(EngineError::MaintenanceDeadline {
            phase: "CURRENT CAS",
        });
    }
    let e = unknown(table, &pending.current.publication);
    block(table, e.clone());
    phase(table, Step::Resolve);
    Err(e)
}

pub(super) async fn fenced(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<PendingPublication>,
) -> Result<CommitPoint, EngineError> {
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
            .record_remote_attempt();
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
        let current = match observe(observed.bytes.as_slice(), &pending.current, &pending.bytes)? {
            Observation::Other(current) => *current,
            Observation::Proposal => {
                return install(
                    table,
                    &pending,
                    Head {
                        bootstrap: None,
                        current: pending.current.clone(),
                        version: observed.identity.version,
                    },
                )
                .await;
            }
        };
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
    let e = unknown(table, &pending.current.publication);
    block(table, e.clone());
    Err(e)
}

pub(super) fn remember_current_error(
    table: &Table,
    pending: &PendingPublication,
    key: &ObjectKey,
    source: ObjectError,
) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_current_error(pending, key, source);
}

enum Observation {
    Proposal,
    Other(Box<Current>),
}

fn observe(
    bytes: &[u8],
    proposed: &Current,
    encoded: &crate::object_store::ObjectBytes,
) -> Result<Observation, EngineError> {
    let current: Current = control::decode(bytes, CURRENT_POINTER_BYTES).map_err(remote_error)?;
    if current.fence.is_empty() {
        return Err(checkpoint::corrupt("empty CURRENT fence"));
    }
    Ok(if bytes == encoded.as_slice() && current == *proposed {
        Observation::Proposal
    } else {
        Observation::Other(Box::new(current))
    })
}

pub(super) fn fence_owner(table: &Table, pending: &PendingPublication) -> Result<(), EngineError> {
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
    if !owns_parent(&p.index, pending)
        || pending.confirmed.get().is_some()
        || !table.checkpoint.lock().map_err(|_| failed())?.owns(pending)
    {
        return Err(checkpoint::corrupt(
            "pending publication lost installation ownership",
        ));
    }
    Ok(())
}

pub(super) fn excluded(
    table: &Arc<Table>,
    pending: &PendingPublication,
    head: Head,
) -> Result<CommitPoint, EngineError> {
    fence_owner(table, pending)?;
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_excluded(head);
    if let Some(pause) = pending.mode.pause() {
        unpause(table, pause);
    }
    Err(EngineError::PublicationExcluded {
        publication_id: pending.current.publication.clone(),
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

#[test]
fn single_rep_current_requires_exact_wire_identity_and_valid_fence() {
    use crate::object_store::{ObjectIdentity, ObjectVersion};
    let mut current = Current {
        format: 1,
        index_format: None,
        history: crate::common::identity::TableHistory {
            table_id: "table".into(),
            history_id: "epoch".into(),
        },
        generation: 1,
        checkpoint: 2,
        publication: "publication".into(),
        fence: "fence".into(),
        manifest: ObjectIdentity {
            key: ObjectKey::new("manifest").unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
            sha256: [0; 32],
        },
    };
    let wire = control::encode(&current, CURRENT_POINTER_BYTES).unwrap();
    assert!(matches!(
        observe(wire.as_slice(), &current, &wire),
        Ok(Observation::Proposal)
    ));
    let mut different = wire.as_slice().to_vec();
    different.push(b' ');
    assert!(matches!(
        observe(&different, &current, &wire),
        Ok(Observation::Other(_))
    ));
    assert!(observe(b"{", &current, &wire).is_err());
    let proposed = current.clone();
    current.generation += 1;
    let other = control::encode(&current, CURRENT_POINTER_BYTES).unwrap();
    assert!(matches!(
        observe(other.as_slice(), &proposed, &wire),
        Ok(Observation::Other(_))
    ));
    current.fence.clear();
    let empty = control::encode(&current, CURRENT_POINTER_BYTES).unwrap();
    assert!(matches!(
        observe(empty.as_slice(), &current, &empty),
        Err(EngineError::Corruption { .. })
    ));
}
