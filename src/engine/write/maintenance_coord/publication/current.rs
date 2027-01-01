//! CURRENT writes, conflict fencing, and unknown-outcome resolution.
use std::sync::Arc;

use tokio::time::Instant;

use super::install::{owns_parent, unpause};
use super::{FenceAttempt, PendingPublication, Remote, block, error, unknown};
use crate::api::CheckpointPhase;
use crate::authority::{Current, Head};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::CommitPoint;
use crate::domain::error::EngineError;
use crate::object_store::{ObjectError, ObjectKey, ObjectVersion, WriteCondition, control};
use crate::write::checkpoint_state::{CheckpointState, remote_error};
use crate::write::failed;
use crate::write::table_core::{Gate, Table, compaction_update, poisoned};
use crate::{checkpoint, common};

/// Linearize each authority transition with both the installed parent and the
/// active dispatch. DROP can stop new dispatches, but cannot revoke a sent CAS.
fn with_owner<T>(
    table: &Table,
    pending: &PendingPublication,
    transition: impl FnOnce(&Gate, &mut CheckpointState) -> Result<T, EngineError>,
) -> Result<T, EngineError> {
    if table.service.health.is_failed() {
        return Err(failed());
    }
    let gate = table.gate.lock().map_err(|_| poisoned(table))?;
    let publication = table.publication.lock().map_err(|_| poisoned(table))?;
    let mut state = table.checkpoint.lock().map_err(|_| poisoned(table))?;
    if !state.owns(pending)
        || !owns_parent(&publication.index, pending)
        || pending.confirmed.get().is_some()
    {
        let error = checkpoint::corrupt("pending publication lost installation ownership");
        state.block_publication(error.clone(), &table.index_changed);
        return Err(error);
    }
    transition(&gate, &mut state)
}

async fn install(
    table: &Arc<Table>,
    pending: &PendingPublication,
    version: ObjectVersion,
) -> Result<CommitPoint, EngineError> {
    let head = Head {
        bootstrap: None,
        current: pending.current.clone(),
        version,
    };
    let bundle = with_owner(table, pending, |_, state| state.confirm(pending, head))?;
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
    let initial = !uncertain;
    let mut last_transient = None;
    for _ in 0..attempts {
        if Instant::now() >= deadline {
            break;
        }
        let admission = with_owner(table, &pending, |gate, state| {
            Ok(state.admit_cas_attempt(gate.dropped, gate.drop_pending.as_deref()))
        })?;
        if let Err((error, discarded)) = admission {
            unpause_pending(table, &pending);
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
        let source = match outcome {
            Ok(identity) => return install(table, &pending, identity.version).await,
            Err(source) => source,
        };
        remember_current_error(table, &pending, &key, source.clone())?;
        match source {
            ObjectError::OutcomeUnknown(_) => {
                let compacting = with_owner(table, &pending, |_, state| {
                    state.mark_unknown(&table.index_changed);
                    Ok(state.compacting())
                })?;
                uncertain = true;
                if compacting {
                    compaction_update(table, |state| {
                        state.commit_observe(
                            Instant::now(),
                            true,
                            &table.service.config.compaction,
                        );
                        Ok(())
                    })?;
                }
            }
            ObjectError::PreconditionFailed if uncertain => {}
            ObjectError::Unclassified { writing: true, .. } => {
                return Err(resolution_error(table, source));
            }
            _ if !uncertain => {
                let divergent = matches!(
                    source,
                    ObjectError::PreconditionFailed | ObjectError::Corruption(_)
                );
                let failure = EngineError::Object(source);
                let discarded = with_owner(table, &pending, |_, state| {
                    Ok(state.abort_pre_uncertain_cas(
                        divergent.then(|| failure.clone()),
                        &table.index_changed,
                    ))
                })?;
                unpause_pending(table, &pending);
                drop(discarded);
                return Err(failure);
            }
            ObjectError::Transient(_) => {
                last_transient = Some(EngineError::Object(source));
                continue;
            }
            _ => return Err(resolution_error(table, source)),
        }
        match observe_current(table, remote, &pending, &key, deadline).await? {
            ResolutionStep::Installed(point) => return Ok(point),
            ResolutionStep::Parent => {}
            ResolutionStep::Retry(error) => last_transient = Some(error),
        }
    }
    let discarded = table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .discard_if_never_dispatched(uncertain);
    if let Some(discarded) = discarded {
        unpause_pending(table, &pending);
        drop(discarded);
        return Err(EngineError::MaintenanceDeadline {
            phase: "CURRENT CAS",
        });
    }
    // A lost initial CAS response still owes the caller a publication ID.
    // Explicit resolution reports the last transient failure on exhaustion.
    if !initial && let Some(error) = last_transient {
        return Err(error);
    }
    Err(unknown(table, &pending.current.publication))
}

pub(super) async fn fenced(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<PendingPublication>,
) -> Result<CommitPoint, EngineError> {
    super::install::hook(table, CheckpointPhase::Resolve).await;
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    let mut last_transient = None;
    for _ in 0..table.service.config.checkpoint.retry_attempts {
        if Instant::now() >= deadline {
            break;
        }
        with_owner(table, &pending, |gate, state| {
            check_fence_gate(gate)?;
            state.record_remote_attempt();
            Ok(())
        })?;
        match observe_current(table, remote, &pending, &key, deadline).await? {
            ResolutionStep::Installed(point) => return Ok(point),
            ResolutionStep::Parent => {}
            ResolutionStep::Retry(error) => {
                last_transient = Some(error);
                continue;
            }
        }
        let attempt = fence_attempt(&pending)?;
        with_owner(table, &pending, |gate, _| check_fence_gate(gate))?;
        if Instant::now() >= deadline {
            break;
        }
        match remote
            .put_conditional(
                key.clone(),
                attempt.bytes.clone(),
                WriteCondition::IfVersion(pending.original.version.clone()),
                deadline,
            )
            .await
        {
            Ok(id) => return excluded(table, &pending, attempt.current.clone(), id.version),
            Err(source) => {
                remember_current_error(table, &pending, &key, source.clone())?;
                match source {
                    ObjectError::OutcomeUnknown(_) | ObjectError::PreconditionFailed => {}
                    ObjectError::Transient(_) => last_transient = Some(EngineError::Object(source)),
                    _ => return Err(resolution_error(table, source)),
                }
            }
        }
    }
    Err(last_transient.unwrap_or_else(|| unknown(table, &pending.current.publication)))
}

fn unpause_pending(table: &Arc<Table>, pending: &PendingPublication) {
    if let Some(pause) = pending.mode.pause() {
        unpause(table, pause);
    }
}

fn check_fence_gate(gate: &Gate) -> Result<(), EngineError> {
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
    Ok(())
}

fn fence_attempt(pending: &PendingPublication) -> Result<&FenceAttempt, EngineError> {
    if let Some(attempt) = pending.fence.get() {
        return Ok(attempt);
    }
    let mut current = pending.original.current.clone();
    current.fence = common::identity::fresh_id();
    let bytes = control::encode(&current, CURRENT_POINTER_BYTES).map_err(remote_error)?;
    // Only the active round can initialize the retained wire identity.
    Ok(pending
        .fence
        .get_or_init(|| FenceAttempt { current, bytes }))
}

fn resolution_error(table: &Table, source: ObjectError) -> EngineError {
    let terminal = matches!(
        source,
        ObjectError::Corruption(_) | ObjectError::Unclassified { writing: true, .. }
    );
    let error = EngineError::Object(source);
    if terminal {
        block(table, error.clone());
    }
    error
}

// Only GET failures can request a retry here. Once confirmed, any local
// installation error must leave the remote loop, even if it is transient.
enum ResolutionStep {
    Parent,
    Retry(EngineError),
    Installed(CommitPoint),
}

/// Only the original parent at its pinned version permits another attempt.
/// Both paths recognize the exact proposal and any retained fence response.
async fn observe_current(
    table: &Arc<Table>,
    remote: &Remote,
    pending: &PendingPublication,
    key: &ObjectKey,
    deadline: Instant,
) -> Result<ResolutionStep, EngineError> {
    let object = remote
        .read_latest(key.clone(), CURRENT_POINTER_BYTES, deadline)
        .await;
    let object = match object {
        Ok(object) => object,
        Err(source) => {
            remember_current_error(table, pending, key, source.clone())?;
            if matches!(source, ObjectError::Transient(_)) {
                return Ok(ResolutionStep::Retry(EngineError::Object(source)));
            }
            return Err(resolution_error(table, source));
        }
    };
    let version = object.identity.version;
    let bytes = object.bytes.as_slice();
    let current = decode_current(bytes).inspect_err(|error| block(table, error.clone()))?;
    if exact(&current, bytes, &pending.current, &pending.bytes) {
        return install(table, pending, version)
            .await
            .map(ResolutionStep::Installed);
    }
    if pending
        .fence
        .get()
        .is_some_and(|attempt| exact(&current, bytes, &attempt.current, &attempt.bytes))
    {
        return excluded(table, pending, current, version).map(ResolutionStep::Installed);
    }
    if current == pending.original.current && version == pending.original.version {
        return Ok(ResolutionStep::Parent);
    }
    let error =
        checkpoint::corrupt("divergent CURRENT or foreign fence requires database recovery");
    block(table, error.clone());
    Err(error)
}

fn excluded(
    table: &Arc<Table>,
    pending: &PendingPublication,
    current: Current,
    version: ObjectVersion,
) -> Result<CommitPoint, EngineError> {
    let head = Head {
        bootstrap: None,
        current,
        version,
    };
    with_owner(table, pending, |_, state| {
        state.record_excluded(head);
        Ok(())
    })?;
    unpause_pending(table, pending);
    Err(EngineError::PublicationExcluded {
        publication_id: pending.current.publication.clone(),
    })
}

fn remember_current_error(
    table: &Table,
    pending: &PendingPublication,
    key: &ObjectKey,
    source: ObjectError,
) -> Result<(), EngineError> {
    table
        .checkpoint
        .lock()
        .map_err(|_| poisoned(table))?
        .record_current_error(pending, key, source);
    Ok(())
}

fn exact(
    current: &Current,
    bytes: &[u8],
    expected: &Current,
    encoded: &crate::object_store::ObjectBytes,
) -> bool {
    bytes == encoded.as_slice() && current == expected
}

fn decode_current(bytes: &[u8]) -> Result<Current, EngineError> {
    let current: Current = control::decode(bytes, CURRENT_POINTER_BYTES).map_err(remote_error)?;
    if current.fence.is_empty() {
        return Err(checkpoint::corrupt("empty CURRENT fence"));
    }
    Ok(current)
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
    let matches_proposal =
        |bytes: &[u8]| exact(&decode_current(bytes).unwrap(), bytes, &current, &wire);
    assert!(matches_proposal(wire.as_slice()));
    let mut different = wire.as_slice().to_vec();
    different.push(b' ');
    assert!(!matches_proposal(&different));
    assert!(decode_current(b"{").is_err());
    let mut other = current.clone();
    other.generation += 1;
    let other = control::encode(&other, CURRENT_POINTER_BYTES).unwrap();
    assert!(!matches_proposal(other.as_slice()));
    current.fence.clear();
    let empty = control::encode(&current, CURRENT_POINTER_BYTES).unwrap();
    assert!(matches!(
        decode_current(empty.as_slice()),
        Err(EngineError::Corruption { .. })
    ));
}
