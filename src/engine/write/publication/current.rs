//! CURRENT writes, conflict fencing, and unknown-outcome resolution.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::task;
use tokio::time::Instant;

use super::super::compaction;
use super::install::{remote_error, unpause};
use super::{FenceAttempt, Pending, Remote, block, cpu, error, install, phase, unknown};
use crate::api::{CheckpointPhase, EngineError, RemotePhase, RetryClass, RevisionToken};
use crate::authority::{Current, Head};
use crate::catalog::persistence as io;
use crate::index::{IndexSnapshot, snapshot};
use crate::object_store::{ObjectError, ObjectIdentity, ObjectKey, ReadTarget, WriteCondition};
use crate::resources::Lease;
use crate::write::{ReadView, Table};
use crate::{checkpoint, common};

pub(super) async fn prepare(
    table: &Arc<Table>,
    previous: Arc<ReadView>,
    base: Arc<checkpoint::BaseState>,
    manifest: ObjectIdentity,
    pause: &str,
    handoff: Lease,
) -> Result<Arc<ReadView>, EngineError> {
    let mut idle = table.index_idle.subscribe();
    while !*idle.borrow_and_update() {
        idle.changed().await.map_err(error)?;
    }
    let pin = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        if p.index.pause.as_deref() != Some(pause) {
            return Err(checkpoint::corrupt("lost Q pause"));
        }
        p.runs.pin(
            table.definition.identity().clone(),
            base.manifest.target,
            previous.queryable,
        )?
    };
    let permit = cpu(table).await?;
    let config = table.service.config.write.clone();
    let definition = table.definition.clone();
    task::spawn_blocking(move || {
        let _permit = permit;
        let mut roots = IndexSnapshot::empty(&definition);
        let mut through = pin.interval().0;
        while through < pin.interval().1 {
            let next = pin.subinterval(through, pin.interval().1)?;
            let built = snapshot::build(&roots, &definition, &next, &config, || false)?;
            if built.through <= through {
                return Err(checkpoint::corrupt("survivor build made no progress"));
            }
            through = built.through;
            roots = built.roots;
        }
        roots.adopt_handoff(handoff)?;
        Ok(Arc::new(ReadView {
            protection: previous.protection.clone(),
            history_format: previous.history_format.clone(),
            directories: previous.directories.clone(),
            reader: None,
            schema: previous.schema.clone(),
            base: Some(manifest),
            resident: Some(base),
            epoch: previous.epoch + 1,
            queryable: previous.queryable,
            roots: Arc::new(roots),
            tail: pin,
        }))
    })
    .await
    .map_err(error)?
}
pub(super) async fn resolve(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
    mut uncertain: bool,
    deadline: Instant,
    attempts: usize,
) -> Result<RevisionToken, EngineError> {
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
    let key = crate::authority::current_key(&pending.current.history).map_err(error)?;
    for _ in 0..attempts {
        if Instant::now() >= deadline {
            break;
        }
        // The gate orders first dispatch against DROP. Once admitted here, a
        // later DROP must drain the original CAS and its resolution responsibility.
        let admission = {
            let gate = table.gate.lock().map_err(|_| super::super::failed())?;
            let mut state = table
                .checkpoint
                .lock()
                .map_err(|_| super::super::failed())?;
            if !state.cas_may_have_started && gate.dropped {
                Err(EngineError::Dropped)
            } else if !state.cas_may_have_started && gate.drop_pending.is_some() {
                Err(EngineError::DropPending {
                    operation: gate.drop_pending.clone().expect("pending DROP"),
                })
            } else {
                state.attempts += 1;
                state.cas_may_have_started = true;
                Ok(())
            }
        };
        if let Err(error) = admission {
            let discarded = table
                .checkpoint
                .lock()
                .map_err(|_| super::super::failed())?
                .pending
                .take();
            unpause(table, &pending.pause);
            drop(discarded);
            return Err(error);
        }
        let outcome = io::put(
            remote,
            key.clone(),
            pending.bytes.clone(),
            WriteCondition::IfVersion(pending.original.version.clone()),
            &limits,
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
                    Head {
                        bootstrap: None,
                        current: pending.current.clone(),
                        version: identity.version,
                    },
                )
                .await;
            }
            Err(ObjectError::OutcomeUnknown(_)) => {
                if table
                    .checkpoint
                    .lock()
                    .map_err(|_| super::super::failed())?
                    .compacting()
                {
                    compaction::record_commit(table, true)?;
                }
                uncertain = true;
                phase(table, CheckpointPhase::Resolve);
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
                if divergent {
                    block(table, failure.clone());
                }
                let discarded = table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pending
                    .take();
                unpause(table, &pending.pause);
                drop(discarded);
                return Err(failure);
            }
            Err(_) => {}
        }
        if let Ok(object) = io::read(
            remote,
            ReadTarget::Latest(key.clone()),
            64 << 10,
            &limits,
            deadline,
        )
        .await
            && object.bytes.as_slice() == pending.bytes.as_slice()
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
    let never_dispatched = !table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cas_may_have_started;
    if !uncertain && never_dispatched {
        let discarded = table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .take();
        unpause(table, &pending.pause);
        drop(discarded);
        return Err(EngineError::MaintenanceDeadline {
            phase: "CURRENT CAS",
        });
    }
    let e = unknown(table, &pending.id);
    block(table, e.clone());
    phase(table, CheckpointPhase::Resolve);
    Err(e)
}
pub(super) async fn fenced(
    table: &Arc<Table>,
    remote: &Remote,
    pending: Arc<Pending>,
) -> Result<RevisionToken, EngineError> {
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let mut limits = remote.limits.clone();
    limits.objects.resolution_attempts = 1;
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
            .attempts += 1;
        // Non-fenced resolution is first, and uses the same round as the fence.
        let observed = match io::read(
            remote,
            ReadTarget::Latest(key.clone()),
            64 << 10,
            &limits,
            deadline,
        )
        .await
        {
            Ok(o) => o,
            Err(e) => {
                let e = remote_error(e);
                if !matches!(e.retry_class(), RetryClass::Transient) {
                    block(table, e.clone());
                    return Err(e);
                }
                continue;
            }
        };
        let current: Current =
            io::decode(observed.bytes.as_slice(), 64 << 10).map_err(remote_error)?;
        if current.fence.is_empty() {
            return Err(checkpoint::corrupt("empty CURRENT fence"));
        }
        if current == pending.current {
            return install(
                table,
                &pending,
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
                    bytes: io::encode(&current, 64 << 10).map_err(remote_error)?,
                    current,
                    version: observed.identity.version,
                };
                // Retain bytes and condition before dispatch, including lost responses.
                *pending.fence.lock().unwrap_or_else(|e| e.into_inner()) = Some(attempt.clone());
                attempt
            }
        };
        match io::put(
            remote,
            key.clone(),
            attempt.bytes.clone(),
            WriteCondition::IfVersion(attempt.version.clone()),
            &limits,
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
        .last_remote_error = Some(EngineError::RemotePublication {
        identity: Arc::new(pending.current.history.clone()),
        publication_id: pending.id.clone(),
        phase: RemotePhase::CurrentCas,
        key: key.as_str().into(),
        cas_may_have_started: true,
        source,
    });
}
pub(super) fn fence_owner(table: &Table, pending: &Pending) -> Result<(), EngineError> {
    if table.service.failed.load(Ordering::Acquire) {
        return Err(super::super::failed());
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
    {
        let mut s = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        s.head = Some(head);
        s.pending = None;
        s.blocked = None;
    }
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
