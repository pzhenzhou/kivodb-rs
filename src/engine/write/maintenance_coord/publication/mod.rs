//! One service-owned checkpoint publication. Retry windows retain the exact CAS
//! and prepared installation; neither observers nor transport own this protocol.
use std::fmt::Display;
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;

pub(in crate::write) use super::checkpoint_state::remote_error;
use super::checkpoint_state::{
    FenceAttempt, FinishPublication, PendingPublication, PreparedPublish, PublicationWaiter,
    Remote, RemoteBounds, ResolutionStart, Step,
};
use crate::authority::Head;
use crate::common::identity::CommitPoint;
use crate::common::metrics;
use crate::domain::error::{EngineError, RemotePhase};
use crate::object_store::control::ControlError;
use crate::object_store::{MetadataObjects, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey};
use crate::resources::WorkLimit;
use crate::write::checkpoint_state::UploadEvent;
use crate::write::table_core::{Table, compaction_update, mark_service_failed};
use crate::write::{checkpointing, compaction, failed};

pub(in crate::write) fn bind_remote<O: MetadataObjects>(
    table: &Table,
    objects: Arc<O>,
    bounds: RemoteBounds,
    head: Head,
) {
    let generation = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .bind_remote(objects, bounds, head);
    let mut publication = table.publication.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(directories) = &publication.index.view.directories {
        let mut view = (*publication.index.view).clone();
        let mut directories = (**directories).clone();
        directories.generation = generation;
        view.directories = Some(Arc::new(directories));
        view.view_generation += 1;
        publication.index.view = Arc::new(view);
    }
}

/// Publish the already frozen LocalReady proposal. No new target is captured.
/// This is explicit maintenance; it does not enable automatic checkpoints.
pub(in crate::write) fn publish(table: &Arc<Table>) -> Result<PublicationWaiter, EngineError> {
    // Sample debt before taking the checkpoint lock (publication precedes checkpoint).
    let advance = compaction::preempt_compaction(table)?;
    let gate = table
        .gate
        .lock()
        .map_err(|_| crate::write::table_core::poisoned(table))?;
    if gate.dropped {
        return Err(EngineError::Dropped);
    }
    if let Some(operation) = &gate.drop_pending {
        return Err(EngineError::DropPending {
            operation: operation.clone(),
        });
    }
    if gate.closed {
        return Err(EngineError::Closed);
    }
    let mut checkpoint_state = table
        .checkpoint
        .lock()
        .map_err(|_| crate::write::table_core::poisoned(table))?;
    if !advance {
        compaction::handoff(table, &mut checkpoint_state)?;
    }
    let PreparedPublish {
        remote,
        head,
        id,
        proposal: analytics,
        waiter,
    } = checkpoint_state.prepare_publish(
        table.service.config.checkpoint.publish,
        &table.checkpoint_idle,
    )?;
    drop(checkpoint_state);
    let owner = table.clone();
    spawn_publication(table.clone(), async move {
        start_analytics(&owner, &remote, head, id, analytics).await
    });
    Ok(waiter)
}

pub(in crate::write) fn resume(
    table: &Arc<Table>,
    id: &str,
    fence: bool,
) -> Result<PublicationWaiter, EngineError> {
    if table.service.health.is_failed() {
        return Err(failed());
    }
    let gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
    if gate.dropped {
        return Err(EngineError::Dropped);
    }
    if let Some(operation) = &gate.drop_pending {
        return Err(EngineError::DropPending {
            operation: operation.clone(),
        });
    }
    if gate.closed {
        return Err(EngineError::Closed);
    }
    let started = table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .prepare_resolution(id, &table.checkpoint_idle)?;
    let (remote, pending, waiter) = match started {
        ResolutionStart::AlreadyActive(waiter) => return Ok(waiter),
        ResolutionStart::Local { pending, waiter } => {
            start_local(table, pending);
            return Ok(waiter);
        }
        ResolutionStart::Remote {
            remote,
            pending,
            waiter,
        } => (remote, pending, waiter),
    };
    let owner = table.clone();
    spawn_publication(table.clone(), async move {
        if fence {
            fenced(&owner, &remote, pending).await
        } else {
            resolve(
                &owner,
                &remote,
                pending,
                true,
                tokio::time::Instant::now() + owner.service.config.checkpoint.retry_round_timeout,
                owner.service.config.checkpoint.retry_attempts,
            )
            .await
        }
    });
    Ok(waiter)
}

fn start_local(table: &Arc<Table>, pending: Arc<PendingPublication>) {
    let owner = table.clone();
    spawn_publication(table.clone(), async move {
        continuation::drive(&owner, &pending, tokio::time::Instant::now()).await
    });
}

/// Close joins an active owner first. Only confirmed idle work may be
/// claimed here, even though the gate no longer admits foreground writes.
pub(in crate::write) async fn drain_confirmed(table: &Arc<Table>) -> Result<(), EngineError> {
    let start = {
        let mut state = table.checkpoint.lock().map_err(|_| failed())?;
        let Some(id) = state.local_id() else {
            return Ok(());
        };
        state.prepare_resolution(&id, &table.checkpoint_idle)?
    };
    let waiter = match start {
        ResolutionStart::AlreadyActive(waiter) => waiter,
        ResolutionStart::Local { pending, waiter } => {
            start_local(table, pending);
            waiter
        }
        ResolutionStart::Remote { .. } => return Err(failed()),
    };
    waiter.wait().await.map(|_| ())
}

/// Record the step of the running publication task.
fn phase(table: &Table, step: Step) {
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_step(step);
}

fn error(e: impl Display) -> EngineError {
    EngineError::ComponentFailed {
        component: "checkpoint publication",
        reason: e.to_string(),
    }
}

fn unknown(table: &Table, id: &str) -> EngineError {
    EngineError::PublicationUnknown {
        identity: table.definition.identity().clone(),
        publication_id: id.into(),
    }
}

fn block(table: &Table, e: EngineError) {
    // Same gate as submission: no operation ID can be allocated after this block.
    let _gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .block_publication(e, &table.index_changed);
}

async fn finish(table: &Arc<Table>, result: Result<CommitPoint, EngineError>) {
    use crate::checkpoint::compaction::AttemptStage;
    if let Err(EngineError::ResourceExhausted {
        resource: reason @ ("physical catch-up required" | "physical exact rollover"),
    }) = &result
    {
        if compaction::catch_up(table, *reason == "physical catch-up required")
            .await
            .is_err()
        {
            mark_service_failed(&table.service);
        }
        return;
    }
    let stage;
    let FinishPublication {
        compaction_failure,
        cleanup,
        published,
        diagnostic,
        ..
    } = {
        let mut checkpoint_state = table.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        stage = match checkpoint_state.phase() {
            crate::api::CheckpointPhase::Upload | crate::api::CheckpointPhase::PrepareInstall => {
                AttemptStage::Commit
            }
            _ => AttemptStage::Publication,
        };
        let outcome = checkpoint_state.finish_publication(
            table.definition.identity(),
            &table.checkpoint_idle,
            &result,
        );
        if let Some(error) = &outcome.failure {
            table
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .record_publication_finished(
                    outcome.pending,
                    error.clone(),
                    outcome.attempts,
                    &table.service.config.checkpoint,
                );
        }
        outcome
    };
    if let Some(error) = &compaction_failure
        && compaction_update(table, |state| {
            state.finish_active(stage, Err(error), &table.service.config.compaction)
        })
        .is_err()
    {
        mark_service_failed(&table.service);
    }
    match &result {
        Ok(point) => log::debug!(target: "kivodb::write", table:debug = point.history,
            checkpoint = point.csn; "checkpoint publication finished"),
        Err(error) => crate::common::log::failure(
            "kivodb::write",
            "spawn_publication -> finish",
            table.definition.identity(),
            "checkpoint publication",
            error,
        ),
    }
    if cleanup.as_ref().is_some_and(|c| !c.compacting()) {
        // Pre-dispatch quota refusal releases the build slot before backoff.
        let target = table
            .checkpoint
            .lock()
            .ok()
            .and_then(|c| c.sample().target)
            .map_or(0, |t| t.csn);
        if let Ok(mut maintenance) = table.maintenance.lock() {
            maintenance.request_drive(target, std::time::Instant::now());
        }
    }
    if let Some(cleanup) = cleanup
        && let Err(error) = checkpointing::finish_cleanup(table, cleanup).await
    {
        crate::common::log::failure(
            "kivodb::write",
            "publication::finish",
            table.definition.identity(),
            "checkpoint cleanup",
            &error,
        );
    }
    published.send_replace(Some(result));
    if let Some((orphan, evicted)) = diagnostic {
        use std::io::Write;
        let logged = writeln!(
            std::io::stderr(),
            "checkpoint_orphan history={:?} publication={} prefix={} last_key={} objects={} possible_bytes={} unknown={}",
            orphan.identity,
            orphan.publication_id,
            orphan.prefix,
            orphan.last_key,
            orphan.attempted_objects,
            orphan.possible_bytes,
            orphan.outcome_unknown
        )
        .is_ok();
        metrics::orphan_round(orphan.possible_bytes, evicted, logged);
    }
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}

async fn release_roots<T: Send + 'static>(table: &Table, roots: T) {
    let permit = table.service.checkpoint_cpu.clone().acquire_owned().await;
    let _ = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        drop(roots);
    })
    .await;
}

async fn on_cpu<T: Send + 'static>(
    table: &Table,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, EngineError> {
    let permit = cpu(table).await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(error)
}

async fn cpu(table: &Table) -> Result<OwnedSemaphorePermit, EngineError> {
    let queued = std::time::Instant::now();
    let permit = table
        .service
        .checkpoint_cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(error)?;
    table
        .checkpoint
        .lock()
        .map_err(|_| crate::write::failed())?
        .record_cpu_wait(queued.elapsed());
    Ok(permit)
}

/// One owner shares a deadline and retry allowance across the immutable objects.
#[allow(clippy::too_many_arguments)]
async fn upload(
    table: &Table,
    remote: &Remote,
    key: ObjectKey,
    bytes: ObjectBytes,
    deadline: tokio::time::Instant,
    remaining: &mut usize,
    phase: RemotePhase,
    publication: &str,
    work: Option<&WorkLimit>,
) -> Result<ObjectIdentity, EngineError> {
    if *remaining == 0 || tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "immutable upload",
        });
    }
    table
        .checkpoint
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_upload(UploadEvent::Object(key.as_str(), bytes.len() as u64));
    let mut last = ControlError::OutcomeUnknown {
        key: key.as_str().into(),
    };
    while *remaining > 0 && tokio::time::Instant::now() < deadline {
        if let Some(work) = work {
            work.charge(bytes.len() as u64)?;
        }
        table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_upload(UploadEvent::Attempt(bytes.len() as u64));
        match remote
            .put_immutable(key.clone(), bytes.clone(), deadline)
            .await
        {
            Ok(id) => return Ok(id),
            Err(e) => {
                table
                    .checkpoint
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record_remote_attempt();
                *remaining -= 1;
                let retryable = matches!(
                    e,
                    ControlError::OutcomeUnknown { .. }
                        | ControlError::Object(ObjectError::Transient(_))
                );
                last = e;
                if !retryable {
                    break;
                }
            }
        }
    }
    let source = match remote_error(last) {
        EngineError::Object(source) => source,
        error => return Err(error),
    };
    Err(EngineError::RemotePublication {
        identity: Arc::new(table.definition.identity().clone()),
        publication_id: publication.into(),
        phase,
        key: key.as_str().into(),
        cas_may_have_started: table
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cas_may_have_started(),
        source,
    })
}

/// Freeze the analytics graph, then enter the same CURRENT/fence owner as the
/// legacy writer. A new base is never authoritative before `install` succeeds.
mod analytics;
mod anchors;
mod catch_up;
mod continuation;
use analytics::start_analytics;
pub(in crate::write) use continuation::retry_cleanup;
use current::{fenced, resolve};
use install::spawn_publication;

mod current;
mod install;
mod physical;
