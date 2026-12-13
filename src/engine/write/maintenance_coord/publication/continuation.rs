//! Local completion owns no remote write capability. One service task keeps
//! the ticket and the deadline through cooperative turns and backoff.
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::Instant;

use super::install::{Attempt, Candidate, hook, switch};
use super::{PendingPublication, Table, anchors, block, catch_up, failed};
use crate::api::CheckpointPhase;
use crate::common::identity::RevisionToken;
use crate::domain::error::{EngineError, RetryClass};
use crate::write::checkpoint_local::LocalProgress;
use crate::write::checkpoint_state::{CatchUp, InstallMode, LocalSample};
use crate::write::proposal::Bundle;

pub(super) async fn release_build(table: &Table, bundle: Bundle) -> Result<(), EngineError> {
    let (directory, bytes, result) = tokio::task::spawn_blocking(move || {
        let Bundle {
            mut directory,
            proposal,
            ..
        } = bundle;
        drop(proposal);
        let bytes = directory.bytes;
        let result = directory.cleanup();
        (directory, bytes, result)
    })
    .await
    .map_err(super::error)?;
    finish_cleanup(table, directory, bytes, result)
}

pub(in crate::write) async fn retry_cleanup(table: &Table) -> Result<(), EngineError> {
    let debt = table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .claim_debt(table.service.config.checkpoint.retry_attempts);
    if let Some(mut directory) = debt {
        let bytes = directory.bytes;
        let result = directory.blocking(|d| d.cleanup()).await;
        finish_cleanup(table, directory, bytes, result)?;
    }
    Ok(())
}

fn finish_cleanup(
    table: &Table,
    directory: crate::checkpoint::build::Directory,
    bytes: u64,
    result: Result<(), EngineError>,
) -> Result<(), EngineError> {
    let released = result.is_ok();
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .early_cleanup(
            directory,
            bytes,
            result,
            table.service.config.checkpoint.retry_interval,
            &table.checkpoint_idle,
        );
    if released {
        table.service.checkpoint_lane.kick();
    }
    Ok(())
}

// Declaration order defines progress. A new endpoint can reset its cursor.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ProgressMark {
    directory_staged: bool,
    completed_h: u64,
    pinned_source_q: u64,
    completed_rev: u64,
    mutation_offset: usize,
}

fn mark(sample: &LocalSample) -> ProgressMark {
    ProgressMark {
        directory_staged: sample.directory_staged,
        completed_h: sample.completed_h,
        pinned_source_q: sample.pinned_source_q,
        completed_rev: sample.completed_rev,
        mutation_offset: sample.mutation_offset,
    }
}

pub(super) async fn drive(
    table: &Arc<Table>,
    pending: &PendingPublication,
    started: Instant,
) -> Result<RevisionToken, EngineError> {
    let local = pending.confirmed.get().ok_or_else(failed)?;
    let mut progress = std::mem::take(&mut *local.continuation.lock().map_err(|_| failed())?);
    progress.consecutive_io_failures = 0;
    progress.zero_progress_rounds = 0;
    let mut state = match &pending.mode {
        InstallMode::Advancing(slot) => Some(
            slot.lock()
                .map_err(|_| failed())?
                .take()
                .ok_or_else(failed)?,
        ),
        InstallMode::Paused(_) => None,
    };
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .record_local(progress.sample(state.as_ref()));
    let result = run(
        table,
        pending,
        &mut state,
        &mut progress,
        started + Duration::from_secs(300),
    )
    .await;
    if let Err(error) = &result {
        table
            .checkpoint
            .lock()
            .map_err(|_| failed())?
            .record_local(progress.sample(state.as_ref()));
        if let InstallMode::Advancing(slot) = &pending.mode {
            *slot.lock().map_err(|_| failed())? = state;
        }
        *local.continuation.lock().map_err(|_| failed())? = progress;
        if matches!(
            error,
            EngineError::Corruption { .. } | EngineError::ComponentFailed { .. }
        ) {
            block(table, error.clone());
        }
    }
    result
}

async fn run(
    table: &Arc<Table>,
    pending: &PendingPublication,
    state: &mut Option<CatchUp>,
    progress: &mut LocalProgress,
    absolute: Instant,
) -> Result<RevisionToken, EngineError> {
    let config = &table.service.config.checkpoint;
    let limit = config.retry_attempts.clamp(1, 3);
    let mut before = mark(&progress.sample(state.as_ref()));
    let mut until = (Instant::now() + config.retry_round_timeout).min(absolute);
    loop {
        #[cfg(test)]
        let absolute = if table.publication_hooks.expire.swap(false, Ordering::AcqRel) {
            Instant::now()
        } else {
            absolute
        };
        if Instant::now() >= absolute
            || progress.zero_progress_rounds >= limit
            || progress.consecutive_io_failures >= limit
        {
            return Err(EngineError::LocalInstallStalled {
                publication_id: pending.current.publication.clone(),
            });
        }
        let result = attempt(table, pending, state.as_mut(), until, progress).await;
        match result {
            Ok(Attempt::Done(token)) => return Ok(token),
            Ok(Attempt::Busy) => progress.lock_yields += 1,
            Ok(Attempt::Race) => progress.switch_races += 1,
            Err(EngineError::MaintenanceDeadline { .. }) => {}
            Err(e) if retry_io(&e) => {
                progress.consecutive_io_failures += 1;
                if progress.consecutive_io_failures < limit {
                    let delay = config.retry_interval.min(Duration::from_millis(250));
                    tokio::time::sleep_until((Instant::now() + delay).min(absolute)).await;
                }
            }
            Err(error) => return Err(error),
        }
        let now = mark(&progress.sample(state.as_ref()));
        if now > before {
            progress.zero_progress_rounds = 0;
            progress.consecutive_io_failures = 0;
            before = now;
            until = (Instant::now() + config.retry_round_timeout).min(absolute);
        } else if Instant::now() >= until {
            progress.zero_progress_rounds += 1;
            until = (Instant::now() + config.retry_round_timeout).min(absolute);
        }
        table
            .checkpoint
            .lock()
            .map_err(|_| failed())?
            .record_local(progress.sample(state.as_ref()));
        tokio::task::yield_now().await;
    }
}

fn retry_io(error: &EngineError) -> bool {
    use std::io::ErrorKind;
    matches!(error, EngineError::Cancelled)
        || matches!(error,EngineError::LocalIo(e) if matches!(e.kind(),ErrorKind::TimedOut|ErrorKind::Interrupted|ErrorKind::WouldBlock))
        || error.retry_class() == RetryClass::Transient
}

async fn attempt(
    table: &Arc<Table>,
    pending: &PendingPublication,
    state: Option<&mut CatchUp>,
    until: Instant,
    progress: &mut LocalProgress,
) -> Result<Attempt, EngineError> {
    if !progress.directory_staged {
        hook(table, CheckpointPhase::Install).await;
        #[cfg(test)]
        if table
            .publication_hooks
            .interrupts
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(EngineError::LocalIo(
                std::io::Error::from(std::io::ErrorKind::Interrupted).into(),
            ));
        }
        crate::write::exact::install_local(table, &pending.prepared).await?;
        progress.directory_staged = true;
    }
    let mut state = state;
    let candidate = if let Some(state) = state.as_deref_mut() {
        let live = table
            .publication
            .lock()
            .map_err(|_| failed())?
            .index
            .view
            .clone();
        let workspace = Arc::new(
            tokio::time::timeout_at(
                until,
                table
                    .service
                    .handoff_workspace
                    .borrow(table.service.config.write.index_workspace_bytes),
            )
            .await
            .map_err(|_| catch_up::deadline())??,
        );
        let snapshot = pending.prepared.directories.as_ref().ok_or_else(failed)?;
        catch_up::advance(
            table,
            state,
            live.clone(),
            snapshot,
            &workspace,
            until,
            progress,
        )
        .await?;
        if live.queryable() != state.completed_h {
            return Ok(Attempt::Race);
        }
        let prepared = catch_up::prepare(state, &pending.prepared, &live)?;
        let through = anchors::covered_prefix(table, &prepared.view, workspace).await?;
        Candidate {
            view: prepared.view,
            anchors: anchors::capture(table, through)?,
            lease_bytes: prepared.lease_bytes,
        }
    } else {
        let through = table
            .publication
            .lock()
            .map_err(|_| failed())?
            .index
            .pause
            .as_ref()
            .ok_or_else(failed)?
            .discard_through;
        Candidate {
            view: pending.prepared.clone(),
            anchors: anchors::capture(table, through)?,
            lease_bytes: 0,
        }
    };
    table
        .checkpoint
        .lock()
        .map_err(|_| failed())?
        .record_local(progress.sample(state.as_deref()));
    #[cfg(test)]
    table
        .publication_hooks
        .at(crate::write::publication_tests::Hold::Switch)
        .await;
    switch(table, pending, candidate).await
}
