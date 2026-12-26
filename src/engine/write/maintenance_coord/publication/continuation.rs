//! Local completion owns no remote write capability. One service task keeps
//! the ticket and the deadline through cooperative turns and backoff.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::Instant;

use super::install::{Attempt, Candidate, hook, switch};
use super::{PendingPublication, Table, anchors, block, catch_up, failed};
use crate::api::CheckpointPhase;
use crate::common::identity::CommitPoint;
use crate::common::metrics::ElapsedMicros;
use crate::domain::error::{EngineError, RetryClass};
use crate::write::checkpoint_local::LocalProgress;
use crate::write::checkpoint_state::{CatchUp, InProgress, InstallMode, LocalSample};
use crate::write::lanes::{IndexPause, PauseKind};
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
) -> Result<CommitPoint, EngineError> {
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
        InstallMode::Paused(_) | InstallMode::Physical(_) | InstallMode::Carry => None,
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
) -> Result<CommitPoint, EngineError> {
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
        // The service owns retirement on every exit. The attempt's priority
        // guard has already dropped, even on a lost switch or an error.
        let mut completed = None;
        let result = attempt(
            table,
            pending,
            state.as_mut(),
            until,
            progress,
            &mut completed,
        )
        .await;
        if let Some(Completed { done, priority }) = completed {
            let _timer = priority
                .then(|| ElapsedMicros::start(&table.checkpoint_timings.priority_release_roots_us));
            #[cfg(test)]
            table
                .publication_hooks
                .at(crate::write::publication_tests::Hold::RetireCatchUp)
                .await;
            super::release_roots(table, done).await;
        }
        match result {
            Ok(Attempt::Done(point)) => return Ok(point),
            Ok(Attempt::Busy) => progress.lock_yields += 1,
            Ok(Attempt::Race) => {
                progress.switch_races += 1;
                if state.is_some() {
                    table
                        .checkpoint_timings
                        .catch_up_switch_races
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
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

// A priority request is valid for one local attempt. The publication
// lock arbitrates both an in-flight foreground commit and this request.
// No lock is kept while resolving the final, fixed endpoint.
struct Priority<'a> {
    table: &'a Arc<Table>,
    id: &'a str,
}
impl Drop for Priority<'_> {
    fn drop(&mut self) {
        super::install::unpause(self.table, self.id);
    }
}

struct Completed {
    done: InProgress,
    priority: bool,
}

async fn attempt(
    table: &Arc<Table>,
    pending: &PendingPublication,
    state: Option<&mut CatchUp>,
    until: Instant,
    progress: &mut LocalProgress,
    completed: &mut Option<Completed>,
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
        if matches!(pending.mode, InstallMode::Physical(_)) {
            // The bundle already owns a bounded compaction worker. Do not
            // borrow the advancing exact worker after authority changed.
            if let Some(directory) = pending
                .prepared
                .directories()
                .and_then(|d| d.exact.as_ref())
            {
                let install = crate::directory::checkpoint::installation(directory.as_ref())?;
                let _timer = crate::common::metrics::ElapsedMicros::start(
                    &table.checkpoint_timings.exact_install_us,
                );
                tokio::task::spawn_blocking(install)
                    .await
                    .map_err(crate::checkpoint::worker_error)??;
            }
        } else {
            crate::write::exact::install_local(table, &pending.prepared).await?;
        }
        progress.directory_staged = true;
    }
    let mut state = state;
    let _priority;
    let prepared = if let Some(state) = state.as_deref_mut() {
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
        let id = pending.current.publication.as_str();
        // The initial attempt and its retry window are optimistic. If
        // another round cannot start, yield the next boundary after a loss.
        let retry_limit =
            progress.switch_races > table.service.config.checkpoint.retry_attempts as u64;
        let pool_pressure = progress.switch_races > 0
            && !retry_limit
            && crate::resources::Pool::new(
                table.service.resources.clone(),
                "index handoff",
                table.service.config.write.index_handoff_pool_bytes,
            )
            .available_permits()
                < state.handoff.amount("index handoff") as usize;
        let priority = retry_limit || pool_pressure;
        let live = {
            let mut p = table.publication.lock().map_err(|_| failed())?;
            if priority {
                if p.index.pause.is_some() {
                    return Err(crate::checkpoint::corrupt("local priority conflict"));
                }
                #[cfg(test)]
                table
                    .publication_hooks
                    .pause_acquisitions
                    .fetch_add(1, Ordering::Relaxed);
                p.index.pause = Some(IndexPause {
                    kind: PauseKind::AdvancingPriority,
                    started_at: std::time::Instant::now(),
                    id: id.to_owned(),
                });
            }
            p.index.view.clone()
        };
        _priority = priority.then(|| Priority { table, id });
        let snapshot = pending.prepared.directories.as_ref().ok_or_else(failed)?;
        if priority {
            table.checkpoint_timings.record_priority(
                live.indexed_csn().saturating_sub(state.completed_h),
                pool_pressure,
            );
        }
        *completed = catch_up::advance(
            table,
            state,
            catch_up::Endpoint {
                view: &live,
                priority,
            },
            snapshot,
            &workspace,
            until,
            progress,
        )
        .await?
        .map(|done| Completed { done, priority });
        let current_q = table
            .publication
            .lock()
            .map_err(|_| failed())?
            .index
            .view
            .indexed_csn();
        if current_q != state.completed_h {
            return Ok(Attempt::Race);
        }
        catch_up::prepare(state, &pending.prepared, &live)?
    } else if let InstallMode::Physical(physical) = &pending.mode {
        let prepared =
            super::physical::catch_up(physical, table, &pending.prepared, progress.switch_races)
                .await?;
        progress.slices += 1;
        progress.physical_h = prepared.indexed_csn();
        prepared
    } else {
        pending.prepared.clone()
    };
    let candidate = Candidate {
        anchors: if matches!(pending.mode, InstallMode::Carry) {
            None
        } else {
            Some(anchors::capture(table, &prepared)?)
        },
        view: prepared,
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
