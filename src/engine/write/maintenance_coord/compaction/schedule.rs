//! Shared candidate queue and bounded dispatch.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::super::checkpoint_state::PendingCheckpointBuild;
use super::super::compaction_state::{BeginCheck, Outcome, Queued};
use super::super::table_core::{
    Gate, ServiceCore, Table, check_available, check_compaction_enabled, compaction_work,
    mark_service_failed,
};
use super::work::{complete_check, preempt_compaction, turn};
use crate::checkpoint;
use crate::common::identity::{CommitPoint, ManifestGeneration};
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::write::failed;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::write) enum Request {
    Automatic,
    Explicit,
}

pub(in crate::write) fn request(
    table: &Arc<Table>,
    request: Request,
) -> Result<PendingCheckpointBuild, EngineError> {
    if check_compaction_enabled(table).is_err() {
        return Err(EngineError::Unsupported {
            operation: "compaction disabled",
        });
    }
    let gate = table.gate.lock().map_err(|_| failed())?;
    let (target, snapshot) = head(table, &gate)?;
    let work = compaction_work(table)?;
    let (observer, joined) = match work.lock().map_err(|_| failed())?.begin_check(
        target,
        request == Request::Automatic,
        &table.service.health,
    )? {
        BeginCheck::Existing(observer) => return Ok(observer),
        BeginCheck::Started(observer, joined) => (observer, joined),
    };
    let eligible_since = table
        .maintenance
        .lock()
        .map_err(|_| failed())?
        .record_compaction_queued();
    let owner = table.clone();
    owner
        .service
        .executors
        .maintenance
        .clone()
        .spawn(async move {
            let child = owner.clone();
            let task = tokio::spawn(async move {
                let generation = snapshot.generation;
                check_and_queue(child.clone(), snapshot, eligible_since, request).await;
                if let Some(joined) = joined
                    && let Ok(result) = joined.await
                {
                    match resolve_join(&child, generation, result) {
                        Ok(Some(head)) => {
                            check_and_queue(child, head, eligible_since, Request::Explicit).await
                        }
                        Ok(None) => {}
                        // The automatic check already settled its reservation.
                        Err(error) => match work.lock() {
                            Ok(mut state) => state.finish_check(Err(error)),
                            Err(_) => mark_service_failed(&child.service),
                        },
                    }
                }
            });
            if let Err(error) = task.await {
                mark_service_failed(&owner.service);
                complete_check(&owner, Err(checkpoint::worker_error(error)));
            }
        });
    Ok(observer)
}

fn head(table: &Table, gate: &Gate) -> Result<(CommitPoint, Arc<DirectorySnapshot>), EngineError> {
    check_available(table, gate)?;
    if table.index_stopped.load(Ordering::Acquire) {
        return Err(EngineError::Closed);
    }
    let publication = table.publication.lock().map_err(|_| failed())?;
    let view = &publication.index.view;
    if view.history_format().is_none() || view.checkpoint_csn() == 0 {
        return Err(EngineError::Unsupported {
            operation: "compaction requires analytics base",
        });
    }
    let snapshot = view
        .directories()
        .cloned()
        .ok_or(EngineError::Unsupported {
            operation: "analytics compaction readers",
        })?;
    Ok((
        CommitPoint {
            history: view.identity().clone(),
            csn: view.checkpoint_csn(),
        },
        snapshot,
    ))
}

fn resolve_join(
    table: &Table,
    generation: ManifestGeneration,
    result: Result<Outcome, EngineError>,
) -> Result<Option<Arc<DirectorySnapshot>>, EngineError> {
    let gate = table.gate.lock().map_err(|_| failed())?;
    check_compaction_enabled(table)?;
    let (target, snapshot) = head(table, &gate)?;
    let work = compaction_work(table)?;
    let mut state = work.lock().map_err(|_| failed())?;
    // A same-head empty search is conclusive. Preserve an incomplete
    // search's cursor too. An explicit search uses a different cursor key.
    if snapshot.generation == generation && !matches!(result, Ok(Outcome::Deferred)) {
        state.finish_check(result.map(|_| ()));
        return Ok(None);
    }
    state.resume_check(target);
    Ok(Some(snapshot))
}

async fn check_and_queue(
    table: Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    eligible_since: std::time::Instant,
    request: Request,
) {
    let readers = match compaction_work(&table)
        .and_then(|work| Ok(work.lock().map_err(|_| failed())?.readers_for_check()))
    {
        Ok(readers) => readers,
        Err(error) => {
            complete_check(&table, Err(error));
            return;
        }
    };
    if request == Request::Automatic {
        match preempt_compaction(&table) {
            Ok(false) => {}
            result => {
                complete_check(&table, result.map(|_| Outcome::Deferred));
                table.service.maintenance_lane.request(&table);
                return;
            }
        }
    }
    let selected = match readers {
        Some(readers) => {
            super::choose_job(&table, snapshot, &readers, request == Request::Automatic).await
        }
        None => Err(EngineError::Unsupported {
            operation: "analytics compaction readers",
        }),
    };
    match selected {
        Ok(Outcome::Admitted(score)) => {
            let service = table.service.clone();
            let start = {
                let Ok(mut queue) = service.compaction_queue.lock() else {
                    complete_check(
                        &table,
                        Err(checkpoint::corrupt("compaction queue poisoned")),
                    );
                    return;
                };
                if table.index_stopped.load(Ordering::Acquire)
                    || check_compaction_enabled(&table).is_err()
                {
                    drop(queue);
                    complete_check(&table, Err(EngineError::Closed));
                    return;
                }
                queue.ready.push(Queued {
                    table,
                    eligible_since,
                    automatic: request == Request::Automatic,
                    score,
                });
                let start = !queue.running;
                queue.running = true;
                start
            };
            if start {
                service
                    .executors
                    .maintenance
                    .clone()
                    .spawn(dispatch(service));
            }
        }
        Ok(outcome) => {
            if matches!(outcome, Outcome::Empty)
                && let Ok(mut maintenance) = table.maintenance.lock()
            {
                maintenance.serviced();
            }
            let incomplete = matches!(outcome, Outcome::Incomplete);
            complete_check(&table, Ok(outcome));
            if incomplete && request == Request::Automatic {
                table.service.maintenance_lane.request(&table);
            }
        }
        Err(error) => complete_check(&table, Err(error)),
    }
}

async fn dispatch(service: Arc<ServiceCore>) {
    loop {
        {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                mark_service_failed(&service);
                return;
            };
            if queue.ready.is_empty() {
                queue.running = false;
                return;
            }
        }
        let Ok(permit) = service.compaction_space.clone().acquire_owned().await else {
            mark_service_failed(&service);
            return;
        };
        let job = {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                mark_service_failed(&service);
                return;
            };
            queue.take_highest()
        };
        let Some(job) = job else {
            continue;
        };
        if job.table.index_stopped.load(Ordering::Acquire)
            || check_compaction_enabled(&job.table).is_err()
        {
            complete_check(&job.table, Err(EngineError::Closed));
            continue;
        }
        match preempt_compaction(&job.table) {
            Ok(false) => {}
            result => {
                complete_check(&job.table, result.map(|_| Outcome::Deferred));
                service.maintenance_lane.request(&job.table);
                continue;
            }
        }
        let control = crate::resources::pressure::Job::new(
            service.pressure.clone(),
            tokio::time::Instant::now() + service.config.checkpoint.retry_round_timeout,
        );
        let input = match capture(&job.table) {
            Ok(Some(input)) => input,
            Ok(None) => {
                complete_check(&job.table, Ok(Outcome::Deferred));
                service.maintenance_lane.request(&job.table);
                continue;
            }
            Err(error) => {
                complete_check(&job.table, Err(error));
                continue;
            }
        };
        {
            let Ok(work) = compaction_work(&job.table) else {
                continue;
            };
            let Ok(mut state) = work.lock() else {
                mark_service_failed(&job.table.service);
                continue;
            };
            state.queued(control.clone());
        }
        let queue_us = job.eligible_since.elapsed().as_micros() as u64;
        job.table
            .checkpoint_timings
            .compaction_queue_us
            .fetch_add(queue_us, Ordering::Relaxed);
        tokio::spawn(async move {
            let worker = job.table.clone();
            if let Err(error) = tokio::spawn(async move {
                turn(&worker, input, permit, queue_us, control, job.automatic).await;
            })
            .await
            {
                mark_service_failed(&job.table.service);
                complete_check(&job.table, Err(checkpoint::worker_error(error)));
            }
        });
    }
}

fn capture(table: &Table) -> Result<Option<checkpoint::build::Input>, EngineError> {
    let input = super::work::persisted(table)?;
    let policy = super::compaction_lock(table)?;
    if !policy.building_ordinal() {
        let (candidate, catalog) = policy.commit_inputs()?;
        if input
            .capture()
            .directories()
            .is_none_or(|snapshot| snapshot.generation != catalog.generation.0)
            || candidate.inputs.iter().any(|old| {
                catalog
                    .entries
                    .get(&old.key.encoded())
                    .is_none_or(|new| new.state != old.state)
            })
        {
            return Ok(None);
        }
    }
    Ok(Some(input))
}

/// Remove only queued work. Active work keeps its owner and close joins it.
pub(in crate::write) fn stop_queued(table: &Arc<Table>) {
    if let Ok(work) = compaction_work(table) {
        match work.lock() {
            Ok(state) => state.cancel(),
            Err(_) => mark_service_failed(&table.service),
        }
    }
    let removed = {
        let Ok(mut queue) = table.service.compaction_queue.lock() else {
            mark_service_failed(&table.service);
            return;
        };
        queue
            .ready
            .iter()
            .position(|job| Arc::ptr_eq(&job.table, table))
            .map(|index| queue.ready.remove(index))
    };
    if removed.is_some() {
        complete_check(table, Err(EngineError::Closed));
    }
}
