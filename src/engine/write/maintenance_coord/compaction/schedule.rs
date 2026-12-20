//! Shared candidate queue and bounded dispatch.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::super::checkpoint_state::PendingCheckpointBuild;
use super::super::compaction_state::{BeginCheck, Queued};
use super::super::table_core::{
    ServiceCore, Table, check_available, check_compaction_enabled, compaction_work,
    mark_service_failed,
};
use super::prepare_selection;
use super::work::{complete_check, turn};
use crate::checkpoint;
use crate::common::identity::CommitPoint;
use crate::domain::error::EngineError;
use crate::index::IndexSnapshot;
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
    check_available(table, &gate)?;
    let input = {
        let publication = table.publication.lock().map_err(|_| failed())?;
        let mut view = (*publication.index.view).clone();
        if view.history_format().is_none() || view.checkpoint_csn() == 0 {
            return Err(EngineError::Unsupported {
                operation: "compaction requires analytics base",
            });
        }
        view.indexed_csn = view.checkpoint_csn();
        view.tail = publication.runs.pin(
            view.identity().clone(),
            view.checkpoint_csn(),
            view.checkpoint_csn(),
        )?;
        view.roots = Arc::new(IndexSnapshot::empty(&table.definition));
        checkpoint::build::Input::IndexedView(Arc::new(view))
    };
    let work = compaction_work(table)?;
    let observer = match work.lock().map_err(|_| failed())?.begin_check(
        CommitPoint {
            history: input.capture().identity().clone(),
            csn: input.capture().checkpoint_csn(),
        },
        request == Request::Explicit,
    )? {
        BeginCheck::Existing(observer) => return Ok(observer),
        BeginCheck::Started(observer) => observer,
    };
    table
        .maintenance
        .lock()
        .map_err(|_| failed())?
        .record_compaction_queued();
    // Only an admitted check consumes the allowance. Checkpoint arrivals
    // and repeated maintenance turns must not extend the deadline.
    table
        .compaction_deferred
        .send_if_modified(|d| d.take().is_some());
    let owner = table.clone();
    owner
        .service
        .executors
        .maintenance
        .clone()
        .spawn(async move {
            let child = owner.clone();
            if let Err(error) = tokio::spawn(check_and_queue(child, input, request)).await {
                mark_service_failed(&owner.service);
                complete_check(&owner, Err(checkpoint::worker_error(error)));
            }
        });
    Ok(observer)
}

async fn check_and_queue(table: Arc<Table>, input: checkpoint::build::Input, request: Request) {
    let readers = match compaction_work(&table)
        .and_then(|work| Ok(work.lock().map_err(|_| failed())?.readers_for_check()))
    {
        Ok(readers) => readers,
        Err(error) => {
            complete_check(&table, Err(error));
            return;
        }
    };
    let selected = match (input.capture().directories(), readers) {
        (Some(snapshot), Some(readers)) => {
            let selected = prepare_selection(&table, snapshot.clone(), &readers, request).await;
            if request == Request::Automatic && matches!(selected, Ok(None)) {
                // No job or reservation exists. Close the automatic check
                // atomically with respect to late explicit subscribers.
                let escalate = super::finish_check(&table, None)
                    .and_then(|()| compaction_work(&table))
                    .and_then(|work| {
                        Ok(work
                            .lock()
                            .map_err(|_| failed())?
                            .finish_automatic_or_escalate())
                    });
                match escalate {
                    Ok(false) => return,
                    Ok(true) => {
                        prepare_selection(&table, snapshot.clone(), &readers, Request::Explicit)
                            .await
                    }
                    Err(error) => Err(error),
                }
            } else {
                selected
            }
        }
        _ => Err(EngineError::Unsupported {
            operation: "analytics compaction readers",
        }),
    };
    match selected {
        Ok(Some(candidate)) => {
            let score = candidate.score;
            let service = table.service.clone();
            let start = {
                let Ok(mut queue) = service.compaction_queue.lock() else {
                    complete_check(
                        &table,
                        Err(checkpoint::corrupt("compaction queue poisoned")),
                    );
                    return;
                };
                if table.index_stopped.load(Ordering::Acquire) {
                    drop(queue);
                    complete_check(&table, Err(EngineError::Closed));
                    return;
                }
                queue.ready.push(Queued {
                    table,
                    input,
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
        Ok(None) => complete_check(&table, Ok(())),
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
                complete_check(&job.table, result.map(|_| ()));
                service.maintenance_lane.request(&job.table);
                continue;
            }
        }
        {
            let Ok(work) = compaction_work(&job.table) else {
                continue;
            };
            let Ok(mut state) = work.lock() else {
                mark_service_failed(&job.table.service);
                continue;
            };
            state.queued();
        }
        tokio::spawn(async move {
            let worker = job.table.clone();
            if let Err(error) =
                tokio::spawn(async move { turn(&worker, job.input, permit).await }).await
            {
                mark_service_failed(&job.table.service);
                complete_check(&job.table, Err(checkpoint::worker_error(error)));
            }
        });
    }
}

/// Remove only queued work. Active work keeps its owner and close joins it.
pub(in crate::write) fn stop_queued(table: &Arc<Table>) {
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

fn preempt_compaction(table: &Table) -> Result<bool, EngineError> {
    let cfg = &table.service.config.checkpoint;
    let (c, q, bytes, rows) = super::super::table_core::checkpoint_debt(table)?;
    let pressure = super::super::table_core::checkpoint_pressure(table)?;
    Ok(cfg.publish
        && c < q
        && table
            .maintenance
            .lock()
            .map_err(|_| failed())?
            .checkpoint_priority(c, pressure, bytes, rows, cfg))
}
