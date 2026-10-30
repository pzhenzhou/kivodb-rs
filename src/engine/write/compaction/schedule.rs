//! Shared candidate queue and bounded dispatch.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::super::WriteService;
use super::work::turn;
use super::{prepare, settled, update, work};
use crate::api::CheckpointPhase;
use crate::checkpoint;
use crate::domain::error::EngineError;
use crate::write::{Table, WriteTable};

#[derive(Default)]
pub(in crate::write) struct Queue {
    pub(super) ready: Vec<Queued>,
    pub(super) running: bool,
}
impl Queue {
    pub(super) fn take_highest(&mut self) -> Option<Queued> {
        let index = self
            .ready
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.score.total_cmp(&b.score))
            .map(|(index, _)| index)?;
        Some(self.ready.remove(index))
    }
}
pub(super) struct Queued {
    pub(super) table: Arc<Table>,
    pub(super) input: checkpoint::build::Input,
    pub(super) score: f64,
}
pub(in crate::write) async fn check_and_queue(table: Arc<Table>, input: checkpoint::build::Input) {
    let readers = match work(&table).and_then(|work| {
        Ok(work
            .lock()
            .map_err(|_| super::super::failed())?
            .readers
            .clone())
    }) {
        Ok(readers) => readers,
        Err(error) => {
            complete_check(&table, Err(error));
            return;
        }
    };
    let selected = match (input.view.directories(), readers) {
        (Some(snapshot), Some(readers)) => prepare(&table, snapshot.clone(), &readers).await,
        _ => Err(EngineError::Unsupported {
            operation: "analytics compaction readers",
        }),
    };
    match selected {
        Ok(Some(candidate)) => {
            let score = candidate.score;
            if let Err(error) = update(&table, |state| {
                state.candidate = Some(Arc::new(candidate.clone()));
                Ok(())
            }) {
                complete_check(&table, Err(error));
                return;
            }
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
                tokio::spawn(dispatch(service));
            }
        }
        Ok(None) => complete_check(&table, Ok(())),
        Err(error) => complete_check(&table, Err(error)),
    }
}
pub(in crate::write) fn complete_check(table: &Table, result: Result<(), EngineError>) {
    if let Err(error) = &result
        && update(table, |state| {
            state.failure = Some(error.clone());
            Ok(())
        })
        .is_err()
    {
        table.service.mark_failed();
    }
    if settled(table).is_err() {
        table.service.mark_failed();
    }
    let Ok(work) = work(table) else {
        table.service.mark_failed();
        return;
    };
    let Ok(mut state) = work.lock() else {
        table.service.mark_failed();
        return;
    };
    state.active = false;
    state.phase = CheckpointPhase::Idle;
    state.failure = result.as_ref().err().cloned();
    let completed = result.map(|()| checkpoint::LocalReady {
        target: state.target.clone().expect("accepted compaction check"),
        publication: None,
        utilization: checkpoint::Utilization::default(),
        compaction: None,
    });
    state.completion.send_replace(Some(completed));
    state.idle.send_replace(true);
}

async fn dispatch(service: Arc<WriteService>) {
    loop {
        {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                service.mark_failed();
                return;
            };
            if queue.ready.is_empty() {
                queue.running = false;
                return;
            }
        }
        let Ok(permit) = service.compaction_space.clone().acquire_owned().await else {
            service.mark_failed();
            return;
        };
        let job = {
            let Ok(mut queue) = service.compaction_queue.lock() else {
                service.mark_failed();
                return;
            };
            queue.take_highest()
        };
        let Some(job) = job else {
            continue;
        };
        if job.table.index_stopped.load(Ordering::Acquire)
            || (WriteTable {
                inner: job.table.clone(),
            })
            .check_compaction_enabled()
            .is_err()
        {
            complete_check(&job.table, Err(EngineError::Closed));
            continue;
        }
        {
            let Ok(work) = work(&job.table) else {
                continue;
            };
            let Ok(mut state) = work.lock() else {
                job.table.service.mark_failed();

                continue;
            };
            state.phase = CheckpointPhase::Build;
        }
        tokio::spawn(async move {
            let worker = job.table.clone();
            if let Err(error) =
                tokio::spawn(async move { turn(&worker, job.input, permit).await }).await
            {
                job.table.service.mark_failed();
                complete_check(&job.table, Err(checkpoint::worker_error(error)));
            }
        });
    }
}

#[cfg(test)]
impl Queue {
    pub(in crate::write) fn ready_count(&self) -> usize {
        self.ready.len()
    }
}

/// Remove only queued work. Active work keeps its owner and close joins it.
pub(in crate::write) fn stop_queued(table: &Arc<Table>) {
    let removed = {
        let Ok(mut queue) = table.service.compaction_queue.lock() else {
            table.service.mark_failed();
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
