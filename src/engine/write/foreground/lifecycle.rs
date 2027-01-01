//! Reader interface, Close, and table retirement.
use std::sync::atomic::Ordering;
use std::{iter, mem};

use tokio::task;

use super::lanes::IndexState;
use super::table::WriteTable;
use super::table_core::{PublicationState, WriteSample, execute_query, stop_table_queries};
use crate::api::{CloseReport, Reader, ServiceLifecycle, TableHandle};
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::query::{QueryCursor, QueryRequest};
use crate::write::runs::RunStore;
use crate::write::{checkpointing, compaction, failed, input};

impl Reader for WriteTable {
    type Output = QueryCursor;

    async fn query(&self, request: QueryRequest) -> Result<QueryCursor, EngineError> {
        let drop_started = self.inner.drop_started.subscribe();
        self.available().inspect_err(|error| {
            crate::common::log::failure(
                "kivodb::query",
                "query -> available",
                self.identity(),
                "admission",
                error,
            )
        })?;
        let table = self.clone();
        execute_query(
            &self.inner.service,
            self.inner.definition.clone(),
            self.inner.query_metrics.clone(),
            request,
            drop_started,
            move |visibility| table.capture(visibility),
        )
        .await
    }
}
impl TableHandle for WriteTable {
    fn identity(&self) -> &TableHistory {
        self.identity()
    }
}
impl ServiceLifecycle for WriteTable {
    async fn close(&self) -> Result<CloseReport, EngineError> {
        self.seal();
        self.inner.service.checkpoint_lane.stop(&self.inner);
        if !self.inner.closing.swap(true, Ordering::AcqRel) {
            let table = self.inner.clone();
            let registry = self.tables.clone();
            table.service.executors.write.clone().spawn(async move {
                loop {
                    let wait = table.drained.notified();
                    if table
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .accepted
                        == 0
                    {
                        break;
                    }
                    wait.await;
                }
                table
                    .gate
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .sender
                    .take();
                let mut done = table.worker_done.subscribe();
                while !*done.borrow_and_update() {
                    if done.changed().await.is_err() {
                        break;
                    }
                }
                let mut index_done = table.index_idle.subscribe();
                while !*index_done.borrow_and_update() {
                    if index_done.changed().await.is_err() {
                        break;
                    }
                }
                // The lane and gate are sealed. A poisoned round cannot publish
                // idle, but every spawned owner still releases its task guard.
                table.drain_checkpoint_tasks().await;
                for mut done in [
                    table.timer_done.subscribe(),
                    table.maintenance_idle.subscribe(),
                ] {
                    while !*done.borrow_and_update() {
                        if done.changed().await.is_err() {
                            break;
                        }
                    }
                }
                let compaction_failure = compaction::close_work(&table).await.err();
                let mut owners: Vec<_> = table
                    .file_writers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let mut file_failures: Vec<_> = compaction_failure.into_iter().collect();
                match table.checkpoint_writers.lock() {
                    Ok(checkpoint_owners) => owners.extend(checkpoint_owners.iter().cloned()),
                    Err(_) => file_failures.push(failed()),
                }
                if let Err(error) = table.gc_owner.close().await {
                    file_failures.push(error);
                }
                if let Some(error) = table
                    .garbage
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retry
                    .active_failure()
                {
                    file_failures.push(error);
                }
                for owner in owners {
                    if let Err(error) = owner.close().await {
                        file_failures.push(error);
                    }
                }
                if let Err(e) = super::publication::drain_confirmed(&table).await {
                    file_failures.push(e);
                }
                // A confirmed local continuation can outlive its failed observer.
                table.drain_checkpoint_tasks().await;
                let cleanup_failure = checkpointing::cleanup(&table).await.err();
                if let Err(error) = crate::write::exact::close(&table).await {
                    file_failures.push(error);
                }
                let checkpoint_failure = match table.checkpoint.lock() {
                    Ok(state) => state.close_failure(),
                    Err(_) => Some(super::table_core::poisoned(&table)),
                };
                let maintenance_failure = table
                    .maintenance
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .close_failure();
                let index_failure = table
                    .publication
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .index
                    .failure
                    .clone();
                let report = CloseReport {
                    failures: if table.service.health.is_failed() {
                        iter::once(failed())
                            .chain(index_failure)
                            .chain(checkpoint_failure)
                            .chain(cleanup_failure)
                            .chain(maintenance_failure)
                            .chain(file_failures)
                            .collect()
                    } else {
                        index_failure
                            .into_iter()
                            .chain(checkpoint_failure)
                            .chain(cleanup_failure)
                            .chain(maintenance_failure)
                            .chain(file_failures)
                            .collect()
                    },
                    ..CloseReport::default()
                };
                registry.unregister(&table);
                table.close_done.send_replace(Some(report));
            });
        }
        let mut done = self.inner.close_done.subscribe();
        loop {
            if let Some(report) = done.borrow_and_update().clone() {
                return Ok(report);
            }
            done.changed().await.map_err(|_| failed())?;
        }
    }
}
impl WriteTable {
    pub(crate) fn begin_drop(&self, operation: String) -> Result<(), EngineError> {
        let mut gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.closed {
            return Err(EngineError::Closed);
        }
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        if gate
            .drop_pending
            .as_ref()
            .is_some_and(|id| id != &operation)
        {
            return Err(input::invalid("another DROP owns barrier"));
        }
        stop_table_queries(
            &self.inner.service,
            self.identity(),
            &EngineError::DropPending {
                operation: operation.clone(),
            },
        );
        self.inner.drop_started.send_replace(operation.clone());
        gate.drop_pending = Some(operation.clone());
        drop(gate);
        self.inner
            .service
            .resources
            .unregister_write_table(self.identity(), EngineError::DropPending { operation });
        Ok(())
    }

    pub(crate) fn abort_drop(&self, operation: &str) -> Result<(), EngineError> {
        let mut resources = self.inner.service.resources.lock();
        let mut g = match self.inner.gate.lock() {
            Ok(gate) => gate,
            Err(error) => {
                drop(error);
                drop(resources);
                return Err(super::table_core::poisoned(&self.inner));
            }
        };
        let restored = !g.closed && !g.dropped && g.drop_pending.as_deref() == Some(operation);
        if restored {
            resources.register_write_table(self.identity().clone());
            g.drop_pending = None;
        }
        drop(g);
        drop(resources);
        if restored {
            if let Ok(mut m) = self.inner.maintenance.lock() {
                m.resume_interrupted();
            }
            self.inner.service.maintenance_lane.request(&self.inner);
        }
        Ok(())
    }

    pub(crate) fn commit_drop(&self) {
        self.inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped = true;
        self.inner
            .service
            .resources
            .unregister_write_table(self.identity(), EngineError::Dropped);
        self.seal();
    }

    pub(crate) fn retirement_ready(&self) -> bool {
        self.inner.readers.load(Ordering::Acquire) == 0
            && self
                .inner
                .maintenance
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .consumers_empty()
    }

    pub(crate) async fn detach_retired(&self) {
        let old = {
            let mut publication = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let runs = RunStore::default();
            let pin = runs
                .pin(self.identity().clone(), 0, 0)
                .expect("empty detached state");
            let history_format = publication.index.view.history_format.clone();
            mem::replace(
                &mut *publication,
                PublicationState {
                    runs,
                    last_write: WriteSample::default(),
                    index: IndexState::new(self.inner.definition.clone(), pin, history_format),
                },
            )
        };
        let _ = task::spawn_blocking(move || drop(old)).await;
    }
}
