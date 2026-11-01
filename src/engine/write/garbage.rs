//! Optional bounded collector turns. They never gate checkpoint progress.
use std::sync::Arc;
use std::time::Instant;

use super::retry::Retry;
use super::{WriteTable, check_available};
use crate::domain::error::EngineError;
use crate::gc::{GcReport, GraphSource};
use crate::object_store::MaintenanceObjects;
use crate::resources::Retained;

#[derive(Clone)]
struct Readers {
    objects: Arc<dyn MaintenanceObjects>,
    graph: Arc<dyn GraphSource>,
}
#[derive(Default)]
pub(super) struct State {
    readers: Option<Readers>,
    pub active: bool,
    pub report: Option<GcReport>,
    pub retry: Retry,
    last: Option<Instant>,
}
impl WriteTable {
    /// Composition binds the collector on one active history for this database.
    /// The source must authenticate the complete graph, including shared packs.
    pub fn bind_garbage_collector(
        &self,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
    ) -> Result<(), EngineError> {
        self.available()?;
        self.inner.service.protection.check_ready()?;
        let mut state = self.inner.garbage.lock().unwrap_or_else(|e| e.into_inner());
        if state.active {
            return Err(EngineError::Conflict {
                reason: "GC turn active".into(),
            });
        }
        state.readers = Some(Readers { objects, graph });
        Ok(())
    }

    /// Capacity/capability repair requires explicit resume. Corruption requires
    /// a fenced reopen and cannot be cleared by this method.
    pub fn resume_garbage_collection(&self) -> Result<(), EngineError> {
        self.available()?;
        let mut state = self.inner.garbage.lock().unwrap_or_else(|e| e.into_inner());
        if state.active {
            return Err(EngineError::Conflict {
                reason: "GC turn active".into(),
            });
        }
        if let Some(error) = &state.retry.sample.failure
            && !matches!(error, EngineError::Unsupported { .. })
            && !matches!(
                error.retry_class(),
                crate::api::RetryClass::Capacity
                    | crate::api::RetryClass::Transient
                    | crate::api::RetryClass::PublicationUnknown
            )
        {
            return Err(error.clone());
        }
        state.retry.success();
        state.last = None;
        drop(state);
        self.inner
            .service
            .scheduler
            .request_maintenance(&self.inner);
        Ok(())
    }

    /// The engine owns an accepted turn. Dropping this observer cancels no I/O.
    pub async fn collect_garbage(
        &self,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
    ) -> Result<GcReport, EngineError> {
        if !self.inner.service.config.gc.enabled {
            return Err(EngineError::Unsupported {
                operation: "GC disabled",
            });
        }
        self.available()?;
        self.inner.service.protection.check_ready()?;
        if !graph.available() {
            return Err(EngineError::Unsupported {
                operation: "GC graph reader",
            });
        }
        // Read-only capability rejection creates no accepted maintenance debt.
        objects.check_delete_capability().await?;
        self.start_gc(Readers { objects, graph })?
            .await
            .map_err(crate::checkpoint::worker_error)?
    }

    fn start_gc(
        &self,
        readers: Readers,
    ) -> Result<tokio::sync::oneshot::Receiver<Result<GcReport, EngineError>>, EngineError> {
        let config = self.inner.service.config.gc.clone();
        if !config.enabled {
            return Err(EngineError::Unsupported {
                operation: "GC disabled",
            });
        }
        self.available()?;
        self.inner.service.protection.check_ready()?;
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        check_available(&self.inner, &gate)?;
        let active = self.inner.gc_owner.enter()?;
        let mut state = self.inner.garbage.lock().unwrap_or_else(|e| e.into_inner());
        if state.active {
            return Err(EngineError::Conflict {
                reason: "GC turn active".into(),
            });
        }
        state.active = true;
        state.last = Some(Instant::now());
        let table = self.inner.clone();
        let registry = table.service.protection.clone();
        let client = table.service.gc_client.clone();
        let (send, receive) = tokio::sync::oneshot::channel();
        table
            .service
            .executors
            .maintenance
            .clone()
            .spawn(async move {
                let _active = active;
                let work = tokio::spawn(async move {
                    client
                        .collect(
                            &registry,
                            readers.objects,
                            readers.graph,
                            config,
                            Retained::new(()),
                        )
                        .await
                })
                .await;
                let result = match work {
                    Ok(result) => result,
                    Err(error) => {
                        table.service.mark_failed();
                        Err(crate::checkpoint::worker_error(error))
                    }
                };
                let mut state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
                state.active = false;
                match &result {
                    Ok(report) => {
                        state.report = Some(report.clone());
                        state.retry.success();
                    }
                    Err(error) => {
                        state.retry.fail(
                            error.clone(),
                            1,
                            &table.service.config.checkpoint,
                            Instant::now(),
                        );
                    }
                }
                drop(state);
                match &result {
                    Ok(report) => log::debug!(target: "kivodb::gc",
                    deleted = report.deleted, scanned = report.scanned,
                    epoch_changed = report.epoch_changed; "GC turn completed"),
                    Err(error) => {
                        log::warn!(target: "kivodb::gc", error:display = error; "GC turn failed")
                    }
                }
                let _ = send.send(result);
            });
        Ok(receive)
    }
}

pub(super) fn schedule(table: &Arc<super::Table>) {
    if !table.service.config.gc.enabled {
        return;
    }
    let readers = {
        let state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
        if state.active
            || !state.retry.ready(Instant::now())
            || (state.retry.sample.failure.is_none()
                && state
                    .last
                    .is_some_and(|last| last.elapsed() < table.service.config.gc.interval))
        {
            return;
        }
        state.readers.clone()
    };
    if let Some(readers) = readers
        && let Err(error) = (WriteTable {
            inner: table.clone(),
        })
        .start_gc(readers)
    {
        table
            .garbage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retry
            .fail(error, 1, &table.service.config.checkpoint, Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use futures_util::future::BoxFuture;

    use super::*;
    use crate::gc::UnavailableGraphSource;
    use crate::object_store::{ListedObject, ObjectError, ObjectKey, ObjectPage};

    struct UnsupportedObjects;
    impl MaintenanceObjects for UnsupportedObjects {
        fn list(
            &self,
            _: ObjectKey,
            _: Option<ObjectKey>,
            _: usize,
        ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
            Box::pin(async { panic!("missing durable owner cannot perform LIST") })
        }

        fn delete(
            self: Arc<Self>,
            _: ListedObject,
            _: tokio::time::Instant,
        ) -> BoxFuture<'static, Result<(), ObjectError>> {
            Box::pin(async { panic!("missing durable owner cannot perform DELETE") })
        }
    }
    #[tokio::test]
    async fn gc_requires_complete_database_owner_before_accepting_work() {
        use crate::api::ServiceLifecycle;
        let dir = tempfile::tempdir().unwrap();
        let mut config = super::super::publication_tests::configured(&dir);
        config.gc.enabled = true;
        config.write.maintenance_bytes += config.gc.scan_bytes * 2;
        let (_, service, tables) = super::super::tests::fixture(&config, &["gc_owner"]).await;
        let table = &tables[0];
        assert!(matches!(
            table
                .collect_garbage(
                    Arc::new(UnsupportedObjects),
                    Arc::new(UnavailableGraphSource)
                )
                .await,
            Err(EngineError::Unsupported { .. })
        ));
        assert!(!table.maintenance_sample().gc_active);
        assert!(table.close().await.unwrap().failures.is_empty());
        service.wal.close().await.unwrap();
    }
}
