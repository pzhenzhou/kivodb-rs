//! Optional bounded collector turns. They never gate checkpoint progress.
use std::sync::Arc;
use std::time::Instant;

use super::lanes::GarbageReaders;
use super::table_core::{Table, available, check_available, mark_service_failed};
use crate::domain::error::EngineError;
use crate::gc::{GcReport, GraphSource};
use crate::object_store::MaintenanceObjects;
use crate::resources::Retained;

/// Composition binds the collector on one active history for this database.
/// The source must authenticate the complete graph, including shared packs.
pub(super) fn bind(
    table: &Table,
    objects: Arc<dyn MaintenanceObjects>,
    graph: Arc<dyn GraphSource>,
) -> Result<(), EngineError> {
    available(table)?;
    table.service.protection.check_ready()?;
    let mut state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
    if state.active {
        return Err(EngineError::Conflict {
            reason: "GC turn active".into(),
        });
    }
    state.readers = Some(GarbageReaders { objects, graph });
    Ok(())
}

/// Capacity/capability repair requires explicit resume. Corruption requires
/// a fenced reopen and cannot be cleared by this method.
pub(super) fn resume(table: &Arc<Table>) -> Result<(), EngineError> {
    available(table)?;
    let mut state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
    if state.active {
        return Err(EngineError::Conflict {
            reason: "GC turn active".into(),
        });
    }
    state.retry.can_resume_gc()?;
    state.retry.success();
    state.last = None;
    drop(state);
    table.service.maintenance_lane.request(table);
    Ok(())
}

/// The engine owns an accepted turn. Dropping this observer cancels no I/O.
pub(super) async fn collect(
    table: &Arc<Table>,
    objects: Arc<dyn MaintenanceObjects>,
    graph: Arc<dyn GraphSource>,
) -> Result<GcReport, EngineError> {
    if !table.service.config.gc.enabled {
        return Err(EngineError::Unsupported {
            operation: "GC disabled",
        });
    }
    available(table)?;
    table.service.protection.check_ready()?;
    if !graph.available() {
        return Err(EngineError::Unsupported {
            operation: "GC graph reader",
        });
    }
    // Read-only capability rejection creates no accepted maintenance debt.
    objects.check_delete_capability().await?;
    start_gc(table, GarbageReaders { objects, graph })?
        .await
        .map_err(crate::checkpoint::worker_error)?
}

fn start_gc(
    table: &Arc<Table>,
    readers: GarbageReaders,
) -> Result<tokio::sync::oneshot::Receiver<Result<GcReport, EngineError>>, EngineError> {
    let config = table.service.config.gc.clone();
    if !config.enabled {
        return Err(EngineError::Unsupported {
            operation: "GC disabled",
        });
    }
    available(table)?;
    table.service.protection.check_ready()?;
    let gate = table.gate.lock().unwrap_or_else(|e| e.into_inner());
    check_available(table, &gate)?;
    let active = table.gc_owner.enter()?;
    let mut state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
    if state.active {
        return Err(EngineError::Conflict {
            reason: "GC turn active".into(),
        });
    }
    state.active = true;
    state.last = Some(Instant::now());
    let owner = table.clone();
    let registry = owner.service.protection.clone();
    let client = owner.service.gc_client.clone();
    let (send, receive) = tokio::sync::oneshot::channel();
    owner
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
                    mark_service_failed(&owner.service);
                    Err(crate::checkpoint::worker_error(error))
                }
            };
            let mut state = owner.garbage.lock().unwrap_or_else(|e| e.into_inner());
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
                        &owner.service.config.checkpoint,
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

pub(super) fn schedule(table: &Arc<Table>) {
    if !table.service.config.gc.enabled {
        return;
    }
    let readers = {
        let state = table.garbage.lock().unwrap_or_else(|e| e.into_inner());
        if state.active
            || state.retry.should_wait_for_interval(
                state.last,
                table.service.config.gc.interval,
                Instant::now(),
            )
        {
            return;
        }
        state.readers.clone()
    };
    if let Some(readers) = readers
        && let Err(error) = start_gc(table, readers)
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
