//! Optional bounded collector turns. They never gate checkpoint progress.
use std::sync::Arc;
use std::time::Instant;

use super::retry::Retry;
use super::{EngineError, WriteTable, check_available};
use crate::gc::{GcReport, GraphSource};
use crate::object_store::MaintenanceObjects;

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
        let lease = Arc::new(self.inner.service.resources.reserve(
            &mut self.inner.service.resources.lock(),
            vec![crate::resources::Claim::global(
                "GC scan",
                config.scan_bytes,
                config.scan_bytes,
            )],
            "GC scan",
        )?);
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
        let (send, receive) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _active = active;
            let work = tokio::spawn(async move {
                registry
                    .collect(readers.objects, readers.graph, config, lease)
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures_util::future::BoxFuture;

    use super::*;
    use crate::object_store::{ListedObject, ObjectError, ObjectKey, ObjectPage};

    struct EmptyObjects;
    impl MaintenanceObjects for EmptyObjects {
        fn list(
            &self,
            _: ObjectKey,
            _: Option<ObjectKey>,
            _: usize,
        ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
            Box::pin(async {
                Ok(ObjectPage {
                    objects: vec![],
                    after: None,
                })
            })
        }

        fn delete(
            self: Arc<Self>,
            _: ListedObject,
            _: tokio::time::Instant,
        ) -> BoxFuture<'static, Result<(), ObjectError>> {
            Box::pin(async { panic!("empty listing cannot authorize deletion") })
        }
    }
    struct Graph {
        ready: AtomicBool,
        attempts: AtomicUsize,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
        retained: std::sync::Mutex<Option<Arc<dyn Send + Sync>>>,
    }
    impl GraphSource for Graph {
        fn available(&self) -> bool {
            self.ready.load(Ordering::Acquire)
        }

        fn children(
            &self,
            request: crate::gc::GraphRequest,
        ) -> BoxFuture<'_, Result<Vec<crate::object_store::ObjectIdentity>, EngineError>> {
            Box::pin(async move {
                if self.attempts.fetch_add(1, Ordering::AcqRel) == 0 {
                    return Err(EngineError::Object(ObjectError::Transient(
                        "injected graph read".into(),
                    )));
                }
                *self.retained.lock().unwrap() = Some(request.lease);
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                Ok(vec![])
            })
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_resume_retries_transient_and_close_joins_actual_owner() {
        use crate::api::ServiceLifecycle;
        let dir = tempfile::tempdir().unwrap();
        let mut c = super::super::publication_tests::configured(&dir);
        c.gc.enabled = true;
        c.gc.interval = std::time::Duration::from_millis(10);
        c.write.maintenance_bytes += c.gc.scan_bytes * 2;
        c.checkpoint.retry_interval = std::time::Duration::from_millis(10);
        let (_, service, tables) = super::super::tests::fixture(&c, &["gc_close"]).await;
        let table = &tables[0];
        super::super::publication_tests::bind(table, &c).await;
        service.protection.recovered();
        let graph = Arc::new(Graph {
            ready: AtomicBool::new(false),
            attempts: AtomicUsize::new(0),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            retained: std::sync::Mutex::new(None),
        });
        let first = table
            .collect_garbage(Arc::new(EmptyObjects), graph.clone())
            .await;
        assert!(matches!(first, Err(EngineError::Unsupported { .. })));
        assert_eq!(graph.attempts.load(Ordering::Acquire), 0);
        table
            .bind_garbage_collector(Arc::new(EmptyObjects), graph.clone())
            .unwrap();
        graph.ready.store(true, Ordering::Release);
        table.resume_garbage_collection().unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), graph.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        assert!(graph.attempts.load(Ordering::Acquire) >= 2);
        assert!(table.maintenance_sample().gc_active);
        let owner = table.clone();
        let close = tokio::spawn(async move { owner.close().await });
        super::super::tests::until(|| table.inner.closing.load(Ordering::Acquire)).await;
        assert!(!close.is_finished());
        graph.release.add_permits(1);
        assert!(close.await.unwrap().unwrap().failures.is_empty());
        assert_eq!(service.resources.used("GC scan"), c.gc.scan_bytes);
        graph.retained.lock().unwrap().take();
        assert_eq!(service.resources.used("GC scan"), 0);
        assert!(matches!(first, Err(EngineError::Unsupported { .. })));
        service.wal.close().await.unwrap();
    }
}
