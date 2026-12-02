//! Database-owned GC metadata bootstrap. Complete graph protection is still
//! required before deletion admission; a CURRENT fence does not fence DELETE.
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::Startup;
use crate::catalog::{CatalogError, MetadataObjects};
use crate::common::config::{AnalyticsFormatLimits, KivoConfig};
use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::gc::snapshot::Recovered;
use crate::gc::snapshot::recovery::Recovery;
use crate::object_store::ObjectError;
use crate::resources::{Ledger, Retained};
use crate::storage::analytics::file_write::{DataObjects, FileWriter, Registry};

// The analytics entry point supplies this function only for DataObjects. The
// legacy Database entry points still require MetadataObjects alone.
pub(super) type Start<O> = fn(Request<O>) -> BoxFuture<'static, Result<Owner, EngineError>>;

pub(super) struct Request<O: MetadataObjects> {
    pub objects: Arc<O>,
    pub database: String,
    pub startup: Startup,
    pub config: KivoConfig,
    pub ledger: Arc<Ledger>,
    pub client: Arc<crate::gc::Client>,
    pub protection: Arc<crate::protection::Registry>,
}

/// Retains the confirmed five-index snapshot even when no WriteTable exists.
/// The mutex protects only snapshot retention against database Close. Close
/// takes the value and drops its allocation after releasing the mutex.
#[must_use]
pub(super) struct Owner {
    pub(super) current: Arc<Mutex<Option<Recovered>>>,
    graph: crate::gc::owner::Owner,
    files: Arc<Registry>,
}
impl Owner {
    pub async fn close(&self) -> Result<(), EngineError> {
        self.graph.close().await?;
        self.files.close().await?;
        let current = self
            .current
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "GC database owner",
                reason: "poisoned snapshot retention".into(),
            })?
            .take();
        drop(current);
        Ok(())
    }
}

pub(super) fn start<S: DataObjects>(
    request: Request<S>,
) -> BoxFuture<'static, Result<Owner, EngineError>> {
    Box::pin(async move {
        let config = request.config;
        let ledger = request.ledger.clone();
        let writer = FileWriter::new(
            request.objects.clone(),
            request.ledger,
            config.analytics_write.clone(),
            PathBuf::from(&config.checkpoint.directory).join("gc"),
            LogIdentity {
                table_id: request.database.clone(),
                history_epoch: "gc-metadata".into(),
            },
        )?;
        let mut recovery = match request.startup {
            Startup::Initialize => Recovery::initialize(
                request.objects.clone(),
                writer.clone(),
                request.database,
                AnalyticsFormatLimits::correctness_profile(),
                config.gc.persistence.clone(),
                Retained::new(()),
            ),
            Startup::Open => Recovery::new(
                request.objects.clone(),
                writer.clone(),
                request.database,
                config.gc.persistence.clone(),
                Retained::new(()),
            ),
        }?;
        // The database startup task owns this future. Observer cancellation
        // cannot drop it; boot joins it before closing the WAL or object store.
        let deadline = Instant::now() + config.gc.timeout;
        let mut result = recovery.finish(deadline).await;
        for _ in 1..config.objects.resolution_attempts {
            if Instant::now() >= deadline || !result.as_ref().is_err_and(retryable) {
                break;
            }
            result = recovery.finish(deadline).await;
        }
        let joined = recovery.join().await;
        drop(recovery);
        match (result, joined) {
            (Ok(current), Ok(())) => {
                match crate::gc::owner::start(
                    current,
                    writer.clone(),
                    request.objects,
                    ledger,
                    request.protection,
                    request.client,
                    config.gc.clone(),
                )
                .await
                {
                    Ok(graph) => Ok(Owner {
                        current: graph.current.clone(),
                        graph,
                        files: writer.registry(),
                    }),
                    Err(error) => {
                        writer.close().await?;
                        Err(error)
                    }
                }
            }
            (result, joined) => {
                // Even a failed/unknown bootstrap drains admitted local work.
                // Its remote CURRENT remains available to the next fenced open.
                let closed = writer.close().await;
                joined?;
                closed?;
                Err(result.err().expect("unsuccessful bootstrap or join"))
            }
        }
    })
}

fn retryable(error: &EngineError) -> bool {
    matches!(
        error,
        EngineError::Object(
            ObjectError::Transient(_)
                | ObjectError::OutcomeUnknown(_)
                | ObjectError::PreconditionFailed
        ) | EngineError::Conflict { .. }
    )
}

pub(super) fn error(error: EngineError) -> CatalogError {
    match error {
        EngineError::Unsupported { operation } => CatalogError::Unsupported(operation.into()),
        EngineError::Corruption { reason } => CatalogError::Corruption(reason),
        EngineError::ResourceExhausted { .. } | EngineError::ReservationRejected(_) => {
            CatalogError::ResourceExhausted
        }
        EngineError::Object(ObjectError::NotFound) => CatalogError::RecoveryRequired(
            "GC state is missing; explicit repair is required".into(),
        ),
        error => CatalogError::RecoveryRequired(format!("GC bootstrap: {error}")),
    }
}
