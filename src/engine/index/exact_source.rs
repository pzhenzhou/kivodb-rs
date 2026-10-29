//! Same-manifest validation between an exact directory and Q's PK lookup contract.
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::time::{self, Instant};

use super::EncodedKey;
use super::base::{
    BaseLocation, DeletionRequest, DeletionSource, PkRequest, PkResults, PkSnapshot,
};
use super::exact::{ExactLocation, Generation};
use crate::api::EngineError;
use crate::storage::analytics::{DataFileRef, ObjectRef, SELECTION_PAGE_ROWS, SelectionMode};

/// Q adapter. Composition supplies deletion reads and a shared blocking-work limit.
/// Accepted blocking work retains the request lease and permit after cancellation.
pub struct ExactPkSource {
    deletions: Arc<dyn DeletionSource>,
    work: Arc<Semaphore>,
}
impl ExactPkSource {
    pub fn new(deletions: Arc<dyn DeletionSource>, work: Arc<Semaphore>) -> Self {
        Self { deletions, work }
    }
}
impl PkSnapshot for ExactPkSource {
    fn available(&self) -> bool {
        self.deletions.available()
    }

    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            let deadline = request.deadline;
            let permit = time::timeout_at(deadline, self.work.clone().acquire_owned())
                .await
                .map_err(|_| expired())?
                .map_err(|_| EngineError::Closed)?;
            let snapshot = request.snapshot.clone();
            let output_bytes = request.output_bytes;
            let lease = request.lease.clone();
            let results = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let _lease = &request.lease;
                if Instant::now() >= deadline {
                    return Err(expired());
                }
                let directory =
                    request
                        .snapshot
                        .exact
                        .as_ref()
                        .ok_or(EngineError::Unsupported {
                            operation: "exact PK version unavailable",
                        })?;
                if directory.identity() != &request.snapshot.identity
                    || directory.generation() != Generation(request.snapshot.generation)
                {
                    return Err(corrupt("exact PK version identity"));
                }
                // Until uncovered-file reads are supplied, missing coverage is
                // unsupported, never evidence that a key does not exist.
                if let Some(files) = &request.snapshot.files
                    && files
                        .has_uncovered_files()
                        .map_err(|_| corrupt("PK coverage column"))?
                {
                    return Err(EngineError::Unsupported {
                        operation: "uncovered file PK lookup",
                    });
                }
                let bytes = request.keys.iter().try_fold(0u64, |bytes, key| {
                    bytes
                        .checked_add(
                            (key.as_bytes().len()
                                + size_of::<Option<ExactLocation>>()
                                + size_of::<(EncodedKey, Option<BaseLocation>)>())
                                as u64,
                        )
                        .filter(|bytes| *bytes <= request.output_bytes)
                        .ok_or(EngineError::ResourceExhausted {
                            resource: "exact PK results",
                        })
                })?;
                let values = directory.lookup_batch(&request.keys, request.output_bytes)?;
                if values.len() != request.keys.len() {
                    return Err(corrupt("exact PK result association"));
                }
                let mut results = Vec::with_capacity(values.len());
                let mut bytes = bytes;
                for (key, value) in request.keys.into_iter().zip(values) {
                    if Instant::now() >= deadline {
                        return Err(expired());
                    }
                    let location = if let Some(value) = value {
                        bytes = bytes
                            .checked_add(
                                value.file.cluster_min().len() as u64
                                    + value.file.file_id().len() as u64,
                            )
                            .filter(|bytes| *bytes <= request.output_bytes)
                            .ok_or(EngineError::ResourceExhausted {
                                resource: "exact PK results",
                            })?;
                        let state = request
                            .snapshot
                            .files
                            .as_ref()
                            .ok_or_else(|| corrupt("exact PK files missing"))?
                            .file(&value.file)
                            .map_err(|_| corrupt("exact PK file identity"))?
                            .ok_or_else(|| corrupt("exact PK file missing from manifest"))?;
                        let file = state.data();
                        let descriptor_bytes = size_of::<DataFileRef>()
                            + 2 * size_of::<usize>()
                            + file.file_id().len()
                            + file.cluster_bounds().0.len()
                            + file.cluster_bounds().1.len()
                            + [file.data(), file.integrity(), file.metadata()]
                                .iter()
                                .map(|object| {
                                    size_of::<ObjectRef>()
                                        + 2 * size_of::<usize>()
                                        + object.key().len()
                                        + object.version().len()
                                })
                                .sum::<usize>();
                        bytes = bytes
                            .checked_add(descriptor_bytes as u64)
                            .filter(|bytes| *bytes <= request.output_bytes)
                            .ok_or(EngineError::ResourceExhausted {
                                resource: "exact PK results",
                            })?;
                        if value.ordinal >= state.data().row_count()
                            || value.stamp.revision > request.snapshot.checkpoint
                        {
                            return Err(corrupt("exact PK row domain"));
                        }
                        Some(BaseLocation {
                            stamp: value.stamp,
                            file_key: value.file,
                            state,
                            ordinal: value.ordinal,
                        })
                    } else {
                        None
                    };
                    results.push((key, location));
                }
                Ok::<_, EngineError>(results)
            });
            let results = time::timeout_at(deadline, results)
                .await
                .map_err(|_| expired())?
                .map_err(|error| EngineError::ComponentFailed {
                    component: "exact PK lookup",
                    reason: error.to_string(),
                })??;
            for (_, location) in &results {
                let Some(location) = location else { continue };
                match location.state.deleted().mode() {
                    SelectionMode::None => {}
                    SelectionMode::All => return Err(corrupt("exact PK references deleted row")),
                    SelectionMode::Flat(_) | SelectionMode::Paged(_) => {
                        let deleted = time::timeout_at(
                            deadline,
                            self.deletions.page(DeletionRequest {
                                snapshot: snapshot.clone(),
                                file: location.state.clone(),
                                number: location.ordinal / SELECTION_PAGE_ROWS as u64,
                                output_bytes,
                                deadline,
                                lease: lease.clone(),
                            }),
                        )
                        .await
                        .map_err(|_| expired())??;
                        if deleted
                            .contains(location.ordinal)
                            .map_err(|_| corrupt("PK deletion domain"))?
                        {
                            return Err(corrupt("exact PK references deleted row"));
                        }
                    }
                }
            }
            Ok(results)
        })
    }
}
fn corrupt(reason: &str) -> EngineError {
    EngineError::Corruption {
        reason: reason.into(),
    }
}
fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "exact PK lookup",
    }
}
