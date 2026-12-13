//! Same-manifest validation between an exact directory and Q's PK lookup contract.
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use futures_util::future::BoxFuture;
use futures_util::stream::{self, TryStreamExt};
use tokio::sync::Semaphore;
use tokio::time::{self, Instant};

use super::EncodedKey;
use super::base::{
    BaseLocation, DeletionRequest, DeletionSource, PkRequest, PkResults, PkSnapshot,
};
use super::exact::{ExactLocation, Generation};
#[cfg(test)]
use super::exact_tests;
use crate::common::metrics::ElapsedMicros;
use crate::domain::error::EngineError;
use crate::storage::analytics::{DataFileRef, ObjectRef, SELECTION_PAGE_ROWS, SelectionMode};

/// Q adapter. Composition supplies deletion reads and a shared lookup-work limit.
/// The owned task retains the request lease and permit after observer cancellation.
pub struct ExactPkSource {
    deletions: Arc<dyn DeletionSource>,
    work: Arc<Semaphore>,
    uncovered: Option<Arc<dyn PkSnapshot>>,
    wait_us: Option<Arc<AtomicU64>>,
}
impl ExactPkSource {
    pub fn new(deletions: Arc<dyn DeletionSource>, work: Arc<Semaphore>) -> Self {
        Self {
            deletions,
            work,
            uncovered: None,
            wait_us: None,
        }
    }
}
impl ExactPkSource {
    pub(crate) fn with_uncovered(mut self, source: Arc<dyn PkSnapshot>) -> Self {
        self.uncovered = Some(source);
        self
    }

    pub(crate) fn with_wait_counter(mut self, counter: Arc<AtomicU64>) -> Self {
        self.wait_us = Some(counter);
        self
    }
}
impl PkSnapshot for ExactPkSource {
    fn available(&self) -> bool {
        self.deletions.available()
    }

    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            let mut request = request;
            let deadline = request.deadline;
            // Keep room for physical keys, merged results and one active page.
            let checks =
                (request.output_bytes.saturating_sub(32 << 20) / (80 << 20)).clamp(1, 8) as usize;
            let uncovered = request
                .snapshot
                .files
                .as_ref()
                .map(|files| files.has_uncovered_files())
                .transpose()
                .map_err(|_| corrupt("PK coverage column"))?
                .unwrap_or(false);
            if uncovered {
                // Local and scanned result buffers coexist until the merge.
                request.output_bytes /= 2;
            }
            let fallback = if uncovered {
                let source = self.uncovered.as_ref().ok_or(EngineError::Unsupported {
                    operation: "uncovered file PK lookup",
                })?;
                let values = source
                    .lookup_batch(PkRequest {
                        snapshot: request.snapshot.clone(),
                        keys: request.keys.clone(),
                        output_bytes: request.output_bytes,
                        deadline,
                        lease: request.lease.clone(),
                    })
                    .await?;
                if values.len() != request.keys.len()
                    || values
                        .iter()
                        .zip(&request.keys)
                        .any(|((key, _), wanted)| key != wanted)
                {
                    return Err(corrupt("uncovered PK result association"));
                }
                Some(values)
            } else {
                None
            };
            let wait_timer = self.wait_us.as_deref().map(ElapsedMicros::start);
            let permit = time::timeout_at(deadline, self.work.clone().acquire_owned())
                .await
                .map_err(|_| expired())?
                .map_err(|_| EngineError::Closed)?;
            drop(wait_timer);
            let snapshot = request.snapshot.clone();
            let output_bytes = request.output_bytes;
            let lease = request.lease.clone();
            let results = tokio::spawn(async move {
                if Instant::now() >= deadline {
                    return Err(expired());
                }
                let directory = request
                    .snapshot
                    .exact
                    .clone()
                    .ok_or(EngineError::Unsupported {
                        operation: "exact PK version unavailable",
                    })?;
                if directory.identity() != &request.snapshot.identity
                    || directory.generation() != Generation(request.snapshot.generation)
                {
                    return Err(corrupt("exact PK version identity"));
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
                #[cfg(test)]
                exact_tests::before_lookup(directory.as_ref()).await;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let _lease = &request.lease;
                    if Instant::now() >= deadline {
                        return Err(expired());
                    }
                    let values = directory.lookup_batch(&request.keys, request.output_bytes)?;
                    if values.len() != request.keys.len() {
                        return Err(corrupt("exact PK result association"));
                    }
                    let mut results = Vec::with_capacity(values.len());
                    let mut bytes = bytes;
                    for (index, (key, value)) in request.keys.into_iter().zip(values).enumerate() {
                        let scanned = fallback.as_ref().and_then(|values| values[index].1.clone());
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
                                .map_err(|_| corrupt("exact PK file identity"))?;
                            let Some(state) = state else {
                                let scanned = scanned.ok_or_else(|| {
                                    corrupt("exact PK file missing from manifest")
                                })?;
                                if scanned.stamp < value.stamp {
                                    return Err(corrupt("uncovered PK lost newer stamp"));
                                }
                                results.push((key, Some(scanned)));
                                continue;
                            };
                            let file = state.data();
                            let descriptor_bytes = size_of::<DataFileRef>()
                                + 2 * size_of::<usize>()
                                + file.file_id().len()
                                + file.cluster_bounds().0.len()
                                + file.cluster_bounds().1.len()
                                + [file.data(), file.metadata()]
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
                        let location = match (location, scanned) {
                            (Some(local), Some(scanned)) => {
                                if local.stamp == scanned.stamp
                                    && (local.file_key != scanned.file_key
                                        || local.ordinal != scanned.ordinal)
                                {
                                    return Err(corrupt("conflicting exact/uncovered PK stamp"));
                                }
                                Some(if scanned.stamp > local.stamp {
                                    scanned
                                } else {
                                    local
                                })
                            }
                            (local, scanned) => local.or(scanned),
                        };
                        results.push((key, location));
                    }
                    Ok::<_, EngineError>((results, request.output_bytes - bytes))
                })
                .await
                .map_err(|error| EngineError::ComponentFailed {
                    component: "exact PK lookup",
                    reason: error.to_string(),
                })?
            });
            let (results, remaining) = time::timeout_at(deadline, results)
                .await
                .map_err(|_| expired())?
                .map_err(|error| EngineError::ComponentFailed {
                    component: "exact PK lookup",
                    reason: error.to_string(),
                })??;
            let partial = partial_locations(&results, remaining)?;
            let groups: Vec<&[&BaseLocation]> = partial
                .chunk_by(|a, b| page_key(a) == page_key(b))
                .collect();
            stream::iter(groups.into_iter().map(Ok::<_, EngineError>))
                .try_for_each_concurrent(checks, |group| {
                    let snapshot = snapshot.clone();
                    let lease = lease.clone();
                    let deletions = self.deletions.clone();
                    async move {
                        let first = group[0];
                        let deleted = time::timeout_at(
                            deadline,
                            deletions.page(DeletionRequest {
                                snapshot,
                                file: first.state.clone(),
                                number: page_key(first).1,
                                output_bytes,
                                deadline,
                                lease,
                            }),
                        )
                        .await
                        .map_err(|_| expired())??;
                        for location in group {
                            if deleted
                                .contains(location.ordinal)
                                .map_err(|_| corrupt("PK deletion domain"))?
                            {
                                return Err(corrupt("exact PK references deleted row"));
                            }
                        }
                        Ok(())
                    }
                })
                .await?;
            if Instant::now() >= deadline {
                return Err(expired());
            }
            Ok(results)
        })
    }
}
fn page_key(location: &BaseLocation) -> (&str, u64) {
    (
        location.state.data().file_id(),
        location.ordinal / SELECTION_PAGE_ROWS as u64,
    )
}

/// Build an ordered page-validation list without reordering the caller's keys.
fn partial_locations(
    results: &PkResults,
    remaining: u64,
) -> Result<Vec<&BaseLocation>, EngineError> {
    let locations = results.iter().filter_map(|(_, value)| value.as_ref());
    let mut count = 0;
    for location in locations.clone() {
        match location.state.deleted().mode() {
            SelectionMode::All => return Err(corrupt("exact PK references deleted row")),
            SelectionMode::Flat(_) => count += 1,
            SelectionMode::None => {}
        }
    }
    if count == 0 {
        return Ok(Vec::new());
    }
    if count as u64 > remaining / size_of::<&BaseLocation>() as u64 {
        return Err(EngineError::ResourceExhausted {
            resource: "exact PK results",
        });
    }
    let mut partial = Vec::with_capacity(count);
    partial.extend(
        locations.filter(|loc| matches!(loc.state.deleted().mode(), SelectionMode::Flat(_))),
    );
    partial.sort_unstable_by(|a, b| page_key(a).cmp(&page_key(b)));
    Ok(partial)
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
