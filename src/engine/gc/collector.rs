//! Accepted attempts require exact absence for removal. Never-attempted sweep
//! manifests can transfer atomically back to durable checkpoint discovery.
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use futures_util::{StreamExt, stream};
use tokio::time::Instant;

use super::source::{self, ManifestPage, Protection};
use super::transaction::{Changes, Transaction};
use super::{GcReport, Registry, Reservation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::gc_work::{WorkRecord, WorkState};
use crate::format::page::{LeafEntry, LeafValue};
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectError, Presence};
use crate::protection::RetirementReservation;
use crate::resources::Lease;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::{Expectation, Mutation};

pub(super) struct Collection {
    pub report: GcReport,
    pub idle_manifests: Vec<LeafEntry>,
}

#[derive(Default)]
pub(super) struct Collector {
    cursor: Option<Vec<u8>>,
    reservations: BTreeMap<String, Reservation>,
    completed: Vec<String>,
    completion: Option<Arc<Lease>>,
}
impl Collector {
    pub(super) fn reserved(&self, key: &str) -> bool {
        self.reservations.contains_key(key)
    }

    pub async fn settle<S: DataObjects>(
        &mut self,
        transaction: &mut Transaction<S>,
    ) -> Result<(), EngineError> {
        transaction.resolve().await?;
        for key in self.completed.drain(..) {
            self.reservations.remove(&key);
        }
        if self.reservations.is_empty() {
            self.completion = None;
        }
        Ok(())
    }

    pub async fn turn<S: DataObjects>(
        &mut self,
        transaction: &mut Transaction<S>,
        registry: &Arc<Registry>,
        objects: Arc<dyn MaintenanceObjects>,
        epoch: u64,
        sources_ready: bool,
    ) -> Result<Collection, EngineError> {
        self.settle(transaction).await?;
        objects.check_delete_capability().await?;
        let mut rows = transaction
            .scan(
                transaction.current.work(),
                self.cursor.clone(),
                transaction
                    .config
                    .list_page
                    .min(transaction.config.max_objects),
            )
            .await?;
        if rows.is_empty() && self.cursor.take().is_some() {
            rows = transaction
                .scan(
                    transaction.current.work(),
                    None,
                    transaction
                        .config
                        .list_page
                        .min(transaction.config.max_objects),
                )
                .await?;
        }
        let mut report = GcReport {
            candidates: rows.len(),
            ..GcReport::default()
        };
        let mut idle_manifests = Vec::new();
        if rows.is_empty() {
            self.cursor = None;
            return Ok(Collection {
                report,
                idle_manifests,
            });
        }
        let candidates = rows
            .iter()
            .map(|row| record(row).map(|work| &work.object))
            .collect::<Result<Vec<_>, _>>()?;
        let sources = source::classify(transaction, candidates.into_iter(), sources_ready).await?;
        let concurrency = transaction.config.delete_concurrency;
        // This reserve is held through intent publication, actual remote work,
        // and completion publication, including an unknown metadata CAS.
        if self.completion.is_none() {
            self.completion = Some(transaction.reserve_completion()?);
        }
        let mut first_error = None;
        let chunks: Vec<_> = rows.chunks(concurrency).collect();
        let mut prefetched = None;
        for (index, chunk) in chunks.iter().enumerate() {
            if self.completion.is_none() {
                self.completion = Some(transaction.reserve_completion()?);
            }
            let proofs = match prefetched.take() {
                Some(proofs) => proofs,
                None => prove(transaction, chunk, &sources).await,
            };
            let mut intents = Vec::new();
            let mut changes = Changes::default();
            for proof in proofs {
                let (row, protection) = match proof {
                    Ok(value) => value,
                    Err(error) => {
                        first_error.get_or_insert(error);
                        continue;
                    }
                };
                let mut work = record(&row)?.clone();
                if work.state == WorkState::Paused {
                    continue;
                }
                if let Protection::Hard { idle } = protection {
                    if matches!(
                        work.state,
                        WorkState::DeleteIntent | WorkState::Unknown | WorkState::CompletionPending
                    ) {
                        return Err(failure::corrupt(
                            "durable intent conflicts with recovered protection",
                        ));
                    }
                    if idle {
                        idle_manifests.push(row);
                    }
                    continue;
                }
                if protection == Protection::Deferred {
                    continue;
                }
                let key = work.object.key.as_str().to_owned();
                if let Entry::Vacant(entry) = self.reservations.entry(key) {
                    let reservation = match registry.reserve_retirement(&work.object, epoch) {
                        Ok(RetirementReservation::Reserved(reservation)) => reservation,
                        Ok(RetirementReservation::Protected) => continue,
                        Ok(RetirementReservation::Stale) => {
                            report.epoch_changed = true;
                            continue;
                        }
                        Err(error) => {
                            // Earlier items still own their admitted capacity.
                            // Finish them even if this item cannot fit.
                            first_error.get_or_insert(error);
                            continue;
                        }
                    };
                    entry.insert(reservation);
                }
                if !matches!(
                    work.state,
                    WorkState::DeleteIntent | WorkState::Unknown | WorkState::CompletionPending
                ) {
                    work.state = WorkState::DeleteIntent;
                    changes.work.push(replace(&row, Some(work.clone())));
                }
                intents.push(work);
            }
            if !changes.work.is_empty()
                && let Err(error) = transaction.commit(changes).await
            {
                // Without an accepted metadata owner there is no remote
                // effect. Otherwise keep these exact reservations.
                if !transaction.has_pending() {
                    for intent in &intents {
                        self.reservations.remove(intent.object.key.as_str());
                    }
                }
                return Err(error);
            }
            let deadline = Instant::now() + transaction.config.timeout;
            let calls = stream::iter(intents.into_iter().map(|work| {
                let objects = objects.clone();
                let lease = self.reservations[work.object.key.as_str()].lease.clone();
                async move {
                    let _lease = lease;
                    let result = execute(objects, &work, deadline).await;
                    (work, result)
                }
            }))
            .buffer_unordered(concurrency)
            .collect::<Vec<_>>();
            // Proofs for the next admitted page overlap this batch's DELETE.
            // Graph state is immutable during both branches. Each reservation
            // still checks the epoch after this prefetch completes.
            let next = chunks.get(index + 1).copied().unwrap_or(&[]);
            let (results, proofs) = tokio::join!(calls, prove(transaction, next, &sources));
            prefetched = Some(proofs);
            let mut changes = Changes::default();
            for (mut work, result) in results {
                let key = work.object.key.as_str().as_bytes().to_vec();
                let old = transaction
                    .lookup(transaction.current.work(), key.clone())
                    .await?
                    .ok_or_else(|| failure::corrupt("intent disappeared before completion"))?;
                let value = match result {
                    Ok(()) => {
                        report.deleted += 1;
                        None
                    }
                    Err(error) => {
                        work.attempts = work.attempts.saturating_add(1);
                        let unknown = matches!(
                            error,
                            ObjectError::OutcomeUnknown(_)
                                | ObjectError::Unclassified { writing: true, .. }
                        );
                        work.state = if unknown {
                            WorkState::Unknown
                        } else if matches!(
                            error,
                            ObjectError::Conflict(_)
                                | ObjectError::PreconditionFailed
                                | ObjectError::Corruption(_)
                                | ObjectError::Unsupported(_)
                                | ObjectError::Authorization(_)
                                | ObjectError::Configuration(_)
                        ) {
                            WorkState::Paused
                        } else {
                            WorkState::DeleteIntent
                        };
                        work.error_code = if unknown {
                            1
                        } else if work.state == WorkState::Paused {
                            2
                        } else {
                            3
                        };
                        first_error.get_or_insert_with(|| {
                            if unknown {
                                EngineError::GcRetirementUnknown {
                                    key: work.object.key.as_str().into(),
                                    source: error,
                                }
                            } else {
                                EngineError::Object(error)
                            }
                        });
                        Some(LeafValue::GcWork(Arc::new(work)))
                    }
                };
                self.completed
                    .push(String::from_utf8(key.clone()).map_err(failure::corrupt)?);
                changes.work.push(Mutation {
                    key,
                    expected: Expectation::Value(old),
                    value,
                });
            }
            if !changes.work.is_empty() {
                // If prepare fails, the intent remains the durable recovery
                // point; no completion is inferred from local remote results.
                let result = transaction.commit(changes).await;
                if result.is_err() && !transaction.has_pending() {
                    self.completed.clear();
                }
                result?;
                self.settle(transaction).await?;
            }
        }
        self.cursor = rows.last().map(|row| {
            let mut key = row.key.clone();
            key.push(0);
            key
        });
        if self.reservations.is_empty() {
            self.completion = None;
        }
        first_error.map_or(
            Ok(Collection {
                report,
                idle_manifests,
            }),
            Err,
        )
    }
}

async fn prove<S: DataObjects>(
    transaction: &Transaction<S>,
    rows: &[LeafEntry],
    sources: &ManifestPage<'_>,
) -> Vec<Result<(LeafEntry, Protection), EngineError>> {
    stream::iter(rows.iter().cloned().map(|row| async move {
        let record = record(&row)?;
        let mut protection = sources.protection(&record.object);
        if !matches!(protection, Protection::Hard { .. })
            && protected(transaction, &record.object).await?
        {
            protection = Protection::Hard { idle: false };
        }
        Ok((row, protection))
    }))
    .buffer_unordered(1)
    .collect()
    .await
}

fn record(row: &LeafEntry) -> Result<&WorkRecord, EngineError> {
    match &row.value {
        LeafValue::GcWork(record) => Ok(record),
        _ => Err(failure::corrupt("GC work row")),
    }
}
fn replace(row: &LeafEntry, value: Option<WorkRecord>) -> Mutation {
    Mutation {
        key: row.key.clone(),
        expected: Expectation::Value(row.value.clone()),
        value: value.map(|work| LeafValue::GcWork(Arc::new(work))),
    }
}
async fn execute(
    objects: Arc<dyn MaintenanceObjects>,
    work: &WorkRecord,
    deadline: Instant,
) -> Result<(), ObjectError> {
    if matches!(
        work.state,
        WorkState::Unknown | WorkState::CompletionPending
    ) {
        match objects.probe(work.object.clone(), deadline).await? {
            Presence::Absent => return Ok(()),
            Presence::Present => {}
        }
    }
    objects.delete(work.object.clone(), deadline).await
}

/// A different live version is an identity conflict, not an unreferenced key.
pub(super) async fn protected<S: DataObjects>(
    transaction: &Transaction<S>,
    object: &ListedObject,
) -> Result<bool, EngineError> {
    let mut prefix = Vec::with_capacity(2 + object.key.as_str().len());
    prefix.extend_from_slice(&(object.key.as_str().len() as u16).to_be_bytes());
    prefix.extend_from_slice(object.key.as_str().as_bytes());
    let rows = transaction
        .scan(transaction.current.graph(), Some(prefix.clone()), 1)
        .await?;
    if let Some(row) = rows.first().filter(|row| row.key.starts_with(&prefix)) {
        let LeafValue::GcGraph(record) = &row.value else {
            return Err(failure::corrupt("graph proof row"));
        };
        if record.object.key != object.key
            || record.object.version != object.version
            || record.object.length != object.length
        {
            return Err(EngineError::Object(ObjectError::Conflict(
                "GC live identity".into(),
            )));
        }
        return Ok(true);
    }
    Ok(false)
}
