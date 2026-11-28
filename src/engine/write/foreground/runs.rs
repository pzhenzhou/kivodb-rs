//! Immutable raw revision roots. Pins retain complete intervals independently of Close.
use std::sync::Arc;

use imbl::{HashMap, OrdMap};

use crate::api::RetainedResult;
use crate::common::identity::{LogIdentity, OperationId};
use crate::domain::error::EngineError;
pub(crate) use crate::storage::runs::ReaderLease;
use crate::storage::runs::interval;
pub use crate::storage::runs::{RawRecord, RunPin};
use crate::wal::DecidedRecord;
#[derive(Clone, Default)]
pub(super) struct RunStore {
    ingested: u64,
    covered: u64,
    runs: OrdMap<u64, Arc<RawRecord>>,
    results: HashMap<OperationId, RetainedResult>,
    result_leases: HashMap<OperationId, Arc<crate::resources::Lease>>,
    pub bytes: u64,
    pub result_bytes: u64,
    pub(super) total_raw_bytes: u64,
    covered_raw_bytes: u64,
}
pub(super) struct LagMetrics {
    pub queryable_lag: u64,
    pub checkpoint_lag: u64,
    pub uncheckpointed_bytes: u64,
    pub oldest_uncheckpointed_age: std::time::Duration,
    pub index_backlog_bytes: u64,
    pub oldest_unindexed_age: std::time::Duration,
}

impl RunStore {
    pub(super) fn recovered(checkpoint: u64) -> Self {
        Self {
            ingested: checkpoint,
            covered: checkpoint,
            ..Self::default()
        }
    }

    pub(super) fn ingested_revision(&self) -> u64 {
        self.ingested
    }

    pub(super) fn covered_revision(&self) -> u64 {
        self.covered
    }

    pub(super) fn next_revision(&self) -> Option<u64> {
        self.ingested.checked_add(1)
    }

    pub(super) fn lookup_result(&self, id: &OperationId) -> Option<&RetainedResult> {
        self.results.get(id)
    }

    pub(super) fn uncheckpointed_result_count(&self, checkpoint: u64) -> usize {
        self.results
            .values()
            .filter(|result| result.result.original.revision > checkpoint)
            .count()
    }

    pub(super) fn result_memory_bytes(&self) -> u64 {
        self.results
            .keys()
            .map(|id| id.as_str().len() as u64 + 256)
            .sum()
    }

    pub(super) fn lag_metrics(&self, checkpoint: u64, queryable: u64) -> LagMetrics {
        let mut metrics = LagMetrics {
            queryable_lag: self.ingested - queryable,
            checkpoint_lag: self.ingested - checkpoint,
            uncheckpointed_bytes: 0,
            oldest_uncheckpointed_age: std::time::Duration::ZERO,
            index_backlog_bytes: 0,
            oldest_unindexed_age: std::time::Duration::ZERO,
        };
        for (revision, raw) in &self.runs {
            if *revision > checkpoint {
                metrics.uncheckpointed_bytes += raw.logical_bytes();
                metrics.oldest_uncheckpointed_age = metrics
                    .oldest_uncheckpointed_age
                    .max(raw.ingested_at.elapsed());
            }
            if *revision > queryable {
                metrics.index_backlog_bytes += raw.logical_bytes();
                metrics.oldest_unindexed_age =
                    metrics.oldest_unindexed_age.max(raw.ingested_at.elapsed());
            }
        }
        metrics
    }

    #[cfg(test)]
    pub(super) fn run_at(&self, revision: u64) -> Option<&Arc<RawRecord>> {
        self.runs.get(&revision)
    }

    #[cfg(test)]
    pub(super) fn set_covered_for_test(&mut self, covered: u64) {
        self.covered = covered;
    }

    /// Readers own their interval roots; removing covered entries cannot revoke a pin.
    pub fn trim(&mut self, covered: u64) -> Vec<Arc<RawRecord>> {
        let removed: Vec<_> = self
            .runs
            .range(..=covered)
            .map(|(_, r)| r.clone())
            .collect();
        for raw in &removed {
            self.covered_raw_bytes = raw.cumulative_bytes;
            self.runs.remove(&raw.record.revision);
            self.bytes = self.bytes.saturating_sub(raw.logical_bytes());
        }
        self.covered = self.covered.max(covered);
        removed
    }

    /// The caller has already installed complete operation/revision roots.
    /// Return leases so bulk release happens outside the publication lock.
    pub fn trim_results(
        &mut self,
        covered: u64,
    ) -> Vec<(RetainedResult, Option<Arc<crate::resources::Lease>>)> {
        let keys: Vec<_> = self
            .results
            .iter()
            .filter(|(_, r)| r.result.original.revision <= covered)
            .map(|(id, _)| id.clone())
            .collect();
        let mut retired = Vec::with_capacity(keys.len());
        for id in keys {
            if let Some(result) = self.results.remove(&id) {
                let bytes = id.as_str().len() as u64 + 256;
                self.result_bytes = self.result_bytes.saturating_sub(bytes);
                self.bytes = self.bytes.saturating_sub(bytes);
                retired.push((result, self.result_leases.remove(&id)));
            }
        }
        retired
    }

    pub fn pin(
        &self,
        identity: LogIdentity,
        after: u64,
        through: u64,
    ) -> Result<RunPin, EngineError> {
        if after < self.covered || after > through || through > self.ingested {
            return Err(EngineError::InvalidInput {
                reason: "pin exceeds complete ingestion".into(),
            });
        }
        Ok(RunPin {
            reader: None,
            identity,
            after,
            through,
            root: interval(&self.runs, after, through),
        })
    }

    #[cfg(test)]
    pub fn append(
        &mut self,
        identity: &LogIdentity,
        record: DecidedRecord,
        budget: u64,
    ) -> Result<(), EngineError> {
        self.append_reserved(identity, record, budget, RevisionReservation::default())
    }

    pub(super) fn append_reserved(
        &mut self,
        identity: &LogIdentity,
        mut record: DecidedRecord,
        budget: u64,
        mut reservation: RevisionReservation,
    ) -> Result<(), EngineError> {
        if self.ingested.checked_add(1) != Some(record.revision) {
            return Err(EngineError::Corruption {
                reason: "nonconsecutive raw record".into(),
            });
        }
        let mut charge = 1024_u64;
        if let crate::wal::RecordBody::Data {
            operation_id,
            request_digest,
            result,
            mutations,
            payload,
            ..
        } = &record.body
        {
            let id =
                OperationId::new(operation_id.clone()).map_err(|e| EngineError::Corruption {
                    reason: e.to_string(),
                })?;
            if self.results.contains_key(&id) {
                return Err(EngineError::Corruption {
                    reason: "duplicate operation identity".into(),
                });
            }
            if let Some(raw) = &mut reservation.raw {
                self.result_leases
                    .insert(id.clone(), Arc::new(raw.split_amount("raw retained", 512)));
            }
            charge = charge.saturating_add(payload.as_ref().map_or(0, |b| {
                crate::common::arrow_memory::retained_bytes(b.columns()) as u64
            }));
            charge = charge.saturating_add(
                mutations
                    .iter()
                    .map(|m| m.primary_key.len() as u64 + 64)
                    .sum::<u64>(),
            );
            self.results.insert(
                id.clone(),
                RetainedResult {
                    result: crate::api::CommitResult {
                        identity: identity.clone(),
                        operation: id,
                        original: result.clone(),
                    },
                    request_digest: *request_digest,
                },
            );
        }
        let result_charge = match &record.body {
            crate::wal::RecordBody::Data { operation_id, .. } => operation_id.len() as u64 + 256,
            _ => 0,
        };
        self.bytes = self
            .bytes
            .saturating_add(charge)
            .saturating_add(result_charge);
        if self.bytes > budget {
            return Err(EngineError::ResourceExhausted {
                resource: "retained runs/results",
            });
        }
        self.result_bytes += result_charge;
        self.total_raw_bytes =
            self.total_raw_bytes
                .checked_add(charge)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "history logical byte counter",
                })?;
        let retention = Arc::new(match reservation.raw {
            Some(raw) => crate::storage::Retention::leased(Arc::new(raw)),
            None => crate::storage::Retention::new(None),
        });
        if let crate::wal::RecordBody::Data {
            payload: Some(payload),
            ..
        } = &mut record.body
        {
            *payload = crate::storage::retain_reservation(payload.clone(), retention.clone())
                .map_err(super::input_shape::invalid)?;
        }
        self.ingested = record.revision;
        self.runs.insert(
            record.revision,
            Arc::new(RawRecord {
                record,
                q_lease: reservation.q,
                q_workspace: reservation.workspace,
                logical_bytes: charge,
                cumulative_bytes: self.total_raw_bytes,
                retention,
                run: crate::common::identity::RunId::fresh(),
                ingested_at: std::time::Instant::now(),
            }),
        );
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct RevisionReservation {
    pub raw: Option<crate::resources::Lease>,
    pub q: Option<Arc<crate::resources::Lease>>,
    pub workspace: u64,
}

impl RunStore {
    /// Prefix sums live in immutable roots. Published counters exclude private preparation.
    pub(super) fn prefix_bytes(&self, revision: u64) -> u64 {
        if revision <= self.covered {
            self.covered_raw_bytes
        } else {
            self.runs
                .get(&revision)
                .map_or(self.total_raw_bytes, |r| r.cumulative_bytes)
        }
    }
}
