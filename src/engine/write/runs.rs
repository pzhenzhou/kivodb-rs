//! Immutable raw revision roots. Pins retain complete intervals independently of Close.
use std::sync::Arc;

use imbl::{HashMap, OrdMap};

use crate::api::{EngineError, RetainedResult};
use crate::common::identity::{LogIdentity, OperationId};
use crate::wal::DecidedRecord;

/// A complete raw logical record; row order is the mutation-vector order.
#[derive(Debug)]
pub struct RawRecord {
    pub record: DecidedRecord,
    pub(crate) q_workspace: u64,
    pub(crate) q_lease: Option<Arc<crate::resources::Lease>>,
    /// Fresh memory domain, including when this record is reconstructed from WAL.
    pub run: crate::common::identity::RunId,
    logical_bytes: u64,
    cumulative_bytes: u64,
    pub(crate) retention: Arc<crate::storage::Retention>,
    pub(crate) ingested_at: std::time::Instant,
}
/// A fixed, fully ingested interval (after, through] in one history.
/// This is an ingestion consumer interface, not a query ReadView at Q.
#[derive(Clone)]
pub struct RunPin {
    pub(super) reader: Option<Arc<ReaderLease>>,
    identity: LogIdentity,
    after: u64,
    through: u64,
    root: OrdMap<u64, Arc<RawRecord>>,
}
impl RunPin {
    pub(crate) fn record(&self, revision: u64) -> Option<&Arc<RawRecord>> {
        if revision <= self.after || revision > self.through {
            return None;
        }
        self.root.get(&revision)
    }

    pub(crate) fn subinterval(&self, after: u64, through: u64) -> Result<Self, EngineError> {
        if after < self.after || through > self.through || after > through {
            return Err(EngineError::InvalidInput {
                reason: "invalid subinterval".into(),
            });
        }
        Ok(Self {
            reader: self.reader.clone(),
            identity: self.identity.clone(),
            after,
            through,
            root: interval(&self.root, after, through),
        })
    }

    /// History whose complete ingestion prefix owns this pin.
    pub fn identity(&self) -> &LogIdentity {
        &self.identity
    }

    /// Exclusive lower and inclusive upper revision bounds.
    pub fn interval(&self) -> (u64, u64) {
        (self.after, self.through)
    }

    /// Enumerate complete raw records without holding a publication lock.
    pub fn records(&self) -> impl Iterator<Item = &Arc<RawRecord>> {
        self.root
            .range((
                std::ops::Bound::Excluded(self.after),
                std::ops::Bound::Included(self.through),
            ))
            .map(|(_, r)| r)
    }
}
#[derive(Clone, Default)]
pub(super) struct RunStore {
    pub ingested: u64,
    pub covered: u64,
    pub runs: OrdMap<u64, Arc<RawRecord>>,
    pub results: HashMap<OperationId, RetainedResult>,
    result_leases: HashMap<OperationId, Arc<crate::resources::Lease>>,
    pub bytes: u64,
    pub result_bytes: u64,
    pub(super) total_raw_bytes: u64,
    covered_raw_bytes: u64,
}
impl RunStore {
    pub fn restore_results(
        &mut self,
        base: &crate::checkpoint::BaseState,
        budget: u64,
        ledger: &Arc<crate::resources::Ledger>,
    ) -> Result<(), EngineError> {
        for record in &base.results.records {
            if let crate::checkpoint::ResultRecord::Data {
                operation,
                digest,
                original,
                ..
            } = record
            {
                let id = OperationId::new(operation.clone()).map_err(crate::checkpoint::corrupt)?;
                let lease = ledger.reserve(
                    &mut ledger.lock(),
                    vec![crate::resources::Claim::history(
                        "raw retained",
                        &base.manifest.history,
                        operation.len() as u64 + 512,
                        budget,
                    )],
                    "restore original results",
                )?;
                self.result_leases.insert(id.clone(), Arc::new(lease));
                self.results.insert(
                    id.clone(),
                    RetainedResult {
                        result: crate::api::CommitResult {
                            identity: base.manifest.history.clone(),
                            operation: id,
                            original: original.clone(),
                        },
                        request_digest: *digest,
                    },
                );
                self.bytes = self.bytes.saturating_add(operation.len() as u64 + 256);
                self.result_bytes += operation.len() as u64 + 256;
            }
        }
        if self.bytes > budget {
            return Err(EngineError::ResourceExhausted {
                resource: "restored result history",
            });
        }
        self.ingested = base.manifest.target;
        self.covered = base.manifest.target;
        Ok(())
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
            charge = charge.saturating_add(
                payload
                    .as_ref()
                    .map_or(0, |b| b.get_array_memory_size() as u64),
            );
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
                .map_err(super::input::invalid)?;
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

impl RawRecord {
    pub(crate) fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }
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

fn interval(
    root: &OrdMap<u64, Arc<RawRecord>>,
    after: u64,
    through: u64,
) -> OrdMap<u64, Arc<RawRecord>> {
    let (_, _, tail) = root.split_lookup(&after);
    let (mut selected, last, _) = tail.split_lookup(&through);
    if let Some(last) = last {
        selected.insert(through, last);
    }
    selected
}

pub(super) struct ReaderLease(Arc<std::sync::atomic::AtomicUsize>);
impl ReaderLease {
    pub fn new(count: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(count)
    }
}
impl Drop for ReaderLease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}
