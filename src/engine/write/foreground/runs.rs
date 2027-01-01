//! Immutable raw CSN roots. Pins retain complete intervals independently of Close.
use std::sync::Arc;

use imbl::{HashMap, Vector};

use crate::api::RetainedResult;
use crate::common::identity::{CommitSeq, OperationId, TableHistory};
use crate::domain::error::EngineError;
use crate::domain::record::RemapDemand;
pub(crate) use crate::storage::runs::ReaderLease;
use crate::storage::runs::slice_records;
pub use crate::storage::runs::{RawRecord, RunPin};
use crate::wal::CommitRecord;
#[derive(Clone, Default)]
pub(super) struct RunStore {
    committed: CommitSeq,
    covered: u64,
    /// CSN immediately before `runs[0]`; `runs` holds `base + 1 ..= committed`.
    base: u64,
    runs: Vector<Arc<RawRecord>>,
    results: HashMap<OperationId, RetainedResult>,
    result_leases: HashMap<OperationId, Arc<crate::resources::Lease>>,
    pub bytes: u64,
    pub result_bytes: u64,
    pub(super) total_raw_bytes: u64,
    covered_raw_bytes: u64,
    covered_mutations: u64,
    covered_remap: RemapDemand,
    covered_results: u64,
}
pub(super) struct LagMetrics {
    pub index_lag: u64,
    pub checkpoint_lag: u64,
    pub uncheckpointed_bytes: u64,
    pub oldest_uncheckpointed_age: std::time::Duration,
    pub index_backlog_bytes: u64,
    pub oldest_unindexed_age: std::time::Duration,
}

impl RunStore {
    pub(super) fn recovered(checkpoint: u64) -> Self {
        Self {
            committed: checkpoint,
            covered: checkpoint,
            base: checkpoint,
            ..Self::default()
        }
    }

    pub(super) fn committed_csn(&self) -> CommitSeq {
        self.committed
    }

    pub(super) fn next_csn(&self) -> Option<CommitSeq> {
        self.committed.checked_add(1)
    }

    pub(super) fn lookup_result(&self, id: &OperationId) -> Option<&RetainedResult> {
        self.results.get(id)
    }

    pub(super) fn uncheckpointed_result_count(&self, checkpoint: u64) -> usize {
        (self.prefix_results(self.committed) - self.prefix_results(checkpoint)) as usize
    }

    fn prefix_results(&self, csn: CommitSeq) -> u64 {
        if csn <= self.base {
            self.covered_results
        } else {
            self.runs[(csn - self.base - 1) as usize].cumulative_results
        }
    }

    pub(super) fn result_memory_bytes(&self) -> u64 {
        self.result_bytes
    }

    pub(super) fn lag_metrics(&self, checkpoint: u64, indexed_csn: CommitSeq) -> LagMetrics {
        let age = |through: u64| {
            self.runs
                .get(through.saturating_sub(self.base) as usize)
                .map_or(std::time::Duration::ZERO, |r| r.committed_at.elapsed())
        };
        LagMetrics {
            index_lag: self.committed - indexed_csn,
            checkpoint_lag: self.committed - checkpoint,
            uncheckpointed_bytes: self.total_raw_bytes - self.prefix_bytes(checkpoint),
            oldest_uncheckpointed_age: age(checkpoint),
            index_backlog_bytes: self.total_raw_bytes - self.prefix_bytes(indexed_csn),
            oldest_unindexed_age: age(indexed_csn),
        }
    }

    #[cfg(test)]
    pub(super) fn run_at(&self, csn: CommitSeq) -> Option<&Arc<RawRecord>> {
        if csn <= self.base || csn > self.committed {
            return None;
        }
        self.runs.get((csn - self.base - 1) as usize)
    }

    #[cfg(test)]
    pub(super) fn set_covered_for_test(&mut self, covered: u64) {
        self.covered = covered;
    }

    /// Readers own their interval roots; removing covered entries cannot revoke a pin.
    pub fn trim(&mut self, covered: u64) -> Vec<Arc<RawRecord>> {
        let trim_through = covered.min(self.committed);
        let count = trim_through.saturating_sub(self.base) as usize;
        let mut removed = Vec::with_capacity(count);
        if count > 0 {
            let remaining = self.runs.split_off(count);
            let trimmed = std::mem::replace(&mut self.runs, remaining);
            for raw in trimmed {
                self.covered_raw_bytes = raw.cumulative_bytes;
                self.covered_mutations = raw.cumulative_mutations;
                self.covered_remap = raw.cumulative_remap;
                self.covered_results = raw.cumulative_results;
                self.bytes = self.bytes.saturating_sub(raw.logical_bytes());
                removed.push(raw);
            }
            self.base = trim_through;
        }
        self.covered = self.covered.max(covered);
        removed
    }

    /// The caller has already installed complete operation/CSN roots.
    /// Return leases so bulk release happens outside the publication lock.
    pub fn trim_results(
        &mut self,
        covered: u64,
    ) -> Vec<(RetainedResult, Option<Arc<crate::resources::Lease>>)> {
        let keys: Vec<_> = self
            .results
            .iter()
            .filter(|(_, r)| r.result.original.csn <= covered)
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
        identity: TableHistory,
        after: u64,
        through: u64,
    ) -> Result<RunPin, EngineError> {
        if after < self.covered || after < self.base || after > through || through > self.committed
        {
            return Err(EngineError::InvalidInput {
                reason: "pin exceeds complete ingestion".into(),
            });
        }
        Ok(RunPin {
            #[cfg(test)]
            enumerations: Default::default(),
            reader: None,
            identity,
            after,
            through,
            records: slice_records(&self.runs, self.base, after, through),
        })
    }

    #[cfg(test)]
    pub fn append(
        &mut self,
        identity: &TableHistory,
        record: CommitRecord,
        budget: u64,
    ) -> Result<(), EngineError> {
        self.append_reserved(identity, record, budget, RevisionReservation::default())
    }

    pub(super) fn append_reserved(
        &mut self,
        identity: &TableHistory,
        mut record: CommitRecord,
        budget: u64,
        mut reservation: RevisionReservation,
    ) -> Result<(), EngineError> {
        if self.committed.checked_add(1) != Some(record.csn) {
            return Err(EngineError::Corruption {
                reason: "nonconsecutive raw record".into(),
            });
        }
        let mut charge = 1024_u64;
        let mut cumulative_mutations = self.prefix_mutations(self.committed);
        if let crate::wal::CommitBody::Data {
            operation_id,
            request_digest,
            result,
            mutations,
            payload,
            path_effect,
            ..
        } = &record.body
        {
            charge =
                charge.saturating_add(path_effect.as_ref().map_or(0, |effect| effect.retained()));
            // Each mutation already contributes at least 64 checked logical bytes.
            cumulative_mutations = cumulative_mutations
                .checked_add(mutations.len() as u64)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "history mutation counter",
                })?;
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
                crate::resources::arrow_memory::retained_bytes(b.columns()) as u64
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
            crate::wal::CommitBody::Data { operation_id, .. } => operation_id.len() as u64 + 256,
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
        if let crate::wal::CommitBody::Data {
            payload: Some(payload),
            ..
        } = &mut record.body
        {
            *payload = crate::storage::retain_reservation(payload.clone(), retention.clone())
                .map_err(super::input_shape::invalid)?;
        }
        // Price the pinned arrays observed by Q. Attaching the retention
        // owner changes the capacities Arrow reports for sliced buffers.
        // Live writes still own a private candidate before WAL append.
        let demand = RemapDemand::committed(&record)?;
        if let Some(admitted) = reservation.admitted
            && admitted.checked_sub(demand).is_none()
        {
            return Err(EngineError::ResourceExhausted {
                resource: "physical admission bound",
            });
        }
        let cumulative_remap = self
            .prefix_remap(self.committed)
            .checked_add(demand)
            .ok_or(EngineError::ResourceExhausted {
                resource: "history remap counter",
            })?;
        let cumulative_results =
            self.prefix_results(self.committed) + u64::from(result_charge != 0);
        self.committed = record.csn;
        self.runs.push_back(Arc::new(RawRecord {
            record,
            q_lease: reservation.q,
            q_workspace: reservation.workspace,
            logical_bytes: charge,
            cumulative_bytes: self.total_raw_bytes,
            cumulative_mutations,
            cumulative_remap,
            cumulative_results,
            retention,
            run: crate::common::identity::RunId::fresh(),
            committed_at: std::time::Instant::now(),
            tail_bounds: std::sync::OnceLock::new(),
        }));
        Ok(())
    }
}

pub(super) fn raw_bytes(
    batch: Option<&arrow_array::RecordBatch>,
    mutations: &[crate::wal::Mutation],
) -> u64 {
    let payload = batch.map_or(0, super::input::input_bytes);
    mutations
        .iter()
        .fold(payload.saturating_add(2048), |bytes, m| {
            bytes.saturating_add(m.primary_key.capacity() as u64 + 64)
        })
}

#[derive(Default)]
pub(super) struct RevisionReservation {
    pub admitted: Option<RemapDemand>,
    pub raw: Option<crate::resources::Lease>,
    pub q: Option<Arc<crate::resources::Lease>>,
    pub workspace: u64,
}

impl RunStore {
    fn prefix_remap(&self, csn: CommitSeq) -> RemapDemand {
        if csn <= self.base {
            self.covered_remap
        } else {
            self.runs[(csn - self.base - 1) as usize].cumulative_remap
        }
    }

    pub(super) fn remap_since(&self, h: CommitSeq) -> Option<RemapDemand> {
        if !(self.base..=self.committed).contains(&h) {
            return None;
        }
        self.prefix_remap(self.committed)
            .checked_sub(self.prefix_remap(h))
    }

    /// The covered prefix survives trim even when no raw record remains.
    pub(super) fn prefix_mutations(&self, csn: CommitSeq) -> u64 {
        if csn <= self.base {
            self.covered_mutations
        } else {
            self.runs[(csn - self.base - 1) as usize].cumulative_mutations
        }
    }

    /// Prefix sums live in immutable roots. Published counters exclude private preparation.
    pub(super) fn prefix_bytes(&self, csn: CommitSeq) -> u64 {
        if csn <= self.covered || csn <= self.base {
            self.covered_raw_bytes
        } else {
            self.runs
                .get((csn - self.base - 1) as usize)
                .map_or(self.total_raw_bytes, |r| r.cumulative_bytes)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::record::{CommitBody, OperationResult, OperationStatus};

    fn identity() -> TableHistory {
        TableHistory {
            table_id: "runs-test".into(),
            history_id: "epoch-1".into(),
        }
    }

    fn record(csn: CommitSeq) -> CommitRecord {
        CommitRecord {
            csn,
            schema_version: 1,
            body: CommitBody::Data {
                path_effect: None,
                operation_id: format!("op-{csn}"),
                request_digest: [0; 32],
                effect_digest: None,
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations: Vec::new(),
                payload: None,
            },
        }
    }

    #[test]
    fn physical_completion_full_row_fallback_checks_the_private_decision() {
        let mut decided = record(1);
        let CommitBody::Data {
            effect_digest,
            mutations,
            payload,
            ..
        } = &mut decided.body
        else {
            unreachable!()
        };
        *effect_digest = Some([1; 32]);
        *payload = Some(crate::write::tests::batch(vec![1]).records);
        mutations.push(crate::wal::Mutation {
            primary_key: vec![1],
            kind: crate::wal::MutationKind::Put,
            payload_row: Some(0),
        });
        let demand = RemapDemand::committed(&decided).unwrap();
        assert_eq!(demand, RemapDemand::replacements(1));
        assert_eq!((demand.member_cells, demand.member_path_bytes), (0, 0));

        let live = RunStore::recovered(0);
        let stage = |admitted| {
            let mut private = live.clone();
            let reservation = RevisionReservation {
                admitted: Some(admitted),
                ..Default::default()
            };
            private.append_reserved(&identity(), decided.clone(), u64::MAX, reservation)?;
            Ok::<_, EngineError>(private)
        };
        assert!(matches!(
            stage(RemapDemand {
                fixed: demand.fixed - 1,
                ..demand
            }),
            Err(EngineError::ResourceExhausted {
                resource: "physical admission bound"
            })
        ));
        assert_eq!(live.committed_csn(), 0);
        let accepted = stage(demand).unwrap();
        assert_eq!(accepted.remap_since(0), Some(demand));
    }

    #[test]
    fn mutation_prefix_survives_a_full_trim_and_empty_revision() {
        let mut store = RunStore::recovered(9);
        for (csn, count) in [(10, 3), (11, 0), (12, 2)] {
            let mut next = record(csn);
            if let CommitBody::Data { mutations, .. } = &mut next.body {
                mutations.resize_with(count, || crate::wal::Mutation {
                    primary_key: vec![1],
                    kind: crate::wal::MutationKind::Delete,
                    payload_row: None,
                });
            }
            store.append(&identity(), next, u64::MAX).unwrap();
            if csn == 10 {
                store.trim(10);
            }
        }
        assert_eq!(store.remap_since(10), Some(RemapDemand::replacements(2)));
        assert_eq!(store.remap_since(11), Some(RemapDemand::replacements(2)));
        assert_eq!(store.remap_since(12), Some(RemapDemand::default()));
        assert_eq!(store.remap_since(9), None);
        assert_eq!(store.prefix_mutations(10), 3);
        assert_eq!(store.prefix_mutations(11), 3);
        assert_eq!(store.prefix_mutations(12), 5);
        assert_eq!(store.uncheckpointed_result_count(10), 2);
        let lag = store.lag_metrics(10, 11);
        assert_eq!(
            lag.uncheckpointed_bytes,
            store.total_raw_bytes - store.prefix_bytes(10)
        );
        assert_eq!(
            lag.index_backlog_bytes,
            store.run_at(12).unwrap().logical_bytes()
        );
    }

    fn pin_revs(pin: &RunPin) -> Vec<u64> {
        pin.records().map(|r| r.record.csn).collect()
    }

    #[test]
    fn pin_subinterval_extend_and_trim_preserve_dense_intervals() {
        let id = identity();
        let mut store = RunStore::recovered(10);
        for rev in 11..=30 {
            store.append(&id, record(rev), u64::MAX).unwrap();
        }
        // Empty, full, prefix, suffix, and middle intervals.
        let empty = store.pin(id.clone(), 10, 10).unwrap();
        assert!(pin_revs(&empty).is_empty());
        assert!(empty.record(10).is_none() && empty.record(11).is_none());

        let full = store.pin(id.clone(), 10, 30).unwrap();
        assert_eq!(pin_revs(&full), (11..=30).collect::<Vec<_>>());
        for rev in 11..=30 {
            assert_eq!(full.record(rev).unwrap().record.csn, rev);
        }
        assert!(full.record(10).is_none() && full.record(31).is_none());

        let prefix = store.pin(id.clone(), 10, 15).unwrap();
        let middle = store.pin(id.clone(), 15, 22).unwrap();
        let suffix = store.pin(id.clone(), 22, 30).unwrap();
        assert_eq!(pin_revs(&prefix), (11..=15).collect::<Vec<_>>());
        assert_eq!(pin_revs(&middle), (16..=22).collect::<Vec<_>>());
        assert_eq!(pin_revs(&suffix), (23..=30).collect::<Vec<_>>());

        // Subinterval matches direct pin.
        assert_eq!(
            pin_revs(&full.subinterval(15, 22).unwrap()),
            pin_revs(&middle)
        );
        assert!(pin_revs(&full.subinterval(20, 20).unwrap()).is_empty());

        // Extend rejoins adjacent slices and shares Arcs.
        let rejoined = prefix.extend(&middle).unwrap().extend(&suffix).unwrap();
        assert_eq!(rejoined.interval(), (10, 30));
        for rev in 11..=30 {
            assert!(Arc::ptr_eq(
                rejoined.record(rev).unwrap(),
                full.record(rev).unwrap()
            ));
        }

        // Trim advances base and returns removed records in order without revoking existing pins.
        let removed = store.trim(18);
        assert_eq!(
            removed.iter().map(|r| r.record.csn).collect::<Vec<_>>(),
            (11..=18).collect::<Vec<_>>()
        );
        assert!(store.pin(id.clone(), 17, 25).is_err());
        assert_eq!(pin_revs(&full), (11..=30).collect::<Vec<_>>());

        // Post-trim append and pin keep index math exact.
        for rev in 31..=35 {
            store.append(&id, record(rev), u64::MAX).unwrap();
        }
        let after_trim = store.pin(id.clone(), 18, 35).unwrap();
        assert_eq!(pin_revs(&after_trim), (19..=35).collect::<Vec<_>>());
        for rev in 19..=35 {
            assert_eq!(after_trim.record(rev).unwrap().record.csn, rev);
            assert_eq!(store.run_at(rev).unwrap().record.csn, rev);
        }
        assert!(store.run_at(18).is_none());
        assert_eq!(
            store.prefix_bytes(18),
            removed.last().unwrap().cumulative_bytes
        );
        assert_eq!(
            store.prefix_bytes(25),
            store.run_at(25).unwrap().cumulative_bytes
        );

        // Trim all remaining records and append again.
        let rest = store.trim(35);
        assert_eq!(
            rest.iter().map(|r| r.record.csn).collect::<Vec<_>>(),
            (19..=35).collect::<Vec<_>>()
        );
        assert!(store.trim(35).is_empty());
        store.append(&id, record(36), u64::MAX).unwrap();
        let single = store.pin(id, 35, 36).unwrap();
        assert_eq!(pin_revs(&single), vec![36]);
    }
}
