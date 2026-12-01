//! Immutable ingested records and interval ownership, independent of writers.
use std::sync::Arc;

use imbl::OrdMap;

use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::domain::record::DecidedRecord;
/// A complete raw logical record; row order is the mutation-vector order.
#[derive(Debug)]
pub struct RawRecord {
    pub record: DecidedRecord,
    pub(crate) q_workspace: u64,
    pub(crate) q_lease: Option<Arc<crate::resources::Lease>>,
    /// Fresh memory domain, including when this record is reconstructed from WAL.
    pub run: crate::common::identity::RunId,
    pub(crate) logical_bytes: u64,
    pub(crate) cumulative_bytes: u64,
    pub(crate) retention: Arc<crate::storage::Retention>,
    pub(crate) ingested_at: std::time::Instant,
}
/// A fixed, fully ingested interval (after, through] in one history.
/// This is an ingestion consumer interface, not a query ReadView at Q.
#[derive(Clone)]
pub struct RunPin {
    pub(crate) reader: Option<Arc<ReaderLease>>,
    pub(crate) identity: LogIdentity,
    pub(crate) after: u64,
    pub(crate) through: u64,
    pub(crate) root: OrdMap<u64, Arc<RawRecord>>,
}
impl RunPin {
    /// Join adjacent intervals from the same history without copying records.
    pub(crate) fn extend(&self, next: &Self) -> Result<Self, EngineError> {
        if self.identity != next.identity || self.through != next.after {
            return Err(EngineError::Corruption {
                reason: "non-adjacent run pins".into(),
            });
        }
        Ok(Self {
            reader: self.reader.clone(),
            identity: self.identity.clone(),
            after: self.after,
            through: next.through,
            root: self.root.clone().union(next.root.clone()),
        })
    }

    pub(crate) fn record(&self, revision: u64) -> Option<&Arc<RawRecord>> {
        if revision <= self.after || revision > self.through {
            return None;
        }
        self.root.get(&revision)
    }

    #[cfg(test)]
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
impl RawRecord {
    pub(crate) fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }
}

pub(crate) fn interval(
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

pub(crate) struct ReaderLease(Arc<std::sync::atomic::AtomicUsize>);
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
