//! Query-class memory: one shared ledger and one view per query (HLD K4, K8, K9).
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};

use super::snapshot::QuerySnapshot;
use crate::common::config::QueryConfig;
use crate::domain::error::EngineError;

/// The only ledger for query-class memory. All queries of a database share it.
pub(crate) struct QueryMemory {
    pool: Arc<dyn MemoryPool>,
    operator_min_bytes: u64,
}

impl QueryMemory {
    pub(crate) fn new(config: &QueryConfig) -> Result<Self, EngineError> {
        let size = usize::try_from(config.memory_bytes).map_err(|_| EngineError::InvalidInput {
            reason: "query.memory_bytes exceeds usize".into(),
        })?;
        Ok(Self {
            pool: Arc::new(FairSpillPool::new(size)),
            operator_min_bytes: config.operator_min_bytes,
        })
    }

    /// A counting view with this query's upper bound.
    pub(crate) fn view(&self, name: String, limit_bytes: u64) -> Arc<QueryMemoryView> {
        Arc::new(QueryMemoryView {
            name,
            pool: self.pool.clone(),
            limit: usize::try_from(limit_bytes).unwrap_or(usize::MAX),
            used: AtomicUsize::new(0),
        })
    }

    /// Pin the snapshot first, then size and reserve the grant from it (K9, 3.4).
    /// A failed reservation releases the snapshot before returning.
    ///
    /// The grant is the delta resolution memory plus a fixed operator minimum.
    /// It cannot depend on the plan: planning binds the snapshot, so it runs
    /// after admission.
    pub(crate) fn admit(
        &self,
        view: &Arc<QueryMemoryView>,
        capture: impl FnOnce() -> Result<QuerySnapshot, EngineError>,
    ) -> Result<(QuerySnapshot, MemoryGrant), EngineError> {
        let snapshot = capture()?;
        let grant = snapshot
            .increment()
            .map_or(Ok(0), |increment| increment.grant_bytes())?
            .saturating_add(self.operator_min_bytes);
        let grant = usize::try_from(grant).unwrap_or(usize::MAX);
        // Never satisfiable within this query's bound: reject without waiting.
        if grant > view.limit {
            return Err(EngineError::ResourceExhausted {
                resource: "query memory grant",
            });
        }
        let pool: Arc<dyn MemoryPool> = view.clone();
        let reservation = MemoryConsumer::new(format!("{} grant", view.name)).register(&pool);
        reservation
            .try_grow(grant)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        Ok((
            snapshot,
            MemoryGrant {
                _reservation: reservation,
            },
        ))
    }
}

/// Reserved memory that the query keeps until it ends. Dropping it returns
/// the bytes to the shared pool.
#[must_use]
pub(crate) struct MemoryGrant {
    _reservation: MemoryReservation,
}

/// One query's view of the shared pool. It checks the per-query limit (K8),
/// then forwards to the shared pool, and counts this query's bytes (O1).
#[derive(Debug)]
pub(crate) struct QueryMemoryView {
    name: String,
    pool: Arc<dyn MemoryPool>,
    limit: usize,
    used: AtomicUsize,
}

impl fmt::Display for QueryMemoryView {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (limit {} bytes)", self.name, self.limit)
    }
}

impl MemoryPool for QueryMemoryView {
    fn name(&self) -> &str {
        &self.name
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::AcqRel);
        self.pool.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::AcqRel);
        self.pool.shrink(reservation, shrink);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::common::Result<()> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(additional)
                    .filter(|total| *total <= self.limit)
            })
            .map_err(|used| {
                DataFusionError::ResourcesExhausted(format!(
                    "{}: {additional} bytes requested, {used} of {} used",
                    self.name, self.limit
                ))
            })?;
        self.pool
            .try_grow(reservation, additional)
            .inspect_err(|_| {
                self.used.fetch_sub(additional, Ordering::AcqRel);
            })
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}
