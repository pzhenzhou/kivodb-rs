//! A revision's precharged node capacity. Shared nodes retain one charge.
use std::sync::{Arc, Mutex, Weak};

use crate::common::identity::LogIdentity;
use crate::domain::error::{EngineError, ResourceRejection};
use crate::resources::{Lease, Loan, ReservedPool};

/// Capacity reserved before a build starts. Failed private nodes return their
/// charges to the same reservation so a NeedPages replay cannot lose capacity.
#[must_use]
#[derive(Debug)]
pub struct NodeReservation {
    pub(super) identity: LogIdentity,
    node_bytes: u64,
    capacity: Capacity,
}
#[derive(Debug)]
enum Capacity {
    Retained(Arc<Mutex<Lease>>),
    Workspace(Arc<ReservedPool>),
}
#[must_use]
#[derive(Debug)]
pub(super) enum NodeCharge {
    Retained {
        lease: Option<Lease>,
        reservation: Weak<Mutex<Lease>>,
    },
    Workspace {
        _loan: Loan,
    },
}
impl Drop for NodeCharge {
    fn drop(&mut self) {
        if let Self::Retained { lease, reservation } = self
            && let Some(pool) = reservation.upgrade()
            && let Ok(mut pool) = pool.lock()
            && let Some(lease) = lease.take()
        {
            pool.merge(lease);
        }
    }
}
fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "node reservation",
        reason: "poisoned capacity".into(),
    }
}
impl NodeReservation {
    pub(crate) fn new(identity: LogIdentity, node_bytes: u64, lease: Lease) -> Self {
        Self {
            identity,
            node_bytes,
            capacity: Capacity::Retained(Arc::new(Mutex::new(lease))),
        }
    }

    pub(crate) fn checkpoint(
        identity: LogIdentity,
        node_bytes: u64,
        pool: Arc<ReservedPool>,
    ) -> Self {
        Self {
            identity,
            node_bytes,
            capacity: Capacity::Workspace(pool),
        }
    }

    pub fn remaining_bytes(&self) -> Result<u64, EngineError> {
        match &self.capacity {
            Capacity::Retained(lease) => lease
                .lock()
                .map(|lease| lease.amount("Q retained"))
                .map_err(|_| poisoned()),
            Capacity::Workspace(pool) => pool.available_bytes(),
        }
    }

    /// Charge one node its own decoded bound plus fixed node overhead, in
    /// 4 KiB units. `node_bytes` is the largest charge a single node may take.
    pub(super) fn allocate(&mut self, decoded: u64) -> Result<Arc<NodeCharge>, EngineError> {
        let required = decoded
            .saturating_add(4096)
            .div_ceil(4096)
            .saturating_mul(4096);
        if required > self.node_bytes {
            return Err(EngineError::Corruption {
                reason: "index node exceeds the configured node charge".into(),
            });
        }
        let retained = match &self.capacity {
            Capacity::Workspace(pool) => {
                return Ok(Arc::new(NodeCharge::Workspace {
                    _loan: pool.try_borrow(required)?,
                }));
            }
            Capacity::Retained(lease) => lease,
        };
        let mut lease = retained.lock().map_err(|_| poisoned())?;
        let available = lease.amount("Q retained");
        if required > available {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "Q retained",
                    history: Some(self.identity.clone()),
                    required,
                    available,
                    limit: available,
                    phase: "new index node",
                },
            )));
        }
        Ok(Arc::new(NodeCharge::Retained {
            lease: Some(lease.split_amount("Q retained", required)),
            reservation: Arc::downgrade(retained),
        }))
    }
}
