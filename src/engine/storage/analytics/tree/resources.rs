//! A revision's precharged node capacity. Shared nodes retain one charge.
use std::sync::{Arc, Mutex, Weak};

use crate::api::{EngineError, LogIdentity, ResourceRejection};
use crate::resources::Lease;

/// Capacity reserved before a build starts. Failed private nodes return their
/// charges to the same reservation so a NeedPages replay cannot lose capacity.
#[derive(Debug)]
pub struct NodeReservation {
    pub(super) identity: LogIdentity,
    node_bytes: u64,
    lease: Arc<Mutex<Lease>>,
}
#[derive(Debug)]
pub(super) struct NodeCharge {
    lease: Option<Lease>,
    reservation: Weak<Mutex<Lease>>,
}
impl Drop for NodeCharge {
    fn drop(&mut self) {
        if let Some(pool) = self.reservation.upgrade() {
            pool.lock()
                .unwrap_or_else(|e| e.into_inner())
                .merge(self.lease.take().unwrap());
        }
    }
}
impl NodeReservation {
    pub(crate) fn new(identity: LogIdentity, node_bytes: u64, lease: Lease) -> Self {
        Self {
            identity,
            node_bytes,
            lease: Arc::new(Mutex::new(lease)),
        }
    }

    pub fn remaining_bytes(&self) -> u64 {
        self.lease
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .amount("Q retained")
    }

    pub(super) fn allocate(&mut self, decoded: u64) -> Result<Arc<NodeCharge>, EngineError> {
        let required = decoded
            .saturating_add(4096)
            .div_ceil(self.node_bytes)
            .saturating_mul(self.node_bytes);
        let mut lease = self.lease.lock().unwrap_or_else(|e| e.into_inner());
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
        Ok(Arc::new(NodeCharge {
            lease: Some(lease.split_amount("Q retained", required)),
            reservation: Arc::downgrade(&self.lease),
        }))
    }
}
