//! Derived runtime capacity and reservation limits computed from process settings.

mod maintenance;
mod wal_execution;
mod write_reservation;

pub use maintenance::MaintenanceLimits;
pub use wal_execution::WalExecutionLimits;
pub(crate) use wal_execution::encoded_wal_bytes;
pub(crate) use write_reservation::{WriteShape, index_revision_cost};
