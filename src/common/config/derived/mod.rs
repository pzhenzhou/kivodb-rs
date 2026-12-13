//! Derived runtime capacity and reservation limits computed from process settings.

mod maintenance;
mod suffix;
pub(crate) use suffix::{SuffixLimits, handoff_bytes};
mod wal_execution;
mod write_reservation;

pub use maintenance::MaintenanceLimits;
pub use wal_execution::WalExecutionLimits;
pub(crate) use write_reservation::{WriteShape, index_revision_cost};
