//! Immutable exact directory versions and their local and remote persistence.
mod contract;
pub use contract::*;
pub mod bbtree;
mod snapshot;
pub use snapshot::DirectorySnapshot;

pub(crate) mod change_run;
pub(crate) mod checkpoint;
