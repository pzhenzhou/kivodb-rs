//! Dynamic input conversion and checkpoint data encoding. Manifest authority and remote publication belong
//! to the checkpoint owner; this module only constructs and restores artifacts.

pub mod analytics;
mod dynamic;
mod variant;
mod vortex_file;

pub use dynamic::{convert_dynamic, convert_dynamic_batch};
pub use vortex_file::{StorageError, VortexCodec};

#[cfg(test)]
mod tests;

mod ownership;
pub(crate) use ownership::{Retention, retain_reservation};

pub(crate) mod flat_probe;

pub(crate) mod pk_columns;

pub mod runs;
