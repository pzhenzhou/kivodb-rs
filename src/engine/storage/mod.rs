//! Dynamic input conversion and checkpoint data encoding. Manifest authority and remote publication belong
//! to the checkpoint owner; this module only constructs and restores artifacts.

pub mod analytics;
mod dynamic;
pub(crate) mod relation;
pub(crate) mod shredding;
mod variant;
mod vortex_file;

pub use dynamic::{convert_dynamic, convert_dynamic_batch};
pub(crate) use variant::{EXTENSION as VARIANT_EXTENSION, storage_schema, variant_field};
pub use vortex_file::{StorageError, VortexCodec};

#[cfg(test)]
mod tests;

mod ownership;
pub(crate) use ownership::{Retention, retain_reservation};

pub(crate) mod data_write;

pub(crate) mod pk_columns;

pub(crate) mod segment_checksum;

pub mod runs;

pub(crate) mod owned_arrays;

pub(crate) fn validate_stored_variant(
    field: &arrow_schema::Field,
    array: &arrow_array::ArrayRef,
    limits: &crate::common::config::StorageLimits,
) -> Result<(), StorageError> {
    variant::validate_field(field, variant::EXTENSION)?;
    variant::validate_array(field, array, limits)
}
