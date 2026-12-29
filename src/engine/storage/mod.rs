//! Dynamic input conversion and checkpoint data encoding. Manifest authority and remote publication belong
//! to the checkpoint owner; this module only constructs and restores artifacts.

use thiserror::Error;

/// Per-file allowance for the footer, segment headers, zone maps and padding.
pub(crate) const FILE_METADATA_BYTES: u64 = 64 << 10;

pub mod analytics;
#[cfg(test)]
pub(crate) use relation::validation_probe as batch_validation_probe;
mod dynamic;
pub(crate) use analytics::members;
pub(crate) use dynamic::Budget as DynamicBudget;
pub(crate) use relation::{ColumnCast, ValidatedBatch};
pub(crate) mod relation;
pub(crate) mod shredding;
mod variant;
mod vortex_file;

pub use dynamic::{convert_dynamic, convert_dynamic_batch};
pub(crate) use variant::{
    EXTENSION as VARIANT_EXTENSION, storage_schema, validate_stored_variant, variant_field,
};
pub use vortex_file::VortexCodec;

#[cfg(test)]
mod tests;

mod ownership;
pub(crate) use ownership::{
    LeaseKey, Provenance, Retention, copy_data, pin_array_buffers, pin_data, retain_reservation,
};

pub(crate) mod data_write;

pub(crate) mod pk_columns;

pub(crate) mod segment_checksum;

pub mod runs;

pub(crate) mod owned_arrays;

/// Failures do not publish an artifact or advance any checkpoint boundary.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("invalid storage input: {0}")]
    InvalidInput(String),
    #[error("unsupported storage type: {0}")]
    Unsupported(String),
    #[error("checkpoint {resource} exceeds limit {limit}")]
    ResourceExhausted {
        resource: &'static str,
        limit: usize,
    },
    #[error("checkpoint encoding failed: {0}")]
    Encoding(String),
    #[error("corrupt checkpoint artifact: {0}")]
    Corruption(String),
}

pub(super) fn bound(resource: &'static str, size: usize, limit: usize) -> Result<(), StorageError> {
    if size > limit {
        return Err(StorageError::ResourceExhausted { resource, limit });
    }
    Ok(())
}

pub(super) fn invalid(error: impl std::fmt::Display) -> StorageError {
    StorageError::InvalidInput(error.to_string())
}

pub(super) fn corrupt(error: impl std::fmt::Display) -> StorageError {
    StorageError::Corruption(error.to_string())
}
