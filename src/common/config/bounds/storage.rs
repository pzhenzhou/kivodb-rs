//! Bounds for one checkpoint data artifact and its physical schema.

use config::ConfigError;

/// Codec input/output limits, not a process-memory or compression-scratch quota.
/// Maintenance must separately bound concurrent work and retained artifacts.
#[derive(Clone, Debug)]
pub struct StorageLimits {
    pub max_file_bytes: usize,
    pub max_rows: usize,
    pub max_input_bytes: usize,
    pub max_schema_bytes: usize,
    pub max_depth: usize,
    pub max_fields: usize,
    /// Maximum visited nodes in each encoded Dynamic value.
    pub max_variant_nodes: usize,
    pub max_variant_name_bytes: usize,
    pub max_variant_scalar_bytes: usize,
}

impl Default for StorageLimits {
    fn default() -> Self {
        Self {
            max_file_bytes: 256 << 20,
            max_rows: 1 << 20,
            max_input_bytes: 512 << 20,
            max_schema_bytes: 1 << 20,
            max_depth: 64,
            max_fields: 4096,
            max_variant_nodes: 1 << 20,
            max_variant_name_bytes: 1 << 20,
            max_variant_scalar_bytes: 16 << 20,
        }
    }
}

impl StorageLimits {
    pub(crate) fn validate(&self) -> Result<(), ConfigError> {
        if self.max_file_bytes == 0
            || self.max_rows == 0
            || self.max_input_bytes == 0
            || self.max_schema_bytes == 0
            || self.max_schema_bytes > self.max_file_bytes
            || !(1..=64).contains(&self.max_depth)
            || self.max_fields == 0
            || self.max_variant_nodes == 0
            || self.max_variant_name_bytes == 0
            || self.max_variant_scalar_bytes == 0
        {
            return Err(ConfigError::Message("invalid storage codec limits".into()));
        }
        Ok(())
    }
}
