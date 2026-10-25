//! Limits for conversion of one complete Dynamic input batch.

use serde::{Deserialize, Serialize};

use super::{ConfigError, StorageLimits};

/// Input/codec bounds. These do not reserve memory or cap process RSS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DynamicLimits {
    pub max_rows: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub max_depth: usize,
    pub max_fields: usize,
    pub max_nodes: usize,
    pub max_scalar_bytes: usize,
    pub max_name_bytes: usize,
}

impl Default for DynamicLimits {
    fn default() -> Self {
        Self {
            max_rows: 1 << 20,
            max_input_bytes: 64 << 20,
            max_output_bytes: 64 << 20,
            max_depth: 64,
            max_fields: 4096,
            max_nodes: 1 << 20,
            max_scalar_bytes: 16 << 20,
            max_name_bytes: 1 << 20,
        }
    }
}

impl DynamicLimits {
    /// Reject limits that cannot be represented by Binary or the Variant format.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_rows == 0
            || self.max_input_bytes == 0
            || self.max_output_bytes == 0
            || self.max_output_bytes > i32::MAX as usize
            || !(1..=64).contains(&self.max_depth)
            || self.max_fields == 0
            || self.max_nodes == 0
            || self.max_scalar_bytes == 0
            || self.max_name_bytes == 0
        {
            return Err(ConfigError::Message(
                "invalid Dynamic conversion limits".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn validation_limits(&self) -> StorageLimits {
        StorageLimits {
            max_depth: self.max_depth,
            max_fields: self.max_fields,
            max_variant_nodes: self.max_nodes,
            max_variant_name_bytes: self.max_name_bytes,
            ..StorageLimits::default()
        }
    }
}
