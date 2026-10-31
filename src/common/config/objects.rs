//! Bounds for object I/O and Catalog publication resolution.
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::ConfigError;

/// Upper bound of one encoded CURRENT pointer object, for the Catalog CURRENT
/// and every table CURRENT. `ObjectLimits::max_object_bytes` must cover it.
pub const CURRENT_POINTER_BYTES: usize = 64 << 10;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObjectLimits {
    pub max_object_bytes: usize,
    pub concurrent_requests: usize,
    pub io_bytes: u32,
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
    pub resolution_attempts: usize,
    pub ddl_queue_capacity: usize,
}
impl Default for ObjectLimits {
    fn default() -> Self {
        Self {
            max_object_bytes: 64 << 20,
            concurrent_requests: 8,
            io_bytes: 128 << 20,
            timeout: Duration::from_secs(5),
            resolution_attempts: 3,
            ddl_queue_capacity: 32,
        }
    }
}
impl ObjectLimits {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_object_bytes == 0
            || self.max_object_bytes > self.io_bytes as usize
            || self.io_bytes > 1 << 30
            || !(1..=128).contains(&self.concurrent_requests)
            || self.timeout.is_zero()
            || !(1..=16).contains(&self.resolution_attempts)
            || !(1..=1024).contains(&self.ddl_queue_capacity)
        {
            return Err(ConfigError::Message("invalid object I/O limits".into()));
        }
        Ok(())
    }
}
