//! Write-side hysteresis. These are logical bounds, not process RSS or disk quotas.
use serde::{Deserialize, Serialize};

use super::ConfigError;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BacklogConfig {
    pub enabled: bool,
    pub high_bytes: u64,
    pub low_bytes: u64,
    /// Maximum conservative charge for all accepted, unfinished requests per table.
    pub pending_bytes: u64,
    pub retained_high_bytes: u64,
    pub retained_low_bytes: u64,
    /// Zero disables the per-history WAL observation gate. This is not a disk quota.
    pub wal_high_bytes: u64,
    pub wal_low_bytes: u64,
}
impl Default for BacklogConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            high_bytes: 64 << 20,
            low_bytes: 32 << 20,
            pending_bytes: 256 << 20,
            retained_high_bytes: 64 << 20,
            retained_low_bytes: 32 << 20,
            wal_high_bytes: 0,
            wal_low_bytes: 0,
        }
    }
}
impl BacklogConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.low_bytes >= self.high_bytes
            || self.pending_bytes == 0
            || self.high_bytes.checked_add(self.pending_bytes).is_none()
            || self.retained_low_bytes >= self.retained_high_bytes
            || (self.wal_high_bytes != 0 && self.wal_low_bytes >= self.wal_high_bytes)
        {
            return Err(ConfigError::Message(
                "invalid backlog watermarks or completion headroom".into(),
            ));
        }
        Ok(())
    }
}
