//! Independent local encoding and whole-object upload capacities.
use serde::{Deserialize, Serialize};

use super::{ANALYTICS_DATA_MAX_BYTES, ConfigError};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileWriteConfig {
    pub shred_max_fields: usize,
    pub shred_max_depth: usize,
    pub shred_min_percent: u8,
    pub target_bytes: u64,
    pub file_bytes: u64,
    pub input_bytes: u64,
    pub scratch_bytes: u64,
    pub footer_bytes: u64,
    pub temporary_bytes: u64,
    pub upload_bytes: u64,
    /// Maximum concurrent encoding jobs per instance. Also limits the number
    /// of on-demand writer and tree registries retained by each history.
    pub jobs: usize,
    pub max_files: usize,
    pub retry_attempts: usize,
    #[serde(with = "humantime_serde")]
    pub retry_timeout: std::time::Duration,
}
impl Default for FileWriteConfig {
    fn default() -> Self {
        Self {
            shred_max_fields: 0,
            shred_max_depth: 4,
            shred_min_percent: 50,
            target_bytes: 128 << 20,
            file_bytes: ANALYTICS_DATA_MAX_BYTES,
            input_bytes: 256 << 20,
            scratch_bytes: 512 << 20,
            footer_bytes: 64 << 20,
            temporary_bytes: 512 << 20,
            upload_bytes: ANALYTICS_DATA_MAX_BYTES,
            jobs: 1,
            max_files: 16,
            retry_attempts: 3,
            retry_timeout: std::time::Duration::from_secs(30),
        }
    }
}
impl FileWriteConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.shred_max_fields > 1024
            || self.shred_max_depth == 0
            || self.shred_max_depth > usize::from(super::MAX_ANALYTICS_DATA_DEPTH) / 3
            || self.shred_min_percent > 100
            || self.target_bytes == 0
            || self.target_bytes > self.file_bytes
            || self.file_bytes > ANALYTICS_DATA_MAX_BYTES
            || self.upload_bytes != ANALYTICS_DATA_MAX_BYTES
            || self.input_bytes == 0
            || self.scratch_bytes == 0
            || self.footer_bytes == 0
            || self.temporary_bytes < self.file_bytes
            || self.jobs == 0
            || self.jobs > 32
            || self.max_files == 0
            || self.max_files > 1024
            || self.retry_attempts == 0
            || self.retry_attempts > 128
            || self.retry_timeout.is_zero()
            || self.retry_timeout > std::time::Duration::from_secs(86400)
            || [
                self.input_bytes,
                self.scratch_bytes,
                self.footer_bytes,
                self.temporary_bytes,
            ]
            .iter()
            .any(|n| n.checked_mul(self.jobs as u64).is_none())
        {
            return Err(ConfigError::Message(
                "invalid analytics file writer capacities".into(),
            ));
        }
        Ok(())
    }
}
