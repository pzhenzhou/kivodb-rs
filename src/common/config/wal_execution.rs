//! Derived execution bounds for one shared WAL backend.
use super::{ConfigError, WalConfig, WriteConfig};
#[derive(Clone, Debug)]
pub struct WalExecutionLimits {
    pub prepare_workers: usize,
    pub finalize_workers: usize,
    pub queued_groups: usize,
    pub buffer_bytes: u64,
}
impl WalExecutionLimits {
    pub fn derive(wal: &WalConfig, write: &WriteConfig) -> Result<Self, ConfigError> {
        wal.validate()?;
        write.validate()?;
        if wal
            .max_group_bytes
            .checked_mul(6)
            .is_none_or(|n| n >= wal.max_buffer_bytes)
        {
            return Err(ConfigError::Message(
                "wal.max_buffer_bytes must exceed six encoded groups plus retained input".into(),
            ));
        }
        Ok(Self {
            prepare_workers: write.prepare_workers,
            finalize_workers: write.commit_workers,
            queued_groups: write.queue_capacity,
            buffer_bytes: wal.max_buffer_bytes,
        })
    }
}
