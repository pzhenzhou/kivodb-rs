//! Derived execution bounds for independent history WAL backends.
use super::super::{ConfigError, WalConfig, WriteConfig};
#[derive(Clone, Debug)]
pub struct WalExecutionLimits {
    pub physical_workers: usize,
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
            physical_workers: write.wal_workers.min(wal.sync_concurrency - 1),
            prepare_workers: write.prepare_workers,
            finalize_workers: write.commit_workers,
            queued_groups: write.queue_capacity,
            buffer_bytes: wal.max_buffer_bytes,
        })
    }
}
