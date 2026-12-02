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

/// Encoded Engine groups already own their envelope allocation. Reserve five
/// further copies for backend framing, LogBatch encoding and write buffers.
/// Per-entry and identity metadata have separate bounds. This preserves the
/// former six-copy model while charging actual group length rather than a cap.
pub(crate) fn encoded_wal_bytes(bytes: u64, records: usize, identity_bytes: u64) -> u64 {
    bytes
        .saturating_mul(5)
        .saturating_add((records as u64).saturating_mul(256))
        .saturating_add(identity_bytes.saturating_mul(4))
        .saturating_add(4096)
}
