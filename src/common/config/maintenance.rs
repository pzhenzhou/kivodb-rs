//! Derived capacities for future maintenance composition and artifact codecs.

use super::{CheckpointConfig, ConfigError, DynamicLimits, StorageLimits, WriteConfig};

/// Reservations required before maintenance scheduling. Derivation enforces no
/// runtime quota by itself. Temporary capacity is per checkpoint worker; the
/// codec bound covers one file within that worker's artifact bundle budget.
#[derive(Clone, Debug)]
pub struct MaintenanceLimits {
    pub total_workspace_bytes: u64,
    pub index_workspace_bytes: u64,
    pub checkpoint_workspace_bytes: u64,
    pub total_temp_bytes: u64,
    pub artifact: StorageLimits,
}
impl MaintenanceLimits {
    pub fn derive(
        write: &WriteConfig,
        checkpoint: &CheckpointConfig,
        dynamic: &DynamicLimits,
    ) -> Result<Self, ConfigError> {
        write.validate()?;
        checkpoint.validate()?;
        dynamic.validate()?;
        let fail = || {
            ConfigError::Message(
                "maintenance capacity overflow or insufficient shared workspace".into(),
            )
        };
        let indexes = write
            .index_workspace_bytes
            .checked_mul(write.index_workers as u64)
            .ok_or_else(fail)?;
        let checkpoints = checkpoint
            .memory_bytes
            .checked_mul(checkpoint.workers as u64)
            .ok_or_else(fail)?;
        let total = indexes
            .checked_add(checkpoints)
            .and_then(|n| n.checked_add(checkpoint.resident_bytes))
            .and_then(|n| {
                n.checked_add(
                    write
                        .index_workspace_bytes
                        .checked_mul(checkpoint.workers as u64)?,
                )
            })
            .ok_or_else(fail)?;
        if total > write.maintenance_bytes {
            return Err(fail());
        }
        let total_temp_bytes = checkpoint
            .temp_bytes
            .checked_mul(checkpoint.workers as u64)
            .ok_or_else(fail)?;
        let max_file_bytes = checkpoint.max_object_bytes;
        let max_input_bytes = usize::try_from(checkpoint.memory_bytes).map_err(|_| fail())?;
        let artifact = StorageLimits {
            max_rows: checkpoint.rows_per_file,
            max_file_bytes,
            max_input_bytes,
            max_schema_bytes: (1 << 20).min(max_file_bytes).min(max_input_bytes),
            max_variant_scalar_bytes: dynamic.max_scalar_bytes,
            ..dynamic.validation_limits()
        };
        artifact.validate()?;
        Ok(Self {
            total_workspace_bytes: total,
            index_workspace_bytes: write.index_workspace_bytes,
            checkpoint_workspace_bytes: checkpoint.memory_bytes,
            total_temp_bytes,
            artifact,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn maintenance_derivation_reserves_checkpoint_headroom() {
        let mut write = WriteConfig::default();
        let checkpoint = CheckpointConfig::default();
        let dynamic = DynamicLimits::default();
        let limits = MaintenanceLimits::derive(&write, &checkpoint, &dynamic).unwrap();
        assert_eq!(limits.artifact.max_rows, checkpoint.rows_per_file);
        assert_eq!(
            limits.total_workspace_bytes,
            write.index_workspace_bytes * 2 + checkpoint.memory_bytes + checkpoint.resident_bytes
        );
        let mut no_handoff = checkpoint.clone();
        no_handoff.resident_bytes = no_handoff.memory_bytes;
        assert!(MaintenanceLimits::derive(&write, &no_handoff, &dynamic).is_err());
        write.maintenance_bytes = write.index_workspace_bytes;
        assert!(MaintenanceLimits::derive(&write, &checkpoint, &dynamic).is_err());
    }
}
