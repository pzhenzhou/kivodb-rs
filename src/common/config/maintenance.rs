//! Derived capacities for future maintenance composition and artifact codecs.

use super::{
    CheckpointConfig, CompactionConfig, ConfigError, DynamicLimits, FileWriteConfig, StorageLimits,
    WriteConfig,
};

/// Reservations required before maintenance scheduling. Derivation enforces no
/// runtime quota by itself. Temporary capacity is per checkpoint worker; the
/// codec bound covers one file within that worker's artifact bundle budget.
#[derive(Clone, Debug)]
pub struct MaintenanceLimits {
    pub total_workspace_bytes: u64,
    pub index_workspace_bytes: u64,
    pub checkpoint_workspace_bytes: u64,
    pub total_temp_bytes: u64,
    pub compaction_workspace_bytes: u64,
    pub compaction_temp_bytes: u64,
    pub artifact: StorageLimits,
    /// Independent compaction output limits. These do not change flush limits.
    pub compaction_artifact: StorageLimits,
    /// Both output dimensions have at least twice the configured flush capacity.
    /// This is a capacity indication, not a guarantee for every input layout.
    pub compaction_has_growth_capacity: bool,
    pub compaction_writer: FileWriteConfig,
}
impl MaintenanceLimits {
    pub fn for_config(config: &super::KivoConfig) -> Result<Self, ConfigError> {
        config.compaction.validate()?;
        config.gc.validate()?;
        let mut limits = Self::derive_output(
            &config.write,
            &config.checkpoint,
            &config.dynamic,
            &config.compaction,
            &config.analytics_write,
        )?;
        let fail = || {
            ConfigError::Message("independent maintenance capacity exceeds shared budget".into())
        };
        if config.compaction.enabled {
            let workers = config.compaction.workers as u64;
            limits.compaction_workspace_bytes = config
                .compaction
                .memory_bytes
                .checked_mul(workers)
                .ok_or_else(fail)?;
            limits.compaction_temp_bytes = config
                .compaction
                .temp_bytes
                .checked_mul(workers)
                .ok_or_else(fail)?;
            limits.total_workspace_bytes = limits
                .total_workspace_bytes
                .checked_add(limits.compaction_workspace_bytes)
                .ok_or_else(fail)?;
            limits.total_temp_bytes = limits
                .total_temp_bytes
                .checked_add(limits.compaction_temp_bytes)
                .ok_or_else(fail)?;
        }
        if config.gc.enabled {
            // The graph workspace, completion scratch and transport records
            // have separate reservations. They cannot consume write completion.
            limits.total_workspace_bytes = limits
                .total_workspace_bytes
                .checked_add(config.gc.scan_bytes)
                .and_then(|bytes| bytes.checked_add(config.gc.completion_bytes))
                .and_then(|bytes| bytes.checked_add(config.gc.request_bytes))
                .ok_or_else(fail)?;
        }
        if limits.total_workspace_bytes > config.write.maintenance_bytes {
            return Err(fail());
        }
        Ok(limits)
    }

    pub fn derive(
        write: &WriteConfig,
        checkpoint: &CheckpointConfig,
        dynamic: &DynamicLimits,
    ) -> Result<Self, ConfigError> {
        Self::derive_output(
            write,
            checkpoint,
            dynamic,
            &CompactionConfig::default(),
            &FileWriteConfig::default(),
        )
    }

    fn derive_output(
        write: &WriteConfig,
        checkpoint: &CheckpointConfig,
        dynamic: &DynamicLimits,
        compaction: &CompactionConfig,
        writer: &FileWriteConfig,
    ) -> Result<Self, ConfigError> {
        compaction.validate()?;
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
        let output = compaction_output(compaction, dynamic, writer)?;
        Ok(Self {
            compaction_artifact: output.artifact,
            compaction_writer: output.writer,
            compaction_has_growth_capacity: growth_capacity(compaction, checkpoint),
            total_workspace_bytes: total,
            index_workspace_bytes: write.index_workspace_bytes,
            checkpoint_workspace_bytes: checkpoint.memory_bytes,
            total_temp_bytes,
            compaction_workspace_bytes: 0,
            compaction_temp_bytes: 0,
            artifact,
        })
    }
}

fn growth_capacity(compaction: &CompactionConfig, checkpoint: &CheckpointConfig) -> bool {
    compaction.target_rows / 2 >= checkpoint.rows_per_file
        && compaction.target_bytes / 2 >= checkpoint.max_object_bytes as u64
}

struct CompactionOutput {
    artifact: StorageLimits,
    writer: FileWriteConfig,
}

fn compaction_output(
    compaction: &CompactionConfig,
    dynamic: &DynamicLimits,
    writer: &FileWriteConfig,
) -> Result<CompactionOutput, ConfigError> {
    writer.validate()?;
    if compaction.target_rows > dynamic.max_rows {
        return Err(ConfigError::Message(
            "compaction output exceeds encoder limits".into(),
        ));
    }
    let fail = || ConfigError::Message("compaction output capacity overflow".into());
    let max_file_bytes = usize::try_from(compaction.target_bytes).map_err(|_| fail())?;
    let max_input_bytes = usize::try_from(compaction.memory_bytes).map_err(|_| fail())?;
    let artifact = StorageLimits {
        max_rows: compaction.target_rows,
        max_file_bytes,
        max_input_bytes,
        max_schema_bytes: (1 << 20).min(max_file_bytes).min(max_input_bytes),
        max_variant_scalar_bytes: dynamic.max_scalar_bytes,
        ..dynamic.validation_limits()
    };
    artifact.validate()?;
    let mut writer = writer.clone();
    writer.target_bytes = compaction.target_bytes;
    // FileWriter's single-row fallback must obey the same output cap.
    writer.file_bytes = compaction.target_bytes;
    // Keep the encoder batch cap. max_output_files bounds the whole job.
    writer.max_files = writer.max_files.min(compaction.max_output_files);
    writer.validate()?;
    Ok(CompactionOutput { artifact, writer })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_maintenance_cannot_consume_checkpoint_completion_reserve() {
        let mut config = super::super::KivoConfig::default();
        let base = MaintenanceLimits::for_config(&config).unwrap();
        config.compaction.enabled = true;
        config.gc.enabled = true;
        config.write.maintenance_bytes = base.total_workspace_bytes;
        assert!(MaintenanceLimits::for_config(&config).is_err());
        config.write.maintenance_bytes += config.compaction.memory_bytes
            + config.gc.scan_bytes
            + config.gc.completion_bytes
            + config.gc.request_bytes;
        let reserved = MaintenanceLimits::for_config(&config).unwrap();
        assert_eq!(
            reserved.total_workspace_bytes,
            config.write.maintenance_bytes
        );
        assert_eq!(
            reserved.total_temp_bytes,
            base.total_temp_bytes + config.compaction.temp_bytes
        );
        config.compaction.workers = 2;
        assert!(MaintenanceLimits::for_config(&config).is_err());
        config.compaction.input_bytes = (1 << 30) + 1;
        assert!(config.compaction.validate().is_err());
        config.gc.timeout = std::time::Duration::MAX;
        assert!(config.gc.validate().is_err());
    }
    #[test]
    fn maintenance_derivation_reserves_checkpoint_headroom() {
        let mut write = WriteConfig::default();
        let checkpoint = CheckpointConfig::default();
        let dynamic = DynamicLimits::default();
        let limits = MaintenanceLimits::derive(&write, &checkpoint, &dynamic).unwrap();
        assert_eq!(limits.artifact.max_rows, checkpoint.rows_per_file);
        assert_eq!(
            limits.total_workspace_bytes,
            write.index_workspace_bytes * 2 + checkpoint.memory_bytes
        );
        let mut legacy_config = checkpoint.clone();
        legacy_config.resident_bytes = 0;
        assert_eq!(
            MaintenanceLimits::derive(&write, &legacy_config, &dynamic)
                .unwrap()
                .total_workspace_bytes,
            limits.total_workspace_bytes
        );
        write.maintenance_bytes = write.index_workspace_bytes;
        assert!(MaintenanceLimits::derive(&write, &checkpoint, &dynamic).is_err());
    }
}
