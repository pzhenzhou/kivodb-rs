//! Independent physical maintenance bounds. Disabled until readers are bound.
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{ANALYTICS_DATA_MAX_BYTES, ArtifactCaps, ConfigError, sections};

/// Compaction admission uses these limits to bound each rewrite job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactionConfig {
    pub enabled: bool,
    pub workers: usize,
    pub max_inputs: usize,
    pub max_output_files: usize,
    pub input_bytes: u64,
    pub memory_bytes: u64,
    pub temp_bytes: u64,
    /// Maximum rows in each output file, independent of flush capacity.
    pub target_rows: usize,
    /// Encoded output target; must leave ten percent below the encoder hard cap.
    pub target_bytes: u64,
    pub merge_base: usize,
    pub fan_in: usize,
    /// Minimum weighted reduction in candidate files per reference query.
    pub min_read_gain: f64,
    /// Deprecated. Accepted for configuration compatibility and ignored.
    pub reference_ranges: usize,
    pub max_boundaries: usize,
    #[serde(with = "humantime_serde")]
    pub quiet_after: Duration,
    pub quiet_fan_in: usize,
    pub catalog_bytes: u64,
    pub no_benefit_entries: usize,
    pub no_benefit_bytes: u64,
    pub max_attempts: usize,
    pub min_budget_bytes: u64,
    pub io_budget_bytes_per_window: u64,
    #[serde(with = "humantime_serde")]
    pub io_budget_window: Duration,
    /// Feedback target, not an unconditional bound on publication latency.
    #[serde(with = "humantime_serde")]
    pub commit_window_target: Duration,
    pub warn_fanout: usize,
    pub deleted_percent: u64,
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
}
impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            workers: 1,
            max_inputs: 8,
            max_output_files: 1024,
            input_bytes: 1 << 30,
            memory_bytes: 64 << 20,
            temp_bytes: 2 << 30,
            target_rows: 16384,
            target_bytes: 16 << 20,
            merge_base: 2,
            fan_in: 4,
            min_read_gain: 0.01,
            reference_ranges: 32,
            max_boundaries: 4096,
            quiet_after: Duration::from_secs(300),
            quiet_fan_in: 2,
            catalog_bytes: 16 << 20,
            no_benefit_entries: 65536,
            no_benefit_bytes: 16 << 20,
            max_attempts: 3,
            min_budget_bytes: 1 << 20,
            io_budget_bytes_per_window: 2 << 30,
            io_budget_window: Duration::from_secs(60),
            commit_window_target: Duration::from_secs(5),
            warn_fanout: 16,
            deleted_percent: 30,
            interval: Duration::from_secs(60),
        }
    }
}
impl CompactionConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        for (value, field) in [
            (self.interval, "compaction.interval"),
            (self.quiet_after, "compaction.quiet_after"),
            (self.io_budget_window, "compaction.io_budget_window"),
            (self.commit_window_target, "compaction.commit_window_target"),
        ] {
            sections::validate_duration(value, false, field)?;
        }
        if !(1..=16).contains(&self.workers)
            || !(2..=8).contains(&self.max_inputs)
            || !(1..=1024).contains(&self.max_output_files)
            || !(1..=1 << 30).contains(&self.input_bytes)
            || !(1 << 20..=u32::MAX as u64).contains(&self.memory_bytes)
            || self.temp_bytes == 0
            || self.target_rows == 0
            || self.target_bytes == 0
            || u128::from(self.target_bytes) * 10 > u128::from(ANALYTICS_DATA_MAX_BYTES) * 9
            || !(2..=self.max_inputs).contains(&self.merge_base)
            || !(2..=self.max_inputs).contains(&self.fan_in)
            || !(2..=self.fan_in).contains(&self.quiet_fan_in)
            || !self.min_read_gain.is_finite()
            || self.min_read_gain <= 0.0
            || self.max_boundaries < 2
            || self.catalog_bytes == 0
            || self.no_benefit_entries == 0
            || self.no_benefit_bytes == 0
            || self.max_attempts == 0
            || !(1..=self.input_bytes).contains(&self.min_budget_bytes)
            || self.io_budget_bytes_per_window < self.min_budget_bytes
            || self.warn_fanout < self.fan_in
            || !(1..=100).contains(&self.deleted_percent)
        {
            return Err(ConfigError::Message("invalid compaction bounds".into()));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GcConfig {
    pub persistence: GcPersistenceConfig,
    pub enabled: bool,
    #[serde(with = "humantime_serde")]
    pub interval: std::time::Duration,
    pub list_page: usize,
    pub max_objects: usize,
    pub scan_bytes: u64,
    /// Concurrent single-identity deletion calls. Each call has its own result.
    pub delete_concurrency: usize,
    /// Current durable work rows; completed rows do not consume this capacity.
    pub durable_objects: usize,
    /// Logical payload of the five durable indexes. IPC page/pack envelopes
    /// have separate format caps; this is not a remote-storage or RSS limit.
    pub durable_record_bytes: u64,
    /// Scratch capacity reserved before dispatch for completion transactions.
    pub completion_bytes: u64,
    pub request_bytes: u64,
    #[serde(with = "humantime_serde")]
    pub sweep_interval: std::time::Duration,
    #[serde(with = "humantime_serde")]
    pub timeout: std::time::Duration,
}
impl Default for GcConfig {
    fn default() -> Self {
        Self {
            persistence: GcPersistenceConfig::default(),
            enabled: false,
            interval: std::time::Duration::from_secs(60),
            list_page: 256,
            max_objects: 65536,
            scan_bytes: 64 << 20,
            delete_concurrency: 4,
            durable_objects: 65536,
            durable_record_bytes: 256 << 20,
            completion_bytes: 16 << 20,
            request_bytes: 1 << 20,
            sweep_interval: std::time::Duration::from_secs(3600),
            timeout: std::time::Duration::from_secs(30),
        }
    }
}
impl GcConfig {
    /// One scan quarter holds the object and another holds its decoded graph.
    pub(crate) fn graph_ipc(&self) -> ArtifactCaps {
        let budget = self.scan_bytes / 4;
        ArtifactCaps {
            encoded: budget.min(self.persistence.pack_read_bytes),
            decoded: budget,
        }
    }

    /// Only IPC objects whose children GC traverses need this additional bound.
    pub(crate) fn graph_write_caps(&self, caps: ArtifactCaps) -> ArtifactCaps {
        if !self.enabled {
            return caps;
        }
        let scan = self.graph_ipc();
        ArtifactCaps {
            encoded: caps.encoded.min(scan.encoded),
            decoded: caps.decoded.min(scan.decoded),
        }
    }

    pub fn validate(&self) -> Result<(), config::ConfigError> {
        self.persistence.validate()?;
        sections::validate_duration(self.interval, false, "gc.interval")?;
        sections::validate_duration(self.timeout, false, "gc.timeout")?;
        sections::validate_duration(self.sweep_interval, false, "gc.sweep_interval")?;
        if self.list_page == 0
            || self.list_page > 1000
            || self.max_objects < self.list_page
            || self.scan_bytes < 1 << 20
            || self.delete_concurrency == 0
            || self.delete_concurrency > self.max_objects
            || self.durable_objects < self.list_page
            || self.durable_record_bytes < 65536
            || self.completion_bytes < 1 << 20
            || self.completion_bytes < self.scan_bytes / 4
            || (self.delete_concurrency as u64)
                // Request/result allowance, owner fields, and two nonempty
                // identity strings. Longer identities are charged at admission.
                .checked_mul(16384 + 512 + 2)
                .is_none_or(|required| self.request_bytes < required)
            || self.timeout.is_zero()
            || self.interval.is_zero()
        {
            return Err(config::ConfigError::Message("invalid GC bounds".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

/// Bounds for GC snapshot control metadata and one admitted pack read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GcPersistenceConfig {
    pub snapshot_bytes: usize,
    pub snapshot_decoded_bytes: u64,
    pub pack_read_bytes: u64,
}
impl Default for GcPersistenceConfig {
    fn default() -> Self {
        Self {
            snapshot_bytes: 64 << 10,
            snapshot_decoded_bytes: 4 << 20,
            pack_read_bytes: 64 << 20,
        }
    }
}
impl GcPersistenceConfig {
    pub fn validate(&self) -> Result<(), config::ConfigError> {
        if !(4096..=1 << 20).contains(&self.snapshot_bytes)
            || self.snapshot_decoded_bytes
                < (self.snapshot_bytes as u64)
                    .saturating_mul(32)
                    .saturating_add(4096)
            || self.snapshot_decoded_bytes > 64 << 20
            || !(1 << 20..=1 << 30).contains(&self.pack_read_bytes)
        {
            return Err(config::ConfigError::Message(
                "invalid GC persistence bounds".into(),
            ));
        }
        Ok(())
    }
}
