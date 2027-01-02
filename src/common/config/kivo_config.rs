use std::collections::HashSet;
use std::path::Path;

use config::{Config, ConfigError, Environment, File, FileFormat, Map, Source, Value, ValueKind};
use serde::{Deserialize, Serialize};

use super::sections::{
    CatalogConfig, CheckpointConfig, FORMAT_VERSION, S3Config, WalConfig, WriteConfig, ensure,
};

/// Effective process settings. Credentials remain in the object-store provider chain.
///
/// Every section has defaults. The default empty S3 bucket must be supplied before
/// validation succeeds. `env` can only be overridden through `KIVODB_ENV`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KivoConfig {
    pub format_version: u32,
    #[serde(rename = "env")]
    pub environment: String,
    pub resources: super::ResourceConfig,
    pub threads: super::ThreadConfig,
    pub s3: S3Config,
    pub objects: super::ObjectLimits,
    pub catalog: CatalogConfig,
    pub checkpoint: CheckpointConfig,
    pub compaction: super::CompactionConfig,
    pub gc: super::GcConfig,
    pub wal: WalConfig,
    pub write: WriteConfig,
    pub dynamic: super::DynamicLimits,
    pub backlog: super::BacklogConfig,
    pub analytics_write: super::FileWriteConfig,
    pub analytics_tree: super::TreeBuildConfig,
    pub exact: super::ExactConfig,
    pub query: super::QueryConfig,
}

impl Default for KivoConfig {
    fn default() -> Self {
        Self {
            format_version: FORMAT_VERSION,
            environment: "dev".into(),
            resources: super::ResourceConfig::default(),
            threads: super::ThreadConfig::default(),
            s3: S3Config::default(),
            objects: super::ObjectLimits::default(),
            catalog: CatalogConfig::default(),
            checkpoint: CheckpointConfig::default(),
            compaction: super::CompactionConfig::default(),
            gc: super::GcConfig::default(),
            wal: WalConfig::default(),
            write: WriteConfig::default(),
            dynamic: super::DynamicLimits::default(),
            backlog: super::BacklogConfig::default(),
            analytics_write: super::FileWriteConfig::default(),
            analytics_tree: super::TreeBuildConfig::default(),
            exact: super::ExactConfig::default(),
            query: super::QueryConfig::default(),
        }
    }
}

impl KivoConfig {
    /// Canonical bytes per rewrite block. The encoded cap stays on the file
    /// sink. Admission still checks retained input, scratch and temporary disk.
    pub(crate) fn compaction_canonical_target(&self) -> u64 {
        let writer = &self.analytics_write;
        writer
            .target_bytes
            .min(writer.input_bytes)
            .min(writer.file_bytes)
            .min(writer.scratch_bytes / 2)
            .max(self.compaction.target_bytes)
    }

    pub(crate) fn exact_limits(&self) -> super::exact::ExactLimits {
        super::exact::ExactLimits::derive(
            self.objects.max_object_bytes,
            self.write.maintenance_bytes,
        )
    }

    pub(crate) fn lookup_key_limit(&self, result_bytes: u64) -> usize {
        let capacity = self.write.lookup_result_capacity(result_bytes);
        self.analytics_tree.keys_per_chunk.min(capacity)
    }

    /// Load defaults, a required file if specified, then environment overrides.
    pub fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        Self::load_with_environment(path, environment())
    }

    fn load_with_environment(
        path: Option<&Path>,
        environment: Environment,
    ) -> Result<Self, ConfigError> {
        // Defaults define both values and the accepted shape, without a second key registry.
        let defaults = Config::try_from(&Self::default())?;
        let shape = defaults.collect()?;
        let mut explicit_wal_dir = false;
        let mut explicit_keys = HashSet::new();
        let mut builder = Config::builder().add_source(defaults.clone());
        if let Some(path) = path {
            let fields = File::from(path)
                .format(FileFormat::Toml)
                .required(true)
                .collect()?;
            ensure(
                !fields.contains_key("env"),
                "TOML: env is environment-only; use KIVODB_ENV",
            )?;
            check_shape(&fields, &shape, "", false, Some(&mut explicit_keys))?;
            explicit_wal_dir = fields.get("wal").is_some_and(
                |value| matches!(&value.kind, ValueKind::Table(table) if table.contains_key("dir")),
            );
            // Preserve the parsed source and its origins without reading the file twice.
            let mut file = Config::default();
            file.cache = Value::new(None, fields);
            builder = builder.add_source(file);
        }
        // Collect once. Validate leaf names before the library expands dotted paths,
        // so an invalid parent setting cannot disappear behind a valid child override.
        for (key, value) in environment.collect()? {
            let expected = key
                .split('.')
                .try_fold(&defaults.cache, |value, part| match &value.kind {
                    ValueKind::Table(table) => table.get(part),
                    _ => None,
                })
                .ok_or_else(|| {
                    ConfigError::Message(format!("unknown environment field {key:?}"))
                })?;
            ensure(
                !matches!(expected.kind, ValueKind::Table(_)),
                &format!("environment field {key:?} must select a setting"),
            )?;
            explicit_wal_dir |= key == "wal.dir";
            explicit_keys.insert(key.clone());
            builder = builder.set_override(key, value)?;
        }
        let merged = builder.build()?;
        // config permits weak scalar conversions. Reject cross-type values while
        // still letting a valid environment override replace an invalid file value.
        check_shape(&merged.collect()?, &shape, "", true, None)?;
        let mut config: Self = merged.try_deserialize()?;
        ensure(
            config.environment != "prod" || explicit_wal_dir,
            "prod requires an explicit wal.dir on a persistent volume",
        )?;
        config.apply_resources(&explicit_keys)?;
        config.validate()?;
        Ok(config)
    }

    /// Derive fine-grained memory and disk budgets from `resources.memory_limit`
    /// and `resources.local_disk_space` if they have not already been applied.
    pub fn resolve_resources(&mut self) -> Result<super::CapacityProfile, ConfigError> {
        // Directly constructed configurations have no explicit-key provenance.
        // Reject an invalid cache before managed defaults can replace it.
        if self.resources.memory_limit.is_some() && !self.resources.applied {
            self.query.cache.validate_read_cache()?;
        } else {
            self.query.cache.validate()?;
        }
        if self.resources.applied {
            return Ok(self.capacity_profile());
        }
        self.apply_resources(&HashSet::new())
    }

    /// Compute the effective startup capacity profile for this configuration.
    pub fn capacity_profile(&self) -> super::CapacityProfile {
        let m_maint = self.write.maintenance_bytes;
        let m_write = self
            .write
            .retained_bytes
            .saturating_add(self.write.index_retained_global_bytes)
            .saturating_add(self.exact.memory_bytes);
        let w_wait = self.write.wait_bytes_limit;
        let m_query = self.query.memory_bytes;
        let m_cache = self.query.cache.memory_bytes;
        let memory_limit = self.resources.memory_limit.unwrap_or(
            m_maint
                .saturating_add(m_write)
                .saturating_add(w_wait)
                .saturating_add(m_query)
                .saturating_add(m_cache),
        );
        let local_disk_space = self.resources.local_disk_space.unwrap_or(
            self.wal
                .max_disk_bytes
                .saturating_add(self.exact.local_bytes)
                .saturating_add(self.query.spill.max_bytes)
                .saturating_add(self.query.cache.disk_bytes)
                .saturating_add(self.installation_disk_bytes())
                .saturating_add(
                    self.compaction
                        .temp_bytes
                        .saturating_mul(self.compaction.workers as u64),
                ),
        );
        let max_concurrent_query_operators = m_query
            .checked_div(self.query.operator_min_bytes)
            .unwrap_or(0);
        super::CapacityProfile {
            memory_limit,
            m_maint,
            m_write,
            w_wait,
            m_query,
            m_cache,
            checkpoint_batch_bytes: self.checkpoint.batch_bytes,
            max_concurrent_query_operators,
            local_disk_space,
        }
    }

    /// Apply `resources.memory_limit` and `resources.local_disk_space`, preserving
    /// explicitly overridden leaf keys and verifying partitions stay within bounds.
    fn apply_resources(
        &mut self,
        overrides: &HashSet<String>,
    ) -> Result<super::CapacityProfile, ConfigError> {
        self.resources.validate()?;
        let memory_limit = self.resources.memory_limit;
        let disk_limit = self.resources.local_disk_space;
        if memory_limit.is_none() && disk_limit.is_none() {
            return Ok(self.capacity_profile());
        }

        let effective_mem = memory_limit.unwrap_or_else(super::detect_available_memory_bytes);
        let effective_disk = disk_limit.unwrap_or(super::DEFAULT_LOCAL_DISK_SPACE_BYTES);
        let budgets = super::ResolvedBudgets::partition(effective_mem, effective_disk)?;

        if memory_limit.is_some() {
            self.apply_memory_budgets(&budgets, overrides)?;
        }
        if disk_limit.is_some() {
            self.apply_disk_budgets(&budgets, overrides)?;
        }
        self.resources.applied = true;

        Ok(self.capacity_profile())
    }

    fn apply_memory_budgets(
        &mut self,
        b: &super::ResolvedBudgets,
        overrides: &HashSet<String>,
    ) -> Result<(), ConfigError> {
        let has = |key: &str| overrides.contains(key);

        // 1. M_maint: divide maintenance workspace cleanly so checkpoint + indexing +
        // compaction + GC all fit inside `write.maintenance_bytes` even at 512 MiB.
        if !has("write.maintenance_bytes") {
            self.write.maintenance_bytes = b.m_maint;
        }
        let idx_workers = self.write.index_workers.max(1) as u64;
        let cp_workers = self.checkpoint.workers.max(1) as u64;
        let comp_workers = self.compaction.workers.max(1) as u64;

        let gc_share = (b.m_maint / 4).clamp(24 << 20, 96 << 20);
        if !has("gc.scan_bytes") {
            self.gc.scan_bytes = gc_share / 2;
        }
        if !has("gc.completion_bytes") {
            self.gc.completion_bytes = gc_share / 4;
        }
        if !has("gc.request_bytes") {
            self.gc.request_bytes = gc_share / 4;
        }
        let gc_used = self
            .gc
            .scan_bytes
            .saturating_add(self.gc.completion_bytes)
            .saturating_add(self.gc.request_bytes);

        let maint_rem = self.write.maintenance_bytes.saturating_sub(gc_used);
        // Split remaining M_maint across index_workspace*(idx_workers+cp_workers),
        // checkpoint.memory_bytes*cp_workers, and compaction.memory_bytes*comp_workers.
        let total_units = (idx_workers + cp_workers)
            .saturating_mul(2)
            .saturating_add(cp_workers)
            .saturating_add(comp_workers)
            .max(1);
        let unit = maint_rem / total_units;
        if !has("write.index_workspace_bytes") {
            self.write.index_workspace_bytes = (unit * 2).clamp(16 << 20, 64 << 20);
        }
        if !has("checkpoint.memory_bytes") {
            self.checkpoint.memory_bytes = unit.clamp(8 << 20, 256 << 20);
        }
        if !has("checkpoint.max_manifest_bytes") {
            self.checkpoint.max_manifest_bytes =
                (4 << 20).min(self.checkpoint.memory_bytes as usize);
        }
        if !has("compaction.memory_bytes") {
            self.compaction.memory_bytes = unit.clamp(8 << 20, 256 << 20);
        }
        if !has("analytics_tree.workspace_bytes") {
            self.analytics_tree.workspace_bytes = (b.m_maint / 4).clamp(16 << 20, 64 << 20);
        }
        if !has("analytics_tree.global_workspace_bytes") {
            self.analytics_tree.global_workspace_bytes =
                (self.analytics_tree.workspace_bytes * 2).clamp(32 << 20, 128 << 20);
        }

        // 2. M_write: exact layers + accepted + raw retained + Q retained + batch size.
        let exact_mem = (b.m_write / 4).clamp(super::EXACT_MIN_MEMORY_BYTES, 512_000_000);
        if !has("exact.memory_bytes") {
            self.exact.memory_bytes = exact_mem;
        }
        let write_data = b.m_write.saturating_sub(exact_mem).max(32 << 20);
        if !has("write.retained_bytes") {
            self.write.retained_bytes = (write_data / 2).max(16 << 20);
        }
        if !has("write.index_retained_global_bytes") {
            self.write.index_retained_global_bytes = (write_data / 2).max(16 << 20);
        }
        if !has("write.index_retained_bytes") {
            self.write.index_retained_bytes = self.write.index_retained_global_bytes;
        }
        if !has("write.accepted_bytes") {
            self.write.accepted_bytes = (write_data / 2)
                .clamp(16 << 20, 256 << 20)
                .max(self.wal.max_record_bytes);
        }
        if !has("write.index_handoff_bytes") {
            self.write.index_handoff_bytes =
                self.write.index_retained_bytes.saturating_add(64 << 10);
        }
        if !has("write.index_handoff_pool_bytes") {
            self.write.index_handoff_pool_bytes = self
                .write
                .index_retained_global_bytes
                .saturating_add(self.write.index_handoff_bytes)
                .saturating_add((self.wal.max_open_logs as u64).saturating_mul(64 << 10));
        }
        if !has("checkpoint.batch_bytes") {
            self.checkpoint.batch_bytes = (b.m_write / 4).clamp(8 << 20, 64 << 20);
        }
        if !has("checkpoint.trigger_bytes") {
            self.checkpoint.trigger_bytes = self.checkpoint.batch_bytes;
        }

        // 3. W_wait: hard cap on queued write bytes under backpressure.
        if !has("write.wait_bytes_limit") {
            self.write.wait_bytes_limit = b.w_wait;
        }

        // 4. M_query: shared DataFusion pool + per-query bounds.
        if !has("query.memory_bytes") {
            self.query.memory_bytes = b.m_query;
        }
        if !has("query.max_query_memory_bytes") {
            self.query.max_query_memory_bytes = (self.query.memory_bytes / 2).max(16 << 20);
        }
        if !has("query.operator_min_bytes") {
            // Match the default 1:32 ratio (16 MiB / 512 MiB) so multi-partition
            // sorts and aggregates fit inside `max_query_memory_bytes` at 512 MiB.
            self.query.operator_min_bytes = (self.query.max_query_memory_bytes / 32)
                .clamp(1 << 20, 16 << 20)
                .min(self.query.max_query_memory_bytes);
        }

        // 5. M_cache: in-memory read cache.
        if !has("query.cache.memory_bytes") {
            self.query.cache.memory_bytes = [
                self.write.maintenance_bytes,
                self.write.retained_bytes,
                self.write.index_retained_global_bytes,
                self.exact.memory_bytes,
                self.write.wait_bytes_limit,
                self.query.memory_bytes,
            ]
            .into_iter()
            .try_fold(b.memory_limit, |remaining, owner| {
                remaining.checked_sub(owner)
            })
            .ok_or_else(|| {
                ConfigError::Message("effective memory owners exceed resources.memory_limit".into())
            })?;
        }

        // Verify that explicit overrides + derived partitions do not exceed memory_limit.
        let eff_maint = self.write.maintenance_bytes;
        let eff_write = self
            .write
            .retained_bytes
            .saturating_add(self.write.index_retained_global_bytes)
            .saturating_add(self.exact.memory_bytes);
        let eff_wait = self.write.wait_bytes_limit;
        let eff_query = self.query.memory_bytes;
        let eff_cache = self.query.cache.memory_bytes;
        let total = eff_maint
            .saturating_add(eff_write)
            .saturating_add(eff_wait)
            .saturating_add(eff_query)
            .saturating_add(eff_cache);
        if total > b.memory_limit {
            return Err(ConfigError::Message(format!(
                "effective memory partitions (maint={eff_maint} + write={eff_write} + wait={eff_wait} + query={eff_query} + cache={eff_cache} = {total}) exceed resources.memory_limit ({})",
                b.memory_limit
            )));
        }
        self.query.cache.validate()
    }

    pub(crate) fn installation_disk_bytes(&self) -> u64 {
        self.checkpoint
            .temp_bytes
            .saturating_mul(self.checkpoint.workers as u64)
            .saturating_add(
                self.analytics_write
                    .temporary_bytes
                    .saturating_mul(self.analytics_write.jobs as u64),
            )
            .saturating_add(self.exact_limits().shard)
    }

    fn apply_disk_budgets(
        &mut self,
        b: &super::ResolvedBudgets,
        overrides: &HashSet<String>,
    ) -> Result<(), ConfigError> {
        let has = |key: &str| overrides.contains(key);

        if !has("wal.max_disk_bytes") {
            self.wal.max_disk_bytes = b.wal_disk;
        }
        let wal_headroom = WalConfig::CONTROL_BYTES.saturating_add(self.wal.max_group_bytes);
        if !has("wal.segment_bytes")
            && self.wal.segment_bytes.saturating_add(wal_headroom) > self.wal.max_disk_bytes
        {
            self.wal.segment_bytes = self
                .wal
                .max_disk_bytes
                .saturating_sub(wal_headroom)
                .max(self.wal.max_group_bytes + 2 * 65536 + 32768);
        }
        if !has("exact.local_bytes") {
            self.exact.local_bytes = b.exact_disk;
        }
        if !has("query.spill.max_bytes") {
            self.query.spill.max_bytes = b.spill_disk;
        }
        if !has("query.cache.disk_bytes") {
            self.query.cache.disk_bytes = b.cache_disk;
        }
        if !has("checkpoint.temp_bytes") {
            self.checkpoint.temp_bytes = (b.temp_disk * 40 / 100)
                .max(self.checkpoint.max_object_bytes as u64)
                .min(b.temp_disk);
        }
        if !has("compaction.temp_bytes") {
            self.compaction.temp_bytes = (b.temp_disk * 40 / 100).max(32 << 20);
        }
        if !has("analytics_write.temporary_bytes") {
            self.analytics_write.temporary_bytes =
                (b.temp_disk / 2).max(self.analytics_write.file_bytes);
        }

        let protected = self.installation_disk_bytes();
        if protected >= b.local_disk_space || self.wal.max_disk_bytes >= b.local_disk_space {
            return Err(ConfigError::Message(
                "local disk reserves exceed resources.local_disk_space".into(),
            ));
        }
        Ok(())
    }

    /// Validate effective values without I/O. File/environment provenance rules
    /// (environment-only `env`, explicit production WAL directory) are checked by `load`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            self.format_version == FORMAT_VERSION,
            "format_version must be 1",
        )?;
        ensure(
            matches!(
                self.environment.as_str(),
                "dev" | "test" | "staging" | "prod"
            ),
            "KIVODB_ENV must be dev, test, staging, or prod",
        )?;
        self.resources.validate()?;
        self.threads.groups()?;
        self.s3.validate()?;
        self.objects.validate()?;
        self.exact_limits().validate()?;
        self.catalog.validate()?;
        ensure(
            self.objects.max_object_bytes >= super::CURRENT_POINTER_BYTES
                && self.catalog.max_snapshot_bytes <= self.objects.max_object_bytes as u64,
            "objects.max_object_bytes must cover Catalog snapshots and 64 KiB pointers",
        )?;
        self.checkpoint.validate()?;
        self.compaction.validate()?;
        self.gc.validate()?;
        self.wal.validate()?;
        self.write.validate()?;
        self.backlog.validate()?;
        self.analytics_write.validate()?;
        self.analytics_tree.validate()?;
        self.exact.validate()?;
        self.dynamic.validate()?;
        self.query.validate()?;
        super::WalExecutionLimits::derive(&self.wal, &self.write)?;
        ensure(
            self.write.max_group_records <= self.wal.max_group_records
                && self.write.max_group_encoded_bytes <= self.wal.max_group_bytes,
            "write group limits exceed WAL limits",
        )?;
        let handoff_floor = self
            .write
            .index_retained_global_bytes
            .checked_add(self.write.index_handoff_bytes)
            .and_then(|v| v.checked_add((self.wal.max_open_logs as u64).checked_mul(64 << 10)?));
        ensure(
            handoff_floor.is_some_and(|floor| self.write.index_handoff_pool_bytes >= floor),
            "write.index_handoff_pool_bytes must cover index_retained_global_bytes + index_handoff_bytes + wal.max_open_logs * 64 KiB",
        )?;
        self.maintenance_limits()?;
        ensure(
            self.write.index_workers + self.checkpoint.workers <= 128,
            "write.index_workers and checkpoint.workers exceed the shared maintenance limit",
        )
    }

    /// Derive effective maintenance capacities for this process configuration.
    pub fn maintenance_limits(&self) -> Result<super::MaintenanceLimits, ConfigError> {
        super::MaintenanceLimits::derive_for(
            &self.write,
            &self.checkpoint,
            &self.dynamic,
            &self.compaction,
            &self.gc,
            &self.analytics_write,
        )
    }
}

fn environment() -> Environment {
    Environment::with_prefix("KIVODB")
        .prefix_separator("_")
        .separator("__")
        .ignore_empty(false)
        .try_parsing(false)
}

fn check_shape(
    fields: &Map<String, Value>,
    defaults: &Map<String, Value>,
    prefix: &str,
    check_values: bool,
    mut explicit: Option<&mut HashSet<String>>,
) -> Result<(), ConfigError> {
    for (key, value) in fields {
        let path = format!("{prefix}{key}");
        let expected = defaults
            .get(key)
            .ok_or_else(|| ConfigError::Message(format!("unknown configuration field {path:?}")))?;
        if let ValueKind::Table(children) = &expected.kind {
            let ValueKind::Table(fields) = &value.kind else {
                return Err(ConfigError::Message(format!("{path} must be a table")));
            };
            check_shape(
                fields,
                children,
                &format!("{path}."),
                check_values,
                explicit.as_deref_mut(),
            )?;
        } else {
            if let Some(set) = explicit.as_deref_mut() {
                set.insert(path.clone());
            }
            if check_values {
                let valid = match (&expected.kind, &value.kind) {
                    // Nil defaults mean optional nonnegative integers (disk_io_threads,
                    // resources.memory_limit, resources.local_disk_space).
                    (ValueKind::Nil, ValueKind::Nil) => true,
                    (ValueKind::String(_), ValueKind::String(_))
                    | (ValueKind::Boolean(_), ValueKind::Boolean(_)) => true,
                    (ValueKind::Boolean(_), ValueKind::String(text)) => {
                        matches!(text.as_str(), "true" | "false")
                    }
                    (ValueKind::Float(_), ValueKind::Float(number)) => number.is_finite(),
                    (ValueKind::Float(_), ValueKind::String(text)) => {
                        text.trim() == text && text.parse::<f64>().is_ok_and(f64::is_finite)
                    }
                    (
                        ValueKind::Nil | ValueKind::I64(_) | ValueKind::U64(_),
                        ValueKind::I64(number),
                    ) => *number >= 0,
                    (
                        ValueKind::Nil | ValueKind::I64(_) | ValueKind::U64(_),
                        ValueKind::U64(number),
                    ) => *number <= i64::MAX as u64,
                    (
                        ValueKind::Nil | ValueKind::I64(_) | ValueKind::U64(_),
                        ValueKind::String(text),
                    ) => {
                        !text.is_empty()
                            && (text == "0" || !text.starts_with('0'))
                            && text.bytes().all(|byte| byte.is_ascii_digit())
                            && text.parse::<i64>().is_ok()
                    }
                    _ => false,
                };
                ensure(
                    valid,
                    &format!("{path} has an invalid value type or integer range"),
                )?;
            }
        }
    }
    Ok(())
}

/// Fixed admission and I/O budgets for one read cache.
pub(crate) struct CacheLimits {
    pub plan_bytes: usize,
    pub capacity: usize,
    pub disk_bytes: usize,
    pub staging: usize,
    pub block_size: usize,
    pub disk_entry_limit: usize,
    pub disk_reads: u32,
}

impl KivoConfig {
    pub(crate) fn cache_limits(&self) -> CacheLimits {
        let (disk, index, staging) = self.query.cache.disk_limits();
        let memory = self.query.cache.memory_bytes as usize;
        let plan_bytes = self.query.cache.plan_bytes();
        let available = memory
            .saturating_sub(index + staging)
            .saturating_sub(plan_bytes);
        let read = self
            .threads
            .groups()
            .expect("validated runtime groups")
            .read;
        let blocking = self.query.cache.disk_io_threads(read);
        let disk_reads = blocking.clamp(1, 16) as u32;
        let inserters = self
            .threads
            .total
            .saturating_add(self.wal.sync_concurrency)
            .saturating_add(blocking)
            .saturating_add(
                super::threads::INDEX_BLOCKING_THREADS
                    + super::threads::CHECKPOINT_BLOCKING_THREADS
                    + super::threads::MAINTENANCE_BLOCKING_THREADS,
            );
        let reserved_slots = inserters.saturating_add(1 + 2 * disk_reads as usize);
        let block_size = (staging / 8).next_power_of_two().clamp(64 << 10, 4 << 20);
        let slot = block_size.min(available / reserved_slots.saturating_add(8)) & !4095;
        let enabled = disk > 0 && staging >= 128 << 10 && slot > 4096;
        CacheLimits {
            plan_bytes,
            capacity: if enabled {
                available - reserved_slots * slot
            } else {
                available
            },
            disk_bytes: if enabled { disk } else { 0 },
            disk_entry_limit: if enabled { slot - 4096 } else { 0 },
            staging,
            block_size,
            disk_reads,
        }
    }
}
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn env(values: &[(&str, &str)]) -> Environment {
        environment().source(Some(
            values
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        ))
    }

    #[test]
    fn defaults_and_example_file() {
        let expected = KivoConfig {
            s3: S3Config {
                bucket: "test-bucket".into(),
                ..S3Config::default()
            },
            ..KivoConfig::default()
        };
        let variables = env(&[("KIVODB_S3__BUCKET", "test-bucket")]);
        assert_eq!(
            KivoConfig::load_with_environment(None, variables.clone()).unwrap(),
            expected
        );
        let derived = KivoConfig::load_with_environment(
            None,
            env(&[
                ("KIVODB_S3__BUCKET", "test-bucket"),
                ("KIVODB_THREADS__TOTAL", "12"),
            ]),
        )
        .unwrap();
        let workers = derived.threads.groups().unwrap().read;
        assert_eq!(derived.query.cache.disk_io_threads, None);
        assert_eq!(derived.query.cache.disk_io_threads(workers), workers);
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("config/kivodb.toml");
        assert_eq!(
            KivoConfig::load_with_environment(Some(&example), variables).unwrap(),
            expected
        );
    }

    #[test]
    fn file_then_environment_overrides() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("kivodb.toml");
        std::fs::write(
            &path,
            r#"
            [s3]
            bucket = "file-bucket"
            endpoint = "http://localhost:9000"
            [threads]
            total = 12
            read_ratio = 0.5
            [checkpoint]
            interval = "30s"
            workers = 2
            [query.cache]
            plan_memory_bytes = 1048576
            disk_io_threads = 8
        "#,
        )
        .unwrap();
        let file = KivoConfig::load_with_environment(Some(&path), env(&[])).unwrap();
        assert_eq!(file.cache_limits().plan_bytes, 1 << 20);
        assert_eq!(file.threads.total, 12);
        assert_eq!(file.query.cache.disk_io_threads, Some(8));
        assert_eq!(
            file.query
                .cache
                .disk_io_threads(file.threads.groups().unwrap().read),
            8
        );
        let environment_only = KivoConfig::load_with_environment(
            None,
            env(&[
                ("KIVODB_S3__BUCKET", "test"),
                ("KIVODB_QUERY__CACHE__DISK_IO_THREADS", "8"),
            ]),
        )
        .unwrap();
        assert_eq!(environment_only.query.cache.disk_io_threads, Some(8));
        assert_eq!(file.threads.read_ratio, 0.5);
        assert_eq!(file.s3.bucket, "file-bucket");
        assert_eq!(file.checkpoint.interval, Duration::from_secs(30));
        let merged = KivoConfig::load_with_environment(
            Some(&path),
            env(&[
                ("KIVODB_S3__BUCKET", "env-bucket"),
                ("KIVODB_S3__ENDPOINT", ""),
                ("KIVODB_S3__FORCE_PATH_STYLE", "true"),
                ("KIVODB_CHECKPOINT__INTERVAL", "2m"),
                ("KIVODB_WRITE__MAX_RPS", "23"),
                ("KIVODB_THREADS__TOTAL", "8"),
                ("KIVODB_QUERY__CACHE__PLAN_MEMORY_BYTES", "0"),
                ("KIVODB_QUERY__CACHE__DISK_IO_THREADS", "3"),
                ("KIVODB_THREADS__READ_RATIO", "0.75"),
                ("KIVODB_DYNAMIC__MAX_NODES", "4096"),
                ("KIVODB_COMPACTION__MIN_READ_GAIN", "0.125"),
                ("KIVODB_ENV", "prod"),
                ("KIVODB_WAL__DIR", "/persistent/wal"),
                ("UNRELATED", "ignored"),
            ]),
        )
        .unwrap();
        assert_eq!(merged.query.cache.plan_memory_bytes, Some(0));
        assert_eq!(merged.cache_limits().plan_bytes, 0);
        assert_eq!(merged.threads.total, 8);
        assert_eq!(merged.query.cache.disk_io_threads, Some(3));
        assert_eq!(merged.threads.read_ratio, 0.75);
        assert_eq!(merged.s3.bucket, "env-bucket");
        assert!(merged.s3.endpoint.is_empty());
        assert!(merged.s3.force_path_style);
        assert_eq!(merged.checkpoint.interval, Duration::from_secs(120));
        assert_eq!(merged.checkpoint.workers, 2);
        assert_eq!(merged.write.max_rps, 23);
        assert_eq!(merged.dynamic.max_nodes, 4096);
        assert_eq!(merged.compaction.min_read_gain, 0.125);
        assert_eq!(
            merged.write.prepare_workers,
            WriteConfig::default().prepare_workers
        );
        assert_eq!(merged.environment, "prod");
        assert_eq!(merged.wal.dir, "/persistent/wal");
    }

    #[test]
    fn legacy_result_limit_is_optional_and_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.toml");
        for setting in [
            "",
            "max_result_records = 4",
            "max_result_records = 0",
            "max_result_records = 16777217",
        ] {
            std::fs::write(&path, format!("[checkpoint]\n{setting}\n")).unwrap();
            KivoConfig::load_with_environment(Some(&path), env(&[("KIVODB_S3__BUCKET", "test")]))
                .unwrap();
        }
    }

    #[test]
    fn basic_validation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cache.toml");
        for value in ["0", "-1", "invalid"] {
            let error = KivoConfig::load_with_environment(
                None,
                env(&[
                    ("KIVODB_S3__BUCKET", "test"),
                    ("KIVODB_QUERY__CACHE__DISK_IO_THREADS", value),
                ]),
            )
            .unwrap_err();
            assert!(error.to_string().contains("disk_io_threads"), "{error}");
        }
        for value in ["0", "-1", "\"invalid\"", "1.5", "true"] {
            std::fs::write(
                &path,
                format!("[s3]\nbucket = \"test\"\n[query.cache]\ndisk_io_threads = {value}\n"),
            )
            .unwrap();
            let error = KivoConfig::load_with_environment(Some(&path), env(&[])).unwrap_err();
            assert!(error.to_string().contains("disk_io_threads"), "{error}");
        }
        assert!(
            KivoConfig::load_with_environment(None, env(&[]))
                .unwrap_err()
                .to_string()
                .contains("s3.bucket")
        );
        assert!(
            KivoConfig::load_with_environment(
                None,
                env(&[("KIVODB_S3__BUCKET", "test"), ("KIVODB_UNKNOWN", "x")])
            )
            .is_err()
        );
        assert!(
            KivoConfig::load_with_environment(
                None,
                env(&[("KIVODB_S3__BUCKET", "test"), ("KIVODB_ENV", "prod")])
            )
            .unwrap_err()
            .to_string()
            .contains("explicit wal.dir")
        );
    }

    #[test]
    fn write_rate_range_is_checked_before_quota_construction() {
        for rate in [0, 1, 1_000_000_000] {
            assert!(
                WriteConfig {
                    max_rps: rate,
                    ..WriteConfig::default()
                }
                .validate()
                .is_ok()
            );
        }
        for rate in [1_000_000_001, u32::MAX as u64, u64::MAX] {
            assert!(
                WriteConfig {
                    max_rps: rate,
                    ..WriteConfig::default()
                }
                .validate()
                .is_err()
            );
        }
        let config = KivoConfig::load_with_environment(
            None,
            env(&[
                ("KIVODB_S3__BUCKET", "test"),
                ("KIVODB_WRITE__MAX_RPS", "1000000001"),
            ]),
        )
        .unwrap_err();
        assert!(config.to_string().contains("write.max_rps"));
    }

    #[test]
    fn validate_enforces_wal_max_open_logs_handoff_floor() {
        let mut config = KivoConfig::default();
        config.s3.bucket = "test".into();
        let floor = config.write.index_retained_global_bytes
            + config.write.index_handoff_bytes
            + (config.wal.max_open_logs as u64) * (64 << 10);
        config.write.index_handoff_pool_bytes = floor - 1;
        let error = config.validate().unwrap_err();
        assert!(
            error.to_string().contains("wal.max_open_logs"),
            "unexpected validation error: {error}"
        );
        config.write.index_handoff_pool_bytes = floor;
        config.validate().unwrap();
    }

    #[test]
    fn minimal_memory_profiles_validate_with_compaction_and_gc_enabled() {
        for mem in [512 << 20, 2 << 30, 8 << 30] {
            let mut cfg = KivoConfig::default();
            cfg.s3.bucket = "test-bucket".into();
            cfg.resources.memory_limit = Some(mem);
            cfg.resources.local_disk_space = Some(8 << 30);
            cfg.compaction.enabled = true;
            cfg.gc.enabled = true;
            let profile = cfg.resolve_resources().unwrap();
            cfg.validate().unwrap();
            assert_eq!(profile.memory_limit, mem);
            assert!(
                profile.m_maint
                    + profile.m_write
                    + profile.w_wait
                    + profile.m_query
                    + profile.m_cache
                    <= mem
            );
            assert!(profile.checkpoint_batch_bytes >= 8 << 20);
        }
    }

    #[test]
    fn explicit_override_succeeds_within_limit_and_rejects_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("valid.toml");
        std::fs::write(
            &path,
            r#"
[s3]
bucket = "test-bucket"

[resources]
memory_limit = 536870912
local_disk_space = 8589934592

[compaction]
enabled = true

[gc]
enabled = true

[query.cache]
memory_bytes = 67108864
"#,
        )
        .unwrap();
        let loaded = KivoConfig::load(Some(&path)).unwrap();
        assert_eq!(loaded.query.cache.memory_bytes, 64 << 20);
        assert_eq!(loaded.resources.memory_limit, Some(512 << 20));
        assert!(loaded.maintenance_limits().is_ok());

        let overflow_path = dir.path().join("overflow.toml");
        std::fs::write(
            &overflow_path,
            r#"
[s3]
bucket = "test-bucket"

[resources]
memory_limit = 536870912

[query.cache]
memory_bytes = 402653184
"#,
        )
        .unwrap();
        assert!(KivoConfig::load(Some(&overflow_path)).is_err());
    }

    #[test]
    fn maintenance_memory_scales_until_the_partition_cap() {
        let mut derived = Vec::new();
        for mem in [512 << 20, 4 << 30, 12 << 30, 64 << 30] {
            let mut cfg = KivoConfig::default();
            cfg.s3.bucket = "test-bucket".into();
            cfg.resources.memory_limit = Some(mem);
            cfg.resources.local_disk_space = Some(32 << 30);
            cfg.compaction.enabled = true;
            cfg.gc.enabled = true;
            cfg.resolve_resources().unwrap();
            cfg.validate().unwrap();
            assert!(
                cfg.checkpoint.analytics_materialize_bytes()
                    >= cfg.checkpoint.analytics_sort_chunk_bytes() * 4
            );
            assert!(cfg.checkpoint.memory_bytes <= 256 << 20);
            assert!(cfg.compaction.memory_bytes <= 256 << 20);
            derived.push(cfg.checkpoint.memory_bytes);
        }
        assert!(derived[0] < derived[1]);
        assert!(derived[1] < derived[2]);
        assert!(derived[2] > 128 << 20, "12 GiB host should derive >128 MiB");
        assert_eq!(
            derived[3], derived[2],
            "maintenance stops growing at its 1 GiB cap"
        );
    }

    #[test]
    fn m9_exact_recovery_r8_managed_caps_and_floors() {
        let mut config = KivoConfig::default();
        config.s3.bucket = "test".into();
        config.resources.memory_limit = Some(512 << 20);
        config.objects.max_object_bytes = 256 << 20;
        config.objects.io_bytes = 256 << 20;
        config.resolve_resources().unwrap();
        config.validate().unwrap();
        assert_eq!(config.write.maintenance_bytes, 128 << 20);
        assert_eq!(config.exact_limits().shard, 128 << 20);
        assert_eq!(
            config.exact_limits().write_ipc,
            crate::common::config::ArtifactCaps {
                encoded: 32 << 20,
                decoded: 96 << 20
            }
        );
        config.write.maintenance_bytes = 1 << 30;
        config.objects.max_object_bytes = 512 << 20;
        assert_eq!(config.exact_limits().shard, 256 << 20);
        config.write.maintenance_bytes = 4 * (64 << 10);
        config.objects.max_object_bytes = 64 << 10;
        config.exact_limits().validate().unwrap();
        config.objects.max_object_bytes -= 1;
        assert!(config.exact_limits().validate().is_err());
        assert!(config.validate().is_err());
        config.objects.max_object_bytes = 64 << 20;
        config.write.maintenance_bytes -= 1;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("exact PK recovery")
        );
    }
}
