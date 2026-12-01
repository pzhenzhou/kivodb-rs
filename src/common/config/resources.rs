//! Converged resource configuration (`memory_limit`, `local_disk_space`) and
//! deterministic 5-partition startup budget derivation.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::{ConfigError, EXACT_MIN_MEMORY_BYTES, KivoConfig};

/// Minimum supported `resources.memory_limit` (`512 MiB`).
pub const MIN_MEMORY_LIMIT_BYTES: u64 = 512 << 20;
/// Fallback host memory budget (`4 GiB`) when OS/cgroup detection is unavailable.
pub const DEFAULT_FALLBACK_MEMORY_BYTES: u64 = 4 << 30;
/// Default local disk budget (`32 GiB`) when `local_disk_space` is omitted.
pub const DEFAULT_LOCAL_DISK_SPACE_BYTES: u64 = 32 << 30;
/// Minimum supported `resources.local_disk_space` (`2 GiB`).
pub const MIN_LOCAL_DISK_SPACE_BYTES: u64 = 2 << 30;

const FLOOR_MAINT_BYTES: u64 = 128 << 20;
const FLOOR_WRITE_BYTES: u64 = 64 << 20;
const FLOOR_WAIT_BYTES: u64 = 16 << 20;
const FLOOR_QUERY_BYTES: u64 = 64 << 20;
const FLOOR_CACHE_BYTES: u64 = 32 << 20;

/// Top-level resource limits that derive all fine-grained memory and disk budgets.
#[derive(Clone, Debug, Default, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceConfig {
    /// Total managed engine memory budget in bytes.
    /// When set, derives `M_maint`, `M_write`, `W_wait`, `M_query`, and `M_cache`.
    pub memory_limit: Option<u64>,
    /// Total local disk budget across WAL, exact shards, query spill, disk cache, and temp files.
    pub local_disk_space: Option<u64>,
    #[serde(skip)]
    pub(crate) applied: bool,
}

impl PartialEq for ResourceConfig {
    fn eq(&self, other: &Self) -> bool {
        self.memory_limit == other.memory_limit && self.local_disk_space == other.local_disk_space
    }
}

impl ResourceConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if let Some(limit) = self.memory_limit
            && limit < MIN_MEMORY_LIMIT_BYTES
        {
            return Err(ConfigError::Message(format!(
                "resources.memory_limit ({limit}) must be at least {MIN_MEMORY_LIMIT_BYTES} bytes (512 MiB)"
            )));
        }
        if let Some(disk) = self.local_disk_space
            && disk < MIN_LOCAL_DISK_SPACE_BYTES
        {
            return Err(ConfigError::Message(format!(
                "resources.local_disk_space ({disk}) must be at least {MIN_LOCAL_DISK_SPACE_BYTES} bytes (2 GiB)"
            )));
        }
        Ok(())
    }
}

/// Static 5-partition memory and 5-partition disk budgets derived at startup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedBudgets {
    pub memory_limit: u64,
    pub m_maint: u64,
    pub m_write: u64,
    pub w_wait: u64,
    pub m_query: u64,
    pub m_cache: u64,
    pub local_disk_space: u64,
    pub wal_disk: u64,
    pub exact_disk: u64,
    pub spill_disk: u64,
    pub cache_disk: u64,
    pub temp_disk: u64,
}

/// Observable startup capacity profile describing effective partitions and limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapacityProfile {
    pub memory_limit: u64,
    pub m_maint: u64,
    pub m_write: u64,
    pub w_wait: u64,
    pub m_query: u64,
    pub m_cache: u64,
    pub checkpoint_batch_bytes: u64,
    pub max_concurrent_query_operators: u64,
    pub local_disk_space: u64,
}

impl ResolvedBudgets {
    /// Compute the deterministic 5-partition memory split and 5-partition disk split.
    pub fn partition(memory_limit: u64, local_disk_space: u64) -> Result<Self, ConfigError> {
        if memory_limit < MIN_MEMORY_LIMIT_BYTES {
            return Err(ConfigError::Message(format!(
                "memory_limit ({memory_limit}) below minimum {MIN_MEMORY_LIMIT_BYTES}"
            )));
        }
        if local_disk_space < MIN_LOCAL_DISK_SPACE_BYTES {
            return Err(ConfigError::Message(format!(
                "local_disk_space ({local_disk_space}) below minimum {MIN_LOCAL_DISK_SPACE_BYTES}"
            )));
        }
        // Static 5-partition split: M_maint (10%, floor 128 MiB), remaining 90%
        // split across M_write (30), W_wait (5), M_query (35), M_cache (20).
        let m_maint = (memory_limit / 10).max(FLOOR_MAINT_BYTES);
        let rem = memory_limit.saturating_sub(m_maint);
        let m_write = (rem * 30 / 90).max(FLOOR_WRITE_BYTES);
        let w_wait = (rem * 5 / 90).max(FLOOR_WAIT_BYTES);
        let m_query = (rem * 35 / 90).max(FLOOR_QUERY_BYTES);
        let m_cache = rem
            .saturating_sub(m_write)
            .saturating_sub(w_wait)
            .saturating_sub(m_query)
            .max(FLOOR_CACHE_BYTES);
        let sum = m_maint
            .saturating_add(m_write)
            .saturating_add(w_wait)
            .saturating_add(m_query)
            .saturating_add(m_cache);
        if sum > memory_limit {
            return Err(ConfigError::Message(format!(
                "derived memory partitions ({sum}) exceed memory_limit ({memory_limit})"
            )));
        }

        let wal_disk = local_disk_space * 25 / 100;
        let exact_disk = local_disk_space * 25 / 100;
        let spill_disk = local_disk_space * 20 / 100;
        let cache_disk = local_disk_space * 20 / 100;
        let temp_disk = local_disk_space
            .saturating_sub(wal_disk)
            .saturating_sub(exact_disk)
            .saturating_sub(spill_disk)
            .saturating_sub(cache_disk);

        Ok(Self {
            memory_limit,
            m_maint,
            m_write,
            w_wait,
            m_query,
            m_cache,
            local_disk_space,
            wal_disk,
            exact_disk,
            spill_disk,
            cache_disk,
            temp_disk,
        })
    }
}

/// Detect 75% of available cgroup/host physical RAM, falling back to 4 GiB.
pub fn detect_available_memory_bytes() -> u64 {
    let raw = detect_host_or_cgroup_memory().unwrap_or(DEFAULT_FALLBACK_MEMORY_BYTES * 4 / 3);
    (raw / 4 * 3).max(MIN_MEMORY_LIMIT_BYTES)
}

fn detect_host_or_cgroup_memory() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let mut best: Option<u64> = None;
        let mut record = |val: u64| {
            if val >= MIN_MEMORY_LIMIT_BYTES && val < (1u64 << 60) {
                best = Some(best.map_or(val, |prev| prev.min(val)));
            }
        };
        if let Ok(text) = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
            && let Ok(bytes) = text.trim().parse::<u64>()
        {
            record(bytes);
        }
        if let Ok(text) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
            && let Ok(bytes) = text.trim().parse::<u64>()
        {
            record(bytes);
        }
        if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:")
                    && let Some(kb) = rest.split_whitespace().next()
                    && let Ok(kb) = kb.parse::<u64>()
                {
                    record(kb.saturating_mul(1024));
                    break;
                }
            }
        }
        return best;
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(output) = std::process::Command::new("sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            && output.status.success()
            && let Ok(text) = std::str::from_utf8(&output.stdout)
            && let Ok(bytes) = text.trim().parse::<u64>()
            && bytes >= MIN_MEMORY_LIMIT_BYTES
        {
            return Some(bytes);
        }
        None
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// Apply `resources.memory_limit` and `resources.local_disk_space` onto `config`,
/// preserving any explicitly overridden leaf keys in `overrides`, then verifying
/// that effective partitions remain within the configured total budgets.
pub(crate) fn apply_resources(
    config: &mut KivoConfig,
    overrides: &HashSet<String>,
) -> Result<CapacityProfile, ConfigError> {
    config.resources.validate()?;
    let memory_limit = config.resources.memory_limit;
    let disk_limit = config.resources.local_disk_space;
    if memory_limit.is_none() && disk_limit.is_none() {
        return Ok(CapacityProfile::from_effective(config));
    }

    let effective_mem = memory_limit.unwrap_or_else(detect_available_memory_bytes);
    let effective_disk = disk_limit.unwrap_or(DEFAULT_LOCAL_DISK_SPACE_BYTES);
    let budgets = ResolvedBudgets::partition(effective_mem, effective_disk)?;

    if memory_limit.is_some() {
        apply_memory_budgets(config, &budgets, overrides)?;
    }
    if disk_limit.is_some() {
        apply_disk_budgets(config, &budgets, overrides)?;
    }
    config.resources.applied = true;

    Ok(CapacityProfile::from_effective(config))
}

fn apply_memory_budgets(
    config: &mut KivoConfig,
    b: &ResolvedBudgets,
    overrides: &HashSet<String>,
) -> Result<(), ConfigError> {
    let has = |key: &str| overrides.contains(key);

    // 1. M_maint: divide maintenance workspace cleanly so checkpoint + indexing +
    // compaction + GC all fit inside `write.maintenance_bytes` even at 512 MiB.
    if !has("write.maintenance_bytes") {
        config.write.maintenance_bytes = b.m_maint;
    }
    let idx_workers = config.write.index_workers.max(1) as u64;
    let cp_workers = config.checkpoint.workers.max(1) as u64;
    let comp_workers = config.compaction.workers.max(1) as u64;

    let gc_share = (b.m_maint / 4).clamp(24 << 20, 96 << 20);
    if !has("gc.scan_bytes") {
        config.gc.scan_bytes = gc_share / 2;
    }
    if !has("gc.completion_bytes") {
        config.gc.completion_bytes = gc_share / 4;
    }
    if !has("gc.request_bytes") {
        config.gc.request_bytes = gc_share / 4;
    }
    let gc_used = config
        .gc
        .scan_bytes
        .saturating_add(config.gc.completion_bytes)
        .saturating_add(config.gc.request_bytes);

    let maint_rem = config.write.maintenance_bytes.saturating_sub(gc_used);
    // Split remaining M_maint across index_workspace*(idx_workers+cp_workers),
    // checkpoint.memory_bytes*cp_workers, and compaction.memory_bytes*comp_workers.
    let total_units = (idx_workers + cp_workers)
        .saturating_mul(2)
        .saturating_add(cp_workers)
        .saturating_add(comp_workers)
        .max(1);
    let unit = maint_rem / total_units;
    if !has("write.index_workspace_bytes") {
        config.write.index_workspace_bytes = (unit * 2).clamp(16 << 20, 64 << 20);
    }
    if !has("checkpoint.memory_bytes") {
        config.checkpoint.memory_bytes = unit.clamp(8 << 20, 256 << 20);
    }
    if !has("checkpoint.max_manifest_bytes") {
        config.checkpoint.max_manifest_bytes =
            (4 << 20).min(config.checkpoint.memory_bytes as usize);
    }
    if !has("compaction.memory_bytes") {
        config.compaction.memory_bytes = unit.clamp(8 << 20, 256 << 20);
    }
    if !has("analytics_tree.workspace_bytes") {
        config.analytics_tree.workspace_bytes = (b.m_maint / 4).clamp(16 << 20, 64 << 20);
    }
    if !has("analytics_tree.global_workspace_bytes") {
        config.analytics_tree.global_workspace_bytes =
            (config.analytics_tree.workspace_bytes * 2).clamp(32 << 20, 128 << 20);
    }

    // 2. M_write: exact layers + accepted + raw retained + Q retained + batch size.
    let exact_mem = (b.m_write / 4).clamp(EXACT_MIN_MEMORY_BYTES, 512_000_000);
    if !has("exact.memory_bytes") {
        config.exact.memory_bytes = exact_mem;
    }
    let write_data = b.m_write.saturating_sub(exact_mem).max(32 << 20);
    if !has("write.retained_bytes") {
        config.write.retained_bytes = (write_data / 2).max(16 << 20);
    }
    if !has("write.index_retained_global_bytes") {
        config.write.index_retained_global_bytes = (write_data / 2).max(16 << 20);
    }
    if !has("write.index_retained_bytes") {
        config.write.index_retained_bytes = config.write.index_retained_global_bytes;
    }
    if !has("write.accepted_bytes") {
        config.write.accepted_bytes = (write_data / 2)
            .clamp(16 << 20, 256 << 20)
            .max(config.wal.max_record_bytes);
    }
    if !has("write.index_handoff_bytes") {
        config.write.index_handoff_bytes =
            config.write.index_retained_bytes.saturating_add(64 << 10);
    }
    if !has("write.index_handoff_pool_bytes") {
        config.write.index_handoff_pool_bytes = config
            .write
            .index_retained_global_bytes
            .saturating_add(config.write.index_handoff_bytes)
            .saturating_add((config.wal.max_open_logs as u64).saturating_mul(64 << 10));
    }
    if !has("checkpoint.batch_bytes") {
        config.checkpoint.batch_bytes = (b.m_write / 4).clamp(8 << 20, 64 << 20);
    }
    if !has("checkpoint.trigger_bytes") {
        config.checkpoint.trigger_bytes = config.checkpoint.batch_bytes;
    }

    // 3. W_wait: hard cap on queued write bytes under backpressure.
    if !has("write.wait_bytes_limit") {
        config.write.wait_bytes_limit = b.w_wait;
    }

    // 4. M_query: shared DataFusion pool + per-query bounds.
    if !has("query.memory_bytes") {
        config.query.memory_bytes = b.m_query;
    }
    if !has("query.max_query_memory_bytes") {
        config.query.max_query_memory_bytes = (config.query.memory_bytes / 2).max(16 << 20);
    }
    if !has("query.operator_min_bytes") {
        // Match the default 1:32 ratio (16 MiB / 512 MiB) so multi-partition
        // sorts and aggregates fit inside `max_query_memory_bytes` at 512 MiB.
        config.query.operator_min_bytes = (config.query.max_query_memory_bytes / 32)
            .clamp(1 << 20, 16 << 20)
            .min(config.query.max_query_memory_bytes);
    }

    // 5. M_cache: in-memory read cache.
    if !has("query.cache.memory_bytes") {
        config.query.cache.memory_bytes = b.m_cache;
    }

    // Verify that explicit overrides + derived partitions do not exceed memory_limit.
    let eff_maint = config.write.maintenance_bytes;
    let eff_write = config
        .write
        .retained_bytes
        .saturating_add(config.write.index_retained_global_bytes)
        .saturating_add(config.exact.memory_bytes);
    let eff_wait = config.write.wait_bytes_limit;
    let eff_query = config.query.memory_bytes;
    let eff_cache = config.query.cache.memory_bytes;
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
    Ok(())
}

fn apply_disk_budgets(
    config: &mut KivoConfig,
    b: &ResolvedBudgets,
    overrides: &HashSet<String>,
) -> Result<(), ConfigError> {
    let has = |key: &str| overrides.contains(key);

    if !has("wal.max_disk_bytes") {
        config.wal.max_disk_bytes = b.wal_disk;
    }
    let wal_headroom = (8 << 20) + config.wal.max_group_bytes;
    if !has("wal.segment_bytes")
        && config.wal.segment_bytes.saturating_add(wal_headroom) > config.wal.max_disk_bytes
    {
        config.wal.segment_bytes = config
            .wal
            .max_disk_bytes
            .saturating_sub(wal_headroom)
            .max(config.wal.max_group_bytes + 2 * 65536 + 32768);
    }
    if !has("exact.local_bytes") {
        config.exact.local_bytes = b.exact_disk;
    }
    if !has("query.spill.max_bytes") {
        config.query.spill.max_bytes = b.spill_disk;
    }
    if !has("query.cache.disk_bytes") {
        config.query.cache.disk_bytes = b.cache_disk;
    }
    if !has("checkpoint.temp_bytes") {
        config.checkpoint.temp_bytes = (b.temp_disk * 40 / 100)
            .max(config.checkpoint.max_object_bytes as u64)
            .min(b.temp_disk);
    }
    if !has("compaction.temp_bytes") {
        config.compaction.temp_bytes = (b.temp_disk * 40 / 100).max(32 << 20);
    }
    if !has("analytics_write.temporary_bytes") {
        config.analytics_write.temporary_bytes =
            (b.temp_disk / 2).max(config.analytics_write.file_bytes);
    }

    let total = config
        .wal
        .max_disk_bytes
        .saturating_add(config.exact.local_bytes)
        .saturating_add(config.query.spill.max_bytes)
        .saturating_add(config.query.cache.disk_bytes)
        .saturating_add(config.checkpoint.temp_bytes);
    if total > b.local_disk_space {
        return Err(ConfigError::Message(format!(
            "effective local disk budgets ({total}) exceed resources.local_disk_space ({})",
            b.local_disk_space
        )));
    }
    Ok(())
}

impl CapacityProfile {
    pub fn from_effective(config: &KivoConfig) -> Self {
        let m_maint = config.write.maintenance_bytes;
        let m_write = config
            .write
            .retained_bytes
            .saturating_add(config.write.index_retained_global_bytes)
            .saturating_add(config.exact.memory_bytes);
        let w_wait = config.write.wait_bytes_limit;
        let m_query = config.query.memory_bytes;
        let m_cache = config.query.cache.memory_bytes;
        let memory_limit = config.resources.memory_limit.unwrap_or(
            m_maint
                .saturating_add(m_write)
                .saturating_add(w_wait)
                .saturating_add(m_query)
                .saturating_add(m_cache),
        );
        let local_disk_space = config.resources.local_disk_space.unwrap_or(
            config
                .wal
                .max_disk_bytes
                .saturating_add(config.exact.local_bytes)
                .saturating_add(config.query.spill.max_bytes)
                .saturating_add(config.query.cache.disk_bytes)
                .saturating_add(config.checkpoint.temp_bytes),
        );
        let max_concurrent_query_operators = m_query
            .checked_div(config.query.operator_min_bytes)
            .unwrap_or(0);
        Self {
            memory_limit,
            m_maint,
            m_write,
            w_wait,
            m_query,
            m_cache,
            checkpoint_batch_bytes: config.checkpoint.batch_bytes,
            max_concurrent_query_operators,
            local_disk_space,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn auto_detected_memory_is_at_least_minimum_floor() {
        assert!(detect_available_memory_bytes() >= MIN_MEMORY_LIMIT_BYTES);
    }

    #[test]
    fn maintenance_memory_scales_smoothly_up_to_256_mib_cap() {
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
        assert_eq!(derived[3], 256 << 20);
    }
}
