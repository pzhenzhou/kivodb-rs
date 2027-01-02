//! Converged resource configuration (`memory_limit`, `local_disk_space`) and
//! deterministic 5-partition startup budget derivation.
use serde::{Deserialize, Serialize};

use super::ConfigError;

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
/// Minimum resident Arrow cache capacity at database startup.
pub const FLOOR_CACHE_BYTES: u64 = 32 << 20;

/// Top-level resource limits that derive all fine-grained memory and disk budgets.
#[derive(Clone, Debug, Default, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceConfig {
    /// Total managed engine memory budget in bytes.
    /// When set, derives `M_maint`, `M_write`, `W_wait`, `M_query`, and `M_cache`.
    pub memory_limit: Option<u64>,
    /// Per-volume local disk budget across WAL, exact shards, query spill, disk cache, and temp files.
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

/// Memory partitions and disk limits derived at startup.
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
    /// Compute the deterministic 5-partition memory split and disk defaults.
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
        let original_maint = (memory_limit / 10).max(FLOOR_MAINT_BYTES);
        let rem = memory_limit - original_maint;
        // Quotient/remainder arithmetic avoids multiplying the full limit.
        let share = |n: u64| rem / 90 * n + rem % 90 * n / 90;
        let m_maint = original_maint.min(1 << 30);
        let m_write = share(30)
            .clamp(FLOOR_WRITE_BYTES, 1280 << 20)
            .min((64 << 20) + memory_limit / 9);
        let w_wait = share(5)
            .clamp(FLOOR_WAIT_BYTES, 128 << 20)
            .min((16 << 20) + memory_limit / 128);
        let m_query = share(35)
            .max(FLOOR_QUERY_BYTES)
            .min((192 << 20).max(memory_limit / 4))
            .min(3 << 30);
        let m_cache = memory_limit - m_maint - m_write - w_wait - m_query;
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

        // Component ceilings may overlap. The device ledger grants space
        // only after protecting WAL, installation and recovery.
        let wal_disk = (local_disk_space / 4).min(8 << 30);
        let temp_disk = (local_disk_space / 10).min(4 << 30);
        let exact_disk = local_disk_space;
        let spill_disk = local_disk_space;
        let cache_disk = local_disk_space / 5;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_detected_memory_is_at_least_minimum_floor() {
        assert!(detect_available_memory_bytes() >= MIN_MEMORY_LIMIT_BYTES);
    }
}

#[cfg(test)]
#[test]
fn capped_partitions_preserve_total_capacity() {
    for mib in [512, 1024, 4096, 12288, 65536] {
        let b = ResolvedBudgets::partition(mib << 20, 32 << 30).unwrap();
        assert_eq!(
            b.m_maint + b.m_write + b.w_wait + b.m_query + b.m_cache,
            mib << 20
        );
        assert!(b.m_cache >= FLOOR_CACHE_BYTES);
        if mib == 12288 {
            assert_eq!((b.m_cache, b.m_query), (6800 << 20, 3072 << 20));
        }
        if mib == 65536 {
            assert_eq!(b.m_cache, 60032 << 20);
        }
    }
}

#[cfg(test)]
mod startup_tests {
    //! Startup floor and residual ownership through the configuration loader.
    use crate::common::config::{ConfigError, KivoConfig};

    fn load(values: &[(&str, String)]) -> Result<KivoConfig, ConfigError> {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("resources.toml");
        let mut settings = String::from("s3.bucket = \"test\"\n");
        for (name, value) in values {
            let name = name
                .strip_prefix("KIVODB_")
                .unwrap()
                .to_lowercase()
                .replace("__", ".");
            settings.push_str(&format!("{name} = {value}\n"));
        }
        std::fs::write(&path, settings).unwrap();
        KivoConfig::load(Some(&path))
    }

    #[test]
    fn plan_cache_budget_is_part_of_the_resolved_cache_partition() {
        let mut cfg = KivoConfig::default();
        assert_eq!(cfg.query.cache.plan_memory_bytes, None);
        assert_eq!(cfg.cache_limits().plan_bytes, 4 << 20);
        cfg.resources.memory_limit = Some(12 << 30);
        let profile = cfg.resolve_resources().unwrap();
        assert_eq!(profile.m_cache, 6800 << 20);
        for (memory, derived) in [
            (profile.m_cache, 16 << 20),
            (32 << 20, 512 << 10),
            (8192, 0),
            (512, 0),
        ] {
            cfg.query.cache.memory_bytes = memory;
            for explicit in [None, Some(0), Some(memory / 2)] {
                cfg.query.cache.plan_memory_bytes = explicit;
                let limits = cfg.cache_limits();
                assert_eq!(limits.plan_bytes, explicit.unwrap_or(derived) as usize);
                let (_, index, staging) = cfg.query.cache.disk_limits();
                let reserved = index + staging + limits.plan_bytes;
                let total = reserved + limits.capacity;
                assert!(total <= memory as usize);
                if limits.disk_bytes == 0 && reserved <= memory as usize {
                    assert_eq!(total, memory as usize);
                }
            }
        }
        cfg.query.cache.memory_bytes = 32 << 20;
        cfg.query.cache.plan_memory_bytes = Some((16 << 20) + 1);
        assert!(
            cfg.query
                .cache
                .validate()
                .unwrap_err()
                .to_string()
                .contains("query.cache.plan_memory_bytes")
        );
    }

    #[test]
    fn explicit_plan_budget_uses_the_final_managed_partition() {
        let mut cfg = KivoConfig::default();
        cfg.resources.memory_limit = Some(12 << 30);
        cfg.query.cache.plan_memory_bytes = Some(256 << 20);
        cfg.resolve_resources().unwrap();
        assert_eq!(cfg.cache_limits().plan_bytes, 256 << 20);
    }

    #[test]
    fn cache_floor_is_not_rounded_up_in_any_profile() {
        for bytes in [0, 1, (32 << 20) - 1, 32 << 20] {
            for disk in [0, 1 << 30] {
                for managed in [false, true] {
                    let mut settings = vec![
                        ("KIVODB_QUERY__CACHE__MEMORY_BYTES", bytes.to_string()),
                        ("KIVODB_QUERY__CACHE__DISK_BYTES", disk.to_string()),
                    ];
                    if managed {
                        settings
                            .push(("KIVODB_RESOURCES__MEMORY_LIMIT", (512u64 << 20).to_string()));
                    }
                    let result = load(&settings);
                    if bytes == 32 << 20 {
                        assert_eq!(result.unwrap().query.cache.memory_bytes, bytes);
                    } else {
                        let message = result.unwrap_err().to_string();
                        assert!(message.contains("query.cache.memory_bytes"), "{message}");
                        assert!(
                            message.contains(&bytes.to_string()) && message.contains("33554432"),
                            "{message}"
                        );
                    }
                    let mut config = KivoConfig::default();
                    config.s3.bucket = "test".into();
                    config.query.cache.memory_bytes = bytes;
                    config.query.cache.disk_bytes = disk;
                    assert_eq!(config.query.validate().is_ok(), bytes == 32 << 20);
                    assert_eq!(config.validate().is_ok(), bytes == 32 << 20);
                }
            }
        }
    }

    #[test]
    fn effective_cache_is_the_remainder_after_leaf_overrides() {
        for (mib, query, cache) in [
            (512, 156587349, 98333129),
            (1024, 256 << 20, 459509305),
            (4096, 1024 << 20, 2197069644),
            (12288, 3072 << 20, 6800 << 20),
            (65536, 3072 << 20, 60032 << 20),
        ] {
            let cfg = load(&[(
                "KIVODB_RESOURCES__MEMORY_LIMIT",
                (mib * 1048576u64).to_string(),
            )])
            .unwrap();
            assert_eq!(cfg.query.memory_bytes, query, "{mib}");
            assert_eq!(
                cfg.query.max_query_memory_bytes,
                (query / 2).max(16 << 20),
                "{mib}"
            );
            assert_eq!(cfg.query.cache.memory_bytes, cache, "{mib}");
            let p = cfg.capacity_profile();
            assert_eq!(
                p.m_maint + p.m_write + p.w_wait + p.m_query + p.m_cache,
                p.memory_limit
            );
        }
        let settings = [
            ("KIVODB_RESOURCES__MEMORY_LIMIT", (12u64 << 30).to_string()),
            ("KIVODB_QUERY__MEMORY_BYTES", (4u64 << 30).to_string()),
        ];
        let config = load(&settings).unwrap();
        assert_eq!(config.query.cache.memory_bytes, 5776 << 20);
        assert!(
            load(&[
                ("KIVODB_RESOURCES__MEMORY_LIMIT", (12u64 << 30).to_string()),
                ("KIVODB_QUERY__MEMORY_BYTES", (10000u64 << 20).to_string())
            ])
            .is_err()
        );
    }

    #[test]
    fn managed_direct_invalid_cache_is_not_replaced_by_derivation() {
        for bytes in [0, 1, (32 << 20) - 1] {
            let mut cfg = KivoConfig::default();
            cfg.resources.memory_limit = Some(512 << 20);
            cfg.query.cache.memory_bytes = bytes;
            let error = cfg.resolve_resources().unwrap_err().to_string();
            assert!(error.contains("query.cache.memory_bytes"), "{error}");
        }
    }
}

#[test]
fn media_capacity_exact_can_use_idle_space() {
    let budgets = ResolvedBudgets::partition(512 << 20, 2 << 30).unwrap();
    assert!(budgets.exact_disk > budgets.local_disk_space / 4);
    let mut config = super::KivoConfig::default();
    config.resources.memory_limit = Some(512 << 20);
    config.resources.local_disk_space = Some(2 << 30);
    config.resolve_resources().unwrap();
    assert_eq!(budgets.exact_disk, config.exact.local_bytes);
    assert_eq!(config.exact.local_bytes, 2 << 30);
}
