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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_detected_memory_is_at_least_minimum_floor() {
        assert!(detect_available_memory_bytes() >= MIN_MEMORY_LIMIT_BYTES);
    }
}
