//! Query-class memory and cache-miss read retries.
//!
//! The memory values are logical DataFusion accounting bounds, not process
//! RSS limits.
use std::path::{Component, Path};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::ConfigError;
use super::sections::validate_duration;

/// Query memory settings. The per-query bounds apply inside `memory_bytes`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueryConfig {
    /// Maximum number of requests waiting for planning, planning or awaiting memory.
    pub queue_limit: usize,
    pub max_sql_bytes: usize,
    pub max_parameters: usize,
    pub max_parameter_bytes: usize,
    /// Shared temporary disk space for query operators.
    pub spill: SpillConfig,
    /// One pool shared by all running queries of this database.
    pub memory_bytes: u64,
    /// Default and maximum memory of one query. A request can only lower it.
    pub max_query_memory_bytes: u64,
    /// Minimum operator memory that every admitted query reserves before planning.
    pub operator_min_bytes: u64,
    pub read_retry: ReadRetryConfig,
    /// Instance cache capacity and local disk I/O bounds.
    pub cache: CacheConfig,
}

/// Shared query spill capacity and its parent directory under `wal.dir`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SpillConfig {
    /// Relative directory. KivoDB owns only its `kivodb-spill` child.
    pub dir: String,
    /// Maximum combined bytes of all active spill files in this database.
    pub max_bytes: u64,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            dir: "query-spill".into(),
            max_bytes: 8_589_934_592,
        }
    }
}

impl SpillConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.max_bytes == 0
            || self.dir.is_empty()
            || Path::new(&self.dir)
                .components()
                .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(ConfigError::Message("query.spill requires positive max_bytes and a relative dir without parent components".into()));
        }
        Ok(())
    }
}

/// Fixed capacities of the instance read cache. Cache data is disposable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Byte-weighted memory capacity, separate from query reservations.
    pub memory_bytes: u64,
    /// Fixed share of memory_bytes for SQL plan templates. Zero disables them.
    pub plan_memory_bytes: Option<u64>,
    /// Maximum local disk cache capacity in bytes.
    pub disk_bytes: u64,
    /// Relative directory under the database's local WAL directory.
    pub disk_dir: String,
    /// Read-runtime blocking threads. Omission uses its async worker count.
    pub disk_io_threads: Option<usize>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            memory_bytes: 268_435_456,
            plan_memory_bytes: None,
            disk_bytes: 8_589_934_592,
            disk_dir: "query-cache".into(),
            disk_io_threads: None,
        }
    }
}

impl CacheConfig {
    /// Foyer pads each on-disk entry to 4 KiB. Bound the device using a
    /// per-page allowance for its resident index and transient recovery maps.
    pub(crate) fn disk_limits(&self) -> (usize, usize, usize) {
        const PAGE: usize = 4096;
        const INDEX_PER_PAGE: usize = 256;
        let memory = self.memory_bytes as usize;
        let buffers = (memory / 8).min(32 << 20);
        if self.disk_bytes < PAGE as u64 || buffers < 128 << 10 {
            return (0, 0, 0);
        }
        let pages = (self.disk_bytes as usize / PAGE).min(memory / 8 / INDEX_PER_PAGE);
        (pages * PAGE, pages * INDEX_PER_PAGE, buffers)
    }

    /// Effective blocking pool bound for a read runtime with `read_threads` workers.
    pub fn disk_io_threads(&self, read_threads: usize) -> usize {
        self.disk_io_threads.unwrap_or(read_threads)
    }

    pub(super) fn plan_bytes(&self) -> usize {
        match self.plan_memory_bytes {
            Some(bytes) => bytes as usize,
            None if self.memory_bytes < super::FLOOR_CACHE_BYTES => 0,
            None => (self.memory_bytes as usize / 64).clamp(512 << 10, 16 << 20),
        }
    }

    pub(super) fn validate(&self) -> Result<(), ConfigError> {
        self.validate_read_cache()?;
        if let Some(bytes) = self.plan_memory_bytes
            && (usize::try_from(bytes).is_err() || bytes > self.memory_bytes / 2)
        {
            return Err(ConfigError::Message(
                "query.cache.plan_memory_bytes must fit usize and cannot exceed half of query.cache.memory_bytes".into(),
            ));
        }

        Ok(())
    }

    pub(super) fn validate_read_cache(&self) -> Result<(), ConfigError> {
        if self.memory_bytes < super::resources::FLOOR_CACHE_BYTES {
            return Err(ConfigError::Message(format!(
                "query.cache.memory_bytes ({}) must be at least {} bytes",
                self.memory_bytes,
                super::resources::FLOOR_CACHE_BYTES
            )));
        }

        if self.memory_bytes == 0
            || usize::try_from(self.memory_bytes).is_err()
            || usize::try_from(self.disk_bytes).is_err()
            || self.disk_io_threads == Some(0)
            || self.disk_dir.is_empty()
            || Path::new(&self.disk_dir)
                .components()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(ConfigError::Message("query.cache requires positive memory and disk_io_threads, representable capacities, and a relative disk_dir without parent components".into()));
        }
        Ok(())
    }
}

/// Bounds of one cache-miss object read. Each attempt also has the
/// object client's own timeout (`objects.timeout`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadRetryConfig {
    /// Attempts of one read, including the first one.
    pub attempts: u32,
    /// Time limit of one read, including backoff.
    #[serde(with = "humantime_serde")]
    pub total: Duration,
    /// Upper bound of the first backoff. Each later bound doubles.
    #[serde(with = "humantime_serde")]
    pub backoff_base: Duration,
    #[serde(with = "humantime_serde")]
    pub backoff_max: Duration,
}

impl Default for ReadRetryConfig {
    fn default() -> Self {
        Self {
            attempts: 3,
            total: Duration::from_secs(30),
            backoff_base: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
        }
    }
}

impl ReadRetryConfig {
    /// Full jitter: a delay in `[0, min(max, base * 2^(failures - 1))]`.
    /// `entropy` is a uniform random value.
    pub(crate) fn backoff(&self, failures: u32, entropy: u64) -> Duration {
        let ceiling = self
            .backoff_base
            .saturating_mul(1 << failures.saturating_sub(1).min(20))
            .min(self.backoff_max);
        let nanos = u64::try_from(ceiling.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(entropy % nanos.saturating_add(1))
    }

    fn validate(&self) -> Result<(), ConfigError> {
        validate_duration(self.total, false, "query.read_retry.total")?;
        validate_duration(self.backoff_base, false, "query.read_retry.backoff_base")?;
        validate_duration(self.backoff_max, false, "query.read_retry.backoff_max")?;
        if !(1..=16).contains(&self.attempts) || self.backoff_base > self.backoff_max {
            return Err(ConfigError::Message(
                "query.read_retry requires 1 <= attempts <= 16 and \
                 backoff_base <= backoff_max"
                    .into(),
            ));
        }
        Ok(())
    }
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            queue_limit: 64,
            max_sql_bytes: 1 << 20,
            max_parameters: 1024,
            max_parameter_bytes: 8 << 20,
            spill: SpillConfig::default(),
            memory_bytes: 1 << 30,
            max_query_memory_bytes: 512 << 20,
            operator_min_bytes: 16 << 20,
            read_retry: ReadRetryConfig::default(),
            cache: CacheConfig::default(),
        }
    }
}

impl QueryConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.queue_limit == 0 || self.queue_limit > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(ConfigError::Message(
                "query.queue_limit exceeds semaphore bounds or is zero".into(),
            ));
        }
        if self.operator_min_bytes == 0
            || self.operator_min_bytes > self.max_query_memory_bytes
            || self.max_query_memory_bytes > self.memory_bytes
            || usize::try_from(self.memory_bytes).is_err()
        {
            return Err(ConfigError::Message(
                "query memory requires 0 < operator_min_bytes <= max_query_memory_bytes \
                 <= memory_bytes, and memory_bytes must fit usize"
                    .into(),
            ));
        }
        self.spill.validate()?;
        self.read_retry.validate()?;
        self.cache.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_and_spill_config_boundaries() {
        let config = QueryConfig::default();
        assert_eq!(config.queue_limit, 64);
        assert_eq!(config.spill.dir, "query-spill");
        assert_eq!(config.spill.max_bytes, 8 << 30);
        assert!(
            QueryConfig {
                queue_limit: 0,
                ..config.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            QueryConfig {
                spill: SpillConfig {
                    max_bytes: 0,
                    ..Default::default()
                },
                ..config.clone()
            }
            .validate()
            .is_err()
        );
        for dir in ["", "/tmp/spill", "../spill", "shared/../spill"] {
            let mut invalid = config.clone();
            invalid.spill.dir = dir.into();
            assert!(invalid.validate().is_err(), "invalid spill dir: {dir}");
        }
        for dir in [".", "shared/queries"] {
            let mut valid = config.clone();
            valid.spill.dir = dir.into();
            assert!(valid.validate().is_ok(), "relative spill dir: {dir}");
        }
    }

    #[test]
    fn rejects_bounds_outside_the_pool() {
        assert!(QueryConfig::default().validate().is_ok());
        for config in [
            QueryConfig {
                operator_min_bytes: 0,
                ..Default::default()
            },
            QueryConfig {
                max_query_memory_bytes: (1 << 30) + 1,
                ..Default::default()
            },
            QueryConfig {
                operator_min_bytes: (512 << 20) + 1,
                ..Default::default()
            },
        ] {
            assert!(config.validate().is_err(), "{config:?}");
        }
        let retry = ReadRetryConfig {
            backoff_base: Duration::from_secs(6),
            ..Default::default()
        };
        assert!(retry.validate().is_err());
    }

    #[test]
    fn backoff_is_full_jitter_under_a_doubling_ceiling() {
        let retry = ReadRetryConfig::default();
        assert_eq!(retry.backoff(1, 0), Duration::ZERO);
        assert_eq!(retry.backoff(1, 100_000_000), Duration::from_millis(100));
        assert_eq!(retry.backoff(2, 200_000_000), Duration::from_millis(200));
        assert!(retry.backoff(30, u64::MAX) <= retry.backoff_max);
    }
}

#[cfg(test)]
#[test]
fn disk_staging_uses_no_capacity_without_disk() {
    for total in [4096, 1 << 20, 64 << 20, 2_576_980_379] {
        let mut config = CacheConfig {
            memory_bytes: total,
            ..CacheConfig::default()
        };
        let (disk, index, buffers) = config.disk_limits();
        assert!(index + buffers <= total as usize / 4);
        assert!(disk <= config.disk_bytes as usize);
        config.disk_bytes = 0;
        assert_eq!(config.disk_limits(), (0, 0, 0));
    }
}
