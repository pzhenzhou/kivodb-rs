//! Leaf configuration sections and shared validation helpers.
use std::num::NonZeroU32;
use std::time::Duration;

use config::ConfigError;
use serde::{Deserialize, Serialize};
use url::Url;

/// Supported configuration schema version.
pub const FORMAT_VERSION: u32 = 1;

pub(super) fn ensure(valid: bool, message: &str) -> Result<(), ConfigError> {
    if valid {
        Ok(())
    } else {
        Err(ConfigError::Message(message.into()))
    }
}

pub(super) fn validate_duration(
    value: Duration,
    allow_zero: bool,
    field: &str,
) -> Result<(), ConfigError> {
    ensure(
        (allow_zero || !value.is_zero()) && value.as_nanos() <= i64::MAX as u128,
        &format!(
            "{field} must be {} and fit signed 64-bit nanoseconds",
            if allow_zero {
                "nonnegative"
            } else {
                "positive"
            }
        ),
    )
}

/// Object namespace and connection settings without SDK types or credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub endpoint: String,
    pub force_path_style: bool,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            prefix: "kivodb/".into(),
            region: String::new(),
            endpoint: String::new(),
            force_path_style: false,
        }
    }
}

impl S3Config {
    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(!self.bucket.trim().is_empty(), "s3.bucket is required")?;
        for (name, value) in [
            ("bucket", &self.bucket),
            ("prefix", &self.prefix),
            ("region", &self.region),
            ("endpoint", &self.endpoint),
        ] {
            ensure(
                value.trim() == value && !value.contains('\0'),
                &format!("s3.{name} must not contain NUL or surrounding whitespace"),
            )?;
        }
        ensure(
            !self.prefix.starts_with('/')
                && !self.prefix.split('/').any(|p| matches!(p, "." | "..")),
            "s3.prefix must be relative without dot segments",
        )?;
        if !self.endpoint.is_empty() {
            let valid = Url::parse(&self.endpoint).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && !self.endpoint.contains('@')
                    && !self.endpoint.chars().any(char::is_control)
            });
            ensure(
                valid,
                "s3.endpoint must be an HTTP(S) URL without credentials, query, or fragment",
            )?;
        }
        Ok(())
    }
}

/// Catalog I/O limits, receipt retention, and startup recovery concurrency.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CatalogConfig {
    #[serde(with = "humantime_serde")]
    pub io_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub operation_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub receipt_ttl: Duration,
    #[serde(with = "humantime_serde")]
    pub drop_retention: Duration,
    pub max_snapshot_bytes: u64,
    pub restore_concurrency: usize,
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self {
            io_timeout: Duration::from_secs(5),
            operation_timeout: Duration::from_secs(30),
            receipt_ttl: Duration::from_secs(24 * 3600),
            drop_retention: Duration::from_secs(24 * 3600),
            max_snapshot_bytes: 16 << 20,
            restore_concurrency: 4,
        }
    }
}

impl CatalogConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_duration(self.io_timeout, false, "catalog.io_timeout")?;
        validate_duration(self.operation_timeout, false, "catalog.operation_timeout")?;
        for (duration, allow_zero, field) in [
            (self.receipt_ttl, false, "catalog.receipt_ttl"),
            (self.drop_retention, true, "catalog.drop_retention"),
        ] {
            validate_duration(duration, allow_zero, field)?;
            ensure(
                duration.is_zero() || duration >= Duration::from_millis(1),
                &format!("{field} must be at least 1 ms when positive"),
            )?;
        }
        ensure(
            (1..=64 << 20).contains(&self.max_snapshot_bytes),
            "catalog.max_snapshot_bytes must be in 1..=64 MiB",
        )?;
        ensure(
            (1..=128).contains(&self.restore_concurrency),
            "catalog.restore_concurrency must be in 1..=128",
        )
    }
}

/// Checkpoint triggers and build budgets. Trigger values are soft thresholds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CheckpointConfig {
    pub publish: bool,
    pub base_bloom: bool,
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
    pub trigger_bytes: u64,
    /// Minimum delay between completed retry rounds; no execution slot is held.
    #[serde(with = "humantime_serde")]
    pub retry_interval: Duration,
    /// Maximum attempts in one round, not a lifetime failure limit.
    pub retry_attempts: usize,
    #[serde(with = "humantime_serde")]
    pub retry_round_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub retry_backoff_max: Duration,
    pub workers: usize,
    pub directory: String,
    pub memory_bytes: u64,
    /// Accepted for configuration compatibility; the removed resident path used it.
    /// Analytics checkpoint accounting does not use this value.
    pub resident_bytes: u64,
    pub temp_bytes: u64,
    pub max_rows: usize,
    pub rows_per_file: usize,
    /// Maximum files in one checkpoint statistics read.
    pub max_files: usize,
    /// Maximum rows per immutable zonemap shard; byte caps still apply.
    pub zonemap_shard_rows: usize,
    pub max_artifacts: usize,
    pub max_object_bytes: usize,
    pub max_manifest_bytes: usize,
    pub max_result_bytes: usize,
    /// Deprecated. Accepted for compatibility with older configurations and ignored.
    pub max_result_records: usize,
    /// Maximum uncheckpointed raw bytes accumulated per incremental checkpoint round.
    pub batch_bytes: u64,
    /// Maximum uncheckpointed mutations accumulated per incremental checkpoint round.
    pub batch_rows: u64,
    /// Maximum retained zero-copy checkpoint anchors in `IndexState`.
    pub max_anchors: usize,
    /// Bounded concurrent artifact uploads during checkpoint freeze.
    pub upload_concurrency: usize,
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self {
            publish: true,
            base_bloom: false,
            interval: Duration::from_secs(60),
            trigger_bytes: 64 << 20,
            retry_interval: Duration::from_secs(1),
            retry_attempts: 3,
            retry_round_timeout: Duration::from_secs(30),
            retry_backoff_max: Duration::from_secs(30),
            workers: 1,
            directory: "./data/checkpoints".into(),
            memory_bytes: 16 << 20,
            resident_bytes: 64 << 20,
            temp_bytes: 32 << 20,
            max_rows: 32768,
            rows_per_file: 8192,
            max_files: 4,
            zonemap_shard_rows: 4096,
            max_artifacts: 1024,
            max_object_bytes: 8 << 20,
            max_manifest_bytes: 4 << 20,
            max_result_bytes: 8 << 20,
            max_result_records: 65_536,
            batch_bytes: 64 << 20,
            batch_rows: 131_072,
            max_anchors: 8,
            upload_concurrency: 2,
        }
    }
}

impl CheckpointConfig {
    /// Two decoded merge inputs, output, sorting and IPC scratch share the
    /// existing checkpoint workspace. Each run batch uses at most one eighth.
    pub(crate) fn analytics_sort_chunk_bytes(&self) -> u64 {
        self.memory_bytes.saturating_sub(32 << 10) / 8
    }

    /// Single-file materialization runs after external merge sort finishes,
    /// so it may use half of the checkpoint workspace while leaving the rest
    /// for sort reader buffers and file metadata.
    pub(crate) fn analytics_materialize_bytes(&self) -> u64 {
        self.memory_bytes.saturating_sub(32 << 10) / 2
    }

    /// Positive jitter preserves the configured minimum; saturating math caps cost.
    pub fn retry_delay(&self, failures: u64, entropy: u64) -> Duration {
        let exponent = failures.saturating_sub(1).min(31) as u32;
        let base = self
            .retry_interval
            .saturating_mul(1u32 << exponent)
            .min(self.retry_backoff_max);
        let jitter = base / 4 * (entropy % 101) as u32 / 100;
        base.saturating_add(jitter).min(self.retry_backoff_max)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(!self.base_bloom, "checkpoint.base_bloom is unsupported")?;
        ensure(
            self.max_artifacts > 0
                && self.max_artifacts <= 65536
                && self.max_object_bytes > 0
                && self.max_object_bytes as u64 <= self.temp_bytes
                && self.max_manifest_bytes > 0
                && self.max_manifest_bytes as u64 <= self.memory_bytes
                && self.max_result_bytes > 0
                && self.max_result_bytes <= self.max_object_bytes,
            "invalid checkpoint artifact/result limits",
        )?;
        validate_duration(self.interval, true, "checkpoint.interval")?;
        validate_duration(self.retry_interval, false, "checkpoint.retry_interval")?;
        validate_duration(
            self.retry_round_timeout,
            false,
            "checkpoint.retry_round_timeout",
        )?;
        validate_duration(
            self.retry_backoff_max,
            false,
            "checkpoint.retry_backoff_max",
        )?;
        ensure(
            self.retry_interval <= self.retry_backoff_max,
            "checkpoint retry_interval exceeds retry_backoff_max",
        )?;
        ensure(
            (1..=128).contains(&self.retry_attempts),
            "checkpoint.retry_attempts per round must be in 1..=128",
        )?;
        ensure(
            !self.interval.is_zero() || self.trigger_bytes > 0,
            "at least one checkpoint trigger must be enabled",
        )?;
        ensure(
            (1..=128).contains(&self.workers),
            "checkpoint.workers must be in 1..=128",
        )?;
        ensure(
            !self.directory.trim().is_empty() && !self.directory.contains('\0'),
            "checkpoint.directory must be nonempty without NUL",
        )?;
        ensure(
            self.memory_bytes > 0 && self.temp_bytes > 0,
            "checkpoint memory_bytes and temp_bytes must be positive",
        )?;
        ensure(
            (1..=1 << 24).contains(&self.max_rows)
                && (1..=self.max_rows).contains(&self.rows_per_file)
                && (1..=1024).contains(&self.max_files)
                && (2..=65536).contains(&self.zonemap_shard_rows),
            "invalid checkpoint row, file segment, or zonemap shard limit",
        )?;
        ensure(
            self.batch_bytes > 0
                && self.batch_rows > 0
                && (1..=64).contains(&self.max_anchors)
                && (1..=16).contains(&self.upload_concurrency),
            "invalid checkpoint batch, anchor, or upload concurrency limit",
        )
    }
}

/// Synchronous WAL limits and settings retained for database integration.
///
/// The WAL enforces record/group/mutation/decode limits and `max_open_logs`.
/// `segment_bytes` sets each backend target file size. WalExecutor enforces
/// buffer reservations and global physical concurrency. History backends share a WAL disk quota.
/// Recycling remains disabled; optional history watermarks live in BacklogConfig.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WalConfig {
    pub dir: String,
    pub segment_bytes: u64,
    pub max_record_bytes: u64,
    pub max_group_bytes: u64,
    pub max_group_records: usize,
    pub max_mutations: usize,
    /// Owned executor buffer reservations. Direct synchronous callers do not share this quota.
    pub max_buffer_bytes: u64,
    /// Per-record decode charge: envelope bytes plus eight bytes per IPC field-node element.
    /// This excludes backend physical recovery buffers and is not a process memory limit.
    pub max_decode_bytes: u64,
    /// Aggregate byte limit on raft-engine files, including rewrite files.
    pub max_disk_bytes: u64,
    /// Reserved for future disk admission and maintenance.
    pub high_watermark_percent: usize,
    /// Reserved. The standalone WAL disables backend recycling.
    pub recycle_files_per_log: usize,
    /// Maximum open history backends, including dropped histories awaiting retirement.
    /// Retired metadata does not consume this capacity. This is not an FD limit.
    pub max_open_logs: usize,
    /// Global executor physical capacity, including one reserved maintenance slot.
    pub sync_concurrency: usize,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            dir: "./data/wal".into(),
            segment_bytes: 256 << 20,
            max_record_bytes: 8 << 20,
            max_group_bytes: 16 << 20,
            max_group_records: 128,
            max_mutations: 65536,
            max_buffer_bytes: 256 << 20,
            max_decode_bytes: 64 << 20,
            max_disk_bytes: 8 << 30,
            high_watermark_percent: 80,
            recycle_files_per_log: 2,
            max_open_logs: 32,
            sync_concurrency: 4,
        }
    }
}

impl WalConfig {
    /// Reserve control writes even when data appends reach the disk limit.
    pub(crate) const CONTROL_BYTES: u64 = 8 << 20;

    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            !self.dir.is_empty() && self.dir.trim() == self.dir && !self.dir.contains('\0'),
            "wal.dir must be nonempty without NUL or surrounding whitespace",
        )?;
        ensure(
            (1024..=i32::MAX as u64).contains(&self.max_record_bytes)
                && self.max_group_bytes >= self.max_record_bytes
                && self.max_buffer_bytes >= self.max_group_bytes
                && self.max_decode_bytes >= self.max_record_bytes,
            "wal byte limits must satisfy 1024 <= record <= group <= buffer, record <= decode, record <= MaxInt32",
        )?;
        ensure(
            (1..=4095).contains(&self.max_group_records)
                && self.max_mutations > 0
                && self.max_open_logs > 0
                && self.sync_concurrency >= 2,
            "wal counts must be positive, max_group_records <= 4095, sync_concurrency >= 2",
        )?;
        // Preserve the reference configuration's control/framing and replacement reserves.
        // These constants are not a claim about a future Rust backend's physical layout.
        ensure(
            self.max_group_bytes <= i64::MAX as u64 / 2
                && self.segment_bytes <= i64::MAX as u64 / 2
                && self.segment_bytes >= self.max_group_bytes.saturating_add(2 * 65536 + 32768)
                && self.max_disk_bytes
                    >= self
                        .segment_bytes
                        .saturating_add(Self::CONTROL_BYTES)
                        .saturating_add(self.max_group_bytes),
            "wal segment/disk limits must reserve group, control records, framing, and replacement space",
        )?;
        ensure(
            (1..=99).contains(&self.high_watermark_percent),
            "wal.high_watermark_percent must be in 1..=99",
        )
    }
}

/// Instance write rate, bounded execution queues, and maintenance capacity.
/// `max_rps = 0` disables rate limiting; it does not impose a tail-memory quota.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WriteConfig {
    /// Batches per second; zero disables admission limiting. Positive values
    /// must retain a nonzero nanosecond replenishment interval.
    pub max_rps: u64,
    pub maintenance_bytes: u64,
    pub prepare_workers: usize,
    pub commit_workers: usize,
    pub wal_workers: usize,
    pub index_workers: usize,
    pub index_workspace_bytes: u64,
    /// Per-history retained nodes, including accepted work and old views.
    pub index_retained_bytes: u64,
    pub index_retained_global_bytes: u64,
    /// Independent survivor state and root reserve. Old pins retain this lease.
    pub index_handoff_bytes: u64,
    pub index_handoff_pool_bytes: u64,
    pub index_max_revisions: usize,
    pub index_max_input_bytes: u64,
    #[serde(with = "humantime_serde")]
    pub index_cpu_budget: Duration,
    pub queue_capacity: usize,
    pub pending_capacity: usize,
    pub max_group_records: usize,
    pub max_group_encoded_bytes: u64,
    pub wait_for_batch_on_idle: bool,
    pub accepted_bytes: u64,
    pub retained_bytes: u64,
    #[serde(with = "humantime_serde")]
    pub group_delay: Duration,
    /// Default timeout for async write admission waiting for memory credits.
    #[serde(with = "humantime_serde")]
    pub admission_timeout: Duration,
    /// Hard cap (`W_wait`) on total raw bytes of writes currently waiting in the credit queue.
    pub wait_bytes_limit: u64,
}

impl Default for WriteConfig {
    fn default() -> Self {
        Self {
            max_rps: 0,
            maintenance_bytes: 320 << 20,
            prepare_workers: 2,
            commit_workers: 2,
            wal_workers: 2,
            index_workers: 1,
            index_workspace_bytes: 64 << 20,
            index_retained_bytes: 1 << 30,
            index_retained_global_bytes: 2 << 30,
            index_handoff_bytes: (1 << 30) + (64 << 10),
            index_handoff_pool_bytes: (4 << 30) + (128 << 10),
            index_max_revisions: 64,
            index_max_input_bytes: 4 << 20,
            index_cpu_budget: Duration::from_millis(5),
            queue_capacity: 1024,
            pending_capacity: 128,
            max_group_records: 64,
            max_group_encoded_bytes: 16 << 20,
            wait_for_batch_on_idle: false,
            accepted_bytes: 256 << 20,
            retained_bytes: 512 << 20,
            group_delay: Duration::from_micros(200),
            admission_timeout: Duration::from_secs(10),
            wait_bytes_limit: 64 << 20,
        }
    }
}

impl WriteConfig {
    /// A complete first revision can exceed the soft input and CPU budgets.
    pub(crate) fn index_turn_full(&self, revisions: usize, bytes: u64, elapsed: Duration) -> bool {
        revisions >= self.index_max_revisions
            || bytes > self.index_max_input_bytes
            || elapsed >= self.index_cpu_budget
    }

    pub(crate) fn index_overrun(&self, bytes: u64, cpu: Duration) -> bool {
        bytes > self.index_max_input_bytes || cpu > self.index_cpu_budget
    }

    /// Derive the batch rate before constructing a limiter. Zero disables it.
    pub fn batch_rate(&self) -> Result<Option<NonZeroU32>, ConfigError> {
        ensure(
            self.max_rps <= 1_000_000_000,
            "write.max_rps must be zero (disabled) or in 1..=1000000000",
        )?;
        let rate = u32::try_from(self.max_rps)
            .map_err(|_| ConfigError::Message("write.max_rps does not fit u32".into()))?;
        Ok(NonZeroU32::new(rate))
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        super::validate_analytics_handoff(
            self.index_retained_bytes,
            64 << 10,
            self.index_handoff_bytes,
        )?;
        ensure(
            self.index_retained_global_bytes >= self.index_retained_bytes
                && self
                    .index_retained_global_bytes
                    .checked_add(self.index_handoff_bytes)
                    .is_some_and(|required| self.index_handoff_pool_bytes >= required),
            "index retained and handoff pools must cover one history",
        )?;
        self.batch_rate()?;
        for (name, workers) in [
            ("prepare_workers", self.prepare_workers),
            ("commit_workers", self.commit_workers),
            ("wal_workers", self.wal_workers),
            ("index_workers", self.index_workers),
        ] {
            ensure(
                (1..=128).contains(&workers),
                &format!("write.{name} must be in 1..=128"),
            )?;
        }
        ensure(
            (1..=1 << 20).contains(&self.queue_capacity)
                && (1..=1 << 20).contains(&self.pending_capacity),
            "write queue_capacity and pending_capacity must be in 1..=2^20",
        )?;
        ensure(
            self.maintenance_bytes > 0
                && self.index_workspace_bytes >= 4096
                && self.index_workspace_bytes <= self.maintenance_bytes / self.index_workers as u64,
            "write.index_workspace_bytes must be >= 4096 and fit the shared maintenance budget for every index worker",
        )?;
        ensure(
            self.max_group_records > 0
                && self.max_group_records <= 1 << 20
                && self.max_group_encoded_bytes > 0
                && self.max_group_encoded_bytes < i32::MAX as u64
                && self.accepted_bytes > 0
                && self.retained_bytes > 0,
            "invalid write group or byte limits",
        )?;
        ensure(
            self.index_max_revisions > 0
                && self.index_max_revisions <= 1 << 20
                && self.index_max_input_bytes > 0,
            "invalid index turn limits",
        )?;
        validate_duration(self.index_cpu_budget, false, "write.index_cpu_budget")?;
        validate_duration(self.group_delay, true, "write.group_delay")?;
        validate_duration(self.admission_timeout, true, "write.admission_timeout")?;
        ensure(
            self.wait_bytes_limit > 0,
            "write.wait_bytes_limit must be positive",
        )
    }
}

#[test]
fn catalog_retention_millisecond_boundary() {
    let mut accepted = Vec::new();
    for nanos in [0, 1, 1_000, 999_999, 1_000_000, 1_500_000] {
        let duration = Duration::from_nanos(nanos);
        let ttl = CatalogConfig {
            receipt_ttl: duration,
            ..Default::default()
        };
        let retention = CatalogConfig {
            drop_retention: duration,
            ..Default::default()
        };
        for (config, field, valid) in [
            (ttl, "catalog.receipt_ttl", nanos >= 1_000_000),
            (
                retention,
                "catalog.drop_retention",
                nanos == 0 || nanos >= 1_000_000,
            ),
        ] {
            match config.validate() {
                Ok(()) if !valid => accepted.push((field, nanos)),
                Err(error) => assert!(!valid && error.to_string().contains(field), "{error}"),
                Ok(()) => {}
            }
        }
    }
    assert!(accepted.is_empty(), "{accepted:?}");
}
