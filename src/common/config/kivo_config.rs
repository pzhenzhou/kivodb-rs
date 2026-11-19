use std::num::NonZeroU32;
use std::path::Path;
use std::time::Duration;

pub use config::ConfigError;
use config::{Config, Environment, File, FileFormat, Map, Source, Value, ValueKind};
use serde::{Deserialize, Serialize};
use url::Url;

/// Supported configuration schema version.
pub const FORMAT_VERSION: u32 = 1;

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
    /// Load defaults, an optional explicit TOML file, then environment overrides.
    /// An explicitly supplied missing file is an error; `None` loads without a file.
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
            check_shape(&fields, &shape, "", false)?;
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
            builder = builder.set_override(key, value)?;
        }
        let merged = builder.build()?;
        // config permits weak scalar conversions. Reject cross-type values while
        // still letting a valid environment override replace an invalid file value.
        check_shape(&merged.collect()?, &shape, "", true)?;
        let config: Self = merged.try_deserialize()?;
        ensure(
            config.environment != "prod" || explicit_wal_dir,
            "prod requires an explicit wal.dir on a persistent volume",
        )?;
        config.validate()?;
        Ok(config)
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
        self.threads.groups()?;
        self.s3.validate()?;
        self.objects.validate()?;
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
        super::MaintenanceLimits::for_config(self)?;
        ensure(
            self.write.index_workers + self.checkpoint.workers <= 128,
            "write.index_workers and checkpoint.workers exceed the shared maintenance limit",
        )
    }
}

fn ensure(valid: bool, message: &str) -> Result<(), ConfigError> {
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
            check_shape(fields, children, &format!("{path}."), check_values)?;
        } else if check_values {
            let valid = match (&expected.kind, &value.kind) {
                // Nil defaults mean optional nonnegative integers. Currently only
                // query.cache.disk_io_threads uses this rule. Adding an optional
                // field of another type requires changing this rule.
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
    Ok(())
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
        validate_duration(self.receipt_ttl, false, "catalog.receipt_ttl")?;
        validate_duration(self.drop_retention, true, "catalog.drop_retention")?;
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
    pub max_files: usize,
    /// Maximum rows per immutable zonemap shard; byte caps still apply.
    pub zonemap_shard_rows: usize,
    pub max_artifacts: usize,
    pub max_object_bytes: usize,
    pub max_manifest_bytes: usize,
    pub max_result_bytes: usize,
    /// Deprecated. Accepted for compatibility with older configurations and ignored.
    pub max_result_records: usize,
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
        }
    }
}

impl CheckpointConfig {
    /// Two decoded merge inputs, output, sorting and IPC scratch share the
    /// existing checkpoint workspace. Each run batch uses at most one eighth.
    pub(crate) fn analytics_sort_chunk_bytes(&self) -> u64 {
        self.memory_bytes.saturating_sub(32 << 10) / 8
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
                && (2..=65536).contains(&self.zonemap_shard_rows)
                && self
                    .rows_per_file
                    .checked_mul(self.max_files)
                    .is_some_and(|rows| rows >= self.max_rows),
            "checkpoint row/file limits must cover max_rows (max_rows <= 2^24, max_files <= 1024)",
        )
    }
}

/// Synchronous WAL limits and settings retained for database integration.
///
/// The WAL enforces record/group/mutation/decode limits and `max_open_logs`.
/// `segment_bytes` sets each backend target file size. WalExecutor enforces
/// buffer reservations and global physical concurrency. Disk quota and recycling
/// settings remain reserved; optional history watermarks live in BacklogConfig.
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
    /// Reserved for integration. The standalone WAL does not enforce a disk quota.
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
                        .saturating_add(8 * 1024 * 1024)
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
        }
    }
}

impl WriteConfig {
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
        validate_duration(self.group_delay, true, "write.group_delay")
    }
}

#[cfg(test)]
mod tests {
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
            disk_io_threads = 8
        "#,
        )
        .unwrap();
        let file = KivoConfig::load_with_environment(Some(&path), env(&[])).unwrap();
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
}
