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
        super::resources::apply_resources(&mut config, &explicit_keys)?;
        config.validate()?;
        Ok(config)
    }

    /// Derive fine-grained memory and disk budgets from `resources.memory_limit`
    /// and `resources.local_disk_space` if they have not already been applied.
    pub fn resolve_resources(&mut self) -> Result<super::CapacityProfile, ConfigError> {
        if self.resources.applied {
            return Ok(self.capacity_profile());
        }
        super::resources::apply_resources(self, &HashSet::new())
    }

    /// Compute the effective startup capacity profile for this configuration.
    pub fn capacity_profile(&self) -> super::CapacityProfile {
        super::CapacityProfile::from_effective(self)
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
}
