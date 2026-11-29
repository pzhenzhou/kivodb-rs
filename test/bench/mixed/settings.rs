use std::path::PathBuf;
use std::time::Duration;

use lexopt::ValueExt;
use serde::{Deserialize, Serialize};

use crate::Result;

const MAX_TOTAL_DURATION_SECS: u64 = 7 * 86_400;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    Smoke,
    Performance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    RealTime,
    Indexed,
    WaitIndexed,
}

impl Policy {
    pub fn name(self) -> &'static str {
        match self {
            Self::RealTime => "real_time",
            Self::Indexed => "indexed",
            Self::WaitIndexed => "wait_indexed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Arrival {
    Steady,
    Poisson,
    Burst,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub schema: PathBuf,
    pub workload: PathBuf,
    pub engine_config: Option<PathBuf>,
    pub output: PathBuf,
    pub local_root: PathBuf,
    pub run_kind: RunKind,
    pub seed: u64,
    pub preload_rows: usize,
    pub rows_per_event_hour: Option<u64>,
    pub preload_batch_rows: Option<usize>,
    pub batch_rows: usize,
    pub read_qps: f64,
    pub write_batches_per_sec: f64,
    pub read_concurrency: usize,
    pub write_concurrency: usize,
    pub queue_slots: usize,
    pub queue_bytes: usize,
    pub round_seconds: u64,
    #[serde(default, with = "humantime_serde")]
    pub duration: Option<Duration>,
    pub steps: Vec<f64>,
    pub read_steps: Vec<f64>,
    pub write_hot_percent: u32,
    pub read_arrival: Arrival,
    pub write_arrival: Arrival,
    pub policies: Vec<Policy>,
    pub deadline_seconds: u64,
    pub drain_seconds: u64,
    pub active_rows: usize,
    pub insert_weight: u32,
    pub correct_weight: u32,
    pub delete_weight: u32,
    pub write_p99_ms: u64,
    pub query_p99_ms: u64,
    pub rss_limit_mib: u64,
    pub local_disk_limit_mib: u64,
    pub min_completion_percent: f64,
    pub instance_type: String,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            schema: "test/bench/workloads/device.sql".into(),
            workload: "test/bench/workloads/fault.toml".into(),
            engine_config: None,
            output: "tmp/kivodb-bench".into(),
            local_root: std::env::temp_dir(),
            run_kind: RunKind::Smoke,
            seed: 47,
            preload_rows: 1024,
            rows_per_event_hour: None,
            preload_batch_rows: None,
            batch_rows: 16,
            read_qps: 12.0,
            write_batches_per_sec: 12.0,
            read_concurrency: 4,
            write_concurrency: 2,
            queue_slots: 64,
            queue_bytes: 64 * 1024 * 1024,
            round_seconds: 2,
            duration: None,
            steps: vec![1.0],
            read_steps: Vec::new(),
            write_hot_percent: 0,
            read_arrival: Arrival::Steady,
            write_arrival: Arrival::Steady,
            policies: vec![Policy::RealTime, Policy::Indexed, Policy::WaitIndexed],
            deadline_seconds: 30,
            drain_seconds: 120,
            active_rows: 8192,
            insert_weight: 95,
            correct_weight: 4,
            delete_weight: 1,
            write_p99_ms: 1000,
            query_p99_ms: 1000,
            rss_limit_mib: 4096,
            local_disk_limit_mib: 16384,
            min_completion_percent: 99.0,
            instance_type: String::new(),
        }
    }
}

impl Settings {
    pub fn effective_rows_per_event_hour(&self) -> u64 {
        self.rows_per_event_hour
            .unwrap_or_else(|| (self.preload_rows as u64 / 24).max(1))
    }

    pub fn effective_preload_batch_rows(&self) -> usize {
        self.preload_batch_rows
            .unwrap_or(self.batch_rows)
            .min(self.preload_rows)
            .max(1)
    }

    pub fn planned_round_count(&self) -> usize {
        self.steps.len() + usize::from(self.read_qps > 0.0)
    }

    pub fn load() -> Result<Option<Self>> {
        Self::load_from(lexopt::Parser::from_env())
    }

    pub fn load_from(mut parser: lexopt::Parser) -> Result<Option<Self>> {
        let mut config_file = None;
        let mut overrides = Vec::new();
        let mut target_ops = None;
        let mut read_write_ratio = None;
        while let Some(arg) = parser.next()? {
            match arg {
                lexopt::Arg::Long("bench") => {}
                lexopt::Arg::Long("help") | lexopt::Arg::Short('h') => {
                    println!(
                        "kivodb-bench [--config FILE] [--schema SQL] [--workload TOML] [--run-kind smoke|performance]\n  --read-qps N --write-batches-per-sec N | --target-ops N --read-write-ratio R:W\n  --duration 20m|1h | --round-seconds N\n  --batch-rows N --preload-batch-rows N --rows-per-event-hour N --queue-bytes N\n  --read-concurrency N --write-concurrency N --steps 1,2,4\n  --policies real_time,indexed,wait_indexed --output DIR --engine-config FILE\nSee BENCHMARK.md for profiles and configuration."
                    );
                    return Ok(None);
                }
                lexopt::Arg::Long("config") => config_file = Some(PathBuf::from(parser.value()?)),
                lexopt::Arg::Long("target-ops") => {
                    target_ops = Some(parser.value()?.parse::<f64>()?)
                }
                lexopt::Arg::Long("read-write-ratio") => {
                    read_write_ratio = Some(parser.value()?.string()?)
                }
                lexopt::Arg::Long(key) => {
                    overrides.push((key.replace('-', "_"), parser.value()?.string()?))
                }
                other => return Err(other.unexpected().into()),
            }
        }
        let cli_has_duration = overrides.iter().any(|(key, _)| key == "duration");
        let cli_has_round_seconds = overrides.iter().any(|(key, _)| key == "round_seconds");
        if cli_has_duration && cli_has_round_seconds {
            return Err("use either --duration or --round-seconds".into());
        }
        let mut builder =
            config::Config::builder().add_source(config::Config::try_from(&Self::default())?);
        if let Some(path) = config_file {
            if !cli_has_duration && !cli_has_round_seconds {
                let file_only = config::Config::builder()
                    .add_source(config::File::from(path.as_path()))
                    .build()?;
                if file_only.get_string("duration").is_ok()
                    && file_only.get::<u64>("round_seconds").is_ok()
                {
                    return Err("config cannot specify both duration and round_seconds".into());
                }
            }
            builder = builder.add_source(config::File::from(path));
        }
        if cli_has_round_seconds {
            builder = builder.set_override("duration", Option::<String>::None)?;
        }
        if target_ops.is_some() || read_write_ratio.is_some() {
            if overrides
                .iter()
                .any(|(key, _)| key == "read_qps" || key == "write_batches_per_sec")
            {
                return Err("use either independent rates or total and ratio".into());
            }
            let total = target_ops.ok_or("missing --target-ops")?;
            let ratio = read_write_ratio.ok_or("missing --read-write-ratio")?;
            let (read_part, write_part) = ratio.split_once(':').ok_or("ratio must be R:W")?;
            let read_weight = read_part.parse::<u32>()? as f64;
            let write_weight = write_part.parse::<u32>()? as f64;
            let weight_sum = read_weight + write_weight;
            builder = builder
                .set_override("read_qps", total * read_weight / weight_sum)?
                .set_override("write_batches_per_sec", total * write_weight / weight_sum)?;
        }
        for (key, value) in overrides {
            builder = if matches!(key.as_str(), "steps" | "read_steps" | "policies") {
                let items: Vec<String> = if value.is_empty() {
                    Vec::new()
                } else {
                    value.split(',').map(str::to_owned).collect()
                };
                builder.set_override(key, items)?
            } else {
                builder.set_override(key, value)?
            };
        }
        let settings: Self = builder.build()?.try_deserialize()?;
        settings.validate()?;
        Ok(Some(settings))
    }

    pub fn validate(&self) -> Result<()> {
        if self.steps.is_empty()
            || self.policies.is_empty()
            || self
                .policies
                .iter()
                .enumerate()
                .any(|(index, policy)| self.policies[..index].contains(policy))
        {
            return Err("supply steps and distinct policies".into());
        }
        if self.batch_rows == 0
            || self.batch_rows > 65536
            || self.preload_rows < self.batch_rows
            || self.active_rows < self.batch_rows
            || self.preload_rows > i64::MAX as usize
            || self.rows_per_event_hour.is_some_and(|rows| rows == 0)
            || self
                .preload_batch_rows
                .is_some_and(|rows| !(1..=65536).contains(&rows))
        {
            return Err("invalid preload, active set or batch size".into());
        }
        if [
            self.read_concurrency,
            self.write_concurrency,
            self.queue_slots,
        ]
        .iter()
        .any(|bound| !(1..=65536).contains(bound))
            || self.queue_bytes == 0
        {
            return Err("invalid concurrency or queue bound".into());
        }
        if [
            self.round_seconds,
            self.deadline_seconds,
            self.drain_seconds,
        ]
        .iter()
        .any(|seconds| !(1..=86400).contains(seconds))
        {
            return Err("invalid round or deadline duration".into());
        }
        if let Some(total) = self.duration {
            if total.is_zero() || total.subsec_nanos() != 0 {
                return Err(
                    "duration must be a positive whole number of seconds (for example 30s, 20m, 1h)"
                        .into(),
                );
            }
            let rounds = self.planned_round_count() as u64;
            if total.as_secs() < rounds || total.as_secs() > MAX_TOTAL_DURATION_SECS {
                return Err(format!(
                    "duration must be between {rounds}s (1s per round) and {MAX_TOTAL_DURATION_SECS}s"
                )
                .into());
            }
        }
        if !(self.read_qps.is_finite()
            && self.read_qps >= 0.0
            && self.read_qps <= 1e6
            && self.write_batches_per_sec.is_finite()
            && self.write_batches_per_sec >= 0.0)
            || (!self.read_steps.is_empty() && self.read_steps.len() != self.steps.len())
            || self
                .read_steps
                .iter()
                .any(|step| !step.is_finite() || *step < 0.0 || step * self.read_qps > 1e6)
            || self.write_hot_percent > 100
            || self.write_p99_ms > 86_400_000
            || self.query_p99_ms > 86_400_000
            || self.rss_limit_mib > u64::MAX / 1_048_576
            || self.local_disk_limit_mib > u64::MAX / 1_048_576
            || (self.read_qps == 0.0 && self.write_batches_per_sec == 0.0)
            || self.steps.iter().any(|step| {
                !step.is_finite() || *step < 0.0 || step * self.write_batches_per_sec > 1e6
            })
        {
            return Err("invalid offered load".into());
        }
        if u64::from(self.insert_weight)
            + u64::from(self.correct_weight)
            + u64::from(self.delete_weight)
            == 0
            || !(0.0..=100.0).contains(&self.min_completion_percent)
        {
            return Err("invalid weights or completion target".into());
        }
        if self.run_kind == RunKind::Performance
            && (self.engine_config.is_none()
                || self.instance_type.is_empty()
                || !cfg!(target_os = "linux"))
        {
            return Err("performance requires Linux EC2, instance_type and engine_config".into());
        }
        Ok(())
    }
}
