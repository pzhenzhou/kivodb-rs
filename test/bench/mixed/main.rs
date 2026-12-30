//! In-process, open-loop KivoDB benchmark. See BENCHMARK.md.
mod engine;
mod metrics;
mod operation;
mod profile;
mod resources;
mod round;
mod schedule;
mod settings;
mod workload;

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::common::ScalarValue;
use kivodb::api::{
    Delete, EngineError, IndexTracker, Put, QueryRequest, Reader, RecordCursor, Visibility, Writer,
};
use kivodb::catalog::{AnalyticsSpec, CreateOptions, PhysicalLayoutSpec};
use kivodb::common::config::{AnalyticsFormatLimits, KivoConfig};
use kivodb::database::Database;
use kivodb::ddl::parse_create_table;
use kivodb::object_store::S3Store;
use kivodb::write::WriteTable;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::operation::Mutation;
use crate::round::Run;
use crate::settings::{Mode, Policy, RunKind, Settings};
use crate::workload::{Generator, SchemaPhase};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<()> {
    let Some(settings) = Settings::load()? else {
        return Ok(());
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("bench-driver")
        .enable_all()
        .build()?
        .block_on(run(settings))
}

async fn close_database(db: &Database<S3Store>, settings: &Settings) -> Result<()> {
    let closed =
        tokio::time::timeout(Duration::from_secs(settings.drain_seconds), db.close()).await??;
    if closed.unresolved_operation.is_some() {
        return Err("unresolved close".into());
    }
    Ok(())
}

async fn run(settings: Settings) -> Result<()> {
    let run_id = Uuid::new_v4().to_string();
    let report_dir = settings.output.join(&run_id);
    fs::create_dir_all(&report_dir)?;
    fs::create_dir_all(&settings.local_root)?;
    let local = tempfile::Builder::new()
        .prefix("kivodb-bench-")
        .tempdir_in(&settings.local_root)?;
    let generator = Arc::new(Generator::load(
        &settings.schema,
        &settings.workload,
        settings.seed,
        settings.effective_rows_per_event_hour(),
        settings.pk_lookup_batch,
        &settings.queries,
    )?);
    let (config, store) = engine::build(&settings, local.path(), &run_id)?;
    let intervals = File::create(report_dir.join("intervals.jsonl"))?;
    let mut report = json!({
        "schema_version": 1,
        "run_id": run_id,
        "run_kind": settings.run_kind,
        "status": "running",
        "capacity_verdict": "not_applicable",
        "settings": settings,
        "effective_rows_per_event_hour": settings.effective_rows_per_event_hour(),
        "effective_preload_batch_rows": settings.effective_preload_batch_rows(),
        "effective_total_measurement_seconds": schedule::round_plans(&settings)
            .iter()
            .map(|plan| plan.duration.as_secs())
            .sum::<u64>(),
        "schema_sha256": format!("{:x}", Sha256::digest(generator.ddl.as_bytes())),
        "workload_sha256": format!("{:x}", Sha256::digest(fs::read(&settings.workload)?)),
        "workload": generator.workload,
        "physical_columns": generator.physical_columns,
        "engine_config": config,
        "allocator": if cfg!(feature = "mimalloc") { "mimalloc" } else { "system" },
        "driver_threads": 2,
        "cpu_count": std::thread::available_parallelism()?.get(),
        "crate_version": env!("CARGO_PKG_VERSION"),
        "debug_assertions": cfg!(debug_assertions),
        "kernel_release": fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .map(|text| text.trim().to_owned()),
        "cache_state": "first read after preload and checkpoint",
        "unavailable_metrics": [
            "resident_cache_bytes",
            "shredded_path_count"
        ],
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "generator_version": 2,
        "histogram": {"unit": "us", "max": 86_400_000_000_u64, "significant_digits": 3},
        "rounds": [],
    });
    report["git_rev"] = json!(option_env!("BENCH_KIVODB_GIT_REV"));
    report["engine_config_sha256"] = json!(metrics::engine_config_sha256(
        &report["engine_config"],
        &run_id
    )?);
    report["metric_scopes"] = metrics::metric_scopes();
    if settings.run_kind == RunKind::Performance {
        let mut binary = File::open(std::env::current_exe()?)?;
        let mut hash = Sha256::new();
        std::io::copy(&mut binary, &mut hash)?;
        report["binary_sha256"] = json!(format!("{:x}", hash.finalize()));
    }
    println!("Report directory: {}", report_dir.display());
    metrics::persist(&report_dir, &report)?;
    let start = Instant::now();
    let slow_queries = metrics::SlowQueries::new(&report_dir, start)?;
    let mut profile = profile::Profile::new(&report_dir);
    let outcome = async {
        let mut db = Database::initialize(store, config.clone(), run_id.clone()).await?;
        let initialized = start.elapsed();
        let work = async {
            let mut plan = parse_create_table(&generator.ddl)?;
            if let Some(caps) = generator.workload.file_descriptor {
                let analytics = plan.spec.analytics.get_or_insert_with(|| AnalyticsSpec {
                    layout: PhysicalLayoutSpec::default(),
                    limits: AnalyticsFormatLimits::correctness_profile(),
                });
                analytics.limits.file_descriptor = caps;
            }
            let receipt = db
                .catalog()
                .create_table(
                    plan.spec,
                    CreateOptions {
                        operation_id: "bench-create".into(),
                        if_not_exists: plan.if_not_exists,
                    },
                )
                .await?;
            let table = db.writer(&receipt.identity)?;
            let initial_rows = settings.effective_initial_rows() as u64;
            let mut run = Run {
                cfg: &settings,
                generator: generator.clone(),
                table,
                db: &mut db,
                keys: schedule::Keys::new(&settings),
                intervals,
                slow_queries,
                profile: &mut profile,
                live_rows: initial_rows,
                origin: start,
                id: &run_id,
                local: local.path(),
            };
            run.sequence(config, initialized, &report_dir, &mut report)
                .await
        }
        .await;
        close_database(&db, &settings).await?;
        work
    }
    .await;
    report["status"] = json!(if outcome.is_ok() { "pass" } else { "fail" });
    if generator.workload.update_path.is_some() {
        report["probe_history"] = json!("dynamic-focus-path/1");
    }
    if report.get("checks").is_none() {
        report["checks"] = json!({
            "status": if generator.workload.checks.is_empty()
                && generator.workload.history_check.is_none()
            {
                "not_configured"
            } else {
                "incomplete"
            }
        });
    }
    if settings.run_kind == RunKind::Performance && settings.mode != Mode::ColdRead {
        report["capacity_verdict"] = json!(if outcome.is_ok() {
            "highest_tested_passed"
        } else {
            "failed"
        });
    }
    if let Err(error) = &outcome {
        report["failure"] = json!(error.to_string());
    }
    metrics::persist(&report_dir, &report)?;
    profile.finish();
    outcome
}

impl Run<'_> {
    async fn load_rows(&self, start_id: i64, count: usize, phase: SchemaPhase) -> Result<f64> {
        let settings = self.cfg;
        let generator = self.generator.clone();
        let batch_rows = settings.effective_preload_batch_rows();
        let max_in_flight = settings.write_concurrency.max(1);
        let load_start = Instant::now();
        let mut in_flight: JoinSet<Result<()>> = JoinSet::new();
        for offset in (0..count).step_by(batch_rows) {
            while in_flight.len() >= max_in_flight {
                let completed = in_flight
                    .join_next()
                    .await
                    .ok_or("preload task disappeared")?;
                completed??;
            }
            let end_offset = (offset + batch_rows).min(count);
            let ids: Vec<i64> = (offset..end_offset)
                .map(|row| start_id + row as i64)
                .collect();
            let table = self.table.clone();
            let task_generator = generator.clone();
            let deadline_seconds = settings.deadline_seconds;
            in_flight.spawn(async move {
                let batch = tokio::task::spawn_blocking(move || {
                    task_generator.batch(&ids, Mutation::Insert, phase)
                })
                .await
                .map_err(|err| format!("preload builder failed: {err}"))??;
                let submit_deadline =
                    Instant::now() + Duration::from_secs(deadline_seconds.max(30));
                let mut backoff = Duration::from_millis(10);
                let ticket = loop {
                    let remaining = submit_deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err("preload submission deadline expired".into());
                    }
                    match table
                        .submit_put(Put::with_timeout(batch.clone(), remaining))
                        .await
                    {
                        Ok(ticket) => break ticket,
                        Err(err)
                            if matches!(
                                err,
                                EngineError::Backlog { .. }
                                    | EngineError::ReservationRejected(_)
                                    | EngineError::AdmissionTimeout { .. }
                            ) && Instant::now() < submit_deadline =>
                        {
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(500));
                        }
                        Err(err) => return Err(err.into()),
                    }
                };
                ticket
                    .wait_until(Instant::now() + Duration::from_secs(deadline_seconds))
                    .await?;
                Ok(())
            });
        }
        while let Some(completed) = in_flight.join_next().await {
            completed??;
        }
        Ok(load_start.elapsed().as_secs_f64())
    }

    async fn reopen(&mut self, mut config: KivoConfig) -> Result<Value> {
        let installed = self.table.watermarks()?.checkpointed();
        let manifest = self
            .table
            .read_view()?
            .base_manifest()
            .cloned()
            .ok_or("missing preload manifest")?;
        close_database(self.db, self.cfg).await?;
        // Checkpoint upload warmed the old cache. Reuse the authority and WAL,
        // but never its disk entries, RAM cache or HTTP pools.
        config.query.cache.disk_dir = format!("read-cache-{}", self.id);
        if Path::new(&config.wal.dir)
            .join(&config.query.cache.disk_dir)
            .try_exists()?
        {
            return Err("read cache directory already exists".into());
        }
        let store = engine::store(self.cfg, &config)?;
        *self.db = Database::open(store, config, self.id.to_owned()).await?;
        self.table = self.db.writer(&installed.history)?;
        let recovered = self.table.watermarks()?;
        if self.table.identity() != &installed.history
            || self.table.read_view()?.base_manifest() != Some(&manifest)
            || recovered.checkpointed() != installed
            || recovered.indexed() != installed
            || recovered.committed() != installed
        {
            return Err("reopened table does not match the drained revision".into());
        }
        round::boundary(&self.table, self.db)
    }

    async fn sequence(
        &mut self,
        config: KivoConfig,
        initialized: Duration,
        dir: &Path,
        report: &mut Value,
    ) -> Result<()> {
        let settings = self.cfg;
        let generator = self.generator.clone();
        let initial_rows = settings.effective_initial_rows();
        let load_seconds = self
            .load_rows(0, initial_rows, SchemaPhase::Initial)
            .await?;
        let drain_start = Instant::now();
        round::drain(&self.table, Duration::from_secs(settings.drain_seconds)).await?;
        let drain_s = drain_start.elapsed().as_secs_f64();
        report["preload"] = json!({
            "round_id": 0,
            "initialize_s": initialized.as_secs_f64(),
            "ack_seconds": load_seconds,
            "generated_attributes": generator.path_sample(),
            "confirmed_rows": initial_rows,
            "confirmed_rows_per_s": initial_rows as f64 / load_seconds,
            "drain_s": drain_s,
            "end": round::boundary(&self.table, self.db)?,
        });
        if generator.workload.report_base_vortex_bytes {
            report["preload"]["base_vortex_bytes"] = json!(engine::base_vortex_bytes(&self.table)?);
        }
        if settings.mode.read_only() {
            report["post_recovery"] = self.reopen(config).await?;
            report["cache_state"] = json!("first SQL read after recovery with a fresh cache");
        }
        let plans = schedule::round_plans(settings);
        let last_round = plans.len();
        if settings.warmup_seconds > 0 && settings.read_qps > 0.0 {
            let warmup_rate = plans
                .first()
                .map(|plan| plan.read_rate)
                .filter(|&rate| rate > 0.0)
                .unwrap_or(settings.read_qps);
            let warmup = self
                .warmup(warmup_rate, Duration::from_secs(settings.warmup_seconds))
                .await?;
            report["warmup"] = warmup;
            let source = if settings.mode.read_only() {
                "recovery with a fresh cache"
            } else {
                "preload and checkpoint"
            };
            report["cache_state"] = json!(format!(
                "warmed for {}s read-only after {source}",
                settings.warmup_seconds
            ));
            metrics::persist(dir, report)?;
        }
        let has_checks =
            !generator.workload.checks.is_empty() || generator.workload.history_check.is_some();
        for plan in plans {
            report["first_failing_round"] = json!(plan.round_id);
            let mut topup_info = Value::Null;
            if let Some(target) = plan.target_rows
                && (target as u64) > self.live_rows
            {
                let delta = (target as u64 - self.live_rows) as usize;
                let from = self.keys.next;
                let phase = if plan.mixed_index.is_some_and(|index| index > 0) {
                    SchemaPhase::Evolved
                } else {
                    SchemaPhase::Initial
                };
                let ack_s = self.load_rows(from, delta, phase).await?;
                self.keys.append_preloaded(from, from + delta as i64);
                self.live_rows += delta as u64;
                let topup_drain = Instant::now();
                round::drain(&self.table, Duration::from_secs(settings.drain_seconds)).await?;
                let topup_warmup = if settings.warmup_seconds > 0 && plan.read_rate > 0.0 {
                    self.warmup(plan.read_rate, Duration::from_secs(settings.warmup_seconds))
                        .await?
                } else {
                    Value::Null
                };
                topup_info = json!({
                    "target_rows": target,
                    "added_rows": delta,
                    "ack_seconds": ack_s,
                    "drain_s": topup_drain.elapsed().as_secs_f64(),
                    "warmup": topup_warmup,
                });
            }
            let activates_paths = plan.mixed_index == Some(0);
            let already_evolved = plan.mixed_index.is_some_and(|index| index > 0);
            let diagnostics = metrics::diagnostics(&self.table, self.db)?;
            let before = self.table.maintenance_sample().compaction;
            let mut measured = self
                .round(
                    plan.round_id,
                    plan.read_rate,
                    plan.write_rate,
                    plan.duration,
                    activates_paths,
                    already_evolved,
                    plan.target_rows,
                )
                .await?;
            let after = self.table.maintenance_sample().compaction;
            measured["compaction"] = metrics::compaction(&before, &after);
            measured["diagnostics"] = json!({"before":diagnostics,"after_drain":metrics::diagnostics(&self.table,self.db)?});
            if !topup_info.is_null() {
                measured["topup"] = topup_info;
            }
            // Probes write rows. Isolated runs must finish all measured rounds first.
            let verify_now =
                activates_paths || (!settings.mode.is_mixed() && plan.round_id == last_round);
            if verify_now && has_checks {
                let probe_outcome = tokio::time::timeout(
                    Duration::from_secs(settings.drain_seconds),
                    verify(&self.table, &generator, &settings.policies),
                )
                .await;
                let probe_error = probe_outcome
                    .map_err(|err| err.to_string())
                    .and_then(|res| res.map_err(|err| err.to_string()))
                    .err();
                // Drain probe writes so the next round starts from a clean C == Q == I boundary.
                let drain_error = if probe_error.is_none() {
                    round::drain(&self.table, Duration::from_secs(settings.drain_seconds))
                        .await
                        .err()
                        .map(|err| err.to_string())
                } else {
                    None
                };
                let mut check_error = probe_error.or(drain_error);
                if check_error.is_none() && generator.workload.update_path.is_some() {
                    check_error = tokio::time::timeout(
                        Duration::from_secs(settings.drain_seconds),
                        generator.verify_installed_paths(&self.table, &settings.policies),
                    )
                    .await
                    .map_err(|err| err.to_string())
                    .and_then(|res| res.map_err(|err| err.to_string()))
                    .err();
                }
                report["checks"] = json!({
                    "round_id": plan.round_id,
                    "status": if check_error.is_none() { "pass" } else { "fail" },
                    "templates": generator.workload.checks.len(),
                    "history_check": generator.workload.history_check.is_some(),
                    "policies": settings.policies,
                    "error": check_error,
                });
                if let Some(error) = check_error {
                    measured["status"] = json!("fail");
                    measured["findings"]
                        .as_array_mut()
                        .ok_or("missing findings")?
                        .push(json!({"code": "correctness", "detail": error}));
                }
            }
            let failed = measured["status"] == "fail";
            report["rounds"]
                .as_array_mut()
                .ok_or("missing round list")?
                .push(measured);
            if failed {
                report["first_failing_round"] = json!(plan.round_id);
                return Err(format!("round {} failed; see report findings", plan.round_id).into());
            }
            report["first_failing_round"] = Value::Null;
            if settings.run_kind == RunKind::Performance
                && (plan.is_mixed || matches!(settings.mode, Mode::WarmRead | Mode::Write))
            {
                report["highest_passing_round"] = json!(plan.round_id);
            }
            metrics::persist(dir, report)?;
        }
        Ok(())
    }
}

async fn verify(table: &WriteTable, generator: &Generator, policies: &[Policy]) -> Result<()> {
    if generator.workload.checks.is_empty() && generator.workload.history_check.is_none() {
        return Ok(());
    }
    let probe_extra_id = generator.probe_extra_id();
    let initial_ids: Vec<i64> = (-9..0).chain([probe_extra_id, -11]).collect();
    table
        .put(Put {
            records: generator.batch(&initial_ids, Mutation::Insert, SchemaPhase::Evolved)?,
            timeout: None,
        })
        .await?;
    let op = if generator.workload.update_columns.is_empty()
        && generator.workload.update_path.is_none()
    {
        Mutation::Correct
    } else {
        Mutation::Update
    };
    generator
        .prepare(&[-1, -2, -3], op, SchemaPhase::Evolved)?
        .submit(table, None)
        .await?
        .wait()
        .await?;
    let last = table
        .delete(Delete {
            keys: generator.batch(&[-3], Mutation::Delete, SchemaPhase::Evolved)?,
            timeout: None,
        })
        .await?;
    let mut modes = policies.to_vec();
    modes.sort_by_key(|policy| if *policy == Policy::RealTime { 0 } else { 1 });
    if generator.workload.update_path.is_some() {
        generator
            .verify_path(table, &modes, last.commit_point())
            .await?;
    }
    for policy in modes {
        if policy != Policy::RealTime {
            table.await_indexed(last.commit_point()).await?;
        }
        for check in &generator.workload.checks {
            let mut request = QueryRequest::new(generator.sql(&check.sql));
            if policy != Policy::RealTime {
                request.visibility = Visibility::Indexed;
            }
            let mut cursor = table.query(request).await?;
            let mut actual = Vec::new();
            while let Some(batch) = cursor.next().await? {
                if batch.num_columns() != 1 {
                    return Err("probe must return one column".into());
                }
                for row in 0..batch.num_rows() {
                    actual.push(ScalarValue::try_from_array(batch.column(0), row)?.to_string());
                }
            }
            if actual != [check.expected.to_string()] {
                return Err(format!(
                    "probe {:?} expected {}, got {:?}",
                    check.sql, check.expected, actual
                )
                .into());
            }
        }
        if let Some(history_check) = &generator.workload.history_check {
            verify_history(table, generator, policy, history_check, probe_extra_id).await?;
        }
    }
    Ok(())
}

async fn verify_history(
    table: &WriteTable,
    generator: &Generator,
    policy: Policy,
    history_check: &workload::HistoryCheck,
    probe_extra_id: i64,
) -> Result<()> {
    let mut request = QueryRequest::new(generator.sql(&history_check.sql));
    if policy != Policy::RealTime {
        request.visibility = Visibility::Indexed;
    }
    let mut cursor = table.query(request).await?;
    let mut observed_ids = Vec::new();
    while let Some(batch) = cursor.next().await? {
        if batch.num_columns() < 4 {
            return Err("history_check must return event_id, duration_ms, experiment_id, and activated path".into());
        }
        for row in 0..batch.num_rows() {
            let ScalarValue::Int64(Some(event_id)) =
                ScalarValue::try_from_array(batch.column(0), row)?
            else {
                return Err("history_check event_id must be Int64".into());
            };
            observed_ids.push(event_id);
            let duration = ScalarValue::try_from_array(batch.column(1), row)?;
            let experiment = ScalarValue::try_from_array(batch.column(2), row)?;
            let activated = ScalarValue::try_from_array(batch.column(3), row)?;
            let expected_duration = if matches!(event_id, -1 | -2) {
                ScalarValue::Int64(Some(30_000))
            } else {
                ScalarValue::Int64(Some(10_000))
            };
            if duration != expected_duration {
                return Err(format!(
                    "history_check row {event_id}: expected duration {expected_duration}, got {duration}"
                )
                .into());
            }
            let expected_experiment_present = !matches!(event_id, -1 | -2);
            if experiment.is_null() == expected_experiment_present {
                return Err(format!(
                    "history_check row {event_id}: unexpected experiment_id {experiment}"
                )
                .into());
            }
            let expected_activated_present = event_id == probe_extra_id;
            if activated.is_null() == expected_activated_present {
                return Err(format!(
                    "history_check row {event_id}: unexpected activated path {activated}"
                )
                .into());
            }
        }
    }
    if observed_ids != history_check.expected_ids {
        return Err(format!(
            "history_check expected order {:?}, got {:?}",
            history_check.expected_ids, observed_ids
        )
        .into());
    }
    Ok(())
}
