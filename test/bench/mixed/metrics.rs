use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use kivodb::api::IndexTracker;
use kivodb::write::CompactionSample;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::Result;
use crate::operation::Completion;

#[test]
fn compaction_report_separates_pause_high_water_from_deltas() {
    let mut before = CompactionSample::default();
    before.lifecycle.index_pause_max_us = 50;
    before.lifecycle.index_pause_total_us = 70;
    before.lifecycle.encoder_yields = 2;
    before.lifecycle.io_budget = 5;
    let mut after = before.clone();
    after.lifecycle.index_pause_total_us += 10;
    after.lifecycle.publications += 1;
    after.lifecycle.encoder_yields += 1;
    after.lifecycle.io_budget += 3;
    after.lifecycle.admission_io_budget += 2;
    after.lifecycle.workspace_budget += 4;
    let report = compaction(&before, &after);
    assert_eq!(report["through_drain"]["publications"], 1);
    assert_eq!(report["through_drain"]["index_pause_total_us"], 10);
    assert_eq!(report["through_drain"]["encoder_yields"], 1);
    assert_eq!(report["through_drain"]["io_budget"], 3);
    assert_eq!(report["through_drain"]["admission_io_budget"], 2);
    assert_eq!(report["through_drain"]["workspace_budget"], 4);
    assert_eq!(report["index_pause_lifetime_max_us"], 50);
    assert!(report["through_drain"].get("index_pause_max_us").is_none());
}

#[derive(Default)]
pub struct Distribution {
    hist: Option<Histogram<u64>>,
    overflow: u64,
}

impl Distribution {
    pub fn record(&mut self, duration: Duration) {
        let micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let histogram = self.hist.get_or_insert_with(|| {
            Histogram::new_with_bounds(1, 86_400_000_000, 3).expect("valid constant HDR bounds")
        });
        if micros > histogram.high() || histogram.record(micros).is_err() {
            self.overflow += 1;
        }
    }

    pub fn json(&self) -> Value {
        let quantile = |percentile| {
            self.hist
                .as_ref()
                .map(|histogram| histogram.value_at_quantile(percentile))
        };
        json!({
            "samples": self.hist.as_ref().map_or(0, Histogram::len),
            "counter_bytes": self
                .hist
                .as_ref()
                .map_or(0, |histogram| histogram.distinct_values() * size_of::<u64>()),
            "overflow": self.overflow,
            "p50_us": quantile(0.50),
            "p90_us": quantile(0.90),
            "p95_us": quantile(0.95),
            "p99_us": quantile(0.99),
        })
    }
}

#[derive(Default)]
pub struct Counts {
    pub planned: u64,
    pub submitted: u64,
    pub unsent: u64,
    pub finished: u64,
    pub completed_in_load: u64,
    pub lag_latency: BTreeMap<&'static str, Distribution>,
    pub errors: u64,
    pub timeouts: u64,
    pub admission_timeouts: u64,
    pub rows: u64,
    pub returned_bytes: u64,
    pub unresolved: u64,
    pub late_commits: u64,
    pub error: Option<String>,
    pub latency: Distribution,
    pub engine_latency: Distribution,
    pub preparation: Distribution,
    pub scheduling: Distribution,
    pub first: Distribution,
    pub index_wait: Distribution,
}

impl Counts {
    pub fn json(&self) -> Value {
        json!({
            "planned": self.planned,
            "submitted": self.submitted,
            "unsent": self.unsent,
            "completed": self.finished,
            "completed_in_load": self.completed_in_load,
            "latency_by_index_lag": self
                .lag_latency
                .iter()
                .map(|(bucket, dist)| (*bucket, dist.json()))
                .collect::<BTreeMap<_, _>>(),
            "errors": self.errors,
            "timeouts": self.timeouts,
            "admission_timeouts": self.admission_timeouts,
            "unresolved": self.unresolved,
            "late_commits": self.late_commits,
            "first_error": self.error,
            "rows": self.rows,
            "returned_arrow_bytes": self.returned_bytes,
            "latency": self.latency.json(),
            "engine_latency": self.engine_latency.json(),
            "preparation": self.preparation.json(),
            "scheduling": self.scheduling.json(),
            "first_batch": self.first.json(),
            "index_wait": self.index_wait.json(),
        })
    }
}

pub type Metrics = BTreeMap<String, Counts>;

pub fn snapshot(metrics: &Metrics) -> Value {
    Value::Object(
        metrics
            .iter()
            .map(|(name, counts)| (name.clone(), counts.json()))
            .collect(),
    )
}

// This hashes the resolved engine configuration. Only the generated suffix
// of the S3 namespace varies between otherwise identical benchmark runs.
pub fn engine_config_sha256(config: &Value, run_id: &str) -> Result<String> {
    let mut normalized = config.clone();
    for (parent, key) in [
        ("/wal", "dir"),
        ("/checkpoint", "directory"),
        ("/query/cache", "disk_dir"),
        ("/query/spill", "dir"),
    ] {
        if let Some(object) = normalized
            .pointer_mut(parent)
            .and_then(Value::as_object_mut)
        {
            object.remove(key);
        }
    }
    if let Some(prefix) = normalized.pointer_mut("/s3/prefix")
        && let Some(text) = prefix.as_str()
        && let Some(stem) = text.trim_end_matches('/').strip_suffix(run_id)
        && (stem.is_empty() || stem.ends_with('/'))
    {
        *prefix = json!(stem);
    }
    normalized.sort_all_objects();
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&normalized)?)
    ))
}

const BOUNDARY_MAXIMA: [&str; 3] = [
    "tail_poll_max_us",
    "checkpoint_exact_shard_max_upload_us",
    "checkpoint_exact_shard_max_bytes",
];

pub fn metric_scopes() -> Value {
    json!({
        "table_lifetime_max": {
            "boundary": BOUNDARY_MAXIMA,
            "diagnostics": ["scan_service.scan_partition_max_ns", "scan_service.scan_poll_max_ns",
                "advancing_index_pause_max_us", "priority_delta_revisions_max"],
            "compaction": ["index_pause_lifetime_max_us"]
        },
        "process_lifetime_max": ["end_lifetime_peak_rss_bytes"],
        "round_sampled_max_through_drain": ["peak_rss_bytes", "peak_disk_bytes", "max_host_cpu_percent"],
        "process_cumulative": ["scan_crc_bytes"],
        "inclusive_timers": {
            "checkpoint_sort_winners_us": ["checkpoint_cut_endpoint_us", "checkpoint_prepare_columns_us", "checkpoint_overlay_rebase_us"],
            "checkpoint_prepare_columns_us": ["checkpoint_prepare_columns_read_decode_us", "checkpoint_prepare_columns_encode_us", "checkpoint_prepare_columns_rejected_us (can overlap)"],
            "checkpoint_prepare_columns_encode_us": ["checkpoint_prepare_columns_jobs_wait_us"],
            "checkpoint_freeze_us": ["checkpoint_upload_files_us (can overlap)", "checkpoint_exact_prepare_us", "checkpoint_exact_shard_upload_us"]
        },
        "cache_delivery_bytes": ["ram", "shared", "disk", "origin"],
        "cache_crc_bytes": ["sql", "mutation", "background"],
        "s3_transport": "Cumulative per HTTP pool. GET body bytes consumed, PUT bytes attempted and acknowledged. 429 is part of 4xx. SDK retries disabled.",
        "query_read_retry_attempts": "Repeated SQL fetches including verification rereads, counted independently of HTTP dispatch."
    })
}

// Timers publish on drop. A child can finish in one sample and its parent
// in the next. Only subtract the two direct children, never overlay rebase.
pub fn checkpoint_sort_other_us(start: &Value, end: &Value) -> Option<u64> {
    let delta = |key: &str| end[key].as_u64()?.checked_sub(start[key].as_u64()?);
    delta("checkpoint_sort_winners_us")?
        .checked_sub(delta("checkpoint_cut_endpoint_us")?)?
        .checked_sub(delta("checkpoint_prepare_columns_us")?)
}

// Merge one distribution at a time after drain. Policy buckets remain the
// sole source of verdicts, and each distribution has its own sample count.
pub fn query_aggregates(metrics: &Metrics) -> Result<Value> {
    let mut groups = BTreeMap::<&str, Vec<&Counts>>::new();
    for (name, counts) in metrics {
        if let Some((id, _)) = name
            .strip_prefix("query/")
            .and_then(|op| op.rsplit_once('/'))
        {
            groups.entry(id).or_default().push(counts);
        }
    }
    let mut queries = serde_json::Map::new();
    for (id, buckets) in groups {
        let merge = |select: fn(&Counts) -> &Distribution| -> Result<Value> {
            let mut merged = Distribution::default();
            for source in buckets.iter().map(|bucket| select(bucket)) {
                merged.overflow += source.overflow;
                if let Some(hist) = &source.hist {
                    if let Some(dest) = &mut merged.hist {
                        dest.add(hist)?;
                    } else {
                        merged.hist = Some(hist.clone());
                    }
                }
            }
            Ok(merged.json())
        };
        queries.insert(
            id.to_owned(),
            json!({
                "completed": buckets.iter().map(|b| b.finished).sum::<u64>(),
                "completed_in_load": buckets.iter().map(|b| b.completed_in_load).sum::<u64>(),
                "latency": merge(|b| &b.latency)?,
                "engine_latency": merge(|b| &b.engine_latency)?,
                "scheduling": merge(|b| &b.scheduling)?,
                "first_batch": merge(|b| &b.first)?,
                "index_wait": merge(|b| &b.index_wait)?,
            }),
        );
    }
    Ok(Value::Object(queries))
}

fn group_seconds(value: &Value) -> String {
    value
        .as_object()
        .map(|map| {
            map.iter()
                .filter_map(|(group, v)| v.as_f64().map(|seconds| format!("{group}={seconds:.1}")))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_else(|| "n/a".into())
}

/// The caller samples outside the locked load window and before correctness probes.
pub fn compaction(before: &CompactionSample, after: &CompactionSample) -> Value {
    fn counters(sample: &CompactionSample) -> BTreeMap<String, u64> {
        let c = &sample.lifecycle;
        let mut totals = BTreeMap::from([
            ("checks".to_owned(), sample.checks),
            ("selected".to_owned(), c.selected),
            ("selected_overlap".to_owned(), c.selected_by_reason[0]),
            ("selected_dead_rows".to_owned(), c.selected_by_reason[1]),
            ("selected_small_files".to_owned(), c.selected_by_reason[2]),
            (
                "ordinal_builds_completed".to_owned(),
                c.ordinal_builds_completed,
            ),
            ("ordinal_encoded_bytes".to_owned(), c.ordinal_encoded_bytes),
            ("ordinal_publications".to_owned(), c.ordinal_publications),
            ("no_candidate".to_owned(), c.no_candidate),
            ("builds".to_owned(), c.builds),
            ("builds_completed".to_owned(), c.builds_completed),
            ("encoder_yields".to_owned(), c.encoder_yields),
            ("io_budget".to_owned(), c.io_budget),
            ("admission_io_budget".to_owned(), c.admission_io_budget),
            ("workspace_budget".to_owned(), c.workspace_budget),
            ("publications".to_owned(), c.publications),
            ("input_files".to_owned(), c.input_files),
            ("output_files".to_owned(), c.output_files),
            ("moved_rows".to_owned(), c.moved_rows),
            ("encoded_bytes".to_owned(), c.encoded_bytes),
            ("index_pause_count".to_owned(), c.index_pause_count),
            ("index_pause_total_us".to_owned(), c.index_pause_total_us),
        ]);
        for (cause, count) in c.selection_rejections() {
            totals.insert(format!("selection_rejections_{cause}"), count);
        }
        for (stage, reason, count) in c.terminal_rejections() {
            totals.insert(format!("terminal_rejections_{stage}_{reason}"), count);
        }
        totals
    }
    let jobs = after
        .lifecycle
        .jobs()
        .filter(|job| {
            !before.lifecycle.jobs().any(|old| {
                old.publication == job.publication
                    && old.installed == job.installed
                    && old.upload_attempt_bytes == job.upload_attempt_bytes
            })
        })
        .collect::<Vec<_>>();
    let start = counters(before);
    let end = counters(after);
    let delta: BTreeMap<_, _> = end
        .iter()
        .map(|(name, n)| {
            (
                name,
                n.saturating_sub(start.get(name).copied().unwrap_or_default()),
            )
        })
        .collect();
    json!({
        "jobs": jobs,
        "jobs_evicted": after.lifecycle.jobs_evicted()-before.lifecycle.jobs_evicted(),
        "start": start,
        "after_drain": end,
        "through_drain": delta,
        "index_pause_lifetime_max_us": after.lifecycle.index_pause_max_us,
    })
}

fn column_work(sample: &kivodb::database::CacheSample) -> Value {
    let cache = &sample.work;
    json!({
        "predicate_acquisitions": cache.predicate_acquisitions,
        "skipped_blocks": cache.skipped_blocks,
        "block_regroups": cache.block_regroups,
        "packed_scans": cache.packed_scans,
        "packed_rows": cache.packed_rows,
        "column_fills": cache.column_fills,
        "physical_column_fills": cache.physical_column_fills,
        "resolved_column_fills": cache.resolved_column_fills,
        "column_joins": cache.column_joins,
        "fill_rows": cache.fill_rows,
        "fill_us": cache.fill_us,
        "conversion_us": cache.conversion_us,
        "conversion_rows": cache.conversion_rows,
        "wait_us": cache.wait_us
    })
}

#[test]
fn cumulative_column_work_exports_conversion_by_phase() {
    let mut sample = kivodb::database::CacheSample::default();
    sample.work.fill_us = [2, 3, 4];
    sample.work.conversion_us = [5, 7, 11];
    sample.work.conversion_rows = [13, 17, 19];
    let work = column_work(&sample);
    assert_eq!(work["fill_us"], json!([2, 3, 4]));
    assert_eq!(work["conversion_us"], json!([5, 7, 11]));
    assert_eq!(work["conversion_rows"], json!([13, 17, 19]));
    assert_eq!(
        metric_scopes()["inclusive_timers"]["checkpoint_prepare_columns_encode_us"],
        json!(["checkpoint_prepare_columns_jobs_wait_us"])
    );
}

/// Cumulative counters and gauges outside the measured window. The locked
/// interval stream supplies I, Q and C at each sample.
pub fn diagnostics(
    table: &kivodb::write::WriteTable,
    db: &kivodb::database::Database<kivodb::object_store::S3Store>,
) -> Result<Value> {
    let sample = db.cache_sample();
    let cache = &sample.work;
    let read = table.read_sample();
    let checkpoint = table.checkpoint_sample();
    let progress = table.watermarks()?;
    let [base, patch, delta, shard, metadata, manifest] = checkpoint.attempts_by_class;
    if checkpoint.attempts_by_class.iter().sum::<u64>() != checkpoint.upload_attempt_bytes {
        return Err("inconsistent checkpoint upload totals".into());
    }
    Ok(json!({
        "resident_cache_bytes": cache.resident_charged_bytes,
        "decoded_charged_bytes": cache.decoded_charged_bytes,
        "column_work": column_work(&sample),
        "scan_service": {
            "cpu_turn_ns": read.cpu_turn_ns,
            "cpu_slot_wait_ns": read.cpu_slot_wait_ns,
            "scan_polls": read.scan_polls,
            "scan_service_ns": read.scan_service_ns,
            "scan_partition_max_ns": read.scan_partition_max_ns,
            "scan_poll_max_ns": read.scan_poll_max_ns,
        },
        "resident_indexed_bytes": cache.resident_indexed_bytes,
        "query_retained_bytes": cache.query_retained_bytes,
        "scan_selected_files": read.scan_selected_files,
        "scan_executed_files": read.scan_executed_files,
        "scan_tasks": read.scan_tasks,
        "scan_tail_tasks": read.scan_tail_tasks,
        "scan_footer_inits": read.scan_footer_inits,
        "scan_files": read.scan_files,
        "scan_opens": read.scan_opens,
        "scan_base_opens": read.scan_base_opens,
        "scan_patch_opens": read.scan_patch_opens,
        "stale_builds": table.index_sample().stale_builds,
        "i_minus_q": progress.committed().csn - progress.indexed().csn,
        "q_minus_c": progress.indexed().csn - progress.checkpointed().csn,
        "upload_attempt_bytes": {"base":base,"patch":patch,"pk_delta":delta,"pk_shard":shard,"metadata":metadata,"manifest":manifest},
        "queue_us": {"build":checkpoint.build_queue.as_micros(),"upload":checkpoint.upload_cpu_queue.as_micros(),"install":checkpoint.prepare_install_cpu_queue.as_micros()},
        "compaction_queue_us": checkpoint.compaction_queue.as_micros(),
        "physical_remap_us": checkpoint.physical_remap.as_micros(),
        "current_cas_us": checkpoint.current_cas.as_micros(),
        "local_switch_us": checkpoint.local_switch.as_micros(),
        "advancing_index_pause_count": checkpoint.advancing_index_pause_count,
        "advancing_index_pause_total_us": checkpoint.advancing_index_pause_total_us,
        "advancing_index_pause_max_us": checkpoint.advancing_index_pause_max_us,
        "catch_up_switch_races": checkpoint.catch_up_switch_races,
        "priority_pool_pressure_count": checkpoint.priority_pool_pressure_count,
        "priority_delta_revisions_total": checkpoint.priority_delta_revisions_total,
        "priority_delta_revisions_max": checkpoint.priority_delta_revisions_max,
        "priority_lookup_us": checkpoint.priority_lookup_us,
        "priority_rebind_us": checkpoint.priority_rebind_us,
        "priority_cpu_queue_us": checkpoint.priority_cpu_queue_us,
        "priority_release_roots_us": checkpoint.priority_release_roots_us,
        "overlay_rebase_us": checkpoint.overlay_rebase.as_micros(),
    }))
}

fn write_round_details(summary: &mut File, rounds: &[Value]) -> Result<()> {
    writeln!(
        summary,
        "\n### Query latency across policies (µs)\n\n| Round | Query | Samples | p50 | p90 | p95 | p99 | Engine p99 |\n|---|---|---:|---:|---:|---:|---:|---:|"
    )?;
    for round in rounds {
        if let Some(queries) = round["query_aggregates"].as_object() {
            for (id, stats) in queries {
                let dist = &stats["latency"];
                writeln!(
                    summary,
                    "| {} | {id} | {} | {} | {} | {} | {} | {} |",
                    round["round_id"],
                    dist["samples"],
                    dist["p50_us"],
                    dist["p90_us"],
                    dist["p95_us"],
                    dist["p99_us"],
                    stats["engine_latency"]["p99_us"]
                )?;
            }
        }
    }
    writeln!(
        summary,
        "\n### Table lifetime maxima\n\nAn unchanged high leaves the round maximum unknown.\n\n| Round | Metric | Start | Load end | After drain | New high during load | New high during drain |\n|---|---|---:|---:|---:|---|---|"
    )?;
    for round in rounds {
        for key in BOUNDARY_MAXIMA {
            let [Some(start), Some(load), Some(end)] =
                ["start", "end_of_load", "after_drain"].map(|edge| round[edge][key].as_u64())
            else {
                continue;
            };
            writeln!(
                summary,
                "| {} | {key} | {start} | {load} | {end} | {} | {} |",
                round["round_id"],
                load > start,
                end > load
            )?;
        }
    }
    writeln!(
        summary,
        "\n### S3 transport through drain\n\nGET bytes count object payload consumed. HTTP 429 is part of 4xx. SDK retries are disabled.\n\n| Round | Pool | GET / PUT / HEAD / DELETE / LIST / other | GET bytes | PUT bytes attempted / successful | 4xx / 429 / 5xx | Transport / body errors |\n|---|---|---:|---:|---:|---:|---:|"
    )?;
    for round in rounds {
        let start = &round["start"];
        let end = &round["after_drain"];
        if let Some(pools) = end["s3_transport"].as_object() {
            for (pool, sample) in pools {
                let delta = |key: &str| {
                    let before = &start["s3_transport"][pool];
                    sample[key]
                        .as_u64()
                        .zip(before[key].as_u64())
                        .and_then(|(a, b)| a.checked_sub(b))
                        .map_or_else(|| "-".to_owned(), |n| n.to_string())
                };
                writeln!(
                    summary,
                    "| {} | {pool} | {} / {} / {} / {} / {} / {} | {} | {} / {} | {} / {} / {} | {} / {} |",
                    round["round_id"],
                    delta("get"),
                    delta("put"),
                    delta("head"),
                    delta("delete"),
                    delta("list"),
                    delta("other"),
                    delta("get_body_bytes"),
                    delta("put_attempt_bytes"),
                    delta("put_success_bytes"),
                    delta("http_4xx"),
                    delta("http_429"),
                    delta("http_5xx"),
                    delta("transport_errors"),
                    delta("body_errors")
                )?;
            }
        }
    }
    for round in rounds {
        let retries = |edge: &str| round[edge]["query_read_retry_attempts"].as_u64();
        if let Some(count) = retries("after_drain")
            .zip(retries("start"))
            .and_then(|(a, b)| a.checked_sub(b))
        {
            writeln!(
                summary,
                "\nRound {} had {count} logical SQL read retries through drain.",
                round["round_id"]
            )?;
        }
    }
    Ok(())
}

pub fn persist(dir: &Path, report: &Value) -> Result<()> {
    let temp_file = dir.join("report.json.tmp");
    serde_json::to_writer_pretty(File::create(&temp_file)?, report)?;
    fs::rename(temp_file, dir.join("report.json"))?;
    let mut summary = File::create(dir.join("summary.md"))?;
    writeln!(
        summary,
        "# KivoDB benchmark\n\nRun {} · {} · **{}**\n",
        report["run_id"], report["run_kind"], report["status"]
    )?;
    writeln!(
        summary,
        "Capacity verdict: {}. Highest passing round: {}. First failing round: {}.\n",
        report["capacity_verdict"], report["highest_passing_round"], report["first_failing_round"]
    )?;
    if let Some(preload) = report.get("preload") {
        writeln!(
            summary,
            "Preload confirmed {} rows in {:.3} s. The first checkpoint took {:.3} s after acknowledgement.\n",
            preload["confirmed_rows"],
            preload["ack_seconds"].as_f64().unwrap_or_default(),
            preload["drain_s"].as_f64().unwrap_or_default()
        )?;
    }
    if let Some(warmup) = report.get("warmup") {
        writeln!(
            summary,
            "Warmup ran read-only for {:.1} s (drain {:.3} s): {} completed, {} unsent, {} timeouts.\n",
            warmup["duration_s"].as_f64().unwrap_or_default(),
            warmup["drain_s"].as_f64().unwrap_or_default(),
            warmup["completed"],
            warmup["unsent"],
            warmup["timeouts"]
        )?;
    }
    writeln!(
        summary,
        "Seed {}. Instance {}. Allocator {}. Correctness {}.\n",
        report["settings"]["seed"],
        report["settings"]["instance_type"],
        report["allocator"],
        report["checks"]["status"]
    )?;
    if let Some(failure) = report["failure"].as_str() {
        writeln!(summary, "Run failed: {failure}\n")?;
    }
    for round in report["rounds"].as_array().into_iter().flatten() {
        if let Some(c) = round["compaction"]["through_drain"].as_object() {
            writeln!(
                summary,
                "### Round {} compaction through drain\n",
                round["round_id"]
            )?;
            writeln!(summary, "| Counter | Change |\n|---|---:|")?;
            for (name, value) in c {
                writeln!(summary, "| {name} | {value} |")?;
            }
            writeln!(
                summary,
                "\nLifetime maximum physical index pause was {} µs.\n",
                round["compaction"]["index_pause_lifetime_max_us"]
            )?;
        }
    }
    writeln!(
        summary,
        "| Round | Query / write | Submitted | Completed | Unsent | Errors | Timeouts | Samples | p50 µs | p90 µs | p95 µs | p99 µs |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    )?;
    for round in report["rounds"].as_array().into_iter().flatten() {
        if let Some(operations) = round["operations"].as_object() {
            for (operation_name, stats) in operations {
                writeln!(
                    summary,
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                    round["round_id"],
                    operation_name,
                    stats["submitted"],
                    stats["completed"],
                    stats["unsent"],
                    stats["errors"],
                    stats["timeouts"],
                    stats["latency"]["samples"],
                    stats["latency"]["p50_us"],
                    stats["latency"]["p90_us"],
                    stats["latency"]["p95_us"],
                    stats["latency"]["p99_us"]
                )?;
            }
        }
    }
    writeln!(
        summary,
        "\n| Round | Rows (start→end) | Write rows/s | Queries/s | Drain ms | Observed peak RSS bytes | Peak host CPU % | Minimum available memory bytes | Verdict / evidence |\n|---|---|---:|---:|---:|---:|---:|---:|---|"
    )?;
    for round in report["rounds"].as_array().into_iter().flatten() {
        writeln!(
            summary,
            "| {} | {}→{} | {} | {} | {} | {} | {} | {} | {} {} |",
            round["round_id"],
            round["start_workload_rows"],
            round["end_workload_rows"],
            round["write_rows_per_s"],
            round["queries_per_s"],
            round["drain_ms"],
            round["peak_rss_bytes"],
            round["max_host_cpu_percent"],
            round["min_mem_available_bytes"],
            round["status"],
            round["findings"]
        )?;
    }
    if let Some(rounds) = report["rounds"].as_array() {
        write_round_details(&mut summary, rounds)?;
    }
    let rounds = report["rounds"].as_array().into_iter().flatten();
    if rounds.clone().next().is_some() {
        writeln!(
            summary,
            "\n### Stage & thread CPU probe (stage deltas during load, thread CPU through drain)\n\n| Round | Thread CPU (s) | Runnable delay by group (load s) | Put prepQ / commitQ (ms/req) | Mut prep / lookup / merge (ms) | Mut relookups | Mut base files / rows | WAL append / sync (ms) | Exact wait / prep / shardUp / install (ms) | Overlay rebase inside cut (ms) |\n|---|---|---|---:|---:|---:|---:|---:|---:|---:|"
        )?;
        for round in rounds {
            let delta = |key: &str| -> u64 {
                let end = round["end_of_load"][key].as_u64().unwrap_or(0);
                let start = round["start"][key].as_u64().unwrap_or(0);
                end.saturating_sub(start)
            };
            let put_reqs = delta("write_put_requests").max(1) as f64;
            let prep_q_ms = delta("write_put_prepare_queue_us") as f64 / 1000.0 / put_reqs;
            let commit_q_ms = delta("write_put_commit_queue_us") as f64 / 1000.0 / put_reqs;
            let mut_prep_ms = delta("write_mutation_prepare_us") as f64 / 1000.0;
            let mut_lookup_ms = delta("write_mutation_lookup_us") as f64 / 1000.0;
            let mut_merge_ms = delta("write_mutation_merge_us") as f64 / 1000.0;
            let mut_relookups = delta("write_mutation_relookups");
            let mut_base_files = delta("write_mutation_base_files");
            let mut_base_rows = delta("write_mutation_base_rows");
            let wal_append_ms = delta("write_wal_append_us") as f64 / 1000.0;
            let wal_sync_ms = delta("write_wal_sync_us") as f64 / 1000.0;
            let exact_wait_ms = delta("index_exact_work_wait_us") as f64 / 1000.0;
            let exact_prep_ms = delta("checkpoint_exact_prepare_us") as f64 / 1000.0;
            let shard_up_ms = delta("checkpoint_exact_shard_upload_us") as f64 / 1000.0;
            let exact_inst_ms = delta("checkpoint_exact_install_us") as f64 / 1000.0;
            let overlay_ms = delta("checkpoint_overlay_rebase_us") as f64 / 1000.0;
            writeln!(
                summary,
                "| {} | {} | {} | {:.2} / {:.2} | {:.1} / {:.1} / {:.1} | {} | {} / {} | {:.1} / {:.1} | {:.1} / {:.1} / {:.1} / {:.1} | {:.1} |",
                round["round_id"],
                group_seconds(&round["thread_cpu_seconds"]),
                group_seconds(&round["thread_run_delay_s"]),
                prep_q_ms,
                commit_q_ms,
                mut_prep_ms,
                mut_lookup_ms,
                mut_merge_ms,
                mut_relookups,
                mut_base_files,
                mut_base_rows,
                wal_append_ms,
                wal_sync_ms,
                exact_wait_ms,
                exact_prep_ms,
                shard_up_ms,
                exact_inst_ms,
                overlay_ms,
            )?;
        }
        writeln!(
            summary,
            "\n### Read & checkpoint breakdown (load window deltas)\n\nInclusive sort covers dispatch, cut endpoint, optional column preparation, cut construction (including overlay rebase) or winner sorting, and join. Other excludes endpoint and column preparation. A dash indicates an inconsistent timer boundary. Freeze can include upload and exact-directory work.\n\n| Round | Scan files / opens / segReqs | Process scan CRC (MiB) | Tail chunks / stage1 / dynRows | Read async / blocking Q (ms) | Inclusive sort / endpoint / columns / other (µs) | Encode / upload / freeze (ms) | PK shards |\n|---|---:|---:|---:|---:|---:|---:|---:|"
        )?;
        for round in report["rounds"].as_array().into_iter().flatten() {
            let delta = |key: &str| -> u64 {
                let end = round["end_of_load"][key].as_u64().unwrap_or(0);
                let start = round["start"][key].as_u64().unwrap_or(0);
                end.saturating_sub(start)
            };
            let scan_files = delta("scan_files");
            let scan_opens = delta("scan_opens");
            let scan_seg_reqs = delta("scan_segment_requests");
            let scan_crc_mb = delta("scan_crc_bytes") as f64 / (1024.0 * 1024.0);
            let tail_chunks = delta("tail_chunks");
            let tail_stage1 = delta("tail_stage1_survivor_rows");
            let tail_dyn = delta("tail_dynamic_extract_rows");
            let read_async_ms = delta("read_async_spawn_to_poll_us") as f64 / 1000.0;
            let read_blk_ms = delta("read_blocking_queue_us") as f64 / 1000.0;
            let other = checkpoint_sort_other_us(&round["start"], &round["end_of_load"])
                .map_or_else(|| "-".to_owned(), |us| us.to_string());
            let enc_ms = delta("checkpoint_data_encode_us") as f64 / 1000.0;
            let up_ms = delta("checkpoint_upload_files_us") as f64 / 1000.0;
            let freeze_ms = delta("checkpoint_freeze_us") as f64 / 1000.0;
            let pk_shards = delta("checkpoint_exact_shards_rewritten");
            writeln!(
                summary,
                "| {} | {} / {} / {} | {:.1} | {} / {} / {} | {:.1} / {:.1} | {} / {} / {} / {other} | {:.1} / {:.1} / {:.1} | {} |",
                round["round_id"],
                scan_files,
                scan_opens,
                scan_seg_reqs,
                scan_crc_mb,
                tail_chunks,
                tail_stage1,
                tail_dyn,
                read_async_ms,
                read_blk_ms,
                delta("checkpoint_sort_winners_us"),
                delta("checkpoint_cut_endpoint_us"),
                delta("checkpoint_prepare_columns_us"),
                enc_ms,
                up_ms,
                freeze_ms,
                pk_shards,
            )?;
        }
    }
    Ok(())
}

/// Completed driver reads. Round zero identifies warmup. Offsets use the same
/// monotonic origin as intervals.jsonl, including completions during drain.
pub struct SlowQueries {
    writer: BufWriter<File>,
    origin: Instant,
    // Reserve independent capacity so ordinary samples cannot evict slow requests.
    remaining_slow: usize,
    remaining_ordinary: usize,
    pub dropped_slow: u64,
    pub dropped_ordinary: u64,
}

impl SlowQueries {
    pub fn new(dir: &Path, origin: Instant) -> Result<Self> {
        Ok(Self {
            writer: BufWriter::new(File::create(dir.join("slow_queries.jsonl"))?),
            origin,
            remaining_slow: 4096,
            remaining_ordinary: 1024,
            dropped_slow: 0,
            dropped_ordinary: 0,
        })
    }

    pub fn record(
        &mut self,
        round: usize,
        run: &str,
        completion: &Completion,
        ordinal: u64,
    ) -> Result<()> {
        let Some(request) = &completion.output.query else {
            return Ok(());
        };
        let elapsed = completion.finished - completion.planned;
        let slow = elapsed >= Duration::from_millis(250);
        if !slow && !ordinal.is_multiple_of(20) {
            return Ok(());
        }
        let (remaining, dropped) = if slow {
            (&mut self.remaining_slow, &mut self.dropped_slow)
        } else {
            (&mut self.remaining_ordinary, &mut self.dropped_ordinary)
        };
        if *remaining == 0 {
            *dropped += 1;
            return Ok(());
        }
        *remaining -= 1;
        let offset = |at: Instant| (at - self.origin).as_micros() as u64;
        let micros = |d: Duration| d.as_micros() as u64;
        let out = &completion.output;
        let record = json!({
            "run_id": run, "round_id": round, "name": completion.name,
            "query_id": request.id, "window_hot": request.window_hot,
            "slow": slow, "planned_offset_us": offset(completion.planned),
            "submitted_offset_us": completion.submitted_at.map(offset), "finished_offset_us": offset(completion.finished),
            "latency_us": micros(elapsed), "engine_latency_us": out.engine_latency.map(micros),
            "scheduling_us": completion.submitted_at.map(|s| micros(s-completion.planned)),
            "progress_us": request.progress_us, "index_wait_us": out.index_wait.map(micros),
            "lag": out.lag, "first_batch_us": out.first.map(micros),
            "rows": out.rows, "returned_bytes": out.bytes,
            "query_open_us": request.query_open_us, "cursor_to_eof_us": request.cursor_to_eof_us,
            "first_batch_exec_us": request.first_batch_exec_us, "stream_drain_us": request.stream_drain_us,
        });
        serde_json::to_writer(&mut self.writer, &record)?;
        self.writer.write_all(b"\n")?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        Ok(self.writer.flush()?)
    }
}
