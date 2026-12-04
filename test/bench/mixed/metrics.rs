use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use hdrhistogram::Histogram;
use serde_json::{Value, json};

use crate::Result;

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
    writeln!(
        summary,
        "| Round | Query / write | Submitted | Completed | Unsent | Errors | Timeouts | p50 µs | p95 µs | p99 µs |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    )?;
    for round in report["rounds"].as_array().into_iter().flatten() {
        if let Some(operations) = round["operations"].as_object() {
            for (operation_name, stats) in operations {
                writeln!(
                    summary,
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                    round["round_id"],
                    operation_name,
                    stats["submitted"],
                    stats["completed"],
                    stats["unsent"],
                    stats["errors"],
                    stats["timeouts"],
                    stats["latency"]["p50_us"],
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
    let rounds = report["rounds"].as_array().into_iter().flatten();
    if rounds.clone().next().is_some() {
        writeln!(
            summary,
            "\n### Stage & thread CPU probe (load window deltas)\n\n| Round | Thread CPU (s) | Put prepQ / commitQ (ms/req) | Mut prep / lookup / merge (ms) | Mut relookups | Mut base files / rows | WAL append / sync (ms) | Exact wait / prep / shardUp / install (ms) | Overlay rebase (ms) |\n|---|---|---:|---:|---:|---:|---:|---:|---:|"
        )?;
        for round in rounds {
            let delta = |key: &str| -> u64 {
                let end = round["end_of_load"][key].as_u64().unwrap_or(0);
                let start = round["start"][key].as_u64().unwrap_or(0);
                end.saturating_sub(start)
            };
            let thread_cpu = round["thread_cpu_seconds"]
                .as_object()
                .map(|map| {
                    map.iter()
                        .filter_map(|(group, val)| val.as_f64().map(|s| format!("{group}={s:.1}")))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_else(|| "n/a".into());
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
                "| {} | {} | {:.2} / {:.2} | {:.1} / {:.1} / {:.1} | {} | {} / {} | {:.1} / {:.1} | {:.1} / {:.1} / {:.1} / {:.1} | {:.1} |",
                round["round_id"],
                thread_cpu,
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
            "\n### Read & checkpoint breakdown probe (load window deltas)\n\n| Round | Scan files / opens / segReqs | Scan CRC (MB) | Tail chunks / stage1 / dynRows / maxPoll (ms) | Read async / blocking Q (ms) | Ckpt sort / encode / upload / freeze (ms) | PK shards / maxUp (ms) |\n|---|---:|---:|---:|---:|---:|---:|"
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
            let tail_max_ms = round["end_of_load"]["tail_poll_max_us"]
                .as_u64()
                .unwrap_or(0) as f64
                / 1000.0;
            let read_async_ms = delta("read_async_spawn_to_poll_us") as f64 / 1000.0;
            let read_blk_ms = delta("read_blocking_queue_us") as f64 / 1000.0;
            let sort_ms = delta("checkpoint_sort_winners_us") as f64 / 1000.0;
            let enc_ms = delta("checkpoint_data_encode_us") as f64 / 1000.0;
            let up_ms = delta("checkpoint_upload_files_us") as f64 / 1000.0;
            let freeze_ms = delta("checkpoint_freeze_us") as f64 / 1000.0;
            let pk_shards = delta("checkpoint_exact_shards_rewritten");
            let pk_max_ms = round["end_of_load"]["checkpoint_exact_shard_max_upload_us"]
                .as_u64()
                .unwrap_or(0) as f64
                / 1000.0;
            writeln!(
                summary,
                "| {} | {} / {} / {} | {:.1} | {} / {} / {} / {:.2} | {:.1} / {:.1} | {:.1} / {:.1} / {:.1} / {:.1} | {} / {:.1} |",
                round["round_id"],
                scan_files,
                scan_opens,
                scan_seg_reqs,
                scan_crc_mb,
                tail_chunks,
                tail_stage1,
                tail_dyn,
                tail_max_ms,
                read_async_ms,
                read_blk_ms,
                sort_ms,
                enc_ms,
                up_ms,
                freeze_ms,
                pk_shards,
                pk_max_ms,
            )?;
        }
    }
    Ok(())
}
