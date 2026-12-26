use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use kivodb::api::IndexTracker;
use kivodb::write::CompactionSample;
use serde_json::{Value, json};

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

/// Cumulative counters and gauges outside the measured window. The locked
/// interval stream supplies I, Q and C at each sample.
pub fn diagnostics(
    table: &kivodb::write::WriteTable,
    db: &kivodb::database::Database<kivodb::object_store::S3Store>,
) -> Result<Value> {
    let cache = db.cache_sample().work;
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
        "column_work": {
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
            "wait_us": cache.wait_us
        },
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
            "\n### Stage & thread CPU probe (load window deltas)\n\n| Round | Thread CPU (s) | Runnable delay by group (load s) | Put prepQ / commitQ (ms/req) | Mut prep / lookup / merge (ms) | Mut relookups | Mut base files / rows | WAL append / sync (ms) | Exact wait / prep / shardUp / install (ms) | Overlay rebase (ms) |\n|---|---|---|---:|---:|---:|---:|---:|---:|---:|"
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
