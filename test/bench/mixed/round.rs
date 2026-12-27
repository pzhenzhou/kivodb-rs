use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use datafusion::common::ScalarValue;
use kivodb::api::{CheckpointTracker, IndexTracker, Reader, RecordCursor};
use kivodb::database::Database;
use kivodb::object_store::S3Store;
use kivodb::write::WriteTable;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::Result;
use crate::metrics::{self, Metrics, SlowQueries, snapshot};
use crate::operation::{self, Completion, ExecutionContext, Job};
use crate::resources::{self, Sampler};
use crate::schedule::{self, Clock, Keys};
use crate::settings::{Mode, RunKind, Settings};
use crate::workload::{Generator, HOUR_US, SchemaPhase, mix};

pub struct Run<'a> {
    pub cfg: &'a Settings,
    pub generator: Arc<Generator>,
    pub table: WriteTable,
    pub db: &'a mut Database<S3Store>,
    pub keys: Keys,
    pub intervals: File,
    pub slow_queries: SlowQueries,
    pub profile: &'a mut crate::profile::Profile,
    pub origin: Instant,
    pub id: &'a str,
    pub live_rows: u64,
    pub local: &'a Path,
}

pub fn boundary(table: &WriteTable, db: &Database<S3Store>) -> Result<Value> {
    let progress = table.watermarks()?;
    let maint = table.maintenance_sample();
    let cache = db.cache_sample();
    let [sql, mutation, background] = cache.work.delivery_bytes;
    let clients = db.object_clients();
    let scan = table.read_sample();
    let checkpoint = table.checkpoint_sample();
    let index = table.index_sample();
    let write = table.write_totals();
    let dur_us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    let mut value = json!({
        "i": progress.committed().csn,
        "q": progress.indexed().csn,
        "c": progress.checkpointed().csn,
        "index_lag": maint.index_lag,
        "checkpoint_lag": maint.checkpoint_lag,
        "index_backlog_bytes": maint.index_backlog_bytes,
        "oldest_unindexed_us": maint.oldest_unindexed_age.as_micros() as u64,
        "pending_bytes": table.backlog_sample().pending_bytes,
        "uncheckpointed_bytes": maint.uncheckpointed_bytes,
        "base_files": maint.base_files,
        "compaction_active": maint.compaction_active,
        "s3_transport": {
            "read": clients.read.transport_sample(),
            "write": clients.write.transport_sample(),
            "index": clients.index.transport_sample(),
            "checkpoint": clients.checkpoint.transport_sample(),
            "maintenance": clients.maintenance.transport_sample(),
        },
        "query_read_retry_attempts": scan.query_read_retry_attempts,
        "cache_delivery_bytes": {"sql": sql, "mutation": mutation, "background": background},
        "cache_crc_bytes": cache.work.crc_bytes,
        "cache_hit_bytes": cache.hit_bytes,
        "cache_miss_bytes": cache.miss_bytes,
        "retained_view_bytes": maint.retained_view_bytes,
        "upload_attempt_bytes": checkpoint.upload_attempt_bytes,
        "data_files": checkpoint.data_files,
        "shredded_data_files": checkpoint.shredded_data_files,
        "shred_workspace_skips": checkpoint.shred_workspace_skips,
        "local_checkpoint_read_bytes": checkpoint.local_read_bytes,
        "resident_cache_bytes": null,
        "scan_files": scan.scan_files,
        "scan_bytes": scan.scan_bytes,
        "scan_opens": scan.scan_opens,
        "scan_segment_requests": scan.scan_segment_requests,
        "scan_crc_bytes": scan.scan_crc_bytes,
        "tail_chunks": scan.tail_chunks,
        "tail_stage1_survivor_rows": scan.tail_stage1_survivor_rows,
        "tail_dynamic_extract_rows": scan.tail_dynamic_extract_rows,
        "tail_dynamic_raw_extract_rows": scan.tail_dynamic_raw_extract_rows,
        "tail_dynamic_sealed_fill_rows": scan.tail_dynamic_sealed_fill_rows,
        "tail_dynamic_sealed_direct_rows": scan.tail_dynamic_sealed_direct_rows,
        "tail_dynamic_overlay_rows": scan.tail_dynamic_overlay_rows,
        "tail_dynamic_sealed_hit_rows": scan.tail_dynamic_sealed_hit_rows,
        "tail_dynamic_sealed_requested_rows": scan.tail_dynamic_sealed_requested_rows,
        "tail_poll_max_us": scan.tail_poll_max_us,
        "read_async_spawn_to_poll_us": scan.read_async_spawn_to_poll_us,
        "read_blocking_queue_us": scan.read_blocking_queue_us,
    });
    let map = value.as_object_mut().expect("boundary is a JSON object");
    for (key, counter) in [
        ("write_put_groups", write.put_groups),
        ("write_put_requests", write.put_requests),
        ("write_mutation_requests", write.mutation_requests),
        ("write_put_prepare_queue_us", write.put_prepare_queue_us),
        ("write_put_prepare_cpu_us", write.put_prepare_cpu_us),
        ("write_put_commit_queue_us", write.put_commit_queue_us),
        ("write_commit_decide_us", write.commit_decide_us),
        ("write_wal_append_us", write.wal_append_us),
        ("write_wal_sync_us", write.wal_sync_us),
        ("write_wal_sync_calls", write.wal_sync_calls),
        ("write_mutation_queue_us", write.mutation_queue_us),
        ("write_mutation_prepare_us", write.mutation_prepare_us),
        ("write_mutation_lookup_us", write.mutation_lookup_us),
        ("write_mutation_merge_us", write.mutation_merge_us),
        ("write_mutation_relookups", write.mutation_relookups),
        ("write_mutation_base_files", write.mutation_base_files),
        ("write_mutation_base_rows", write.mutation_base_rows),
        ("index_publications", index.publications),
        ("index_cpu_us", dur_us(index.cpu)),
        ("index_dispatch_us", dur_us(index.dispatch)),
        ("index_base_lookup_us", dur_us(index.base_lookup)),
        ("index_exact_work_wait_us", dur_us(index.exact_work_wait)),
        ("index_publication_us", dur_us(index.publication)),
        ("checkpoint_builds", checkpoint.builds),
        ("checkpoint_build_queue_us", dur_us(checkpoint.build_queue)),
        (
            "checkpoint_upload_cpu_queue_us",
            dur_us(checkpoint.upload_cpu_queue),
        ),
        (
            "checkpoint_upload_admission_wait_us",
            dur_us(checkpoint.upload_admission_wait),
        ),
        (
            "checkpoint_prepare_install_cpu_queue_us",
            dur_us(checkpoint.prepare_install_cpu_queue),
        ),
        (
            "checkpoint_sort_winners_us",
            dur_us(checkpoint.sort_winners),
        ),
        (
            "checkpoint_cut_endpoint_us",
            dur_us(checkpoint.cut_endpoint),
        ),
        (
            "checkpoint_prepare_columns_us",
            dur_us(checkpoint.prepare_columns),
        ),
        (
            "checkpoint_prepare_columns_files",
            checkpoint.prepare_columns_files,
        ),
        (
            "checkpoint_prepare_columns_blocks",
            checkpoint.prepare_columns_blocks,
        ),
        (
            "checkpoint_prepare_columns_new_rows",
            checkpoint.prepare_columns_new_rows,
        ),
        (
            "checkpoint_prepare_columns_carried_rows",
            checkpoint.prepare_columns_carried_rows,
        ),
        (
            "checkpoint_prepare_columns_read_decode_us",
            checkpoint.prepare_columns_read_decode_us,
        ),
        (
            "checkpoint_prepare_columns_encode_us",
            checkpoint.prepare_columns_encode_us,
        ),
        (
            "checkpoint_prepare_columns_jobs_wait_us",
            checkpoint.prepare_columns_jobs_wait_us,
        ),
        (
            "checkpoint_prepare_columns_rejected_files",
            checkpoint.prepare_columns_rejected_files,
        ),
        (
            "checkpoint_prepare_columns_rejected_us",
            checkpoint.prepare_columns_rejected_us,
        ),
        (
            "checkpoint_prepare_columns_dense_rejections",
            checkpoint.prepare_columns_dense_rejections,
        ),
        (
            "checkpoint_prepare_columns_density_rejections",
            checkpoint.prepare_columns_density_rejections,
        ),
        ("checkpoint_data_encode_us", dur_us(checkpoint.data_encode)),
        (
            "checkpoint_upload_files_us",
            dur_us(checkpoint.upload_files),
        ),
        ("checkpoint_freeze_us", dur_us(checkpoint.freeze)),
        (
            "checkpoint_overlay_rebase_us",
            dur_us(checkpoint.overlay_rebase),
        ),
        (
            "checkpoint_exact_prepare_us",
            dur_us(checkpoint.exact_prepare),
        ),
        (
            "checkpoint_exact_shard_upload_us",
            dur_us(checkpoint.exact_shard_upload),
        ),
        (
            "checkpoint_exact_install_us",
            dur_us(checkpoint.exact_install),
        ),
        (
            "checkpoint_exact_shards_rewritten",
            checkpoint.exact_shards_rewritten,
        ),
        (
            "checkpoint_exact_shard_max_upload_us",
            dur_us(checkpoint.exact_shard_max_upload),
        ),
        (
            "checkpoint_exact_shard_max_bytes",
            checkpoint.exact_shard_max_bytes,
        ),
        (
            "checkpoint_exact_shard_total_bytes",
            checkpoint.exact_shard_total_bytes,
        ),
    ] {
        map.insert(key.to_owned(), json!(counter));
    }
    Ok(value)
}

pub async fn drain(table: &WriteTable, timeout: Duration) -> Result<()> {
    if timeout.is_zero() {
        return Err("round drain deadline exceeded".into());
    }
    tokio::time::timeout(timeout, async {
        let token = table.request_maintenance()?;
        table.await_checkpointed(token).await?;
        loop {
            let progress = table.watermarks()?;
            if progress.checkpointed() == progress.committed()
                && !table.maintenance_sample().compaction_active
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

pub(crate) struct QueuedJob {
    pub(crate) due: Instant,
    pub(crate) job: Job,
    pub(crate) bytes: usize,
}

pub(crate) struct Lane {
    sample: Option<oneshot::Sender<Vec<RecordBatch>>>,
    pub(crate) clock: Clock,
    pub(crate) queue: VecDeque<QueuedJob>,
    pub(crate) queued_bytes: usize,
    pub(crate) tasks: JoinSet<Completion>,
    pub(crate) limit: usize,
    pub(crate) active_keys: HashSet<i64>,
    pub(crate) submissions: BTreeMap<String, Arc<AtomicU64>>,
}

impl Lane {
    pub(crate) fn new(clock: Clock, limit: usize) -> Self {
        Self {
            sample: None,
            clock,
            queue: VecDeque::new(),
            queued_bytes: 0,
            tasks: JoinSet::new(),
            limit,
            active_keys: HashSet::new(),
            submissions: BTreeMap::new(),
        }
    }

    pub(crate) fn can_enqueue(&self, job_bytes: usize, max_slots: usize, max_bytes: usize) -> bool {
        self.queue.len() < max_slots && self.queued_bytes.saturating_add(job_bytes) <= max_bytes
    }

    /// Select the earliest queued job that does not overlap either in-flight keys or
    /// any earlier skipped queued write's keys, avoiding head-of-line blocking while
    /// preserving per-key FIFO order.
    pub(crate) fn next_dispatch_index(&self) -> Option<usize> {
        let mut blocked_keys = HashSet::new();
        for (index, item) in self.queue.iter().enumerate() {
            match &item.job {
                Job::Read { .. } => return Some(index),
                Job::Write { ids, .. } => {
                    if ids
                        .iter()
                        .any(|key| self.active_keys.contains(key) || blocked_keys.contains(key))
                    {
                        blocked_keys.extend(ids.iter().copied());
                        continue;
                    }
                    return Some(index);
                }
            }
        }
        None
    }

    fn dispatch(&mut self, run: &Run<'_>) {
        while self.tasks.len() < self.limit {
            let Some(index) = self.next_dispatch_index() else {
                break;
            };
            let Some(queued) = self.queue.remove(index) else {
                break;
            };
            self.queued_bytes = self.queued_bytes.saturating_sub(queued.bytes);
            if let Job::Write { ids, .. } = &queued.job {
                self.active_keys.extend(ids.iter().copied());
            }
            let submissions = self
                .submissions
                .entry(queued.job.name(&run.generator))
                .or_default()
                .clone();
            let context = ExecutionContext {
                sample: self.sample.take(),
                table: run.table.clone(),
                generator: run.generator.clone(),
                deadline: Duration::from_secs(run.cfg.deadline_seconds),
                drain: Duration::from_secs(run.cfg.drain_seconds),
                analytical_query_threads: run.cfg.analytical_query_threads,
                hot_window_percent: run.cfg.hot_window_percent,
                active_rows: run.cfg.active_rows,
                submissions,
            };
            self.tasks
                .spawn(operation::execute(context, queued.job, queued.due));
        }
    }

    fn done(&self) -> bool {
        self.queue.is_empty() && self.tasks.is_empty()
    }
}

fn account(metrics: &mut Metrics, completion: &Completion, end: Instant) -> u64 {
    let item = metrics.entry(completion.name.clone()).or_default();
    if let Some(started) = completion.submitted_at {
        item.submitted += 1;
        item.scheduling
            .record(started.duration_since(completion.planned));
    }
    if let Some(prep) = completion.output.preparation {
        item.preparation.record(prep);
    }
    if let Some(error) = &completion.error {
        if completion.output.timeout {
            item.timeouts += 1;
            item.admission_timeouts += u64::from(completion.output.admission_timeout);
        } else {
            item.errors += 1;
        }
        item.error.get_or_insert_with(|| error.clone());
        item.unresolved += u64::from(completion.output.unresolved);
        item.late_commits += u64::from(completion.output.late_commit);
    } else {
        item.finished += 1;
        item.completed_in_load += u64::from(completion.finished <= end);
        if let Some(lag) = completion.output.lag {
            let bucket = match lag {
                0 => "0",
                1..=16 => "1-16",
                17..=256 => "17-256",
                _ => "257+",
            };
            item.lag_latency
                .entry(bucket)
                .or_default()
                .record(completion.finished.duration_since(completion.planned));
        }
        item.rows += completion.output.rows;
        item.returned_bytes += completion.output.bytes;
        item.latency
            .record(completion.finished.duration_since(completion.planned));
        if let Some(engine_latency) = completion.output.engine_latency {
            item.engine_latency.record(engine_latency);
        }
        if let Some(first_batch) = completion.output.first {
            item.first.record(first_batch);
        }
        if let Some(index_wait) = completion.output.index_wait {
            item.index_wait.record(index_wait);
        }
    }
    item.finished
}

#[derive(Default)]
pub(crate) struct Peaks {
    pub(crate) rss: Option<u64>,
    pub(crate) lifetime_peak_rss: Option<u64>,
    pub(crate) disk: u64,
    pub(crate) available: Option<u64>,
    pub(crate) cpu: Option<f64>,
    pub(crate) initial_cpu: Option<f64>,
    pub(crate) last_cpu: Option<f64>,
    pub(crate) initial_thread_cpu: Option<BTreeMap<String, f64>>,
    pub(crate) last_thread_cpu: Option<BTreeMap<String, f64>>,
}

impl Peaks {
    pub(crate) fn observe(&mut self, value: &Value, disk: u64) {
        if let Some(bytes) = value["rss_bytes"].as_u64() {
            self.rss = Some(self.rss.unwrap_or(0).max(bytes));
        }
        if let Some(high_water) = value["process_lifetime_peak_rss_bytes"].as_u64() {
            self.lifetime_peak_rss = Some(self.lifetime_peak_rss.unwrap_or(0).max(high_water));
        }
        if let Some(bytes) = value["mem_available_bytes"].as_u64() {
            self.available = Some(self.available.unwrap_or(u64::MAX).min(bytes));
        }
        if let Some(percent) = value["host_cpu_percent"].as_f64() {
            self.cpu = Some(self.cpu.unwrap_or(0.0).max(percent));
        }
        if let (Some(user), Some(system)) = (
            value["process_user_cpu_s"].as_f64(),
            value["process_system_cpu_s"].as_f64(),
        ) {
            self.initial_cpu.get_or_insert(user + system);
            self.last_cpu = Some(user + system);
        }
        if let Some(map) = value["thread_cpu_s"].as_object() {
            let snapshot: BTreeMap<String, f64> = map
                .iter()
                .filter_map(|(group, seconds)| seconds.as_f64().map(|s| (group.clone(), s)))
                .collect();
            if !snapshot.is_empty() {
                self.initial_thread_cpu
                    .get_or_insert_with(|| snapshot.clone());
                self.last_thread_cpu = Some(snapshot);
            }
        }
        self.disk = self.disk.max(disk);
    }

    pub(crate) fn thread_cpu_seconds(&self) -> Option<BTreeMap<String, f64>> {
        let (start, end) = self
            .initial_thread_cpu
            .as_ref()
            .zip(self.last_thread_cpu.as_ref())?;
        Some(
            end.iter()
                .map(|(group, &end_s)| {
                    let start_s = start.get(group).copied().unwrap_or(0.0);
                    (group.clone(), (end_s - start_s).max(0.0))
                })
                .collect(),
        )
    }
}

fn finding(code: &str, observed: Value, limit: Value) -> Value {
    json!({"code": code, "observed": observed, "limit": limit})
}

impl Run<'_> {
    /// Run a read-only warmup window to populate query caches before timed rounds start.
    /// Warmup traffic is excluded from `intervals.jsonl` and round latency histograms.
    pub async fn warmup(&mut self, read_rate: f64, duration: Duration) -> Result<Value> {
        let settings = self.cfg;
        let start = Instant::now();
        let end = start + duration;
        let drain_deadline = end + Duration::from_secs(settings.drain_seconds);
        let cache_before = self.db.cache_sample();
        let mut reads = Lane::new(
            Clock::new(
                start,
                read_rate,
                settings.read_arrival,
                settings.seed ^ 0x7761_726d,
                end,
            ),
            settings.read_concurrency,
        );
        let mut planned = 0u64;
        let mut submitted = 0u64;
        let mut completed = 0u64;
        let mut unsent = 0u64;
        let mut errors = 0u64;
        let mut timeouts = 0u64;
        let mut first_error: Option<String> = None;

        let run_id = self.id;
        let mut counts = BTreeMap::<String, u64>::new();
        let mut account_warmup =
            |samples: &mut SlowQueries, completion: Completion| -> Result<()> {
                if completion.submitted_at.is_some() {
                    submitted += 1;
                }
                if let Some(error) = completion.error {
                    if completion.output.timeout {
                        timeouts += 1;
                    } else {
                        errors += 1;
                        first_error.get_or_insert(error);
                    }
                } else {
                    completed += 1;
                    let ordinal = counts.entry(completion.name.clone()).or_default();
                    *ordinal += 1;
                    samples.record(0, run_id, &completion, *ordinal)?;
                }
                Ok(())
            };

        loop {
            let now = Instant::now();
            if reads.clock.next < end && reads.clock.next <= now {
                let due = reads.clock.next;
                let ordinal = reads.clock.ordinal;
                let job = schedule::read(settings, &self.generator, 0, ordinal, self.keys.next);
                let job_bytes = job.estimated_bytes(&self.generator);
                planned += 1;
                if reads.can_enqueue(job_bytes, settings.queue_slots, settings.queue_bytes) {
                    reads.queued_bytes = reads.queued_bytes.saturating_add(job_bytes);
                    reads.queue.push_back(QueuedJob {
                        due,
                        job,
                        bytes: job_bytes,
                    });
                    reads.dispatch(self);
                } else {
                    unsent += 1;
                }
                reads.clock.advance(end);
            }
            reads.dispatch(self);
            while let Some(completion) = reads.tasks.try_join_next() {
                account_warmup(&mut self.slow_queries, completion?)?;
            }
            if reads.clock.next >= end && reads.done() && now >= end {
                break;
            }
            if now >= drain_deadline {
                reads.tasks.abort_all();
                return Err("warmup drain deadline exceeded".into());
            }
            if reads.clock.next < end && reads.clock.next <= Instant::now() {
                tokio::task::yield_now().await;
                continue;
            }
            let wake = if reads.clock.next < end {
                reads.clock.next
            } else if now < end {
                end
            } else {
                drain_deadline
            };
            let joined = tokio::select! {
                completion = reads.tasks.join_next(), if !reads.tasks.is_empty() => completion,
                _ = tokio::time::sleep_until(wake.into()) => None,
            };
            if let Some(completion) = joined {
                account_warmup(&mut self.slow_queries, completion?)?;
            }
        }
        self.slow_queries.flush()?;
        if let Some(error) = first_error {
            return Err(format!("warmup encountered {errors} query error(s): {error}").into());
        }
        if settings.mode == Mode::WarmRead && (completed == 0 || timeouts > 0 || unsent > 0) {
            return Err(format!(
                "incomplete warmup: {completed} completed, {timeouts} timeouts, {unsent} unsent"
            )
            .into());
        }
        let cache_after = self.db.cache_sample();
        let hit_delta = [
            cache_after.hit_bytes[0].saturating_sub(cache_before.hit_bytes[0]),
            cache_after.hit_bytes[1].saturating_sub(cache_before.hit_bytes[1]),
        ];
        let miss_delta = [
            cache_after.miss_bytes[0].saturating_sub(cache_before.miss_bytes[0]),
            cache_after.miss_bytes[1].saturating_sub(cache_before.miss_bytes[1]),
        ];
        let total_elapsed = start.elapsed();
        Ok(json!({
            "duration_s": duration.as_secs_f64(),
            "drain_s": total_elapsed.saturating_sub(duration).as_secs_f64(),
            "read_qps": read_rate,
            "planned": planned,
            "submitted": submitted,
            "completed": completed,
            "unsent": unsent,
            "errors": errors,
            "timeouts": timeouts,
            "cache_hit_bytes": hit_delta,
            "cache_miss_bytes": miss_delta,
            "end": boundary(&self.table, self.db)?,
        }))
    }

    async fn window_counts(&self) -> Result<Value> {
        let end = self.generator.clock(self.keys.next as u64);
        let Some(query) = self.generator.window_counts(end) else {
            return Ok(Value::Null);
        };
        let mut cursor = self.table.query(query).await?;
        let batch = cursor.next().await?.ok_or("missing window counts")?;
        if batch.num_rows() != 1 || batch.num_columns() != 2 || cursor.next().await?.is_some() {
            return Err("window_counts_sql must return two COUNT values in one row".into());
        }
        let count = |column_index| {
            batch
                .column(column_index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .map(|array| array.value(0))
                .ok_or("expected int64 count")
        };
        Ok(json!({
            "start_us": end - HOUR_US,
            "end_us": end,
            "rows": count(0)?,
            "matching_rows": count(1)?,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn round(
        &mut self,
        round_id: usize,
        read_rate: f64,
        write_rate: f64,
        duration: Duration,
        activates_paths: bool,
        already_evolved: bool,
        target_rows: Option<usize>,
    ) -> Result<Value> {
        let settings = self.cfg;
        let start = Instant::now();
        let end = start + duration;
        let mut capture = if settings.perf_round == Some(round_id) {
            self.profile
                .start(round_id, start, duration, settings.perf_seconds)
        } else {
            None
        };
        let drain_deadline = end + Duration::from_secs(settings.drain_seconds);
        let mut reads = Lane::new(
            Clock::new(
                start,
                read_rate,
                settings.read_arrival,
                settings.seed ^ 1,
                end,
            ),
            settings.read_concurrency,
        );
        if settings.mode == Mode::ColdRead {
            reads.clock.max_requests = Some(1);
        }
        // Retain only the first small result in isolated smoke runs. Compare its
        // cells after drain without an extra query or a second cache access.
        let sample =
            (settings.run_kind == RunKind::Smoke && settings.mode.read_only()).then(|| {
                let (send, receive) = oneshot::channel();
                reads.sample = Some(send);
                receive
            });
        let mut writes = Lane::new(
            Clock::new(
                start,
                write_rate,
                settings.write_arrival,
                settings.seed ^ 2,
                end,
            ),
            settings.write_concurrency,
        );
        let mut metrics = Metrics::new();
        let mut interval = Metrics::new();
        let mut sampler = Sampler::default();
        let mut peaks = Peaks::default();
        let mut last_tick = start;
        let mut next_tick = start + Duration::from_secs(1);
        let before = boundary(&self.table, self.db)?;
        let mut load_end = None;
        let mut load_run_delay = None;
        let mut trace_digest = Sha256::new();
        let mut write_rows = 0u64;
        let mut completed_queries = 0u64;
        let mut interval_hash = Sha256::new();
        let mut checkpoint_advances = 0u64;
        let mut cycle_backlogs = Vec::new();
        let mut evolution = None;
        let event_start = self.generator.clock(self.keys.next as u64);
        let start_disk = resources::disk_usage(self.local)?;
        let mut previous_c = before["c"].as_u64();
        let first_resources = sampler.sample();
        peaks.observe(&first_resources, start_disk);

        loop {
            let now = Instant::now();
            // Handle scheduled arrivals in chronological order even when the driver falls behind.
            let read_first = reads.clock.next <= writes.clock.next;
            let lane = if read_first { &mut reads } else { &mut writes };
            if lane.clock.next < end && lane.clock.next <= now {
                let due = lane.clock.next;
                let ordinal = lane.clock.ordinal;
                let job = if read_first {
                    schedule::read(settings, &self.generator, round_id, ordinal, self.keys.next)
                } else {
                    let phase =
                        if already_evolved || (activates_paths && due - start >= duration / 2) {
                            SchemaPhase::Evolved
                        } else {
                            SchemaPhase::Initial
                        };
                    self.keys.job(
                        settings,
                        mix(settings.seed ^ ((round_id as u64) << 48) ^ ordinal),
                        phase,
                    )?
                };
                if activates_paths
                    && evolution.is_none()
                    && matches!(
                        job,
                        Job::Write {
                            phase: SchemaPhase::Evolved,
                            ..
                        }
                    )
                    && self.generator.workload.extra_paths > 0
                {
                    evolution = Some(json!({
                        "write_batch_ordinal": ordinal,
                        "elapsed_us": (due - start).as_micros() as u64,
                    }));
                }
                schedule::digest(&mut trace_digest, &job, due - start);
                let name = job.name(&self.generator);
                let job_bytes = job.estimated_bytes(&self.generator);
                let rejected =
                    !lane.can_enqueue(job_bytes, settings.queue_slots, settings.queue_bytes);
                for bucket in [&mut metrics, &mut interval] {
                    let entry = bucket.entry(name.clone()).or_default();
                    entry.planned += 1;
                    entry.unsent += u64::from(rejected);
                }
                if !rejected {
                    lane.queued_bytes = lane.queued_bytes.saturating_add(job_bytes);
                    lane.queue.push_back(QueuedJob {
                        due,
                        job,
                        bytes: job_bytes,
                    });
                    lane.dispatch(self);
                }
                lane.clock.advance(end);
            }
            reads.dispatch(self);
            writes.dispatch(self);
            for lane in [&mut reads, &mut writes] {
                while let Some(completion) = lane.tasks.try_join_next() {
                    let completion = completion?;
                    for key in &completion.keys {
                        lane.active_keys.remove(key);
                    }
                    if completion.finished <= end && completion.error.is_none() {
                        if completion.name.starts_with("write/") {
                            write_rows += completion.output.rows;
                        } else {
                            completed_queries += 1;
                        }
                    }
                    let ordinal = account(&mut metrics, &completion, end);
                    self.slow_queries
                        .record(round_id, self.id, &completion, ordinal)?;
                    account(&mut interval, &completion, end);
                }
            }
            let done = reads.clock.next >= end
                && writes.clock.next >= end
                && reads.done()
                && writes.done()
                && now >= end;
            if now >= next_tick || (now >= end && load_end.is_none()) || done {
                let engine_boundary = boundary(&self.table, self.db)?;
                let current_c = engine_boundary["c"].as_u64();
                // Count advances through the end-of-load boundary sample, not during drain.
                if current_c > previous_c && load_end.is_none() {
                    cycle_backlogs.push(
                        engine_boundary["index_backlog_bytes"]
                            .as_u64()
                            .unwrap_or_default(),
                    );
                    checkpoint_advances += 1;
                }
                previous_c = current_c;
                let res = sampler.sample();
                let disk = resources::disk_usage(self.local)?;
                peaks.observe(&res, disk);
                let phase = if load_end.is_some() { "drain" } else { "load" };
                if now >= end && load_end.is_none() {
                    drop(capture.take());
                    load_end = Some(engine_boundary.clone());
                    load_run_delay = resources::run_delay_since(&first_resources, &res);
                }
                for lane in [&reads, &writes] {
                    for (name, submissions) in &lane.submissions {
                        let count = submissions.swap(0, Ordering::Relaxed);
                        if count != 0 || interval.contains_key(name) {
                            interval.entry(name.clone()).or_default().submitted = count;
                        }
                    }
                }
                let line = json!({
                    "schema_version": 1,
                    "run_id": self.id,
                    "round_id": round_id,
                    "phase": phase,
                    "elapsed_us": self.origin.elapsed().as_micros() as u64,
                    "interval_us": (now - last_tick).as_micros() as u64,
                    "operations": snapshot(&interval),
                    "resources": res,
                    "disk_bytes": disk,
                    "engine": engine_boundary,
                });
                let bytes = serde_json::to_vec(&line)?;
                interval_hash.update(&bytes);
                self.intervals.write_all(&bytes)?;
                self.intervals.write_all(b"\n")?;
                interval.clear();
                last_tick = now;
                next_tick = now + Duration::from_secs(1);
            }
            if done {
                break;
            }
            if now >= drain_deadline {
                return Err("round drain deadline exceeded".into());
            }
            let next_arrival = reads.clock.next.min(writes.clock.next);
            if next_arrival < end && next_arrival <= Instant::now() {
                tokio::task::yield_now().await;
                continue;
            }
            let wake = if next_arrival < end {
                next_tick.min(next_arrival)
            } else if now < end {
                next_tick.min(end)
            } else {
                next_tick.min(drain_deadline)
            };
            // Wake on a completion to fill an available lane immediately.
            let joined = tokio::select! {
                completion = reads.tasks.join_next(), if !reads.tasks.is_empty() => completion,
                completion = writes.tasks.join_next(), if !writes.tasks.is_empty() => completion,
                _ = tokio::time::sleep_until(wake.into()) => None,
            };
            if let Some(completion) = joined {
                let completion = completion?;
                for key in &completion.keys {
                    writes.active_keys.remove(key);
                }
                if completion.finished <= end && completion.error.is_none() {
                    if completion.name.starts_with("write/") {
                        write_rows += completion.output.rows;
                    } else {
                        completed_queries += 1;
                    }
                }
                let ordinal = account(&mut metrics, &completion, end);
                self.slow_queries
                    .record(round_id, self.id, &completion, ordinal)?;
                account(&mut interval, &completion, end);
            }
        }
        let load_end = load_end.ok_or("missing end of load sample")?;
        let remaining_drain = drain_deadline.saturating_duration_since(Instant::now());
        let barrier = drain(&self.table, remaining_drain);
        tokio::pin!(barrier);
        let barrier_outcome = loop {
            let status = tokio::select! {
                outcome = &mut barrier => Some(outcome),
                _ = tokio::time::sleep(Duration::from_secs(1)) => None,
            };
            let now = Instant::now();
            let res = sampler.sample();
            let disk = resources::disk_usage(self.local)?;
            peaks.observe(&res, disk);
            let line = json!({
                "schema_version": 1,
                "run_id": self.id,
                "round_id": round_id,
                "phase": "maintenance",
                "elapsed_us": self.origin.elapsed().as_micros() as u64,
                "interval_us": (now - last_tick).as_micros() as u64,
                "operations": {},
                "resources": res,
                "disk_bytes": disk,
                "engine": boundary(&self.table, self.db)?,
            });
            let bytes = serde_json::to_vec(&line)?;
            interval_hash.update(&bytes);
            self.intervals.write_all(&bytes)?;
            self.intervals.write_all(b"\n")?;
            last_tick = now;
            if let Some(outcome) = status {
                break outcome;
            }
        };
        self.slow_queries.flush()?;
        let after = boundary(&self.table, self.db)?;
        let drain_ms = end.elapsed().as_millis() as u64;
        let mut findings = Vec::new();
        if let Err(error) = barrier_outcome {
            findings.push(finding(
                "barrier",
                json!(error.to_string()),
                json!("installed and idle"),
            ));
        }
        let window = if settings.mode.is_mixed() && findings.is_empty() {
            tokio::time::timeout(
                Duration::from_secs(settings.deadline_seconds),
                self.window_counts(),
            )
            .await??
        } else {
            Value::Null
        };
        let start_live_rows = self.live_rows;
        self.live_rows += metrics.get("write/insert").map_or(0, |counts| counts.rows);
        self.live_rows = self
            .live_rows
            .saturating_sub(metrics.get("write/delete").map_or(0, |counts| counts.rows));
        let mut lost = 0;
        for (name, stats) in &metrics {
            lost += stats.unresolved;
            for (code, count) in [
                ("unsent", stats.unsent),
                ("errors", stats.errors),
                ("timeouts", stats.timeouts),
                ("unresolved", stats.unresolved),
            ] {
                if count > 0 {
                    let detail = if code == "unsent" {
                        json!("queue full")
                    } else {
                        json!(stats.error)
                    };
                    findings.push(json!({
                        "code": code,
                        "operation": name,
                        "observed": count,
                        "limit": 0,
                        "detail": detail,
                    }));
                }
            }
            if settings.run_kind == RunKind::Performance && settings.mode != Mode::ColdRead {
                if (stats.completed_in_load as f64) * 100.0
                    < (stats.planned as f64) * settings.min_completion_percent
                {
                    findings.push(json!({
                        "code": "completion_percent",
                        "operation": name,
                        "observed": 100.0 * stats.completed_in_load as f64 / stats.planned as f64,
                        "limit": settings.min_completion_percent,
                    }));
                }
                let p99 = stats.latency.json()["p99_us"].as_u64();
                let limit_us = if name.starts_with("query/") {
                    self.generator
                        .workload
                        .queries
                        .iter()
                        .find(|query| {
                            name.rsplit_once('/').is_some_and(|(key, _)| {
                                key.strip_prefix("query/") == Some(query.id.as_str())
                            })
                        })
                        .and_then(|query| query.p99_ms)
                        .unwrap_or(settings.query_p99_ms)
                } else {
                    settings.write_p99_ms
                } * 1000;
                if let Some(observed_p99) = p99
                    && observed_p99 > limit_us
                {
                    findings.push(json!({
                        "code": "p99_us",
                        "operation": name,
                        "observed": observed_p99,
                        "limit": limit_us,
                    }));
                }
            }
        }
        if settings.run_kind == RunKind::Smoke {
            for query in self
                .generator
                .workload
                .queries
                .iter()
                .filter(|_| read_rate > 0.0)
            {
                for policy in &settings.policies {
                    let name = format!("query/{}/{}", query.id, policy.name());
                    if metrics.get(&name).is_none_or(|stats| stats.finished == 0) {
                        findings.push(finding("missing_smoke_coverage", json!(name), json!(1)));
                    }
                }
            }
        } else {
            let min_ratio = settings.min_completion_percent / 100.0;
            for (code, actual_count, target_rate) in [
                ("read_rate", completed_queries as f64, read_rate),
                (
                    "write_rows_rate",
                    write_rows as f64,
                    write_rate * settings.batch_rows as f64,
                ),
            ] {
                let actual_rate = actual_count / duration.as_secs_f64();
                if settings.mode != Mode::ColdRead && actual_rate < target_rate * min_ratio {
                    findings.push(finding(
                        code,
                        json!(actual_rate),
                        json!(target_rate * min_ratio),
                    ));
                }
            }
            let rss_limit_bytes = settings.rss_limit_mib * 1_048_576;
            if peaks.rss.is_none_or(|bytes| bytes > rss_limit_bytes) {
                findings.push(finding(
                    "rss_bytes",
                    json!(peaks.rss),
                    json!(rss_limit_bytes),
                ));
            }
            if let Some(high_water) = peaks.lifetime_peak_rss
                && high_water > rss_limit_bytes
            {
                findings.push(finding(
                    "lifetime_peak_rss_bytes",
                    json!(high_water),
                    json!(rss_limit_bytes),
                ));
            }
            let disk_limit_bytes = settings.local_disk_limit_mib * 1_048_576;
            if peaks.disk > disk_limit_bytes {
                findings.push(finding(
                    "disk_bytes",
                    json!(peaks.disk),
                    json!(disk_limit_bytes),
                ));
            }
            if let Some(observed) = growing_index_backlog(&cycle_backlogs) {
                findings.push(finding(
                    "growing_index_backlog_bytes",
                    json!(observed),
                    json!(format!(
                        "no growth above {GROWING_INDEX_BACKLOG_MIN_BYTES} bytes across three checkpoint observations"
                    )),
                ));
            }
            if write_rate > 0.0 && checkpoint_advances < 3 {
                findings.push(finding(
                    "observed_checkpoint_advances",
                    json!(checkpoint_advances),
                    json!(3),
                ));
            }
        }

        let mut result = json!({
            "round_id": round_id,
            "target_rows": target_rows,
            "status": if findings.is_empty() { "pass" } else { "fail" },
            "findings": findings,
            "unresolved": lost,
            "read_qps": read_rate,
            "write_batches_per_sec": write_rate,
            "write_rows_per_s": write_rows as f64 / duration.as_secs_f64(),
            "queries_per_s": completed_queries as f64 / duration.as_secs_f64(),
            "load_duration_s": duration.as_secs_f64(),
            "drain_ms": drain_ms,
            "operations": snapshot(&metrics),
            "query_aggregates": metrics::query_aggregates(&metrics)?,
            "start": before,
            "end_of_load": load_end,
            "after_drain": after,
            "generated_attributes": self.generator.path_sample(),
            "path_activation": evolution,
            "observed_index_backlog_at_checkpoints": cycle_backlogs,
            "start_workload_rows": start_live_rows,
            "end_workload_rows": self.live_rows,
            "window": window,
            "start_disk_bytes": start_disk,
            "event_clock_start_us": event_start,
            "active_keys": self.keys.len(),
            "event_clock_end_us": self.generator.clock(self.keys.next as u64),
            "start_resources": first_resources,
            "peak_rss_bytes": peaks.rss,
            "end_lifetime_peak_rss_bytes": peaks.lifetime_peak_rss,
            "min_mem_available_bytes": peaks.available,
            "peak_disk_bytes": peaks.disk,
            "max_host_cpu_percent": peaks.cpu,
            "process_cpu_seconds": peaks.last_cpu.zip(peaks.initial_cpu).map(|(end_cpu, start_cpu)| end_cpu - start_cpu),
            "slow_queries_dropped_run_total": self.slow_queries.dropped_slow,
            "ordinary_samples_dropped_run_total": self.slow_queries.dropped_ordinary,
            "thread_run_delay_s": load_run_delay,
            "thread_cpu_seconds": peaks.thread_cpu_seconds(),
            "checkpoint_advances": checkpoint_advances,
            "planned_trace_sha256": format!("{:x}", trace_digest.finalize()),
            "intervals_digest": format!("{:x}", interval_hash.finalize()),
        });
        if let Some(mut sample) = sample
            && let Ok(batches) = sample.try_recv()
        {
            let mut digest = Sha256::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    for column in batch.columns() {
                        let cell = ScalarValue::try_from_array(column, row)?;
                        digest.update(serde_json::to_vec(&format!("{cell:?}"))?);
                    }
                }
            }
            result["first_result_sha256"] = json!(format!("{:x}", digest.finalize()));
        }
        Ok(result)
    }
}

/// Minimum in-flight index backlog (`1 MiB`, ~24 batches at ~42 KiB/batch)
/// required before three strictly increasing checkpoint-boundary samples are
/// reported as sustained backlog growth rather than normal 1-3 batch pipeline jitter.
pub(crate) const GROWING_INDEX_BACKLOG_MIN_BYTES: u64 = 1_048_576;

pub(crate) fn growing_index_backlog(cycle_backlogs: &[u64]) -> Option<[u64; 3]> {
    if let &[.., first, second, third] = cycle_backlogs
        && first < second
        && second < third
        && third > GROWING_INDEX_BACKLOG_MIN_BYTES
    {
        return Some([first, second, third]);
    }
    None
}
