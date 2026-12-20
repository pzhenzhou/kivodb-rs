//! Measure compaction through the database write and publication paths.
//!
//! Every case drives the real write path: Put, flush publication and
//! compaction jobs, on the same schedule as the layout simulator (one flush,
//! then at most two jobs). A counting adapter wraps the object store, so
//! requests and bytes are recorded per phase and per object class. Layout
//! metrics come from the published directories and the compaction cursor.
//! The input readers are the controlled fixture readers; there is no SQL
//! read path, so candidate files are structural counts, not query latency.
//!
//! Run through `scripts/cp-d-measure.sh real` or `s3`. `CP_SIM_CONFIG`
//! overrides the policy (see `checkpoint::compaction::sim::policy`).
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::super::WriteTable;
use super::super::compaction_layout_tests::cluster_id;
use super::super::publication_tests::configured;
use super::{FilesStreamFixture, Reader, batch, fixture_files};
use crate::api::{IndexTracker, Writer};
use crate::catalog::persistence::Limits;
use crate::checkpoint::compaction::fanout::Bounds;
use crate::checkpoint::compaction::plan::Rejection;
use crate::checkpoint::compaction::{CompactionRequest, Cursor, Readers, plan, sim};
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::index::base::{DescriptorRequest, DescriptorSource, DescriptorStream};
use crate::lifecycle;
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    VerifiedBytes, WriteCondition,
};
use crate::resources::Retained;
use crate::storage::analytics::PACK_KEY_PREFIX;
use crate::storage::analytics::file_write::DataObjects;

const ROWS_PER_FILE: usize = 256;
const FLUSHES: usize = 40;
const ID_SPACE: u64 = 4000;
const JOBS_PER_FLUSH: usize = 2;
/// Timing samples per arm; the skill requires at least five.
const TIMING_SAMPLES: usize = 7;
const UNKNOWN_SAMPLES: usize = 5;
const S3_FLUSHES: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Setup,
    Flush,
    Compaction,
    Probe,
}
impl Phase {
    const ALL: [Phase; 4] = [Phase::Setup, Phase::Flush, Phase::Compaction, Phase::Probe];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Request {
    Get,
    Put,
    PutData,
    Verify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Data,
    FileMetadata,
    Pack,
    Manifest,
    Current,
    Other,
}
impl Class {
    fn of(key: &ObjectKey) -> Self {
        let key = key.as_str();
        if key.ends_with("CURRENT.json") {
            Self::Current
        } else if key.contains("/manifests/") || key.ends_with("manifest.json") {
            Self::Manifest
        } else if key.starts_with(PACK_KEY_PREFIX) {
            Self::Pack
        } else if key.contains("/data-") {
            Self::Data
        } else if key.contains("/metadata-") {
            Self::FileMetadata
        } else {
            Self::Other
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Traffic {
    requests: u64,
    bytes: u64,
}

/// Object store adapter that counts every call. One call is one logical
/// request; the S3 adapter sends no transport retries.
struct Counting<S> {
    inner: Arc<S>,
    phase: AtomicU8,
    /// Added before every call, to give the in-memory store a request latency.
    latency: Duration,
    traffic: Mutex<BTreeMap<(Phase, Request, Class), Traffic>>,
}
impl<S> Counting<S> {
    fn new(inner: Arc<S>, latency: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            phase: AtomicU8::new(Phase::Setup as u8),
            latency,
            traffic: Mutex::new(BTreeMap::new()),
        })
    }

    async fn wait(&self) {
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
    }

    fn set_phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Release);
    }

    fn record(&self, request: Request, key: &ObjectKey, bytes: usize) {
        let phase = Phase::ALL[usize::from(self.phase.load(Ordering::Acquire))];
        let mut traffic = self.traffic.lock().unwrap();
        let entry = traffic.entry((phase, request, Class::of(key))).or_default();
        entry.requests += 1;
        entry.bytes += bytes as u64;
    }

    fn snapshot(&self) -> BTreeMap<(Phase, Request, Class), Traffic> {
        self.traffic.lock().unwrap().clone()
    }
}
impl<S: MetadataObjects> MetadataObjects for Counting<S> {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let key = target.key().clone();
        self.wait().await;
        let result = self.inner.read(target, limit).await;
        let bytes = result.as_ref().map_or(0, |object| object.bytes.len());
        self.record(Request::Get, &key, bytes);
        result
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.record(Request::Put, &key, bytes.len());
        self.wait().await;
        self.inner.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.inner.close().await
    }
}
impl<S: DataObjects> DataObjects for Counting<S> {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.record(Request::PutData, &key, bytes.bytes().len());
        self.wait().await;
        self.inner.put_data(key, bytes).await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        self.record(Request::Verify, &key, 0);
        self.wait().await;
        self.inner.verify_data(key, length, digest).await
    }

    fn version_bytes(&self) -> usize {
        self.inner.version_bytes()
    }
}

/// Reads the file directory of each requested snapshot.
pub(super) struct LiveFiles<S> {
    pub(super) reader: Arc<Reader<S>>,
}
impl<S: MetadataObjects> DescriptorSource for LiveFiles<S> {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            let files = fixture_files(&self.reader, request.snapshot.clone()).await;
            Ok(Box::new(FilesStreamFixture {
                snapshot: request.snapshot,
                files: files.into_iter(),
                max: request.max_files,
                lease: request.lease,
            }) as Box<dyn DescriptorStream>)
        })
    }
}

fn reader<S>(objects: Arc<S>, table: &WriteTable) -> Arc<Reader<S>> {
    Arc::new(Reader {
        objects,
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
    })
}

/// One file of the published base, in integer keys.
struct FileView {
    min: u64,
    max: u64,
    rows: u64,
    live: u64,
    bytes: u64,
}

/// Layout of the published base. Fanout counts files whose key range covers a
/// live key and that still hold a live row.
#[derive(Clone, Copy, Debug, Default)]
struct Layout {
    files: f64,
    small_files: f64,
    dead_rows: f64,
    live_rows: f64,
    live_bytes: f64,
    average_fanout: f64,
    max_fanout: f64,
}
impl Layout {
    fn fields(&self) -> [(&'static str, f64); 7] {
        [
            ("files", self.files),
            ("small_files", self.small_files),
            ("dead_rows", self.dead_rows),
            ("live_rows", self.live_rows),
            ("live_bytes", self.live_bytes),
            ("average_fanout", self.average_fanout),
            ("max_fanout", self.max_fanout),
        ]
    }

    fn add(&mut self, other: &Layout) {
        self.files += other.files;
        self.small_files += other.small_files;
        self.dead_rows += other.dead_rows;
        self.live_rows += other.live_rows;
        self.live_bytes += other.live_bytes;
        self.average_fanout += other.average_fanout;
        self.max_fanout += other.max_fanout;
    }

    fn divided(&self, count: usize) -> Layout {
        let count = count.max(1) as f64;
        Layout {
            files: self.files / count,
            small_files: self.small_files / count,
            dead_rows: self.dead_rows / count,
            live_rows: self.live_rows / count,
            live_bytes: self.live_bytes / count,
            average_fanout: self.average_fanout / count,
            max_fanout: self.max_fanout / count,
        }
    }
}

/// Fixed query ranges of one workload, derived from its put keys only, so
/// every arm uses the same ranges.
struct Queries {
    ranges: Vec<(&'static str, u64, u64)>,
}
impl Queries {
    fn new(batches: &[Vec<u64>]) -> Self {
        let mut keys: Vec<u64> = batches.iter().flatten().copied().collect();
        keys.sort_unstable();
        keys.dedup();
        let (low, high) = (keys[0], keys[keys.len() - 1]);
        let span = high - low;
        let mut ranges = vec![("full", low, high)];
        for index in 0..32u64 {
            let start = low + span / 32 * index;
            ranges.push(("narrow", start, start + span / 1000));
        }
        for index in 0..8u64 {
            let start = low + span / 8 * index;
            ranges.push(("wide", start, start + span / 10));
        }
        let mut gaps: Vec<_> = keys
            .windows(2)
            .map(|pair| (pair[1] - pair[0], pair[0]))
            .collect();
        gaps.sort_unstable_by(|a, b| b.cmp(a));
        for (width, start) in gaps.into_iter().take(8).filter(|(width, _)| *width > 2) {
            ranges.push(("gap", start + 1, start + width - 1));
        }
        Self { ranges }
    }

    /// Mean and maximum candidate files per query class.
    fn candidates(&self, files: &[(u64, u64)]) -> BTreeMap<&'static str, (f64, f64)> {
        let mut classes: BTreeMap<&'static str, Vec<f64>> = BTreeMap::new();
        for (class, low, high) in &self.ranges {
            let count = files
                .iter()
                .filter(|(min, max)| min <= high && max >= low)
                .count() as f64;
            classes.entry(class).or_default().push(count);
        }
        classes
            .into_iter()
            .map(|(class, counts)| {
                let mean = counts.iter().sum::<f64>() / counts.len() as f64;
                let max = counts.iter().copied().fold(0.0, f64::max);
                (class, (mean, max))
            })
            .collect()
    }
}

/// One measured table with its counting store and fixture reader.
struct Harness<S> {
    table: WriteTable,
    objects: Arc<Counting<S>>,
    reader: Arc<Reader<Counting<S>>>,
}
impl<S: DataObjects + 'static> Harness<S> {
    async fn bind(table: WriteTable, objects: Arc<Counting<S>>, config: &KivoConfig) -> Self {
        let limits = Limits {
            catalog: config.catalog.clone(),
            objects: config.objects.clone(),
            schema: Default::default(),
        };
        let head = crate::authority::initialize(objects.as_ref(), &table.inner.definition, &limits)
            .await
            .unwrap();
        table.bind_base(&head).unwrap();
        table.bind_remote(objects.clone(), lifecycle::remote_bounds(&limits), head);
        let reader = reader(objects.clone(), &table);
        table
            .bind_analytics_checkpoint(
                &crate::RuntimeObjects::new(objects.clone()).unwrap(),
                reader.clone(),
                reader.clone(),
                reader.clone(),
                reader.clone(),
                reader.clone(),
            )
            .unwrap();
        // The harness owns the schedule: background maintenance turns check
        // only an enabled table, so compaction is enabled only around one
        // explicit job (`compact`). The catalog stays maintained meanwhile.
        table.set_compaction_enabled(false).unwrap();
        Self {
            table,
            objects,
            reader,
        }
    }

    /// Runs `job` with compaction enabled and disables it afterwards.
    async fn enabled<T>(&self, job: impl std::future::Future<Output = T>) -> T {
        self.table.set_compaction_enabled(true).unwrap();
        let result = job.await;
        self.table.set_compaction_enabled(false).unwrap();
        result
    }

    async fn files(&self) -> Vec<FileView> {
        self.objects.set_phase(Phase::Probe);
        let snapshot = self
            .table
            .read_view()
            .unwrap()
            .directories()
            .unwrap()
            .clone();
        fixture_files(&self.reader, snapshot)
            .await
            .into_iter()
            .map(|file| {
                let (min, max) = file.data().cluster_bounds();
                let rows = file.data().row_count();
                FileView {
                    min: cluster_id(min),
                    max: cluster_id(max),
                    rows,
                    live: rows - file.deleted().cardinality(),
                    bytes: file.data().data().length(),
                }
            })
            .collect()
    }

    async fn live_bounds(&self) -> Vec<(u64, u64)> {
        self.files()
            .await
            .into_iter()
            .filter(|file| file.live > 0)
            .map(|file| (file.min, file.max))
            .collect()
    }

    async fn live_keys(&self) -> Vec<u64> {
        self.objects.set_phase(Phase::Probe);
        let view = self.table.read_view().unwrap();
        let snapshot = view.directories().unwrap().clone();
        let mut keys = Vec::new();
        for file in fixture_files(&self.reader, snapshot.clone()).await {
            let mut cursor = Cursor::open(
                self.reader.as_ref(),
                CompactionRequest {
                    snapshot: snapshot.clone(),
                    file,
                    schema: view.schema().clone(),
                    output_bytes: 4 << 20,
                    workspace_bytes: 4 << 20,
                    deadline: Instant::now() + Duration::from_secs(60),
                    lease: Retained::new(()),
                },
            )
            .await
            .unwrap();
            while let Some((_, rows)) = cursor.next().await.unwrap() {
                keys.extend(rows.into_iter().map(|row| cluster_id(&row.cluster)));
            }
        }
        keys
    }

    async fn layout(&self, target_rows: usize) -> (Layout, Vec<(u64, u64)>) {
        let files = self.files().await;
        let keys = self.live_keys().await;
        let live: Vec<_> = files
            .iter()
            .filter(|file| file.live > 0)
            .map(|file| (file.min, file.max))
            .collect();
        let fanout: u64 = keys
            .iter()
            .map(|key| {
                live.iter()
                    .filter(|(min, max)| min <= key && key <= max)
                    .count() as u64
            })
            .sum();
        let mut minimums: Vec<_> = live.iter().map(|(min, _)| *min).collect();
        let mut maximums: Vec<_> = live.iter().map(|(_, max)| *max).collect();
        minimums.sort_unstable();
        maximums.sort_unstable();
        let (mut open, mut end, mut max_fanout) = (0usize, 0, 0);
        for min in &minimums {
            while end < maximums.len() && maximums[end] < *min {
                open -= 1;
                end += 1;
            }
            open += 1;
            max_fanout = max_fanout.max(open);
        }
        let layout = Layout {
            files: files.len() as f64,
            small_files: files
                .iter()
                .filter(|file| file.live < target_rows as u64 / 2)
                .count() as f64,
            dead_rows: files.iter().map(|file| file.rows - file.live).sum::<u64>() as f64,
            live_rows: keys.len() as f64,
            live_bytes: files
                .iter()
                .map(|file| file.bytes as f64 * file.live as f64 / file.rows as f64)
                .sum(),
            average_fanout: fanout as f64 / keys.len().max(1) as f64,
            max_fanout: max_fanout as f64,
        };
        (layout, live)
    }

    async fn flush(&self, keys: &[u64]) -> Duration {
        self.objects.set_phase(Phase::Flush);
        let start = Instant::now();
        let values = keys
            .iter()
            .map(|key| i64::try_from(*key).unwrap())
            .collect();
        let result = self.table.put(batch(values)).await.unwrap();
        self.table
            .await_indexed(result.commit_point())
            .await
            .unwrap();
        self.table
            .request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        self.table
            .publish_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        self.table.discard_local_checkpoint().await.unwrap();
        start.elapsed()
    }
}

/// What one compaction attempt predicted and what it did.
#[derive(Default)]
struct Jobs {
    published: u64,
    rejected: u64,
    budget_rejected: u64,
    /// Jobs that built and then stopped before CAS, with their errors.
    failed: Vec<String>,
    estimated_outputs: u64,
    actual_outputs: u64,
    predicted_gain: f64,
    actual_gain: f64,
    estimated_input_bytes: u64,
    rewritten_rows: u64,
    predicted_candidates: f64,
    actual_candidates: f64,
    candidate_error: f64,
    commit_window: Vec<Duration>,
    peak_io_window: u64,
    min_input_budget: u64,
    peak_no_benefit_entries: usize,
    peak_no_benefit_bytes: u64,
}

impl<S: DataObjects + 'static> Harness<S> {
    /// One compaction attempt. Returns false when no job was started.
    async fn compact(&self, queries: &Queries, jobs: &mut Jobs) -> bool {
        self.enabled(self.compact_enabled(queries, jobs)).await
    }

    async fn compact_enabled(&self, queries: &Queries, jobs: &mut Jobs) -> bool {
        let before = self.live_bounds().await;
        self.objects.set_phase(Phase::Compaction);
        let ready = match self.table.request_compaction().unwrap().wait().await {
            Ok(ready) => ready,
            Err(EngineError::CompactionNoBenefit) => {
                jobs.rejected += 1;
                return true;
            }
            Err(EngineError::ResourceExhausted {
                resource: "compaction rolling IO budget",
            }) => {
                jobs.budget_rejected += 1;
                return false;
            }
            // The build stopped at its round deadline or a capacity bound.
            Err(
                error @ (EngineError::MaintenanceDeadline { .. }
                | EngineError::CheckpointCapacity { .. }),
            ) => {
                jobs.failed.push(error.to_string());
                return false;
            }
            Err(error) => panic!("compaction failed: {error}"),
        };
        let Some(evidence) = ready.compaction else {
            return false;
        };
        let candidate = crate::write::compaction::lock(&self.table.inner)
            .unwrap()
            .require_candidate()
            .expect("admitted candidate");
        match self.table.publish_checkpoint().unwrap().wait().await {
            Ok(_) => self.table.discard_local_checkpoint().await.unwrap(),
            // Protocol outcomes before CAS: the job stops and its owner cleans up.
            Err(
                error @ (EngineError::CheckpointCapacity { .. }
                | EngineError::MaintenanceDeadline { .. }
                | EngineError::ResourceExhausted { .. }),
            ) => {
                jobs.failed.push(error.to_string());
                return true;
            }
            Err(error) => panic!("compaction publication failed: {error}"),
        }
        let sample = self.table.maintenance_sample().compaction;
        jobs.commit_window.push(sample.commit_window);
        jobs.peak_io_window = jobs.peak_io_window.max(sample.io_window_bytes);
        jobs.min_input_budget = if jobs.min_input_budget == 0 {
            sample.input_budget
        } else {
            jobs.min_input_budget.min(sample.input_budget)
        };
        jobs.peak_no_benefit_entries = jobs.peak_no_benefit_entries.max(sample.no_benefit_entries);
        jobs.peak_no_benefit_bytes = jobs.peak_no_benefit_bytes.max(sample.no_benefit_bytes);
        let inputs: Vec<_> = candidate
            .inputs
            .iter()
            .filter(|entry| entry.live() > 0)
            .map(|entry| Bounds::of(entry))
            .collect();
        jobs.published += 1;
        jobs.estimated_outputs += candidate.estimated.len() as u64;
        jobs.actual_outputs += evidence.output_files as u64;
        jobs.predicted_gain += plan::gain(&inputs, &candidate.estimated, &candidate.reference);
        jobs.actual_gain += evidence.read_gain;
        jobs.estimated_input_bytes += candidate.input_bytes;
        jobs.rewritten_rows += candidate
            .inputs
            .iter()
            .map(|entry| entry.live())
            .sum::<u64>();
        // Candidate files of the fixed query set: predicted by replacing the
        // inputs with the estimated output bounds, then observed.
        let decode = |bounds: &Bounds| (cluster_id(&bounds.min), cluster_id(&bounds.max));
        let input_ranges: Vec<_> = inputs.iter().map(decode).collect();
        let mut predicted: Vec<_> = before
            .iter()
            .filter(|range| !input_ranges.contains(range))
            .copied()
            .collect();
        predicted.extend(candidate.estimated.iter().map(decode));
        let after = self.live_bounds().await;
        let total = |files: &[(u64, u64)]| {
            queries
                .candidates(files)
                .values()
                .map(|(mean, _)| *mean)
                .sum::<f64>()
        };
        let (predicted, actual, old) = (total(&predicted), total(&after), total(&before));
        jobs.predicted_candidates += old - predicted;
        jobs.actual_candidates += old - actual;
        jobs.candidate_error += (predicted - actual).abs();
        true
    }
}

/// `CP_MEASURE_WORKLOADS` (workload names) and `CP_MEASURE_SCENARIOS`
/// (`matrix`, `timing`, `pinned`, `unknown`) select comma-separated parts of a
/// run; an unset variable selects everything.
fn selected(variable: &str, name: &str) -> bool {
    std::env::var(variable).map_or(true, |list| list.split(',').any(|item| item.trim() == name))
}

fn print(case: &str, arm: &str, workload: &str, scope: &str, metric: &str, value: f64) {
    println!("REAL,{case},{arm},{workload},{scope},{metric},{value:.6}");
}

fn print_traffic(
    case: &str,
    arm: &str,
    workload: &str,
    traffic: &BTreeMap<(Phase, Request, Class), Traffic>,
) {
    for ((phase, request, class), counts) in traffic {
        let scope = format!("{phase:?}").to_lowercase();
        let name = format!("{request:?}_{class:?}").to_lowercase();
        print(
            case,
            arm,
            workload,
            &scope,
            &format!("{name}_requests"),
            counts.requests as f64,
        );
        print(
            case,
            arm,
            workload,
            &scope,
            &format!("{name}_bytes"),
            counts.bytes as f64,
        );
    }
}

fn measurement_config(directory: &tempfile::TempDir, enabled: bool) -> KivoConfig {
    let mut config = configured(directory);
    config.checkpoint.rows_per_file = ROWS_PER_FILE;
    config.checkpoint.max_files = 1024;
    config.compaction = sim::policy(2 * ROWS_PER_FILE);
    config.compaction.enabled = enabled;
    // `target_bytes` keeps its default: the compaction writer caps every
    // object at it, so it must hold the 16 MiB pack cap of the format. The
    // test rows are small, so the row target binds first.
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    config
}

/// Drives one workload through the real write path and prints its metrics.
/// Per-flush layout averages read every live row after each flush; the S3
/// case skips them to bound its request count.
async fn workload<S: DataObjects + 'static>(
    case: &str,
    arm: &str,
    name: &str,
    batches: &[Vec<u64>],
    harness: &Harness<S>,
    target_rows: usize,
    averages: bool,
) {
    let enabled = harness.table.inner.service.config.compaction.enabled;
    let queries = Queries::new(batches);
    let mut jobs = Jobs::default();
    let mut sum = Layout::default();
    let mut candidates_sum: BTreeMap<&'static str, f64> = BTreeMap::new();
    let mut flush_time = Duration::ZERO;
    for (step, keys) in batches.iter().enumerate() {
        flush_time += harness.flush(keys).await;
        if step == 0 && enabled {
            harness.objects.set_phase(Phase::Setup);
            harness
                .table
                .bind_analytics_compaction(Readers {
                    files: Arc::new(LiveFiles {
                        reader: harness.reader.clone(),
                    }),
                    rows: harness.reader.clone(),
                })
                .await
                .unwrap();
        }
        if enabled {
            for _ in 0..JOBS_PER_FLUSH {
                if !harness.compact(&queries, &mut jobs).await {
                    break;
                }
            }
        }
        if averages {
            let (layout, live) = harness.layout(target_rows).await;
            sum.add(&layout);
            for (class, (mean, _)) in queries.candidates(&live) {
                *candidates_sum.entry(class).or_default() += mean;
            }
        }
    }
    let (layout, live) = harness.layout(target_rows).await;
    for (metric, value) in layout.fields() {
        print(case, arm, name, "final", metric, value);
    }
    if averages {
        for (metric, value) in sum.divided(batches.len()).fields() {
            print(case, arm, name, "average", metric, value);
        }
    }
    for (class, (mean, max)) in queries.candidates(&live) {
        print(
            case,
            arm,
            name,
            "final",
            &format!("candidates_{class}_mean"),
            mean,
        );
        print(
            case,
            arm,
            name,
            "final",
            &format!("candidates_{class}_max"),
            max,
        );
    }
    for (class, total) in candidates_sum {
        let mean = total / batches.len() as f64;
        print(
            case,
            arm,
            name,
            "average",
            &format!("candidates_{class}_mean"),
            mean,
        );
    }
    let committed: usize = batches.iter().map(Vec::len).sum();
    let fields = [
        ("ingested_puts", committed as f64),
        ("published_jobs", jobs.published as f64),
        ("rejected_jobs", jobs.rejected as f64),
        ("budget_rejected", jobs.budget_rejected as f64),
        ("failed_jobs", jobs.failed.len() as f64),
        ("estimated_outputs", jobs.estimated_outputs as f64),
        ("actual_outputs", jobs.actual_outputs as f64),
        ("predicted_gain", jobs.predicted_gain),
        ("actual_gain", jobs.actual_gain),
        ("predicted_candidate_drop", jobs.predicted_candidates),
        ("actual_candidate_drop", jobs.actual_candidates),
        ("candidate_prediction_error", jobs.candidate_error),
        ("estimated_input_bytes", jobs.estimated_input_bytes as f64),
        ("rewritten_rows", jobs.rewritten_rows as f64),
        ("peak_io_window_bytes", jobs.peak_io_window as f64),
        ("min_input_budget", jobs.min_input_budget as f64),
        (
            "peak_no_benefit_entries",
            jobs.peak_no_benefit_entries as f64,
        ),
        ("peak_no_benefit_bytes", jobs.peak_no_benefit_bytes as f64),
        ("flush_seconds", flush_time.as_secs_f64()),
        (
            "pk_page_reads",
            harness.reader.pk_reads.load(Ordering::Acquire) as f64,
        ),
    ];
    for (metric, value) in fields {
        print(case, arm, name, "write", metric, value);
    }
    let mut windows = jobs.commit_window.clone();
    windows.sort_unstable();
    if let (Some(first), Some(last)) = (windows.first(), windows.last()) {
        print(
            case,
            arm,
            name,
            "write",
            "commit_window_min_ms",
            first.as_secs_f64() * 1e3,
        );
        let median = windows[windows.len() / 2];
        print(
            case,
            arm,
            name,
            "write",
            "commit_window_median_ms",
            median.as_secs_f64() * 1e3,
        );
        print(
            case,
            arm,
            name,
            "write",
            "commit_window_max_ms",
            last.as_secs_f64() * 1e3,
        );
    }
    // Stop facts: the rejections of the last selection check.
    let sample = harness.table.maintenance_sample().compaction;
    for rejection in Rejection::ALL {
        let metric = format!("{rejection:?}").to_lowercase();
        print(
            case,
            arm,
            name,
            "stop",
            &metric,
            sample.rejections.count(rejection) as f64,
        );
    }
    print(
        case,
        arm,
        name,
        "stop",
        "max_fanout",
        sample.max_fanout as f64,
    );
    print(
        case,
        arm,
        name,
        "stop",
        "unserviceable",
        f64::from(u8::from(sample.unserviceable)),
    );
    print(
        case,
        arm,
        name,
        "stop",
        "capacity_conflict",
        f64::from(u8::from(sample.capacity_conflict)),
    );
    print(case, arm, name, "stop", "checks", sample.checks as f64);
    for error in &jobs.failed {
        println!("FAILED_JOB,{case},{arm},{name},{error}");
    }
    print_traffic(case, arm, name, &harness.objects.snapshot());
}

#[path = "measure_scenarios.rs"]
mod scenarios;
