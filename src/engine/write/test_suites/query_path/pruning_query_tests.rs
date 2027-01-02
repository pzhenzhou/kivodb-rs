//! File pruning is checked against rows supplied to real checkpoints.
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use tokio::sync::Semaphore;
use tokio::task;

use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{AnalyticsSpec, CreateOptions, PhysicalLayoutSpec, TableSpec};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::TableHistory;
use crate::common::schema::ValueMode;
use crate::domain::error::EngineError;
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    VerifiedBytes, WriteCondition,
};
use crate::query::cache_tests;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::relation;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::{Memory, configured};
use crate::write::{WriteTable, query_tests};

struct Row {
    id: i64,
    optional: Option<i64>,
    label: String,
    score: f64,
}

struct Fixture {
    _scan: crate::query::pk_tests::ScanOnly,
    _dir: tempfile::TempDir,
    db: Database<BloomStore>,
    table: WriteTable,
    memory: Arc<Memory>,
    faults: Arc<Faults>,
    groups: Vec<Vec<Row>>,
}

enum Pruning {
    Exact,
    Unknown,
}

#[derive(Debug, PartialEq, Eq)]
struct Reads {
    files: u64,
    requests: usize,
    bytes: u64,
    object_bytes: u64,
}

impl Fixture {
    async fn new(mode: ValueMode, bloom_keys: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.compaction.enabled = false;
        config.query.cache.disk_bytes = if bloom_keys.is_empty() { 0 } else { 128 << 20 };
        config.query.read_retry.attempts = 1;
        let memory = Arc::new(Memory::default());
        let faults = Arc::new(Faults::default());
        let store = Arc::new(BloomStore {
            memory: memory.clone(),
            faults: faults.clone(),
        });
        let db = Database::initialize(store, config, "pruning".into())
            .await
            .unwrap();
        let value = if mode == ValueMode::Dynamic {
            serde_json::json!({"mode":"dynamic","nullable":true})
        } else {
            serde_json::json!({"mode":"nested","fields":{
                "at":{"type":"int64"}, "label":{"type":"utf8"},
                "optional":{"type":"int64","nullable":true}, "score":{"type":"float64"}
            }})
        };
        let mut spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name":"pruning_model", "columns":{"id":{"type":"int64"},"ts":{"type":"timestamp_us_utc"}},
            "keys":{"pk":["id"],"times":["ts"]}, "primary_key":"pk", "value":value
        })).unwrap();
        let compiled = spec
            .clone()
            .compile(
                TableHistory {
                    table_id: "fixture".into(),
                    history_id: "fixture".into(),
                },
                &Default::default(),
            )
            .unwrap();
        spec.analytics = Some(AnalyticsSpec {
            layout: PhysicalLayoutSpec {
                bloom_keys: bloom_keys
                    .iter()
                    .map(|name| {
                        compiled
                            .keys()
                            .iter()
                            .find(|key| key.name == *name)
                            .unwrap()
                            .id
                    })
                    .collect(),
                ..Default::default()
            },
            limits: AnalyticsFormatLimits::correctness_profile(),
        });
        let created = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create-pruning".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let scan = crate::query::pk_tests::ScanOnly::new(table.identity());
        cache_tests::ready(&table.inner.service.queries).await;
        Self {
            _scan: scan,
            _dir: dir,
            db,
            table,
            memory,
            faults,
            groups: Vec::new(),
        }
    }

    async fn append_file(&mut self) {
        let group = self.groups.len();
        let rows: Vec<_> = (0..4)
            .map(|offset| {
                let id = (group * 10 + offset) as i64;
                Row {
                    id,
                    optional: (group != 0).then_some(id),
                    label: format!(
                        "{}-{id}",
                        "x".repeat(self.table.inner.definition.limits().max_key_bytes + 1)
                    ),
                    score: id as f64 + 0.5,
                }
            })
            .collect();
        self.append_rows(rows).await;
    }

    async fn append_rows(&mut self, rows: Vec<Row>) {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.id)));
        let times: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.id))
                .with_timezone("UTC"),
        );
        let value: ArrayRef = if self.table.inner.definition.value_mode() == ValueMode::Dynamic {
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.optional.map(|id| format!("{{\"score\":{id}}}")))
                    .collect::<Vec<_>>(),
            ))
        } else {
            let values: Vec<ArrayRef> = vec![
                ids.clone(),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|row| row.label.as_str()),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.optional).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from_iter_values(
                    rows.iter().map(|row| row.score),
                )),
            ];
            Arc::new(StructArray::new(
                vec![
                    Field::new("at", DataType::Int64, false),
                    Field::new("label", DataType::Utf8, false),
                    Field::new("optional", DataType::Int64, true),
                    Field::new("score", DataType::Float64, false),
                ]
                .into(),
                values,
                None,
            ))
        };
        let schema = if self.table.inner.definition.value_mode() == ValueMode::Dynamic {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("ts", times.data_type().clone(), false),
                Field::new("value", DataType::Utf8, true),
            ]))
        } else {
            relation::table_schema(&self.table.inner.definition)
        };
        let records = RecordBatch::try_new(schema, vec![ids, times, value]).unwrap();
        let outcome = self
            .table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        self.table
            .await_indexed(outcome.commit_point())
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
        self.groups.push(rows);
        let view = self.table.read_view().unwrap();
        assert_eq!(
            view.directories()
                .unwrap()
                .files
                .as_ref()
                .unwrap()
                .files()
                .unwrap()
                .len(),
            self.groups.len(),
            "one file per input group"
        );
    }

    async fn check(
        &self,
        label: &str,
        predicate: &str,
        matches: impl Fn(&Row) -> bool,
        pruning: Pruning,
    ) -> Reads {
        cache_tests::clear(&self.table.inner.service.queries).await;
        self.memory.reads.lock().unwrap().clear();
        self.memory.ranges.lock().unwrap().requests.clear();
        let view = self.table.read_view().unwrap();
        let files = view.directories().unwrap().files.as_ref().unwrap().clone();
        drop(view);
        let directory = &files.directory;
        let decoded = directory.materialized_count();
        let before = self.table.read_sample();
        let mut cursor = self
            .table
            .query(QueryRequest {
                visibility: Visibility::Indexed,
                threads: NonZeroUsize::new(1),
                ..QueryRequest::new(format!("SELECT id FROM pruning_model WHERE {predicate}"))
            })
            .await
            .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            actual.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        drop(cursor);
        while query_tests::readers(&self.table) != 0
            || !self.table.inner.service.queries.list().unwrap().is_empty()
        {
            task::yield_now().await;
        }
        actual.sort_unstable();
        let expected: Vec<_> = self
            .groups
            .iter()
            .flatten()
            .filter(|row| matches(row))
            .map(|row| row.id)
            .collect();
        assert_eq!(actual, expected, "{label}: result model");
        let after = self.table.read_sample();
        let observed_bytes = object_bytes(&self.memory);
        let reads = Reads {
            files: after.scan_files - before.scan_files,
            requests: self.memory.reads.lock().unwrap().len()
                + self.memory.ranges.lock().unwrap().requests.len(),
            bytes: after.scan_bytes - before.scan_bytes,
            object_bytes: observed_bytes,
        };
        let expected_files = self
            .groups
            .iter()
            .filter(|rows| matches!(pruning, Pruning::Unknown) || rows.iter().any(&matches))
            .count() as u64;
        println!(
            "{label}: groups={} result_rows={} {reads:?}",
            self.groups.len(),
            actual.len()
        );
        let decoded = directory.materialized_count() - decoded;
        assert_eq!(
            decoded as u64, expected_files,
            "{label}: full file descriptors"
        );
        assert_eq!(reads.files, expected_files, "{label}: scan_files model");
        reads
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t1_statistics_prune_files_and_reads_follow_the_model() {
    let mut fixture = Fixture::new(ValueMode::Nested, &[]).await;
    for _ in 0..3 {
        fixture.append_file().await;
    }
    let range = "ts < TIMESTAMP '1970-01-01T00:00:00.000010Z'";
    let before = fixture
        .check("T1 range", range, |row| row.id < 10, Pruning::Exact)
        .await;
    fixture
        .check("T1 equality", "id = 20", |row| row.id == 20, Pruning::Exact)
        .await;
    fixture
        .check(
            "T1 IS NULL",
            "value.optional IS NULL",
            |row| row.optional.is_none(),
            Pruning::Exact,
        )
        .await;
    fixture
        .check(
            "T1 IS NOT NULL",
            "value.optional IS NOT NULL",
            |row| row.optional.is_some(),
            Pruning::Exact,
        )
        .await;
    fixture
        .check(
            "T1 IN",
            "id IN (0, 20)",
            |row| [0, 20].contains(&row.id),
            Pruning::Exact,
        )
        .await;
    fixture
        .check(
            "T1 OR",
            "id < 4 OR id >= 20",
            |row| row.id < 4 || row.id >= 20,
            Pruning::Exact,
        )
        .await;
    fixture
        .check(
            "T1 NOT",
            "NOT (id >= 10)",
            |row| row.id < 10,
            Pruning::Exact,
        )
        .await;
    fixture
        .check(
            "T1 cross type",
            "id < CAST(10 AS DECIMAL(20, 0))",
            |row| row.id < 10,
            Pruning::Exact,
        )
        .await;
    for _ in 0..2 {
        fixture.append_file().await;
    }
    let after = fixture
        .check("T1 extended", range, |row| row.id < 10, Pruning::Exact)
        .await;
    assert_eq!(
        after, before,
        "out-of-range files do not add reads or scan bytes"
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t2_nested_fields_prune_files_and_reads_follow_the_model() {
    let mut fixture = Fixture::new(ValueMode::Nested, &[]).await;
    for _ in 0..3 {
        fixture.append_file().await;
    }
    let before = fixture
        .check(
            "T2 nested",
            "value.at < 10",
            |row| row.id < 10,
            Pruning::Exact,
        )
        .await;
    for _ in 0..2 {
        fixture.append_file().await;
    }
    let after = fixture
        .check(
            "T2 extended",
            "value.at < 10",
            |row| row.id < 10,
            Pruning::Exact,
        )
        .await;
    assert_eq!(
        after, before,
        "out-of-range files do not add nested-field reads"
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t3_unknown_statistics_keep_files() {
    let mut fixture = Fixture::new(ValueMode::Nested, &[]).await;
    for _ in 0..3 {
        fixture.append_file().await;
    }
    let label = &fixture.groups[0][0].label;
    fixture
        .check(
            "T3 oversized",
            &format!("value.label = '{label}'"),
            |row| row.label == *label,
            Pruning::Unknown,
        )
        .await;
    fixture
        .check(
            "T3 Float64",
            "value.score = 0.5",
            |row| row.score == 0.5,
            Pruning::Unknown,
        )
        .await;
    fixture.db.close().await.unwrap();
    let mut fixture = Fixture::new(ValueMode::Dynamic, &[]).await;
    for _ in 0..3 {
        fixture.append_file().await;
    }
    fixture
        .check(
            "T3 Dynamic",
            "value IS NOT NULL",
            |row| row.optional.is_some(),
            Pruning::Unknown,
        )
        .await;
    fixture.db.close().await.unwrap();
}

#[derive(Clone, Copy, Default)]
enum ReadFault {
    #[default]
    None,
    Unavailable,
    Corrupt,
    Hold,
    HoldFirst(usize),
}

// SeqCst gives the fixture one observable event order across query workers.
struct Faults {
    action: Mutex<ReadFault>,
    calls: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    completed: AtomicUsize,
    entered: Semaphore,
    release: Semaphore,
    finished: Semaphore,
}

impl Default for Faults {
    fn default() -> Self {
        Self {
            action: Mutex::new(ReadFault::None),
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            finished: Semaphore::new(0),
        }
    }
}

struct ActiveRead<'a>(&'a Faults);
impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct BloomStore {
    memory: Arc<Memory>,
    faults: Arc<Faults>,
}

impl MetadataObjects for BloomStore {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.memory.read(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.memory.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.memory.close().await;
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        if !pin.key.as_str().contains("/bloom-") {
            return self.memory.read_range(pin, start, end, limit).await;
        }
        let ordinal = self.faults.calls.fetch_add(1, Ordering::SeqCst);
        let active = self.faults.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.faults.peak.fetch_max(active, Ordering::SeqCst);
        let _active = ActiveRead(&self.faults);
        let action = *self.faults.action.lock().unwrap();
        if matches!(action, ReadFault::Hold)
            || matches!(action, ReadFault::HoldFirst(first) if ordinal == first)
        {
            self.faults.entered.add_permits(1);
            self.faults.release.acquire().await.unwrap().forget();
        }
        let result = if matches!(action, ReadFault::Unavailable) {
            Err(ObjectError::Transient(
                "injected Bloom read unavailable".into(),
            ))
        } else {
            self.memory
                .read_range(pin, start, end, limit)
                .await
                .map(|bytes| {
                    if matches!(action, ReadFault::Corrupt) {
                        let mut bytes = bytes.to_vec();
                        bytes[0] ^= 1;
                        Bytes::from(bytes)
                    } else {
                        bytes
                    }
                })
        };
        self.faults.completed.fetch_add(1, Ordering::SeqCst);
        if matches!(action, ReadFault::HoldFirst(_)) {
            self.faults.finished.add_permits(1);
        }
        result
    }
}

impl DataObjects for BloomStore {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.memory.put_data(key, bytes).await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        self.memory.verify_data(key, length, digest).await
    }

    fn version_bytes(&self) -> usize {
        self.memory.version_bytes()
    }
}

async fn bloom_fixture() -> Fixture {
    let mut fixture = Fixture::new(ValueMode::Nested, &["pk"]).await;
    // The first file is rejected by min/max. The other files have overlapping
    // bounds, so only membership can distinguish equality/IN candidates.
    for group in [-100, 0, 1, 2] {
        let rows = (0..4)
            .map(|offset| {
                let id = group + offset * 10;
                Row {
                    id,
                    optional: Some(id),
                    label: "Bloom fixture".into(),
                    score: id as f64,
                }
            })
            .collect();
        fixture.append_rows(rows).await;
    }
    fixture
}

enum CacheState {
    Cold,
    Warm,
}

async fn check_bloom(
    fixture: &Fixture,
    label: &str,
    predicate: &str,
    matches: impl Fn(&Row) -> bool,
    cache: CacheState,
    partitions: usize,
) -> Reads {
    if matches!(cache, CacheState::Cold) {
        cache_tests::clear(&fixture.table.inner.service.queries).await;
    }
    if matches!(cache, CacheState::Warm) {
        cache_tests::flush_bytes(&fixture.table.inner.service.queries).await;
    }
    fixture.memory.ranges.lock().unwrap().requests.clear();
    fixture.memory.reads.lock().unwrap().clear();
    let calls = fixture.faults.calls.load(Ordering::SeqCst);
    let before = fixture.table.read_sample();
    let mut cursor = fixture
        .table
        .query(QueryRequest {
            visibility: Visibility::Indexed,
            threads: NonZeroUsize::new(partitions),
            ..QueryRequest::new(format!("SELECT id FROM pruning_model WHERE {predicate}"))
        })
        .await
        .unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        actual.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    drop(cursor);
    while query_tests::readers(&fixture.table) != 0 || !fixture.db.queries().unwrap().is_empty() {
        task::yield_now().await;
    }
    actual.sort_unstable();
    let mut expected: Vec<_> = fixture
        .groups
        .iter()
        .flatten()
        .filter(|row| matches(row))
        .map(|row| row.id)
        .collect();
    expected.sort_unstable();
    assert_eq!(actual, expected, "{label}: result model");
    let after = fixture.table.read_sample();
    let observed_bytes = object_bytes(&fixture.memory);
    let reads = Reads {
        files: after.scan_files - before.scan_files,
        requests: fixture.memory.ranges.lock().unwrap().requests.len()
            + fixture.memory.reads.lock().unwrap().len(),
        bytes: after.scan_bytes - before.scan_bytes,
        object_bytes: observed_bytes,
    };
    let blooms = fixture.faults.calls.load(Ordering::SeqCst) - calls;
    println!(
        "{label}: result_rows={} bloom_requests={blooms} {reads:?}",
        actual.len()
    );
    assert_eq!(
        reads.files,
        if matches!(cache, CacheState::Warm) {
            0
        } else {
            fixture
                .groups
                .iter()
                .filter(|rows| rows.iter().any(&matches))
                .count() as u64
        },
        "{label}: scan_files model"
    );
    if matches!(cache, CacheState::Warm) {
        assert_eq!(blooms, 0, "warm Bloom cache");
        assert_eq!(reads.requests, 0, "warm query cache");
    }
    reads
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t4_bloom_equality_in_and_cache_follow_model() {
    let fixture = bloom_fixture().await;
    let before = fixture.faults.calls.load(Ordering::SeqCst);
    check_bloom(
        &fixture,
        "T4 equality",
        "id = 11",
        |row| row.id == 11,
        CacheState::Cold,
        1,
    )
    .await;
    let candidates = fixture
        .groups
        .iter()
        .filter(|rows| {
            rows.iter().map(|row| row.id).min().unwrap() <= 11
                && rows.iter().map(|row| row.id).max().unwrap() >= 11
        })
        .count();
    assert_eq!(
        fixture.faults.calls.load(Ordering::SeqCst) - before,
        candidates,
        "only min/max survivors read Bloom"
    );
    let cache = fixture.table.inner.service.queries.read_cache();
    assert_eq!(cache.bloom_decodes(), candidates);
    check_bloom(
        &fixture,
        "T4 warm",
        "id = 11",
        |row| row.id == 11,
        CacheState::Warm,
        1,
    )
    .await;
    assert_eq!(
        cache.bloom_decodes(),
        candidates,
        "warm query decoded a Bloom"
    );
    check_bloom(
        &fixture,
        "T4 IN",
        "id IN (11, 21)",
        |row| [11, 21].contains(&row.id),
        CacheState::Cold,
        1,
    )
    .await;
    check_bloom(
        &fixture,
        "T4 OR",
        "id = 11 OR id = 21",
        |row| [11, 21].contains(&row.id),
        CacheState::Cold,
        1,
    )
    .await;
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t4_bloom_not_in_retains_matching_rows() {
    let fixture = bloom_fixture().await;
    check_bloom(
        &fixture,
        "T4 NOT IN",
        "id NOT IN (11, 21)",
        |row| ![11, 21].contains(&row.id),
        CacheState::Cold,
        1,
    )
    .await;
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t5_bloom_failure_scans_min_max_survivors() {
    let fixture = bloom_fixture().await;
    for action in [ReadFault::Unavailable, ReadFault::Corrupt] {
        cache_tests::clear(&fixture.table.inner.service.queries).await;
        *fixture.faults.action.lock().unwrap() = action;
        let before = fixture.faults.calls.load(Ordering::SeqCst);
        let sample = fixture.table.read_sample();
        let result = fixture
            .table
            .query(QueryRequest {
                visibility: Visibility::Indexed,
                threads: NonZeroUsize::new(1),
                ..QueryRequest::new("SELECT id FROM pruning_model WHERE id = 11")
            })
            .await;
        let mut cursor = result.unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            actual.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        drop(cursor);
        assert_eq!(actual, [11]);
        let attempts = fixture.faults.calls.load(Ordering::SeqCst) - before;
        assert_eq!(attempts, 3);
        assert_eq!(
            fixture.table.read_sample().scan_files - sample.scan_files,
            3
        );
        assert_eq!(fixture.faults.active.load(Ordering::SeqCst), 0);
    }
    *fixture.faults.action.lock().unwrap() = ReadFault::None;
    check_bloom(
        &fixture,
        "T5 recovered",
        "id = 11",
        |row| row.id == 11,
        CacheState::Cold,
        1,
    )
    .await;
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t5_bloom_cancellation_drains_accepted_reads() {
    let fixture = bloom_fixture().await;
    cache_tests::clear(&fixture.table.inner.service.queries).await;
    *fixture.faults.action.lock().unwrap() = ReadFault::Hold;
    let calls = fixture.faults.calls.load(Ordering::SeqCst);
    let completed = fixture.faults.completed.load(Ordering::SeqCst);
    let running = task::spawn({
        let table = fixture.table.clone();
        async move {
            let mut cursor = table
                .query(QueryRequest {
                    visibility: Visibility::Indexed,
                    threads: NonZeroUsize::new(2),
                    ..QueryRequest::new("SELECT id FROM pruning_model WHERE id = 11")
                })
                .await?;
            cursor.next().await
        }
    });
    fixture
        .faults
        .entered
        .acquire_many(2)
        .await
        .unwrap()
        .forget();
    assert_eq!(
        fixture.faults.active.load(Ordering::SeqCst),
        2,
        "partition bound"
    );
    assert_eq!(fixture.faults.peak.load(Ordering::SeqCst), 2);
    let query = fixture.db.queries().unwrap().pop().unwrap();
    fixture.db.cancel_query(query.id).unwrap();
    assert!(
        !running.is_finished(),
        "accepted reads remain owned until released"
    );
    assert_eq!(query_tests::readers(&fixture.table), 1);
    assert_eq!(fixture.db.queries().unwrap().len(), 1);
    fixture.faults.release.add_permits(2);
    let result = running.await.unwrap();
    assert!(
        matches!(result, Err(EngineError::Cancelled)),
        "T5 cancellation classification: {result:?}"
    );
    while query_tests::readers(&fixture.table) != 0 || !fixture.db.queries().unwrap().is_empty() {
        task::yield_now().await;
    }
    assert_eq!(
        fixture.faults.calls.load(Ordering::SeqCst) - calls,
        2,
        "cancelled query starts no third read"
    );
    assert_eq!(
        fixture.faults.completed.load(Ordering::SeqCst) - completed,
        2
    );
    assert_eq!(fixture.faults.active.load(Ordering::SeqCst), 0);
    println!("T5 cancelled: bloom_requests=2 peak=2 completed=2 readers=0 registered=0");
    fixture.db.close().await.unwrap();
}

fn object_bytes(memory: &Memory) -> u64 {
    let ranges = memory
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|read| read.range.end - read.range.start)
        .sum::<u64>();
    let keys = memory.reads.lock().unwrap().clone();
    let objects = memory.objects.lock().unwrap();
    ranges
        + keys
            .iter()
            .map(|key| objects.get(key).unwrap().identity.length)
            .sum::<u64>()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t4_bloom_out_of_order_reads_preserve_file_positions() {
    let fixture = Arc::new(bloom_fixture().await);
    let first = fixture.faults.calls.load(Ordering::SeqCst);
    *fixture.faults.action.lock().unwrap() = ReadFault::HoldFirst(first);
    let running = task::spawn({
        let fixture = fixture.clone();
        async move {
            check_bloom(
                &fixture,
                "T4 reordered",
                "id = 11",
                |row| row.id == 11,
                CacheState::Cold,
                2,
            )
            .await
        }
    });
    fixture.faults.entered.acquire().await.unwrap().forget();
    // The matching file and the third candidate finish while the first read
    // remains accepted. A completion-order vector would use the wrong file.
    fixture
        .faults
        .finished
        .acquire_many(2)
        .await
        .unwrap()
        .forget();
    assert!(!running.is_finished());
    assert_eq!(fixture.faults.active.load(Ordering::SeqCst), 1);
    fixture.faults.release.add_permits(1);
    running.await.unwrap();
    assert_eq!(fixture.faults.calls.load(Ordering::SeqCst) - first, 3);
    assert_eq!(fixture.faults.peak.load(Ordering::SeqCst), 2);
    fixture.db.close().await.unwrap();
}
