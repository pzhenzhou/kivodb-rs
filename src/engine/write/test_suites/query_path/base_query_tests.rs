//! Base scans use the same last-Put-per-PK model before and after checkpoints.
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field};

use super::WriteTable;
use super::analytics_checkpoint_tests::database::Database;
use super::publication_tests::{Memory, configured};
use super::query_tests::indexed;
use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::domain::error::EngineError;
use crate::query::{QuerySnapshot, base_tests};
use crate::storage::analytics::{FileState, SelectionMode};
use crate::storage::relation;

struct Fixture {
    _dir: tempfile::TempDir,
    db: Database<Memory>,
    table: WriteTable,
    memory: Arc<Memory>,
    model: BTreeMap<i64, (i64, String)>,
    config: crate::common::config::KivoConfig,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_cache(268_435_456, 0).await
    }

    async fn with_cache(memory_bytes: u64, disk_bytes: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.checkpoint.rows_per_file = 80_000;
        config.checkpoint.max_rows = 80_000;
        config.checkpoint.memory_bytes = 512 << 20;
        config.checkpoint.temp_bytes = 256 << 20;
        config.checkpoint.max_object_bytes = 64 << 20;
        config.write.maintenance_bytes = 1 << 30;
        // The current index model retains a conservative path-copy charge per
        // revision until checkpoint. These are ledger bounds, not allocations.
        config.write.index_retained_bytes = 64 << 30;
        config.write.index_retained_global_bytes = 128 << 30;
        config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
        config.write.index_handoff_pool_bytes = 256 << 30;
        config.dynamic.max_input_bytes = 64 << 20;
        config.dynamic.max_output_bytes = 64 << 20;
        // A tiny per-request limit can reach scan reservations after admission.
        config.query.operator_min_bytes = 1;
        config.query.cache.memory_bytes = memory_bytes;
        config.query.cache.disk_bytes = disk_bytes;
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(memory.clone(), config.clone(), "base-query".into())
            .await
            .unwrap();
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name":"base_model", "columns":{"id":{"type":"int64"}},
            "keys":{"pk":["id"]}, "primary_key":"pk",
            "value":{"mode":"nested","fields":{"at":{"type":"timestamp_us_utc"},"label":{"type":"utf8"}}}
        })).unwrap();
        let created = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create-base".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        // Hit and read counts below assume a recovered cache.
        crate::query::cache_tests::ready(&table.inner.service.queries).await;
        Self {
            _dir: dir,
            db,
            table,
            memory,
            model: BTreeMap::new(),
            config,
        }
    }

    async fn put(&mut self, keys: Vec<i64>, generation: i64) {
        // Bound each admitted Put by the existing Q workspace budget. A single
        // checkpoint still combines these batches into the large test file.
        for keys in keys.chunks(512) {
            self.put_chunk(keys.to_vec(), generation).await;
        }
    }

    async fn put_chunk(&mut self, keys: Vec<i64>, generation: i64) {
        let values: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(row, &key)| {
                let time = generation * 1_000_000 + row as i64;
                // Distinct strings keep the wide projection observably wider.
                let label = format!(
                    "{key}-{time}-{:016x}-{}",
                    key.wrapping_mul(7919),
                    "payload".repeat(8)
                );
                (time, label)
            })
            .collect();
        for (&key, value) in keys.iter().zip(&values) {
            self.model.insert(key, value.clone());
        }
        let time: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from_iter_values(values.iter().map(|v| v.0))
                .with_timezone("UTC"),
        );
        let label: ArrayRef = Arc::new(StringArray::from_iter_values(values.iter().map(|v| &v.1)));
        let nested = StructArray::new(
            vec![
                Field::new("at", time.data_type().clone(), false),
                Field::new("label", DataType::Utf8, false),
            ]
            .into(),
            vec![time, label],
            None,
        );
        let records = RecordBatch::try_new(
            relation::table_schema(&self.table.inner.definition),
            vec![Arc::new(Int64Array::from(keys)), Arc::new(nested)],
        )
        .unwrap();
        let result = self
            .table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        self.table
            .await_indexed(result.commit_point())
            .await
            .unwrap();
    }

    async fn checkpoint(&self) {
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
    }

    fn files(&self) -> Vec<FileState> {
        self.table
            .read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
    }

    fn reset_reads(&self) {
        self.memory.ranges.lock().unwrap().requests.clear();
    }

    async fn read(&self, sql: &str) -> Vec<RecordBatch> {
        let mut cursor = self
            .table
            .query(QueryRequest {
                threads: NonZeroUsize::new(2),
                ..indexed(sql)
            })
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    fn check(&self, batches: &[RecordBatch]) {
        let schema = relation::table_schema(&self.table.inner.definition);
        let mut actual = Vec::new();
        for batch in batches {
            assert_eq!(batch.schema(), schema);
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let nested = batch
                .column(1)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let times = nested
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            let labels = nested
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                actual.push((
                    ids.value(row),
                    (times.value(row), labels.value(row).to_owned()),
                ));
            }
        }
        actual.sort_by_key(|row| row.0);
        let expected: Vec<_> = self
            .model
            .iter()
            .map(|(&key, value)| (key, value.clone()))
            .collect();
        assert_eq!(actual.len(), expected.len(), "visible row count");
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual, expected);
        }
    }

    async fn check_sql(&self) {
        self.check(&self.read("SELECT * FROM base_model").await);
        let batches = self.read("SELECT count(*) FROM base_model").await;
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, self.model.len() as i64);
    }
}

// Multi-thread runtimes exercise the production read/checkpoint executors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_1_base_nested_schema_matches_last_put_model() {
    let mut fixture = Fixture::new().await;
    fixture.put(vec![5, 1, 5, 8, 3], 0).await;
    fixture.checkpoint().await;
    assert!(
        fixture
            .table
            .read_view()
            .unwrap()
            .roots
            .live_pages()
            .next()
            .is_none()
    );
    fixture.reset_reads();
    crate::query::cache_tests::clear(&fixture.table.inner.service.queries).await;
    fixture.check_sql().await;
    assert!(!fixture.memory.ranges.lock().unwrap().requests.is_empty());
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_2_overlay_and_flat_deletions_cross_page_and_task_boundaries() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..65_540).collect(), 0).await;
    fixture.checkpoint().await;
    assert_eq!(fixture.files().len(), 1);
    fixture.check_sql().await;
    fixture
        .put(
            vec![0, 16_383, 16_384, 32_767, 32_768, 65_535, 65_536, 65_539],
            1,
        )
        .await;
    fixture.check_sql().await;
    fixture.checkpoint().await;
    assert!(
        fixture
            .files()
            .iter()
            .any(|file| matches!(file.deleted().mode(), SelectionMode::Flat(_)))
    );
    fixture.check_sql().await;
    // Merge persistent deletions with a new overlay, not only each on its own.
    fixture.put(vec![1, 16_385, 65_537], 2).await;
    fixture.check_sql().await;
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_3_ranges_share_one_deletion_read() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..20_000).collect(), 0).await;
    fixture.checkpoint().await;
    fixture.put(vec![3, 16_384, 19_999], 1).await;
    fixture.checkpoint().await;
    fixture.reset_reads();
    crate::query::cache_tests::clear(&fixture.table.inner.service.queries).await;
    let sample_before = fixture.table.read_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let sample_after = fixture.table.read_sample();
    let files = fixture.files();
    assert_eq!(
        sample_after.scan_opens - sample_before.scan_opens,
        files.len() as u64,
        "each candidate base file must open once even when row_count > 16,384"
    );
    assert_eq!(
        fixture
            .read("SELECT id FROM base_model LIMIT 10")
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        10
    );
    let large = files
        .iter()
        .find(|f| f.data().row_count() > 16_384)
        .unwrap();
    let SelectionMode::Flat(deletion) = large.deleted().mode() else {
        panic!("expected flat deletion");
    };
    assert_eq!(
        fixture
            .memory
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|r| r.key.as_str() == deletion.key())
            .count(),
        1
    );
    base_tests::assert_range_tasks(
        &fixture.table.inner.service.queries,
        QuerySnapshot::new(fixture.table.read_view().unwrap(), None),
    )
    .await;
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_4_fully_hidden_files_do_not_read_data() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..32).collect(), 0).await;
    fixture.checkpoint().await;
    let old = fixture.files()[0].data().data().key().to_owned();
    fixture.put((0..32).collect(), 1).await;
    for persistent in [false, true] {
        if persistent {
            fixture.checkpoint().await;
        }
        fixture.reset_reads();
        fixture.check_sql().await;
        assert_eq!(
            fixture
                .memory
                .ranges
                .lock()
                .unwrap()
                .requests
                .iter()
                .filter(|r| r.key.as_str() == old)
                .count(),
            0
        );
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_5_segment_corruption_rereads_once_then_fails() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    let snapshot = || QuerySnapshot::new(fixture.table.read_view().unwrap(), None);
    let batches = base_tests::e7(
        &fixture.table.inner.service.queries,
        snapshot(),
        fixture.memory.clone(),
        1,
    )
    .await
    .unwrap();
    fixture.check(&batches);
    let error = base_tests::e7(
        &fixture.table.inner.service.queries,
        snapshot(),
        fixture.memory.clone(),
        usize::MAX,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, EngineError::Corruption { ref reason } if reason.contains(fixture.files()[0].data().data().key()) && reason.contains("segment") && reason.contains("after one re-read")),
        "{error:?}"
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_6_projection_reads_fewer_bytes_without_internal_columns() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    fixture.reset_reads();
    crate::query::cache_tests::clear(&fixture.table.inner.service.queries).await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let wide: u64 = fixture
        .memory
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|r| r.range.end - r.range.start)
        .sum();
    fixture.reset_reads();
    crate::query::cache_tests::clear(&fixture.table.inner.service.queries).await;
    let batches = fixture.read("SELECT id FROM base_model").await;
    let mut actual = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "id");
        actual.extend(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied(),
        );
    }
    actual.sort();
    assert_eq!(actual, fixture.model.keys().copied().collect::<Vec<_>>());
    let narrow: u64 = fixture
        .memory
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|r| r.range.end - r.range.start)
        .sum();
    assert!(narrow < wide, "narrow={narrow}, wide={wide}");
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b2_7_scan_failures_resources_and_metrics() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    base_tests::unavailable(
        &fixture.table.inner.service.queries,
        QuerySnapshot::new(fixture.table.read_view().unwrap(), None),
    )
    .await;
    let mut cursor = fixture
        .table
        .query(QueryRequest {
            memory_bytes: Some(1),
            ..indexed("SELECT * FROM base_model")
        })
        .await
        .unwrap();
    assert!(matches!(
        cursor.next().await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    drop(cursor);
    crate::query::cache_tests::clear(&fixture.table.inner.service.queries).await;
    fixture.reset_reads();
    let before = fixture.table.read_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let after = fixture.table.read_sample();
    assert_eq!(
        after.scan_files - before.scan_files,
        fixture.files().len() as u64
    );
    base_tests::check_segment_bytes(
        &fixture.memory,
        &fixture.files(),
        after.scan_bytes - before.scan_bytes,
    );
    // A terminal cursor can outlive the database.
    let mut cursor = fixture
        .table
        .query(indexed("SELECT * FROM base_model"))
        .await
        .unwrap();
    while cursor.next().await.unwrap().is_some() {}
    let registry = fixture.table.inner.service.queries.clone();
    fixture.db.close().await.unwrap();
    assert!(cursor.next().await.unwrap().is_none());
    assert!(registry.list().unwrap().is_empty());
}

#[path = "cache_query_tests.rs"]
mod cache_tests;
