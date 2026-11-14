//! File pruning is checked against rows supplied to real checkpoints.
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use tokio::task;

use crate::api::{Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::common::schema::ValueMode;
use crate::query::cache_tests;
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
    _dir: tempfile::TempDir,
    db: Database<Memory>,
    table: WriteTable,
    memory: Arc<Memory>,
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
}

impl Fixture {
    async fn new(mode: ValueMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.compaction.enabled = false;
        config.query.cache.disk_bytes = 0;
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(memory.clone(), config, "pruning".into())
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
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name":"pruning_model", "columns":{"id":{"type":"int64"},"ts":{"type":"timestamp_us_utc"}},
            "keys":{"pk":["id"],"times":["ts"]}, "primary_key":"pk", "value":value
        })).unwrap();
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
        cache_tests::ready(&table.inner.service.queries).await;
        Self {
            _dir: dir,
            db,
            table,
            memory,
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
        let outcome = self.table.put(Put { records }).await.unwrap();
        self.table
            .await_queryable(outcome.revision())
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
        let reads = Reads {
            files: after.scan_files - before.scan_files,
            requests: self.memory.reads.lock().unwrap().len()
                + self.memory.ranges.lock().unwrap().requests.len(),
            bytes: after.scan_bytes - before.scan_bytes,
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
        assert_eq!(reads.files, expected_files, "{label}: scan_files model");
        reads
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t1_statistics_prune_files_and_reads_follow_the_model() {
    let mut fixture = Fixture::new(ValueMode::Nested).await;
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
    let mut fixture = Fixture::new(ValueMode::Nested).await;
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
    let mut fixture = Fixture::new(ValueMode::Nested).await;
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
    let mut fixture = Fixture::new(ValueMode::Dynamic).await;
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
