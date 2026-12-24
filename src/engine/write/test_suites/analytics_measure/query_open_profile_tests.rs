//! Check lazy Vortex session creation across cold and warm reads.
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, NullArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::WriteTable;
use super::analytics_checkpoint_tests::database::Database;
use super::publication_tests::{self, Memory};
use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{AnalyticsSpec, CreateOptions, PhysicalLayoutSpec, TableSpec};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::TableHistory;
use crate::query::cache_tests;

const ROWS: usize = 8160;
const SEED: usize = 47;

#[derive(Clone, Copy)]
enum Layout {
    Typed,
}

impl Layout {
    fn input(self, start: usize, len: usize) -> Put {
        let ids = start..start + len;
        let numbers = |modulus: usize| {
            Arc::new(Int64Array::from_iter_values(
                ids.clone().map(|v| (v % modulus) as i64),
            )) as ArrayRef
        };
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("site", DataType::Int64, false),
            Field::new("value", DataType::Null, true),
        ]);
        Put {
            records: RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    numbers(usize::MAX),
                    numbers(11),
                    Arc::new(NullArray::new(len)),
                ],
            )
            .unwrap(),
            timeout: None,
        }
    }

    async fn load(self, database: &Database<Memory>, files: usize) -> WriteTable {
        let mut spec: TableSpec = serde_json::from_value(json!({
            "name":"observations", "columns":{"id":{"type":"int64"},"site":{"type":"int64"}},
            "keys":{"pk":["id"],"sites":["site"]}, "primary_key":"pk","value":{"nullable":true}
        }))
        .unwrap();
        let compiled = spec
            .clone()
            .compile(
                TableHistory {
                    table_id: "profile".into(),
                    history_id: "profile".into(),
                },
                &Default::default(),
            )
            .unwrap();
        spec.analytics = Some(AnalyticsSpec {
            layout: PhysicalLayoutSpec {
                bloom_keys: vec![
                    compiled
                        .keys()
                        .iter()
                        .find(|key| key.name == "sites")
                        .unwrap()
                        .id,
                ],
                ..Default::default()
            },
            limits: AnalyticsFormatLimits::correctness_profile(),
        });
        let receipt = database
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "profile".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = database.writer(&receipt.identity).unwrap();
        cache_tests::ready(&table.inner.service.queries).await;
        // Bound the publication workspace independently of total file count.
        let per_checkpoint = ROWS / files * files.min(68);
        for base in (0..ROWS).step_by(per_checkpoint) {
            for offset in (0..per_checkpoint).step_by(480) {
                let put = self.input(base + offset, (per_checkpoint - offset).min(480));
                let outcome = table.put(put).await.unwrap();
                table.await_indexed(outcome.commit_point()).await.unwrap();
            }
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
        assert_eq!(table.maintenance_sample().base_files, files as u64);
        table
    }
}

enum Shape {
    Point,
    Narrow,
    Empty,
    Recent,
}

impl Shape {
    fn request(self, _layout: Layout, parts: usize, ordinal: usize) -> QueryRequest {
        let lower = (SEED + ordinal) % 4;
        let range = "id >= $1 AND id < $2";
        let (sql, values) = match self {
            Self::Point => (
                "SELECT id, site FROM observations WHERE id = $1".to_owned(),
                vec![lower],
            ),
            Self::Narrow => (
                format!("SELECT id, site FROM observations WHERE {range}"),
                vec![lower, lower + 4],
            ),
            Self::Empty | Self::Recent => {
                let values = if matches!(self, Self::Empty) {
                    vec![ROWS + 10, ROWS + 14]
                } else {
                    vec![ROWS, ROWS + 1024]
                };
                let sql = format!(
                    "SELECT site, count(*) AS n FROM observations WHERE {range} GROUP BY site ORDER BY n DESC,site"
                );
                (sql, values)
            }
        };
        let mut request = QueryRequest::new(sql);
        request.params = values
            .into_iter()
            .map(|v| Arc::new(Int64Array::from(vec![v as i64])) as ArrayRef)
            .collect();
        request.visibility = Visibility::Indexed;
        request.threads = NonZeroUsize::new(parts);
        request
    }
}

async fn database(dir: &tempfile::TempDir, files: usize) -> Database<Memory> {
    let mut config = publication_tests::configured(dir);
    config.threads.total = 9;
    config.threads.read_ratio = 0.67;
    config.compaction.enabled = false;
    config.query.cache.disk_bytes = 0;
    config.checkpoint.interval = Duration::ZERO;
    config.checkpoint.rows_per_file = ROWS / files;
    config.checkpoint.max_files = 68;
    config.checkpoint.zonemap_shard_rows = 64;
    config.checkpoint.memory_bytes = 128 << 20;
    config.checkpoint.resident_bytes = 256 << 20;
    config.checkpoint.temp_bytes = 128 << 20;
    config.write.maintenance_bytes += 512 << 20;
    config.analytics_write.shred_max_fields = 16;

    Database::initialize(Arc::new(Memory::default()), config, "open-profile".into())
        .await
        .unwrap()
}

async fn drain(table: &WriteTable, request: QueryRequest) -> usize {
    let mut cursor = table.query(request).await.unwrap();
    let mut rows = 0;
    while let Some(batch) = cursor.next().await.unwrap() {
        rows += batch.num_rows();
    }
    rows
}

#[tokio::test]
async fn m9_lazy_vortex_through_eof() {
    let dir = tempfile::tempdir().unwrap();
    let database = database(&dir, 4).await;
    let layout = Layout::Typed;
    let table = layout.load(&database, 4).await;
    let service = &table.inner.service.queries;
    let sessions = &service.hooks.vortex_sessions;
    let scan = || {
        let mut request = Shape::Narrow.request(layout, 4, 0);
        request.params[1] = Arc::new(Int64Array::from(vec![ROWS as i64]));
        request
    };
    cache_tests::clear(service).await;
    let before = sessions.load(Ordering::Relaxed);
    let opens = table.read_sample().scan_opens;
    let expected = ROWS - SEED % 4;
    assert_eq!(drain(&table, scan()).await, expected);
    assert!(table.read_sample().scan_opens - opens >= 4);
    assert_eq!(
        sessions.load(Ordering::Relaxed) - before,
        1,
        "shared across four cold files"
    );
    // Footer admission, then predicate and output elections can require distinct reads.
    for _ in 0..8 {
        assert_eq!(drain(&table, scan()).await, expected);
    }
    let before = sessions.load(Ordering::Relaxed);
    let opens = table.read_sample().scan_opens;
    assert_eq!(drain(&table, scan()).await, expected);
    assert_eq!(table.read_sample().scan_opens, opens);
    assert_eq!(
        sessions.load(Ordering::Relaxed),
        before,
        "warm decoded scan through EOF"
    );
    assert_eq!(drain(&table, Shape::Point.request(layout, 4, 0)).await, 1);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "decoded PK");
    assert_eq!(drain(&table, Shape::Empty.request(layout, 4, 0)).await, 0);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "all files pruned");
    let put = table.put(layout.input(ROWS, 4)).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    let before = sessions.load(Ordering::Relaxed);
    assert_eq!(drain(&table, Shape::Recent.request(layout, 4, 0)).await, 4);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "Tail-only scan");
    let mut point = Shape::Point.request(layout, 4, 0);
    point.params[0] = Arc::new(Int64Array::from(vec![ROWS as i64]));
    assert_eq!(drain(&table, point).await, 1);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "Tail PK");
    database.close().await.unwrap();
}
