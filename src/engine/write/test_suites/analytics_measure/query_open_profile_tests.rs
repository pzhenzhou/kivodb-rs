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

    async fn create(self, database: &Database<Memory>) -> WriteTable {
        let spec: TableSpec = serde_json::from_value(json!({
            "name":"observations", "columns":{"id":{"type":"int64"},"site":{"type":"int64"}},
            "keys":{"pk":["id"],"sites":["site"]}, "primary_key":"pk","value":{"nullable":true}
        }))
        .unwrap();
        create_with_bloom(database, spec, "sites").await
    }

    async fn load(self, database: &Database<Memory>, files: usize) -> WriteTable {
        let table = self.create(database).await;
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

#[tokio::test]
async fn m9_reopen_publish_and_reopen_at_512_mib() {
    for shard_rows in [2, 64] {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(Memory::default());
        let mut config = publication_tests::configured(&dir);
        config.threads.total = 9;
        config.threads.read_ratio = 0.67;
        config.compaction.enabled = false;
        config.checkpoint.interval = Duration::ZERO;
        config.checkpoint.max_rows = 65537;
        config.checkpoint.rows_per_file = 65537;
        config.checkpoint.zonemap_shard_rows = shard_rows;
        config.query.cache.disk_bytes = 0;
        config.resources.memory_limit = Some(512 << 20);
        config.resolve_resources().unwrap();
        let db = Database::initialize(objects.clone(), config.clone(), "recovery".into())
            .await
            .unwrap();
        let table = Layout::Typed.create(&db).await;
        let identity = table.identity().clone();
        let mut rows = 0;
        for len in [65537, 512, 512, 512, 512] {
            for i in (0..len).step_by(480) {
                let point = table
                    .put(Layout::Typed.input(rows + i, (len - i).min(480)))
                    .await
                    .unwrap()
                    .commit_point();
                table.await_indexed(point).await.unwrap();
            }
            rows += len;
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
        let view = table.read_view().unwrap();
        let files = view.directories().unwrap().files.as_ref().unwrap();
        assert_eq!(files.directory.shard_count() > 1, shard_rows == 2);
        assert_eq!(files.counts().unwrap().physical_rows, rows as u64);
        drop(view);
        drop(table);
        db.close().await.unwrap();
        drop(db);

        let db = Database::open(objects.clone(), config.clone(), "recovery".into())
            .await
            .unwrap();
        let table = db.writer(&identity).unwrap();
        let point = table
            .put(Layout::Typed.input(rows, 64))
            .await
            .unwrap()
            .commit_point();
        table.await_indexed(point.clone()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(table.watermarks().unwrap().checkpointed(), point);
        drop(table);
        db.close().await.unwrap();
        drop(db);

        let db = Database::open(objects, config, "recovery".into())
            .await
            .unwrap();
        let table = db.writer(&identity).unwrap();
        let mut cursor = table
            .query(QueryRequest::new("SELECT id FROM observations".to_owned()))
            .await
            .unwrap();
        let mut ids = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            ids.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..(rows + 64) as i64));
        drop(cursor);
        drop(table);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn m9_view_bloom_and_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = publication_tests::configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    config.compaction.enabled = false;
    config.checkpoint.rows_per_file = 3;
    config.checkpoint.zonemap_shard_rows = 2;
    config.query.cache.disk_bytes = 0;
    let db = Database::initialize(objects.clone(), config, "pruning".into())
        .await
        .unwrap();
    let database = &db;
    let spec: TableSpec = serde_json::from_value(json!({
            "name":"observations", "columns":{"id":{"type":"int64"},"device_id":{"type":"utf8"}},
            "keys":{"pk":["id"],"device_ids":["device_id"]}, "primary_key":"pk","value":{"nullable":true}
        }))
        .unwrap();
    let table = create_with_bloom(database, spec, "device_ids").await;
    let ids = Int64Array::from_iter_values((0..9).map(|i| i << 34));
    let device = arrow_array::StringArray::from(vec!["a", "c", "z", "a", "b", "z", "a", "e", "z"]);
    let input = Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("device_id", DataType::Utf8, false),
                Field::new("value", DataType::Null, true),
            ])),
            vec![Arc::new(ids), Arc::new(device), Arc::new(NullArray::new(9))],
        )
        .unwrap(),
        timeout: None,
    };
    let rev = table.put(input).await.unwrap().commit_point();
    table.await_indexed(rev).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(table.maintenance_sample().base_files, 3);
    let mut counts = vec![];
    for (sql, expected) in [
        (
            "SELECT id FROM observations WHERE device_id = 'b' ORDER BY id",
            1,
        ),
        ("SELECT id FROM observations WHERE device_id = 'b'", 1),
        (
            "SELECT id FROM observations WHERE id >= 1000000000000 AND device_id='b'",
            0,
        ),
        (
            "SELECT id FROM observations WHERE 1000000000000 <= id AND device_id='b'",
            0,
        ),
        (
            "SELECT id FROM observations WHERE id >= 90000000000 AND id <= 40000000000",
            0,
        ),
        ("EXPLAIN SELECT id FROM observations", 2),
    ] {
        cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        objects.reads.lock().unwrap().clear();
        let before = table.read_sample();
        let n = drain(&table, QueryRequest::new(sql.to_owned())).await;
        let after = table.read_sample();
        if !sql.starts_with("EXPLAIN") {
            assert_eq!(n, expected);
        }
        let reads =
            objects.ranges.lock().unwrap().requests.len() + objects.reads.lock().unwrap().len();
        let selected = after.scan_selected_files - before.scan_selected_files;
        let executed = after.scan_executed_files - before.scan_executed_files;
        counts.push((selected, executed, reads));
    }
    for &(selected, executed, _) in &counts[..2] {
        assert_eq!((selected, executed), (1, 1));
    }
    assert!(counts[2..].iter().all(|x| *x == (0, 0, 0)));
    db.close().await.unwrap();
}
async fn create_with_bloom(
    database: &Database<Memory>,
    mut spec: TableSpec,
    key_name: &str,
) -> WriteTable {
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
                    .find(|key| key.name == key_name)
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
    table
}
