//! Isolated warm Query Open profile on real checkpoint, admission and cursor paths.
use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use std::{array, env, mem};

use arrow_array::{ArrayRef, Int64Array, NullArray, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use datafusion::common::ScalarValue;
use serde_json::json;

use super::WriteTable;
use super::analytics_checkpoint_tests::database::Database;
use super::publication_tests::{self, Memory};
use super::tests::allocation;
use crate::api::{Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{AnalyticsSpec, CreateOptions, PhysicalLayoutSpec, TableSpec};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::LogIdentity;
use crate::query::cache_tests;

const ROWS: usize = 8160;
const SEED: usize = 47;
const WARM: usize = if cfg!(debug_assertions) { 4 } else { 20 };
const SAMPLES: usize = if cfg!(debug_assertions) { 4 } else { 100 };

#[derive(Clone, Copy, Debug)]
enum Layout {
    Typed,
    Dynamic,
    Nested,
}

impl Layout {
    fn input(self, start: usize, len: usize) -> Put {
        let ids = start..start + len;
        let numbers = |modulus: usize| {
            Arc::new(Int64Array::from_iter_values(
                ids.clone().map(|v| (v % modulus) as i64),
            )) as ArrayRef
        };
        let (field, values): (_, ArrayRef) = match self {
            Self::Typed => (
                Field::new("value", DataType::Null, true),
                Arc::new(NullArray::new(len)),
            ),
            Self::Dynamic => (
                Field::new("value", DataType::Utf8, true),
                Arc::new(StringArray::from_iter_values(ids.clone().map(|id| {
                    format!(r#"{{"score":{},"tag":"g{}"}}"#, id % 37, id % 7)
                }))),
            ),
            Self::Nested => {
                let fields: Fields = vec![Field::new("score", DataType::Int64, false)].into();
                (
                    Field::new("value", DataType::Struct(fields.clone()), false),
                    Arc::new(StructArray::new(fields, vec![numbers(37)], None)),
                )
            }
        };
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("site", DataType::Int64, false),
            field,
        ]);
        Put {
            records: RecordBatch::try_new(
                Arc::new(schema),
                vec![numbers(usize::MAX), numbers(11), values],
            )
            .unwrap(),
            timeout: None,
        }
    }

    async fn load(self, database: &Database<Memory>, files: usize) -> WriteTable {
        let value = match self {
            Self::Typed => json!({"nullable":true}),
            Self::Dynamic => json!({"mode":"dynamic","nullable":true}),
            Self::Nested => json!({"mode":"nested","fields":{"score":{"type":"int64"}}}),
        };
        let mut spec: TableSpec = serde_json::from_value(json!({
            "name":"observations", "columns":{"id":{"type":"int64"},"site":{"type":"int64"}},
            "keys":{"pk":["id"],"sites":["site"]}, "primary_key":"pk","value":value
        }))
        .unwrap();
        let compiled = spec
            .clone()
            .compile(
                LogIdentity {
                    table_id: "profile".into(),
                    history_epoch: "profile".into(),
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
                table.await_queryable(outcome.revision()).await.unwrap();
            }
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
        assert_eq!(table.maintenance_sample().base_files, files as u64);
        table
    }
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Point,
    List,
    Narrow,
    Group,
    Distinct,
    Ordered,
    Path,
    Bloom,
    Empty,
    Broad,
    Miss,
    Bypass,
    Recent,
}

impl Shape {
    fn request(self, layout: Layout, parts: usize, ordinal: usize) -> QueryRequest {
        let lower = (SEED + ordinal) % 4;
        let range = "id >= $1 AND id < $2";
        let mut values = vec![lower, lower + 4];
        let sql = match self {
            Self::Point => {
                values.truncate(1);
                "SELECT id, site FROM observations WHERE id = $1".into()
            }
            Self::List => {
                values = (lower..lower + 16).collect();
                let params = (1..=16)
                    .map(|n| format!("${n}"))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("SELECT id, site FROM observations WHERE id IN ({params})")
            }
            Self::Bloom => {
                format!("SELECT id, site FROM observations WHERE {range} AND site = 3 ORDER BY id")
            }
            Self::Narrow => format!("SELECT id, site FROM observations WHERE {range}"),
            Self::Ordered => {
                format!("SELECT id, site FROM observations WHERE {range} ORDER BY id DESC LIMIT 3")
            }
            Self::Distinct => format!(
                "SELECT site, count(DISTINCT id) AS n FROM observations WHERE {range} GROUP BY site ORDER BY site"
            ),
            // Nested field extraction is outside the template function allowlist.
            Self::Path if matches!(layout, Layout::Nested) => {
                format!("SELECT id, value FROM observations WHERE {range} ORDER BY id")
            }
            Self::Path => {
                let expr = match layout {
                    Layout::Dynamic => "try_variant_get(value,'$.score','BIGINT')",
                    Layout::Nested => unreachable!(),
                    Layout::Typed => "site",
                };
                format!(
                    "SELECT site, max({expr}) AS hi FROM observations WHERE {range} AND {expr} >= 0 GROUP BY site ORDER BY site"
                )
            }
            Self::Bypass => {
                values.clear();
                format!(
                    "SELECT site, count(*) AS n FROM observations WHERE id >= {lower} AND id < {} GROUP BY site ORDER BY n DESC,site",
                    lower + 4
                )
            }
            _ => {
                match self {
                    Self::Empty => values = vec![ROWS + 10, ROWS + 14],
                    Self::Broad => values = vec![lower, ROWS],
                    Self::Recent => values = vec![ROWS, ROWS + 1024],
                    _ => {}
                }
                let mut query = format!(
                    "SELECT site, count(*) AS n FROM observations WHERE {range} GROUP BY site ORDER BY n DESC,site"
                );
                if matches!(self, Self::Miss) {
                    query.push_str(&format!(" /* {ordinal} */"));
                }
                query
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

// Normalize unordered results only. Hash outside all three latency boundaries.
fn fingerprint(batches: &[RecordBatch], shape: Shape) -> u64 {
    let mut digest = DefaultHasher::new();
    let mut rows = Vec::new();
    for batch in batches {
        for index in 0..batch.num_rows() {
            batch.schema().hash(&mut digest);
            let cells: Vec<_> = batch
                .columns()
                .iter()
                .map(|a| ScalarValue::try_from_array(a, index).unwrap())
                .collect();
            rows.push(cells);
        }
    }
    if matches!(shape, Shape::Point | Shape::List | Shape::Narrow) {
        rows.sort_by(|a, b| a[0].partial_cmp(&b[0]).unwrap());
    }
    rows.hash(&mut digest);
    digest.finish()
}

struct Case {
    layout: Layout,
    files: usize,
    shape: Shape,
    parts: usize,
    tail: usize,
    visibility: Visibility,
}

impl Case {
    async fn measure(&self, table: &WriteTable) {
        let service = &table.inner.service.queries;
        let work = &service.hooks.work;
        let name = format!(
            "{:?}-{}-{:?}-{}-{}-{:?}",
            self.layout, self.files, self.shape, self.parts, self.tail, self.visibility
        );
        let mut output = Vec::with_capacity(SAMPLES);
        let mut warm = service.cache_sample();
        let mut reads = table.read_sample();
        let allocations = env::var_os("OPEN_ALLOCATIONS").is_some();
        for ordinal in 0..WARM + SAMPLES {
            let mut request = self.shape.request(self.layout, self.parts, ordinal);
            request.visibility = self.visibility;
            let before = work.counts();
            if ordinal == WARM {
                warm = service.cache_sample();
                reads = table.read_sample();
            }
            if allocations {
                allocation::process_start();
            }
            let start = Instant::now();
            let mut cursor = table.query(request).await.unwrap();
            let opened = Instant::now();
            let (calls, bytes, _) = if allocations {
                allocation::process_stop()
            } else {
                Default::default()
            };
            let mut batches = Vec::new();
            let mut first = None;
            while let Some(batch) = cursor.next().await.unwrap() {
                first.get_or_insert_with(Instant::now);
                batches.push(batch);
            }
            let end = Instant::now();
            if ordinal < WARM {
                continue;
            }
            let after = work.counts();
            let counts: [usize; 4] = array::from_fn(|i| after[i] - before[i]);
            assert_eq!(
                counts[0],
                usize::from(matches!(self.shape, Shape::Miss | Shape::Bypass)),
                "{name}"
            );
            let grant = work.grant.load(Ordering::Relaxed);
            let mut tree = DefaultHasher::new();
            let nodes = { mem::take(&mut *work.tree.lock().unwrap()) };
            nodes.hash(&mut tree);
            *work.tree.lock().unwrap() = nodes;
            let result = fingerprint(&batches, self.shape);
            let first_ns = first.map_or(0, |at| (at - start).as_nanos());
            output.push(format!("OPEN case={name} i={ordinal} open_ns={} first_ns={first_ns} eof_ns={} drain_ns={} result={result:x} tree={:x} grant={grant} parsed={} optimized={} built={} selected={} allocs={} bytes={}",
                (opened-start).as_nanos(), (end-start).as_nanos(), (end-opened).as_nanos(),tree.finish(),
                counts[0], counts[1], counts[2], counts[3], calls, bytes));
        }
        let cache = service.cache_sample();
        let end = table.read_sample();
        assert_eq!(warm.miss_bytes, cache.miss_bytes, "{name}");
        println!(
            "CELL case={name} hits={} ram_delivery={} scan_bytes={} scan_files={} tail_chunks={} async_us={} blocking_us={}",
            cache.hit_bytes[0] - warm.hit_bytes[0],
            cache
                .work
                .delivery_bytes
                .iter()
                .zip(warm.work.delivery_bytes)
                .map(|(a, b)| a[0] - b[0])
                .sum::<u64>(),
            end.scan_bytes - reads.scan_bytes,
            end.scan_files - reads.scan_files,
            end.tail_chunks - reads.tail_chunks,
            end.read_async_spawn_to_poll_us - reads.read_async_spawn_to_poll_us,
            end.read_blocking_queue_us - reads.read_blocking_queue_us
        );
        for line in output {
            println!("{line}");
        }
    }
}

#[tokio::test]
#[ignore = "isolated release profile of the public query path"]
async fn profile_query_open() {
    println!("PROFILE seed={SEED} rows={ROWS} warm={WARM} samples={SAMPLES}");
    for (layout, files) in [
        (Layout::Typed, 68),
        (Layout::Nested, 68),
        (Layout::Dynamic, 68),
        (Layout::Typed, 1),
        (Layout::Typed, 136),
        (Layout::Typed, 1020),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let database = database(&dir, files).await;
        let table = layout.load(&database, files).await;
        table
            .inner
            .service
            .queries
            .hooks
            .work
            .trace_tree
            .store(true, Ordering::Relaxed);
        let mut case = Case {
            layout,
            files,
            shape: Shape::Group,
            parts: 4,
            tail: 0,
            visibility: Visibility::Indexed,
        };
        case.measure(&table).await;
        if files == 68 {
            for shape in [
                Shape::Point,
                Shape::List,
                Shape::Narrow,
                Shape::Distinct,
                Shape::Ordered,
                Shape::Path,
            ] {
                case.shape = shape;
                case.measure(&table).await;
            }
            if matches!(layout, Layout::Dynamic) {
                case.shape = Shape::Group;
                for parts in [1, 2] {
                    case.parts = parts;
                    case.measure(&table).await;
                }
                case.parts = 4;
                for shape in [
                    Shape::Bloom,
                    Shape::Empty,
                    Shape::Broad,
                    Shape::Miss,
                    Shape::Bypass,
                ] {
                    case.shape = shape;
                    case.measure(&table).await;
                }
                case.shape = Shape::Group;
                case.visibility = Visibility::RealTime;
                case.measure(&table).await;
                case.visibility = Visibility::Indexed;
                for revision in 1..=128 {
                    let put = layout.input(ROWS + (revision - 1) * 4, 4);
                    let outcome = table.put(put).await.unwrap();
                    table.await_queryable(outcome.revision()).await.unwrap();
                    if matches!(revision, 4 | 128) {
                        case.tail = revision;
                        for shape in [Shape::Group, Shape::Recent] {
                            case.shape = shape;
                            case.measure(&table).await;
                        }
                    }
                }
                let pause = Some("profile delta".into());
                table.inner.publication.lock().unwrap().index.pause = pause;
                let delta = table.put(layout.input(ROWS + 512, 4)).await.unwrap();
                case.visibility = Visibility::RealTime;
                case.measure(&table).await;
                let pause = table.inner.publication.lock().unwrap().index.pause.take();
                drop(pause);
                table.inner.service.index_lane.request(&table.inner);
                table.await_queryable(delta.revision()).await.unwrap();
            }
        }
        database.close().await.unwrap();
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
    table.await_queryable(put.revision()).await.unwrap();
    let before = sessions.load(Ordering::Relaxed);
    assert_eq!(drain(&table, Shape::Recent.request(layout, 4, 0)).await, 4);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "Tail-only scan");
    let mut point = Shape::Point.request(layout, 4, 0);
    point.params[0] = Arc::new(Int64Array::from(vec![ROWS as i64]));
    assert_eq!(drain(&table, point).await, 1);
    assert_eq!(sessions.load(Ordering::Relaxed), before, "Tail PK");
    database.close().await.unwrap();
}
