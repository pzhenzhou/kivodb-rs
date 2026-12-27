//! SQL PK results, file reads, parameters and failure boundaries.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use futures_util::future::BoxFuture;
use vortex::io::runtime::tokio::TokioRuntime;

use super::{drain, indexed_rows, rows};
use crate::api::{IndexTracker, Put, QueryRequest, Reader, Visibility, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::checkpoint::analytics::data;
use crate::checkpoint::compaction::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource, Readers,
};
use crate::common::identity::{CommitPoint, MutationStamp};
use crate::directory::bbtree::local;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::KeyCodec;
use crate::index::base::{DescriptorRequest, DescriptorSource, DescriptorStream};
use crate::object_store::ObjectKey;
use crate::query::pk_tests::ScanOnly;
use crate::query::{cache_tests, pk_tests};
use crate::storage::analytics::FileState;
use crate::storage::{VortexCodec, relation};
use crate::write::analytics_checkpoint_tests::{FilesStreamFixture, Reader as CompactionReader};
use crate::write::publication_tests::Memory;
use crate::write::query_tests::{database, indexed, readers};
use crate::write::tests::until;
use crate::write::{WriteTable, maintenance_tests, tests};

fn values(batches: &[RecordBatch]) -> Vec<i64> {
    let mut values: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

async fn explain(table: &WriteTable, sql: &str) {
    let batches = rows(table, &format!("EXPLAIN {sql}")).await.unwrap();
    let text: String = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .flatten()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("PkLookupExec"), "{text}");
}

#[test]
fn pk_blocking_lookup_releases_single_cpu_slot() {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let db = database(&dir).await;
            let table = maintenance_tests::create(&db, "pk_blocked").await;
            indexed_rows(&table, vec![1, 2, 3]).await;
            maintenance_tests::checkpoint(&table).await;
            pk_tests::blocked_lookup(
                &table.inner.service.queries,
                table.capture(Visibility::Indexed).unwrap(),
            )
            .await;
            db.close().await.unwrap();
        });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_sql_reads_tail_base_and_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = maintenance_tests::create(&db, "pk_sql").await;
    indexed_rows(&table, vec![1, 2, 3]).await;
    maintenance_tests::checkpoint(&table).await;
    indexed_rows(&table, vec![3, 4, 5]).await;
    for (sql, expected) in [
        ("SELECT id FROM pk_sql WHERE id=1", vec![1]),
        ("SELECT id FROM pk_sql WHERE id=4", vec![4]),
        ("SELECT id FROM pk_sql WHERE id=999", vec![]),
        (
            "SELECT id FROM pk_sql WHERE id IN (1,2,3,4,5,6,7,8,9,1)",
            vec![1, 2, 3, 4, 5],
        ),
        ("SELECT id FROM pk_sql WHERE id=4 AND id>10", vec![]),
    ] {
        if !sql.contains("AND") {
            explain(&table, sql).await;
        }
        assert_eq!(values(&rows(&table, sql).await.unwrap()), expected, "{sql}");
        let _scan = ScanOnly::new(table.identity());
        assert_eq!(
            values(&rows(&table, sql).await.unwrap()),
            expected,
            "scan {sql}"
        );
    }
    let mut request = indexed("SELECT id FROM pk_sql WHERE id=$1 AND id>$2");
    request.params = vec![
        Arc::new(Int64Array::from(vec![4])),
        Arc::new(Int64Array::from(vec![0])),
    ];
    let mut cursor = table.query(request).await.unwrap();
    assert_eq!(values(&drain(&mut cursor).await.unwrap()), vec![4]);
    drop(cursor);
    let mut request = indexed("SELECT id FROM pk_sql WHERE id=$1");
    request.params = vec![Arc::new(Float64Array::from(vec![4.0]))];
    assert_eq!(query_values(&table, request.clone()).await, vec![4]);
    request.sql = format!("EXPLAIN {}", request.sql);
    let mut cursor = table.query(request).await.unwrap();
    let plans = drain(&mut cursor).await.unwrap();
    assert!(
        plans
            .iter()
            .flat_map(|batch| batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .flatten())
            .all(|text| !text.contains("PkLookupExec"))
    );
    drop(cursor);
    for params in [
        vec![],
        vec![Arc::new(Int64Array::from(vec![4, 5])) as ArrayRef],
        vec![
            Arc::new(Int64Array::from(vec![4])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0])),
        ],
    ] {
        let mut request = indexed("SELECT id FROM pk_sql WHERE id=$1");
        request.params = params;
        assert!(matches!(
            table.query(request).await,
            Err(EngineError::InvalidInput { .. })
        ));
    }
    let indexed_model: BTreeMap<_, _> = [1, 2, 3, 3, 4, 5]
        .into_iter()
        .enumerate()
        .map(|(order, key)| (key, order))
        .collect();
    let mut realtime_model = indexed_model.clone();
    table.inner.publication.lock().unwrap().index.pause = Some("IN delta fixture".into());
    table.put(tests::batch(vec![3, 6])).await.unwrap();
    realtime_model.extend([(3, 6), (6, 7)]);
    delete(&table, wide_batch(&table, vec![2])).await;
    realtime_model.remove(&2);
    for (visibility, model) in [
        (Visibility::Indexed, &indexed_model),
        (Visibility::RealTime, &realtime_model),
    ] {
        let mut request =
            QueryRequest::new("SELECT id FROM pk_sql WHERE id IN (1,2,3,4,5,6,999,1)");
        request.visibility = visibility;
        let expected: Vec<_> = model.keys().copied().collect();
        assert_eq!(query_values(&table, request.clone()).await, expected);
        let _scan = ScanOnly::new(table.identity());
        assert_eq!(query_values(&table, request).await, expected);
    }
    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logical_primary_order_differs_from_exact_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let spec: TableSpec=serde_json::from_value(serde_json::json!({
        "name":"composite", "columns":{"a":{"type":"int64"},"b":{"type":"int64"}},
        "keys":{"pk":["a","b"],"partition":["b"]},"primary_key":"pk","partition_key":"partition","value":{"nullable":true}
    })).unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "composite".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let schema = relation::table_schema(&table.inner.definition);
    let input = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
            arrow_array::new_null_array(schema.field(2).data_type(), 2),
        ],
    )
    .unwrap();
    let put = table
        .put(Put {
            records: input,
            timeout: None,
        })
        .await
        .unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    maintenance_tests::checkpoint(&table).await;
    let view = table.read_view().unwrap();
    assert_ne!(
        view.directories().unwrap().format.layout().primary_fields(),
        table
            .inner
            .definition
            .key(table.inner.definition.primary_key())
            .unwrap()
            .fields
    );
    drop(view);
    let sql = "SELECT a FROM composite WHERE a=1 AND b=10";
    explain(&table, sql).await;
    assert_eq!(values(&rows(&table, sql).await.unwrap()), vec![1]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_pk_publication_leaves_prior_view_queryable() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = maintenance_tests::create(&db, "uncovered_pk").await;
    let objects = db.object_clients().read.clone();
    objects.ranges.lock().unwrap().requests.clear();
    assert!(
        values(
            &rows(&table, "SELECT id FROM uncovered_pk WHERE id=999")
                .await
                .unwrap()
        )
        .is_empty()
    );
    assert!(
        objects.ranges.lock().unwrap().requests.is_empty(),
        "empty base miss reads no objects"
    );
    let uncovered = table.uncovered_fixture();
    indexed_rows(&table, vec![1, 2, 3]).await;
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let failure = table.publish_checkpoint().unwrap().wait().await;
    assert!(
        matches!(failure, Err(EngineError::Corruption { .. })),
        "{failure:?}"
    );
    assert_eq!(table.read_view().unwrap().checkpoint_csn(), 0);
    assert_eq!(
        values(
            &rows(&table, "SELECT id FROM uncovered_pk WHERE id=2")
                .await
                .unwrap()
        ),
        [2]
    );
    drop(uncovered);
    until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    assert!(matches!(
        db.close().await,
        Err(crate::catalog::CatalogError::RecoveryRequired(reason)) if reason.contains("incomplete exact PK directory coverage")
    ));
}

async fn checkpoint(table: &WriteTable) {
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

fn wide_batch(table: &WriteTable, ids: Vec<i64>) -> RecordBatch {
    let schema = relation::table_schema(&table.inner.definition);
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(column, field)| {
            if field.name() == "value" {
                arrow_array::new_null_array(field.data_type(), ids.len())
            } else {
                Arc::new(Int64Array::from_iter_values(ids.iter().map(|&id| {
                    if field.name() == "id" {
                        id
                    } else {
                        id.wrapping_mul(6364136223846793005)
                            .wrapping_add(column as i64)
                    }
                }))) as ArrayRef
            }
        })
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Delete has no public API. Replay a decided record with indexing paused,
/// matching the existing real-time query fixtures.
async fn delete(table: &WriteTable, payload: RecordBatch) {
    use crate::domain::record::{
        CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    };
    use crate::wal::AppendGroup;
    let csn = table.watermarks().unwrap().committed().csn + 1;
    let definition = &table.inner.definition;
    let codec = KeyCodec::new(definition.limits());
    let bound = codec.bind(definition, &payload).unwrap();
    let record = CommitRecord {
        csn,
        schema_version: definition.schema_version(),
        body: CommitBody::Data {
            effect_digest: None,
            operation_id: format!("delete-{csn}"),
            request_digest: [0; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                csn,
                observed_checkpoint: table.watermarks().unwrap().checkpointed().csn,
                affected_rows: payload.num_rows() as u64,
            },
            mutations: (0..payload.num_rows())
                .map(|row| Mutation {
                    primary_key: bound.primary_at(row).unwrap().as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect(),
            payload: None,
        },
    };
    let paused = table.inner.publication.lock().unwrap().index.pause.clone();
    table.inner.publication.lock().unwrap().index.pause = Some("PK delete fixture".into());
    table
        .inner
        .service
        .wal
        .submit(AppendGroup {
            identity: table.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.replay(record).unwrap();
    table.inner.publication.lock().unwrap().index.pause = paused.clone();
    if paused.is_some() {
        return;
    }
    table.inner.service.index_lane.request(&table.inner);
    table
        .await_indexed(CommitPoint {
            history: table.identity().clone(),
            csn,
        })
        .await
        .unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct Reads {
    footer: usize,
    deletion: usize,
    segments: usize,
}

async fn counts(
    table: &WriteTable,
    objects: &Memory,
    file: &FileState,
    footer: &[std::ops::Range<u64>],
) -> Reads {
    use crate::storage::analytics::SelectionMode;
    cache_tests::ready(&table.inner.service.queries).await;
    cache_tests::clear(&table.inner.service.queries).await;
    objects.ranges.lock().unwrap().requests.clear();
    let before = table.read_sample().scan_files;
    assert_eq!(
        values(&rows(table, "SELECT id FROM cost WHERE id=7").await.unwrap()),
        vec![7]
    );
    until(|| readers(table) == 0).await;
    assert_eq!(
        table.read_sample().scan_files - before,
        1,
        "open only the hit file"
    );
    let mut result = Reads {
        footer: 0,
        deletion: 0,
        segments: 0,
    };
    for read in &objects.ranges.lock().unwrap().requests {
        if read.key.as_str() == file.data().data().key() {
            if footer.contains(&read.range) {
                result.footer += 1;
            } else {
                result.segments += 1;
            }
        } else if matches!(file.deleted().mode(), SelectionMode::Flat(object) if object.key()==read.key.as_str())
        {
            result.deletion += 1;
        } else {
            panic!("PK query read an unrelated object: {read:?}");
        }
    }
    assert_eq!(result.footer, footer.len());
    assert_eq!(
        result.deletion,
        usize::from(matches!(file.deleted().mode(), SelectionMode::Flat(_)))
    );
    objects.ranges.lock().unwrap().requests.clear();
    assert_eq!(
        values(&rows(table, "SELECT id FROM cost WHERE id=7").await.unwrap()),
        vec![7]
    );
    until(|| readers(table) == 0).await;
    assert!(
        objects.ranges.lock().unwrap().requests.is_empty(),
        "hot PK query performs no object reads: {:?}",
        objects.ranges.lock().unwrap().requests
    );
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_io_counts_follow_the_footer_model_and_not_file_count() {
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::publication_tests::{self, Memory};
    for width in [2, 256] {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(Memory::default());
        let mut config = publication_tests::configured(&dir);
        // This fixture needs exactly one initial file even on a slow debug build.
        config.checkpoint.interval = std::time::Duration::ZERO;
        if width == 256 {
            // index_revision_cost retains a path-allocation bound per revision.
            // 1,024 wide revisions need this logical capacity until checkpoint.
            config.write.index_retained_bytes = 128 << 30;
            config.write.index_retained_global_bytes = 128 << 30;
            config.write.index_handoff_bytes = (128 << 30) + (64 << 10);
            config.write.index_handoff_pool_bytes = 257 << 30;
            config.write.maintenance_bytes += (512 << 20) - config.checkpoint.memory_bytes;
            config.checkpoint.memory_bytes = 512 << 20;
            config.checkpoint.temp_bytes = 512 << 20;
        }
        let db = Database::initialize(objects.clone(), config, "cost".into())
            .await
            .unwrap();
        let mut columns = serde_json::Map::new();
        columns.insert("id".into(), serde_json::json!({"type":"int64"}));
        for n in 0..width - 2 {
            columns.insert(
                format!("column_{n:03}"),
                serde_json::json!({"type":"int64"}),
            );
        }
        let mut keys = serde_json::Map::new();
        keys.insert("pk".into(), serde_json::json!(["id"]));
        let wide: Vec<_> = columns
            .keys()
            .filter(|name| name.as_str() != "id")
            .cloned()
            .collect();
        if !wide.is_empty() {
            keys.insert("wide".into(), serde_json::json!(wide));
        }
        let spec:TableSpec=serde_json::from_value(serde_json::json!({"name":"cost","columns":columns,"keys":keys,"primary_key":"pk","value":{"nullable":true}})).unwrap();
        let created = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "cost".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        // Keep each admitted Q workspace below the fixture's 64 MiB limit.
        // One checkpoint still writes the complete 1,024-row file.
        let batch_rows = if width == 256 { 1 } else { 128 };
        for start in (0..1024).step_by(batch_rows as usize) {
            let first = table
                .put(Put {
                    records: wide_batch(&table, (start..start + batch_rows).collect()),
                    timeout: None,
                })
                .await
                .unwrap();
            table.await_indexed(first.commit_point()).await.unwrap();
        }
        checkpoint(&table).await;
        let file = table
            .read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .remove(0);
        let footer = pk_tests::footer_ranges(&objects, &file).await;
        assert_eq!(
            footer.len(),
            if width == 2 { 1 } else { 2 },
            "fixture must cover both Vortex footer shapes"
        );
        let none = counts(&table, &objects, &file, &footer).await;
        delete(&table, wide_batch(&table, vec![0, 1023])).await;
        checkpoint(&table).await;
        let files = table
            .read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert_eq!(files.len(), 1);
        let file = files[0].clone();
        let flat = counts(&table, &objects, &file, &footer).await;
        assert_eq!(flat.segments, none.segments);
        for n in 0..3 {
            for ids in [0, 1023, 2000 + n].chunks(batch_rows as usize) {
                let put = table
                    .put(Put {
                        records: wide_batch(&table, ids.to_vec()),
                        timeout: None,
                    })
                    .await
                    .unwrap();
                table.await_indexed(put.commit_point()).await.unwrap();
            }
            checkpoint(&table).await;
        }
        let many = counts(&table, &objects, &file, &footer).await;
        assert_eq!(many, flat, "reads must not grow with unrelated files");
        pk_tests::concurrent_visibility(
            &table.inner.service.queries,
            table.capture(Visibility::Indexed).unwrap(),
            "SELECT id FROM cost WHERE id=7",
            objects.clone(),
            file.clone(),
        )
        .await;
        println!("PK_IO width={width} M=3 cold={many:?} hot=0 opened=1");
        db.close().await.unwrap();
    }
}

fn composite_batch(table: &WriteTable, input: &[(i64, i64, i64)]) -> RecordBatch {
    let schema = relation::table_schema(&table.inner.definition);
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(input.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(input.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(input.iter().map(|row| row.2))),
            arrow_array::new_null_array(schema.field(3).data_type(), input.len()),
        ],
    )
    .unwrap()
}

async fn model_put(
    table: &WriteTable,
    model: &mut BTreeMap<(i64, i64), i64>,
    input: &[(i64, i64, i64)],
    indexed: bool,
) {
    let put = table
        .put(Put {
            records: composite_batch(table, input),
            timeout: None,
        })
        .await
        .unwrap();
    if indexed {
        table.await_indexed(put.commit_point()).await.unwrap();
    }
    model.extend(input.iter().map(|&(a, b, value)| ((a, b), value)));
}

async fn query_values(table: &WriteTable, request: QueryRequest) -> Vec<i64> {
    let mut cursor = table.query(request).await.unwrap();
    values(&drain(&mut cursor).await.unwrap())
}

/// Both paths use the same captured visibility mode and SQL. Expected rows
/// come from the write/delete model, never from either query path.
async fn compare_model(
    table: &WriteTable,
    visibility: Visibility,
    model: &BTreeMap<(i64, i64), i64>,
) {
    for a in [1, 2, 3, 4, 5, 6, 7, 999] {
        for extra in [false, true] {
            let suffix = if extra { " AND version < 50" } else { "" };
            let sql = format!("SELECT version FROM mixed WHERE a=$1 AND b=$2{suffix}");
            let mut request = QueryRequest::new(sql);
            request.visibility = visibility;
            request.params = vec![
                Arc::new(Int64Array::from(vec![a])),
                Arc::new(Int64Array::from(vec![a * 10])),
            ];
            let expected: Vec<_> = model
                .get(&(a, a * 10))
                .copied()
                .filter(|value| !extra || *value < 50)
                .into_iter()
                .collect();
            let actual = query_values(table, request.clone()).await;
            assert_eq!(actual, expected, "PK {visibility:?}, a={a}, extra={extra}");
            let _scan = ScanOnly::new(table.identity());
            assert_eq!(
                query_values(table, request).await,
                expected,
                "scan {visibility:?}, a={a}, extra={extra}"
            );
        }
    }
}

struct CompactionFiles;
impl DescriptorSource for CompactionFiles {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            let files = request.snapshot.files.as_ref().unwrap().files().unwrap();
            Ok(Box::new(FilesStreamFixture {
                snapshot: request.snapshot,
                files: files.into_iter(),
                max: request.max_files,
                lease: request.lease,
            }) as Box<dyn DescriptorStream>)
        })
    }
}

// Real parallelism is needed for publication and blocking exact installation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_pk_model_survives_compaction_tail_and_delta() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use crate::write::analytics_checkpoint_tests::Reader as CompactionReader;
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::publication_tests::{self, Memory};
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(objects.clone(), config, "mixed".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(serde_json::json!({"name":"mixed","columns":{"a":{"type":"int64"},"b":{"type":"int64"},"version":{"type":"int64"}},"keys":{"pk":["a","b"],"partition":["b"],"version":["version"]},"primary_key":"pk","partition_key":"partition","value":{"nullable":true}})).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "mixed".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    table.set_compaction_enabled(false).unwrap();
    let mut model = BTreeMap::new();
    model_put(
        &table,
        &mut model,
        &[(1, 10, 1), (2, 20, 2), (3, 30, 3), (4, 40, 4), (5, 50, 5)],
        true,
    )
    .await;
    checkpoint(&table).await;
    model_put(&table, &mut model, &[(2, 20, 22), (3, 30, 33)], true).await;
    delete(&table, composite_batch(&table, &[(4, 40, 0)])).await;
    model.remove(&(4, 40));
    checkpoint(&table).await;
    let old = table.read_view().unwrap();
    let before = old.directories().unwrap().clone();
    assert_ne!(
        before.format.layout().primary_fields(),
        table
            .inner
            .definition
            .key(table.inner.definition.primary_key())
            .unwrap()
            .fields
    );
    let reader = Arc::new(CompactionReader {
        objects: objects.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(CompactionFiles),
            rows: Arc::new(CompositeRows(reader)),
        })
        .await
        .unwrap();
    table.set_compaction_enabled(true).unwrap();
    let built = table.request_compaction().unwrap().wait().await.unwrap();
    assert!(built.publication.is_some());
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.set_compaction_enabled(false).unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let view = table.read_view().unwrap();
    let after = view.directories().unwrap();
    assert_eq!(after.generation, before.generation + 1);
    assert!(
        !after.files.as_ref().unwrap().has_uncovered_files().unwrap(),
        "compaction same-generation coverage"
    );
    let files = after.files.as_ref().unwrap().files().unwrap();
    let codec = KeyCodec::new(table.inner.definition.limits());
    for &(a, b) in model.keys() {
        let logical = codec
            .primary_tuple(
                &table.inner.definition,
                &[
                    Arc::new(Int64Array::from(vec![a])),
                    Arc::new(Int64Array::from(vec![b])),
                ],
            )
            .unwrap();
        let physical = codec
            .physical_primary(&table.inner.definition, after.format.layout(), &logical)
            .unwrap();
        let found = after
            .exact
            .as_ref()
            .unwrap()
            .lookup_batch(&[physical], 1 << 20)
            .unwrap()
            .remove(0)
            .unwrap();
        assert!(
            files
                .iter()
                .any(|file| FileKey::from_file(file.data()) == found.file
                    && found.ordinal < file.data().row_count())
        );
    }
    compare_model(&table, Visibility::Indexed, &model).await;
    let data: Vec<_> = files
        .iter()
        .map(|file| file.data().data().key().to_owned())
        .collect();
    drop(view);
    drop(old);
    objects.reads.lock().unwrap().clear();
    model_put(&table, &mut model, &[(2, 20, 222), (6, 60, 6)], true).await;
    delete(&table, composite_batch(&table, &[(5, 50, 0)])).await;
    model.remove(&(5, 50));
    assert!(
        !objects
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| data.iter().any(|data| data == key.as_str())),
        "covered Q must not read complete PK data objects"
    );
    let indexed_model = model.clone();
    table.inner.publication.lock().unwrap().index.pause = Some("mixed delta fixture".into());
    model_put(&table, &mut model, &[(3, 30, 333), (7, 70, 7)], false).await;
    delete(&table, composite_batch(&table, &[(1, 10, 0)])).await;
    model.remove(&(1, 10));
    compare_model(&table, Visibility::Indexed, &indexed_model).await;
    compare_model(&table, Visibility::RealTime, &model).await;
    explain(&table, "SELECT version FROM mixed WHERE a=2 AND b=20").await;
    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_exact_install_failure_keeps_old_manifest() {
    use std::sync::atomic::Ordering;

    use crate::api::CheckpointPhase;
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = maintenance_tests::create(&db, "install_pk").await;
    indexed_rows(&table, vec![1, 2]).await;
    checkpoint(&table).await;
    indexed_rows(&table, vec![2, 3]).await;
    let model: BTreeMap<_, _> = [1, 2, 2, 3].into_iter().map(|key| (key, ())).collect();
    let old = table.read_view().unwrap();
    let built = table.request_checkpoint().unwrap().wait().await.unwrap();
    table.inner.publication_hooks.arm(CheckpointPhase::Install);
    let observer = table.publish_checkpoint().unwrap();
    until(|| {
        table
            .inner
            .publication_hooks
            .entered
            .load(Ordering::Acquire)
    })
    .await;
    let root = local::directory(
        Path::new(&table.inner.service.config.checkpoint.directory),
        table.identity(),
    );
    let blocked = root.join("installed.tmp");
    std::fs::create_dir(&blocked).unwrap();
    table.inner.publication_hooks.release.notify_one();
    let result = observer.wait().await;
    std::fs::remove_dir(&blocked).unwrap();
    assert!(matches!(result, Err(EngineError::LocalIo(_))), "{result:?}");
    let current = table.read_view().unwrap();
    assert_eq!(current.base_manifest(), old.base_manifest());
    assert_eq!(
        current.directories().unwrap().generation,
        old.directories().unwrap().generation
    );
    for key in model.keys() {
        assert_eq!(
            values(
                &rows(&table, &format!("SELECT id FROM install_pk WHERE id={key}"))
                    .await
                    .unwrap()
            ),
            vec![*key]
        );
    }
    drop(current);
    drop(old);
    table
        .resume_publication(built.publication.as_ref().unwrap())
        .unwrap()
        .wait()
        .await
        .unwrap();
    until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_fetch_faults_and_invisible_exact_rows_are_errors() {
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::publication_tests::{self, Memory};
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(
        objects.clone(),
        publication_tests::configured(&dir),
        "pk_fault".into(),
    )
    .await
    .unwrap();
    let table = maintenance_tests::create(&db, "pk_fault").await;
    indexed_rows(&table, vec![1, 2, 3]).await;
    checkpoint(&table).await;
    for fault in ["unavailable", "corruption", "cancel", "invisible"] {
        pk_tests::fetch_fault(
            &table.inner.service.queries,
            table.capture(Visibility::Indexed).unwrap(),
            objects.clone(),
            fault,
        )
        .await;
        until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    }
    db.close().await.unwrap();
}

/// Adapt the existing compaction fixture to the composite logical schema.
struct CompositeRows(Arc<CompactionReader<Memory>>);
struct CompositeInput {
    batch: Option<CompactionBatch>,
    physical: u64,
    live: u64,
}
impl CompactionInput for CompositeInput {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            Ok(match self.batch.take() {
                Some(batch) => CompactionItem::Batch(batch),
                None => CompactionItem::End {
                    physical_rows: self.physical,
                    live_rows: self.live,
                },
            })
        })
    }
}
impl CompactionSource for CompositeRows {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            use arrow_array::{RecordBatch, UInt64Array};

            use crate::index::base::{DeletionRequest, DeletionSource};
            let schema = relation::table_schema(&request.schema);
            let empty = RecordBatch::new_empty(schema.clone());
            let physical = data::physical(
                &request.schema,
                &empty,
                UInt64Array::from(Vec::<u64>::new()),
                UInt64Array::from(Vec::<u64>::new()),
            )
            .unwrap()
            .schema();
            let key = ObjectKey::new(request.file.data().data().key()).unwrap();
            let bytes = self.0.objects.objects.lock().unwrap()[&key]
                .bytes
                .as_slice()
                .to_vec();
            let codec = VortexCodec::new(Default::default(), TokioRuntime::current()).unwrap();
            let rows = codec
                .restore(bytes, physical, request.file.data().row_count() as usize)
                .await
                .unwrap();
            assert!(rows.num_rows() < 65_536, "fixture uses one deletion page");
            let deleted = self
                .0
                .page(DeletionRequest {
                    snapshot: request.snapshot,
                    file: request.file.clone(),
                    number: 0,
                    output_bytes: request.output_bytes,
                    deadline: request.deadline,
                    lease: request.lease.clone(),
                })
                .await?;
            let ordinals: Vec<u64> = (0..rows.num_rows() as u64)
                .filter(|row| !deleted.contains(*row).unwrap())
                .collect();
            let selected =
                arrow_select::take::take_record_batch(&rows, &UInt64Array::from(ordinals.clone()))
                    .unwrap();
            let columns = schema.fields().len();
            let revisions = selected
                .column(columns)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let mutations = selected
                .column(columns + 1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let stamps = (0..selected.num_rows())
                .map(|row| MutationStamp {
                    csn: revisions.value(row),
                    mutation_ordinal: mutations.value(row),
                })
                .collect();
            let logical =
                RecordBatch::try_new(schema, selected.columns()[..columns].to_vec()).unwrap();
            let live = logical.num_rows() as u64;
            Ok(Box::new(CompositeInput {
                physical: request.file.data().row_count(),
                live,
                batch: (live > 0).then_some(CompactionBatch {
                    rows: logical,
                    ordinals,
                    stamps,
                    lease: request.lease,
                }),
            }) as Box<dyn CompactionInput>)
        })
    }
}
