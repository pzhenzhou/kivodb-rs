//! Real-time results, admission and cancellation through the public query API.
use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};

use arrow_array::{Int64Array, NullArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use tokio::sync::oneshot;
use tokio::task;

use crate::api::{Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::domain::error::EngineError;
use crate::domain::key::KeyCodec;
use crate::domain::record::{
    DecidedRecord, Mutation, MutationKind, OperationResult, OperationStatus, RecordBody,
};
use crate::query::cache_tests;
use crate::query::tests::ResolutionHold;
use crate::wal::AppendGroup;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::{self, Memory};
use crate::write::{WriteTable, query_tests};

async fn create(db: &Database<Memory>) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"realtime_model", "columns":{"id":{"type":"int64"},"version":{"type":"int64"}},
        "keys":{"pk":["id"],"versions":["version"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&receipt.identity).unwrap()
}

fn batch(values: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("version", DataType::Int64, false),
            Field::new("value", DataType::Null, true),
        ])),
        vec![
            Arc::new(Int64Array::from(
                values.iter().map(|value| value.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                values.iter().map(|value| value.1).collect::<Vec<_>>(),
            )),
            Arc::new(NullArray::new(values.len())),
        ],
    )
    .unwrap()
}

async fn put(
    table: &WriteTable,
    model: &mut BTreeMap<i64, i64>,
    values: &[(i64, i64)],
    indexed: bool,
) {
    let outcome = table
        .put(Put {
            records: batch(values),
        })
        .await
        .unwrap();
    for &(key, value) in values {
        model.insert(key, value);
    }
    if indexed {
        table.await_queryable(outcome.revision()).await.unwrap();
    }
}

async fn checkpoint(table: &WriteTable) {
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

// Delete has no public write API. Supply a decided WAL record and replay it,
// as the recovery fixtures do. No Put is in flight and index is paused.
async fn delete(table: &WriteTable, model: &mut BTreeMap<i64, i64>, keys: &[i64]) {
    let revision = table.progress().unwrap().ingested().revision + 1;
    let definition = &table.inner.definition;
    let payload = batch(&keys.iter().map(|key| (*key, 0)).collect::<Vec<_>>());
    let codec = KeyCodec::new(definition.limits());
    let bound = codec.bind(definition, &payload).unwrap();
    let record = DecidedRecord {
        revision,
        schema_version: definition.schema_version(),
        body: RecordBody::Data {
            operation_id: format!("delete-{revision}"),
            request_digest: [0; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision,
                observed_checkpoint: 0,
                affected_rows: keys.len() as u64,
            },
            mutations: (0..keys.len())
                .map(|row| Mutation {
                    primary_key: bound.primary_at(row).unwrap().as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect(),
            payload: None,
        },
    };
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
    for key in keys {
        model.remove(key);
    }
}

async fn collect(table: &WriteTable, request: QueryRequest) -> Vec<RecordBatch> {
    let mut cursor = table.query(request).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        batches.push(batch);
    }
    batches
}

fn integers(batch: &RecordBatch, column: &str) -> Vec<i64> {
    batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

async fn assert_model(table: &WriteTable, model: &BTreeMap<i64, i64>, visibility: Visibility) {
    for sql in [
        "SELECT * FROM realtime_model",
        "SELECT version FROM realtime_model",
        "SELECT COUNT(*) AS count FROM realtime_model",
    ] {
        let batches = collect(
            table,
            QueryRequest {
                visibility,
                ..QueryRequest::new(sql)
            },
        )
        .await;
        if sql.contains("COUNT") {
            let count: i64 = batches
                .iter()
                .flat_map(|batch| integers(batch, "count"))
                .sum();
            assert_eq!(count, model.len() as i64, "real-time count model");
        } else if sql.contains('*') {
            let mut actual = batches
                .iter()
                .flat_map(|batch| {
                    integers(batch, "id")
                        .into_iter()
                        .zip(integers(batch, "version"))
                })
                .collect::<Vec<_>>();
            actual.sort_unstable();
            assert_eq!(
                actual,
                model
                    .iter()
                    .map(|(&key, &value)| (key, value))
                    .collect::<Vec<_>>(),
                "real-time row model"
            );
        } else {
            let mut actual = batches
                .iter()
                .flat_map(|batch| integers(batch, "version"))
                .collect::<Vec<_>>();
            actual.sort_unstable();
            let mut expected = model.values().copied().collect::<Vec<_>>();
            expected.sort_unstable();
            assert_eq!(actual, expected, "real-time projection model");
        }
    }
}

async fn released(table: &WriteTable, expected: usize) {
    // Only observe completion; hooks establish every tested interleaving.
    while query_tests::readers(table) != expected
        || !table.inner.service.queries.list().unwrap().is_empty()
    {
        task::yield_now().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t1_realtime_base_tail_and_delta_match_last_mutation_model() {
    for base in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::initialize(
            Arc::new(Memory::default()),
            publication_tests::configured(&dir),
            "model".into(),
        )
        .await
        .unwrap();
        let table = create(&db).await;
        let mut model = BTreeMap::new();
        put(
            &table,
            &mut model,
            &[(0, 10), (1, 11), (2, 12), (3, 13)],
            // indexed=
            true,
        )
        .await;
        if base {
            checkpoint(&table).await;
        }
        put(
            &table,
            &mut model,
            &[(4, 14), (5, 15), (6, 16)],
            // indexed=
            true,
        )
        .await;
        let at_q = model.clone();
        table.inner.publication.lock().unwrap().index.pause = Some("real-time model".into());
        put(
            &table,
            &mut model,
            &[(0, 20), (4, 24), (7, 27), (7, 37), (8, 28)],
            // indexed=
            false,
        )
        .await;
        delete(&table, &mut model, &[1, 5, 7]).await;
        assert_model(&table, &model, Visibility::RealTime).await;
        assert_model(&table, &at_q, Visibility::Indexed).await;
        released(&table, 0).await;
        table.inner.publication.lock().unwrap().index.pause = None;
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t4_increment_grant_rejects_before_resolution_and_releases_reader() {
    let dir = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&dir);
    let minimum = config.query.operator_min_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "grant".into())
        .await
        .unwrap();
    let table = create(&db).await;
    table.inner.publication.lock().unwrap().index.pause = Some("grant".into());
    put(
        &table,
        &mut BTreeMap::new(),
        &[(1, 1)],
        // indexed=
        false,
    )
    .await;
    let snapshot = table.capture(Visibility::RealTime).unwrap();
    let delta = snapshot.increment().unwrap().grant_bytes().unwrap();
    assert!(delta > 0);
    drop(snapshot);
    released(&table, 0).await;
    let result = table
        .query(QueryRequest {
            memory_bytes: Some(delta + minimum - 1),
            ..QueryRequest::new("SELECT 1")
        })
        .await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "query memory grant"
            })
        ),
        "increment admission result: {result:?}"
    );
    released(&table, 0).await;
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t5_cancel_during_resolution_runs_on_read_blocking_thread() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        publication_tests::configured(&dir),
        "cancel".into(),
    )
    .await
    .unwrap();
    let table = create(&db).await;
    table.inner.publication.lock().unwrap().index.pause = Some("cancel".into());
    for key in 0..2 {
        put(
            &table,
            &mut BTreeMap::new(),
            &[(key, key)],
            // indexed=
            false,
        )
        .await;
    }
    let (entered, entry) = oneshot::channel();
    let (release, released_job) = mpsc::channel();
    *table.inner.service.queries.hooks.resolution.lock().unwrap() = Some(ResolutionHold {
        entered,
        release: released_job,
    });
    let running = tokio::spawn({
        let table = table.clone();
        async move { table.query(QueryRequest::new("SELECT 1")).await }
    });
    let threads = entry.await.unwrap();
    let listed = db.queries().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(query_tests::readers(&table), 1);
    db.cancel_query(listed[0].id).unwrap();
    release.send(()).unwrap();
    let result = running.await.unwrap();
    assert_ne!(
        threads.worker, threads.blocking,
        "resolution must leave the async worker"
    );
    assert_eq!(
        threads.read_runtime, threads.actual_runtime,
        "resolution uses the read runtime"
    );
    assert!(
        matches!(result, Err(EngineError::Cancelled)),
        "query planning must return Cancelled: {result:?}"
    );
    released(&table, 0).await;
    assert!(db.queries().unwrap().is_empty());
    assert!(matches!(
        db.cancel_query(listed[0].id),
        Err(EngineError::NotFound)
    ));
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t6_empty_delta_has_identical_object_requests() {
    let dir = tempfile::tempdir().unwrap();
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(
        memory.clone(),
        publication_tests::configured(&dir),
        "empty".into(),
    )
    .await
    .unwrap();
    let table = create(&db).await;
    let mut model = BTreeMap::new();
    put(
        &table,
        &mut model,
        &(0..256)
            .map(|key| (key, key * 17 % 113))
            .collect::<Vec<_>>(),
        // indexed=
        true,
    )
    .await;
    checkpoint(&table).await;
    assert!(
        table
            .capture(Visibility::RealTime)
            .unwrap()
            .increment()
            .is_none()
    );
    let mut requests = Vec::new();
    for request in [
        query_tests::indexed("SELECT version FROM realtime_model"),
        QueryRequest::new("SELECT version FROM realtime_model"),
    ] {
        cache_tests::clear(&table.inner.service.queries).await;
        memory.ranges.lock().unwrap().requests.clear();
        let batches = collect(&table, request).await;
        let mut actual = batches
            .iter()
            .flat_map(|batch| integers(batch, "version"))
            .collect::<Vec<_>>();
        actual.sort_unstable();
        let mut expected = model.values().copied().collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(actual, expected);
        released(&table, 0).await;
        let mut reads = memory
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|request| {
                (
                    request.key.as_str().to_owned(),
                    request.range.start,
                    request.range.end,
                )
            })
            .collect::<Vec<_>>();
        reads.sort_unstable();
        assert!(!reads.is_empty());
        requests.push(reads);
    }
    assert_eq!(
        requests[0], requests[1],
        "empty delta must not pre-read PK columns"
    );
    db.close().await.unwrap();
}
