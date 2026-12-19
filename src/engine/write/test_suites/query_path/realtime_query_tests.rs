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
            timeout: None,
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
            effect_digest: None,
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

fn compound_batch(a: i64, b: i64, version: i64) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("value", DataType::Null, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![a])),
            Arc::new(Int64Array::from(vec![b])),
            Arc::new(Int64Array::from(vec![version])),
            Arc::new(NullArray::new(1)),
        ],
    )
    .unwrap()
}

async fn compound_primary_model(kind: MutationKind) {
    for order in ["identity", "partition", "sort"] {
        let dir = tempfile::tempdir().unwrap();
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(
            memory.clone(),
            publication_tests::configured(&dir),
            "pk-order".into(),
        )
        .await
        .unwrap();
        let mut spec = serde_json::json!({
            "name":"pk_order",
            "columns":{"a":{"type":"int64"},"b":{"type":"int64"},"v":{"type":"int64"}},
            "keys":{"pk":["a","b"],"part":["b"],"vk":["v"]},
            "primary_key":"pk", "value":{"nullable":true}
        });
        match order {
            "partition" => spec["partition_key"] = "part".into(),
            "sort" => spec["sort_key"] = "part".into(),
            _ => {}
        }
        let receipt = db
            .catalog()
            .create_table(
                serde_json::from_value(spec).unwrap(),
                CreateOptions {
                    operation_id: "create".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&receipt.identity).unwrap();
        let mut model = BTreeMap::new();
        let first = table
            .put(Put {
                records: compound_batch(1, 10, 1),
                timeout: None,
            })
            .await
            .unwrap();
        model.insert((1, 10), 1);
        table.await_queryable(first.revision()).await.unwrap();
        checkpoint(&table).await;
        let at_q = model.clone();
        table.inner.publication.lock().unwrap().index.pause = Some("PK order model".into());
        match kind {
            MutationKind::Assign => unreachable!("model enumerates Put and Delete"),
            MutationKind::Put => {
                table
                    .put(Put {
                        records: compound_batch(1, 10, 2),
                        timeout: None,
                    })
                    .await
                    .unwrap();
                model.insert((1, 10), 2);
            }
            MutationKind::Delete => {
                // Delete has no public API. Replay a decided logical PK while index is paused.
                let revision = table.progress().unwrap().ingested().revision + 1;
                let definition = &table.inner.definition;
                let payload = compound_batch(1, 10, 0);
                let codec = KeyCodec::new(definition.limits());
                let bound = codec.bind(definition, &payload).unwrap();
                let record = DecidedRecord {
                    revision,
                    schema_version: definition.schema_version(),
                    body: RecordBody::Data {
                        effect_digest: None,
                        operation_id: format!("delete-{revision}"),
                        request_digest: [0; 32],
                        result: OperationResult {
                            status: OperationStatus::Succeeded,
                            revision,
                            observed_checkpoint: 0,
                            affected_rows: 1,
                        },
                        mutations: vec![Mutation {
                            primary_key: bound.primary_at(0).unwrap().as_bytes().to_vec(),
                            kind,
                            payload_row: None,
                        }],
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
                model.remove(&(1, 10));
            }
        }
        for (visibility, expected) in [(Visibility::Indexed, &at_q), (Visibility::RealTime, &model)]
        {
            cache_tests::clear(&table.inner.service.queries).await;
            memory.ranges.lock().unwrap().requests.clear();
            memory.reads.lock().unwrap().clear();
            let before = table.read_sample();
            let batches = collect(
                &table,
                QueryRequest {
                    visibility,
                    ..QueryRequest::new("SELECT a, b, v FROM pk_order")
                },
            )
            .await;
            released(&table, 0).await;
            let mut actual = Vec::new();
            for batch in &batches {
                let first = integers(batch, "a");
                let second = integers(batch, "b");
                let versions = integers(batch, "v");
                actual.extend(
                    (0..batch.num_rows()).map(|row| (first[row], second[row], versions[row])),
                );
            }
            actual.sort_unstable();
            let expected: Vec<_> = expected
                .iter()
                .map(|(&(a, b), &version)| (a, b, version))
                .collect();
            let sample = table.read_sample();
            let requests =
                memory.ranges.lock().unwrap().requests.len() + memory.reads.lock().unwrap().len();
            println!(
                "PK_ORDER kind={kind:?} order={order} visibility={visibility:?} scan_files={} object_requests={requests} scan_bytes={} rows={actual:?}",
                sample.scan_files - before.scan_files,
                sample.scan_bytes - before.scan_bytes
            );
            assert_eq!(
                actual, expected,
                "logical PK last-mutation model: {kind:?}, {order}, {visibility:?}"
            );
        }
        table.inner.publication.lock().unwrap().index.pause = None;
        db.close().await.unwrap();
    }
}

// These tests use parallel query and blocking workers. The index pause fixes Q before the mutation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t0_reordered_primary_put_matches_model() {
    compound_primary_model(MutationKind::Put).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t0_reordered_primary_delete_matches_model() {
    compound_primary_model(MutationKind::Delete).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t_realtime_exact_delta_skips_covered_base_pk_scan() {
    let dir = tempfile::tempdir().unwrap();
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(
        memory.clone(),
        publication_tests::configured(&dir),
        "exact-delta".into(),
    )
    .await
    .unwrap();
    let table = create(&db).await;
    let mut model = BTreeMap::new();
    // Base checkpoint: keys 0..64.
    let initial: Vec<_> = (0..64).map(|k| (k, k * 10)).collect();
    put(&table, &mut model, &initial, true).await;
    checkpoint(&table).await;
    // Indexed tail (Q): new keys 64..80 + update base key 10 (creates FileOverlay at Q).
    let mut indexed_batch: Vec<_> = (64..80).map(|k| (k, k * 10)).collect();
    indexed_batch.push((10, 10_001));
    put(&table, &mut model, &indexed_batch, true).await;

    // Pause indexing so (Q, I] has all 4 mutation classes:
    // 1. brand-new inserts (100..120)
    // 2. update of base key absent from Q (5)
    // 3. delete of base key absent from Q (7)
    // 4. update of base key already overlaid in Q (10)
    table.inner.publication.lock().unwrap().index.pause = Some("exact delta test".into());
    let mut delta_puts: Vec<_> = (100..120).map(|k| (k, k * 10)).collect();
    delta_puts.push((5, 5_001));
    delta_puts.push((10, 10_002));
    put(&table, &mut model, &delta_puts, false).await;
    delete(&table, &mut model, &[7]).await;

    let identity = table.identity().clone();
    crate::query::reset_covered_calls(&identity);
    assert_model(&table, &model, Visibility::RealTime).await;
    assert_eq!(
        crate::query::covered_calls(&identity),
        0,
        "exact local directory must resolve RealTime delta without base PK pre-reads"
    );

    // Compare cold-cache range requests for projecting a non-PK column:
    // RealTime with an active delta must not read base PK segments either.
    let mut requests = Vec::new();
    for request in [
        query_tests::indexed("SELECT version FROM realtime_model"),
        QueryRequest::new("SELECT version FROM realtime_model"),
    ] {
        cache_tests::clear(&table.inner.service.queries).await;
        memory.ranges.lock().unwrap().requests.clear();
        let _ = collect(&table, request).await;
        released(&table, 0).await;
        let mut reads = memory
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|r| (r.key.as_str().to_owned(), r.range.start, r.range.end))
            .collect::<Vec<_>>();
        reads.sort_unstable();
        requests.push(reads);
    }
    assert_eq!(
        requests[0], requests[1],
        "RealTime with exact directory coverage must issue no extra base range requests"
    );
    assert_eq!(crate::query::covered_calls(&identity), 0);

    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    db.close().await.unwrap();
}

#[path = "pruning_query_tests.rs"]
mod pruning_query_tests;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_projection_follows_surviving_base_ordinals() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 16384;
    config.checkpoint.max_rows = 32768;
    config.checkpoint.memory_bytes = 128 << 20;
    config.write.maintenance_bytes += 128 << 20;
    config.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), config, "fixed_ordinal".into())
        .await
        .unwrap();
    let table = create(&db).await;
    let mut model = BTreeMap::new();
    for start in (0..16384).step_by(512) {
        let values: Vec<_> = (start..start + 512).map(|i| (i, i)).collect();
        put(&table, &mut model, &values, true).await;
    }
    checkpoint(&table).await;
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let update = batch(&[(100, -1)]).project(&[0, 1]).unwrap();
    let revision = table
        .update(crate::api::Update::new(update))
        .await
        .unwrap()
        .revision();
    table.await_queryable(revision).await.unwrap();
    let one = "SELECT version FROM realtime_model WHERE id > 99 AND id < 101";
    let result = collect(&table, QueryRequest::new(one)).await;
    assert_eq!(integers(&result[0], "version"), [-1]);
    assert!(trace.column_work().1 > 0);
    checkpoint(&table).await;
    for (sql, expected, opens) in [
        (
            "SELECT version FROM realtime_model WHERE id > 99 AND id < 100",
            0,
            1,
        ),
        (one, 1, 2),
        ("SELECT version FROM realtime_model", 16384, 2),
    ] {
        cache_tests::clear(&table.inner.service.queries).await;
        let before = table.read_sample();
        let result = collect(&table, QueryRequest::new(sql)).await;
        let work = trace.column_work();
        assert_eq!(
            result.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
        if expected != 0 {
            assert!(
                result
                    .iter()
                    .any(|batch| integers(batch, "version").contains(&-1))
            );
        }
        assert_eq!(work.1, 0, "{sql}");
        assert_eq!(
            work.0,
            if expected == 0 {
                vec![]
            } else {
                vec![8192; expected.div_ceil(8192)]
            },
            "{sql}"
        );
        assert_eq!(
            table.read_sample().scan_opens - before.scan_opens,
            opens,
            "{sql}"
        );
    }
    db.close().await.unwrap();
}
