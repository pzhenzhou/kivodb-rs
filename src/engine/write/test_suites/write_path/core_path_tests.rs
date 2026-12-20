//! Public write admission and exact-key lookup regressions.
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};

use super::WriteTable;
use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Update, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::database::Database;
use crate::write::publication_tests::{Memory, configured};

async fn create(db: &Database<Memory>, name: &str) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":name,"columns":{"id":{"type":"int64"},"rank":{"type":"int64"}},
        "keys":{"pk":["id"],"ranked":["rank"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
    })).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: format!("create-{name}"),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    db.writer(&id).unwrap()
}
fn rows(ids: ArrayRef, values: Vec<&str>) -> Put {
    Put {
        records: RecordBatch::try_from_iter(vec![
            (
                "rank",
                Arc::new(Int64Array::from(vec![1; values.len()])) as ArrayRef,
            ),
            ("id", ids),
            ("value", Arc::new(StringArray::from(values)) as ArrayRef),
        ])
        .unwrap(),
        timeout: None,
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assignment_does_not_reserve_repeated_omitted_values() {
    let d = tempfile::tempdir().unwrap();
    let mut c = configured(&d);
    // The same cap rejected 512 full copies of the omitted 8 KiB document.
    c.write.accepted_bytes = 16 << 20;
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into())
        .await
        .unwrap();
    let t = create(&db, "events").await;
    let big = "w".repeat(8192);
    for key in 1..=16 {
        let r = t
            .put(rows(
                Arc::new(Int64Array::from(vec![key])),
                vec![if key == 1 { "x" } else { &big }],
            ))
            .await
            .unwrap();
        t.await_indexed(r.commit_point()).await.unwrap();
    }

    let keys = std::iter::repeat_n(1, 32).chain(2..=16).collect::<Vec<_>>();
    let update = Update {
        records: RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(keys)) as ArrayRef),
            (
                "rank",
                Arc::new(Int64Array::from_iter_values(1..=47)) as ArrayRef,
            ),
        ])
        .unwrap(),
        timeout: None,
    };
    let receipt = t.update(update).await.unwrap();
    assert_eq!(receipt.original.affected_rows, 47);
    assert_eq!(receipt.original.csn, 17);
    t.await_indexed(receipt.commit_point()).await.unwrap();
    assert_eq!(
        ints(&t, "SELECT rank FROM events ORDER BY id").await,
        (32..=47).collect::<Vec<_>>()
    );
    let repeated_wide = Update {
        records: RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![2; 512])) as ArrayRef),
            ("rank", Arc::new(Int64Array::from(vec![0; 512])) as ArrayRef),
        ])
        .unwrap(),
        timeout: None,
    };
    let repeated = t.update(repeated_wide).await.unwrap();
    assert_eq!(repeated.original.affected_rows, 512);
    assert_eq!(repeated.original.csn, 18);
    t.await_indexed(repeated.commit_point()).await.unwrap();
    assert_eq!(ints(&t, "SELECT rank FROM events WHERE id=2").await, [0]);
    assert!(
        t.read_view()
            .unwrap()
            .tail()
            .record(18)
            .unwrap()
            .record
            .is_patch()
    );
    db.close().await.unwrap();
}

async fn ints(table: &WriteTable, sql: &str) -> Vec<i64> {
    let mut cursor = table.query(QueryRequest::new(sql)).await.unwrap();
    let mut out = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        out.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn string_in_uses_exact_checkpoint_keys() {
    let d = tempfile::tempdir().unwrap();
    let m = Arc::new(Memory::default());
    let db = Database::initialize(m.clone(), configured(&d), "db".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(serde_json::json!({
        "name":"events","columns":{"id":{"type":"utf8"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}
    })).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let t = db.writer(&id).unwrap();
    for ids in [
        vec!["aaa", "mmm", "zzz"],
        vec!["bbb", "nnn", "yyy"],
        vec!["ccc", "ooo", "xxx"],
    ] {
        let input = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(StringArray::from(ids)) as ArrayRef),
            (
                "value",
                Arc::new(StringArray::from(vec!["v"; 3])) as ArrayRef,
            ),
        ])
        .unwrap();
        let r = t
            .put(Put {
                records: input,
                timeout: None,
            })
            .await
            .unwrap();
        t.await_indexed(r.commit_point()).await.unwrap();
        t.request_checkpoint().unwrap().wait().await.unwrap();
        t.publish_checkpoint().unwrap().wait().await.unwrap();
        t.discard_local_checkpoint().await.unwrap();
    }

    for (predicate, expected, limit) in [
        ("id='missing'", vec![], 0),
        ("id='mmm'", vec!["mmm"], 2),
        ("id IN ('mmm','missing')", vec!["mmm"], 2),
        ("id='mmm' OR id='missing' OR id='mmm'", vec!["mmm"], 2),
    ] {
        crate::query::cache_tests::clear(&t.inner.service.queries).await;
        m.ranges.lock().unwrap().requests.clear();
        let sql = format!("SELECT id FROM events WHERE {predicate}");
        let mut cursor = t.query(QueryRequest::new(sql)).await.unwrap();
        let mut result = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            result.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap().to_owned()),
            );
        }
        assert_eq!(result, expected);
        let requests = m.ranges.lock().unwrap().requests.len();
        eprintln!("{predicate}: {requests} Range requests");
        assert!(requests <= limit, "{predicate}: {requests}");
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dictionary_and_hot_put_fit_default_budgets_and_replay() {
    let d = tempfile::tempdir().unwrap();
    let mut cfg = crate::common::config::KivoConfig::default();
    cfg.s3.bucket = "test".into();
    cfg.wal.dir = d.path().join("wal").to_string_lossy().to_string();
    cfg.checkpoint.directory = d.path().join("cp").to_string_lossy().to_string();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db, "events").await;
    let id = t.identity().clone();
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from_iter_values(0..128),
        Arc::new(Int64Array::from_iter_values(0..128)),
    )
    .unwrap();
    let r = t
        .put(rows(Arc::new(dictionary), vec!["d"; 128]))
        .await
        .unwrap();
    assert_eq!(r.original.affected_rows, 128);
    t.await_indexed(r.commit_point()).await.unwrap();
    let dictionary = t
        .inner
        .publication
        .lock()
        .unwrap()
        .runs
        .pin(id.clone(), 0, 1)
        .unwrap();
    let dictionary = dictionary.records().next().unwrap();
    eprintln!(
        "dictionary Q workspace={} retained={}",
        dictionary.q_workspace,
        dictionary.q_lease.as_ref().unwrap().amount("Q retained")
    );
    let mut values = vec!["x"; 2048];
    values[2047] = "winner";
    let receipt = t
        .put(rows(Arc::new(Int64Array::from(vec![0; 2048])), values))
        .await
        .unwrap();
    assert_eq!(receipt.original.affected_rows, 2048);
    t.await_indexed(receipt.commit_point()).await.unwrap();
    let hot = t
        .inner
        .publication
        .lock()
        .unwrap()
        .runs
        .pin(id.clone(), 1, 2)
        .unwrap();
    let hot = hot.records().next().unwrap();
    eprintln!(
        "hot Q workspace={} retained={}",
        hot.q_workspace,
        hot.q_lease.as_ref().unwrap().amount("Q retained")
    );
    let crate::wal::CommitBody::Data {
        mutations,
        payload: Some(payload),
        ..
    } = &hot.record.body
    else {
        panic!("expected decided Put payload");
    };
    assert_eq!(mutations.len(), 2048);
    assert_eq!(payload.num_rows(), 2048);
    assert!(
        mutations
            .iter()
            .enumerate()
            .all(|(row, m)| m.payload_row == Some(row as u64))
    );
    let interleaved = t
        .put(rows(
            Arc::new(Int64Array::from_iter_values((0..2048).map(|n| 1 + n % 2))),
            vec!["alternating"; 2048],
        ))
        .await
        .unwrap();
    t.await_indexed(interleaved.commit_point()).await.unwrap();
    let sql = "SELECT count(*) FROM events WHERE id=0 AND variant_get(value,'$','STRING')='winner'";
    assert_eq!(ints(&t, sql).await, [1]);
    db.close().await.unwrap();
    for n in [1, 2048] {
        let result = t.try_submit_put(rows(Arc::new(Int64Array::from(vec![1; n])), vec!["x"; n]));
        assert!(matches!(
            result,
            Err(crate::domain::error::EngineError::Closed)
        ));
    }
    drop((db, t));
    let db = Database::open(objects, cfg, "db".into()).await.unwrap();
    let t = db.writer(&id).unwrap();
    t.await_indexed(receipt.commit_point()).await.unwrap();
    assert_eq!(ints(&t, sql).await, [1]);
    assert_eq!(ints(&t, "SELECT count(*) FROM events").await, [128]);
    db.close().await.unwrap();
}

/// Fixed size that both the baseline and the revised estimator admit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measure Put through queryable publication"]
async fn profile_put_to_queryable() {
    for (label, hot) in [("unique", false), ("hot", true)] {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::initialize(Arc::new(Memory::default()), configured(&dir), "db".into())
            .await
            .unwrap();
        let t = create(&db, "events").await;
        let batch = rows(
            Arc::new(Int64Array::from_iter_values(
                (0..128).map(|i| if hot { 1 } else { i }),
            )),
            vec!["x"; 128],
        );
        let start = std::time::Instant::now();
        let commit = t
            .put(Put {
                records: batch.records,
                timeout: None,
            })
            .await
            .unwrap();
        let ingest = start.elapsed();
        t.await_indexed(commit.commit_point()).await.unwrap();
        let indexed_csn = start.elapsed();
        let pin = t
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .pin(t.identity().clone(), 0, 1)
            .unwrap();
        let record = pin.records().next().unwrap();
        eprintln!(
            "public_put,{label},rows=128,put_ns={},queryable_ns={},workspace={},retained={}",
            ingest.as_nanos(),
            indexed_csn.as_nanos(),
            record.q_workspace,
            record.q_lease.as_ref().unwrap().amount("Q retained")
        );
        assert_eq!(commit.original.affected_rows, 128);
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn indexed_put_shrinks_q_retained_and_real_time_tolerates_unindexed_lag() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field as ArrowField, Schema};

    use crate::api::{Delete, QueryRequest, Reader, RecordCursor, Visibility};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into())
        .await
        .unwrap();
    let t = create(&db, "shrink_lag").await;
    let null_dynamic_batch = |start: i64, len: i64| {
        let ids: Vec<i64> = (start..start + len).collect();
        let ranks: Vec<i64> = vec![1; len as usize];
        let nulls: Vec<Option<&str>> = vec![None; len as usize];
        let schema = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("rank", DataType::Int64, false),
            ArrowField::new("value", DataType::Utf8, true),
        ]));
        Put {
            records: RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(ranks)),
                    Arc::new(StringArray::from(nulls)),
                ],
            )
            .unwrap(),
            timeout: None,
        }
    };
    // Verify all-null Dynamic input reservation stays tight and shrinks after indexing.
    t.inner.publication.lock().unwrap().index.pause = Some("measure pre-index".into());
    let first = t
        .put(null_dynamic_batch(0, 100))
        .await
        .unwrap()
        .commit_point();
    let pre_index = {
        let pin = t
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .pin(t.identity().clone(), 0, 1)
            .unwrap();
        let rec = pin.records().next().unwrap();
        rec.q_lease.as_ref().unwrap().amount("Q retained")
    };
    t.inner.publication.lock().unwrap().index.pause = None;
    t.inner.service.index_lane.request(&t.inner);
    t.await_indexed(first).await.unwrap();
    let post_index = {
        let pin = t
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .pin(t.identity().clone(), 0, 1)
            .unwrap();
        let rec = pin.records().next().unwrap();
        rec.q_lease.as_ref().unwrap().amount("Q retained")
    };
    assert!(
        post_index < pre_index,
        "expected Q retained lease to shrink after indexing: pre={pre_index} post={post_index}"
    );
    // Pause Q and ingest 25 batches (2,500 rows) > old 13-batch cliff; real_time query & delete must succeed.
    t.inner.publication.lock().unwrap().index.pause = Some("lag test".into());
    for batch_idx in 1..=25_i64 {
        t.put(null_dynamic_batch(batch_idx * 100, 100))
            .await
            .unwrap();
    }
    let mut cursor = t
        .query(QueryRequest {
            sql: "SELECT count(*) FROM shrink_lag".into(),
            params: Vec::new(),
            visibility: Visibility::RealTime,
            threads: None,
            memory_bytes: None,
        })
        .await
        .expect("real_time query must succeed across 25 unindexed batches");
    let mut total = 0_i64;
    while let Some(batch) = cursor.next().await.unwrap() {
        total += batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
    }
    assert_eq!(total, 2600);
    let delete_schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let del = t
        .delete(Delete {
            keys: RecordBatch::try_new(
                delete_schema,
                vec![Arc::new(Int64Array::from(vec![100_i64, 2500]))],
            )
            .unwrap(),
            timeout: None,
        })
        .await
        .expect("delete must succeed across 25 unindexed batches");
    assert_eq!(del.original.affected_rows, 2);
    t.inner.publication.lock().unwrap().index.pause = None;
    t.inner.service.index_lane.request(&t.inner);
    t.await_indexed(del.commit_point()).await.unwrap();
    db.close().await.unwrap();
}
