//! Public SQL controls for declared Dynamic fields and typed extractions.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int8Array, Int64Array, RecordBatch};
use arrow_schema::DataType;
use datafusion::common::ScalarValue;
use parquet_variant::Variant;
use serde_json::Value;

use super::{cells, checkpoint, encoded_json, put, released, run, variant_at};
use crate::api::{Put, QueryRequest, QueryableTracker, Reader, Writer};
use crate::domain::error::EngineError;
use crate::storage;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::maintenance_tests;
use crate::write::publication_tests::{Memory, configured};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_and_typed_dynamic_fields_across_visibility_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), configured(&dir), "dynamic".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "events").await;
    table.inner.publication.lock().unwrap().index.pause = Some("binding fixture".into());
    for (id, values) in [
        (3, Arc::new(Int8Array::from(vec![7])) as ArrayRef),
        (4, Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        (5, Arc::new(Int8Array::from(vec![8])) as ArrayRef),
    ] {
        let records = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            ("value", values),
        ])
        .unwrap();
        table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
    }
    let token = put(&table, vec![6, 7], encoded_json(&[None, Some(Value::Null)])).await;
    for source in ["increment", "tail", "base"] {
        match source {
            "increment" => assert!(table.progress().unwrap().queryable().revision < token.revision),
            "tail" => {
                table.inner.publication.lock().unwrap().index.pause = None;
                table.inner.service.index_lane.request(&table.inner);
                table.await_queryable(token.clone()).await.unwrap();
            }
            _ => checkpoint(&table).await,
        }
        {
            let sql = "SELECT v,variant_get(v,'$','BIGINT') FROM (SELECT value AS v FROM events WHERE id=3) t";
            let batches = run(&table, sql)
                .await
                .unwrap_or_else(|e| panic!("{source} {sql}: {e}"));
            assert_eq!(cells(&batches, 1), [ScalarValue::Int64(Some(7))]);
            for batch in batches {
                let schema = batch.schema();
                assert_eq!(schema.field(0), &storage::variant_field("v", true));
                assert_eq!(schema.field(1).data_type(), &DataType::Int64);
                assert!(schema.field(1).is_nullable());
                for row in 0..batch.num_rows() {
                    assert_eq!(variant_at(batch.column(0), row), Variant::Int8(7));
                }
            }
            let before = objects.ranges.lock().unwrap().requests.len();
            let sql = "SELECT v.metadata FROM (SELECT value AS v FROM events WHERE id=3) t";
            assert!(
                matches!(
                    table.query(QueryRequest::new(sql)).await,
                    Err(EngineError::Unsupported { .. })
                ),
                "{source} {sql}"
            );
            assert_eq!(objects.ranges.lock().unwrap().requests.len(), before);
        }
        for (sql, expected) in [
            (
                "WITH t AS (SELECT id, variant_get(value,'$','BIGINT') AS n FROM events) SELECT GREATEST(a.n,b.n),LEAST(a.n,b.n) FROM t a CROSS JOIN t b WHERE a.id=5 AND b.id=4",
                vec![8, 7],
            ),
            (
                "SELECT DISTINCT variant_get(value,'$','BIGINT') FROM events WHERE id IN (3,4)",
                vec![7],
            ),
            (
                "SELECT COUNT(b.value),COUNT(variant_get(b.value,'$','BIGINT')) FROM events a LEFT JOIN events b ON a.id=b.id+10 WHERE a.id=3",
                vec![0, 0],
            ),
            (
                "SELECT COUNT(value),COUNT(variant_get(value,'$.absent')) FROM events WHERE id IN (6,7)",
                vec![1, 0],
            ),
            (
                "SELECT CASE WHEN id=3 THEN variant_get(value,'$','BIGINT') ELSE CAST(CAST(id AS VARCHAR)||'bad' AS BIGINT) END FROM events WHERE id=3",
                vec![7],
            ),
            (
                "SELECT t.s.i,get_field(named_struct('metadata',t.s.i),'metadata') FROM (SELECT named_struct('n',value,'i',id) AS s FROM events WHERE id=3) t",
                vec![3, 3],
            ),
        ] {
            let batches = run(&table, sql)
                .await
                .unwrap_or_else(|e| panic!("{source} {sql}: {e}"));
            for (i, n) in expected.into_iter().enumerate() {
                assert_eq!(
                    cells(&batches, i),
                    [ScalarValue::Int64(Some(n))],
                    "{source} {sql}"
                );
            }
        }
        released(&db, &table).await;
    }
    db.close().await.unwrap();
}
