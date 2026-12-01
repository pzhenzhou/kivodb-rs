//! Tail SQL results are checked against last-Put-per-PK input models.
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::physical_plan;

use super::WriteTable;
use super::maintenance_tests::create;
use super::query_tests::{database, indexed};
use super::tests::batch;
use crate::api::{Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::domain::error::EngineError;
use crate::query::{QuerySnapshot, tail_tests};

async fn read(table: &WriteTable, request: QueryRequest) -> Vec<RecordBatch> {
    let mut cursor = table.query(request).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        batches.push(batch);
    }
    batches
}

async fn put(table: &WriteTable, records: Put) {
    let result = table.put(records).await.unwrap();
    table.await_queryable(result.revision()).await.unwrap();
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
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
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a1_tail_sql_matches_last_put_model() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"tail_model","columns":{"id":{"type":"int64"},"score":{"type":"int64"}},"keys":{"pk":["id"],"by_score":["score"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-model".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let mut model = BTreeMap::new();
    // Several revisions, with duplicate keys inside and across Put calls.
    for (revision, keys) in [vec![5, 1, 5, 9, 11], vec![1, 7, 9], vec![2, 5, 9]]
        .into_iter()
        .enumerate()
    {
        let scores: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(row, _)| (revision * 100 + row) as i64)
            .collect();
        for (&key, &score) in keys.iter().zip(&scores) {
            model.insert(key, score);
        }
        let count = keys.len();
        let records = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Int64Array::from(scores)),
                Arc::new(StringArray::from(vec![None::<&str>; count])),
            ],
        )
        .unwrap();
        put(
            &table,
            Put {
                records,
                timeout: None,
            },
        )
        .await;
    }
    let expected: Vec<_> = model.iter().map(|(&key, &score)| (key, score)).collect();
    for threads in [1, 2] {
        let output = read(
            &table,
            QueryRequest {
                threads: NonZeroUsize::new(threads),
                ..indexed("SELECT * FROM tail_model ORDER BY id")
            },
        )
        .await;
        let actual: Vec<_> = output
            .iter()
            .flat_map(|batch| {
                assert_eq!(batch.num_columns(), 3);
                assert_eq!(batch.column(2).null_count(), batch.num_rows());
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let scores = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| (keys.value(row), scores.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(actual, expected);
    }
    assert_eq!(
        ids(&read(&table, indexed("SELECT count(*) FROM tail_model")).await),
        vec![model.len() as i64]
    );
    let expected: Vec<_> = model
        .iter()
        .filter(|(_, score)| **score >= 100)
        .map(|(&key, _)| key)
        .take(2)
        .collect();
    assert_eq!(
        ids(&read(
            &table,
            indexed("SELECT id FROM tail_model WHERE score >= 100 ORDER BY id LIMIT 2")
        )
        .await),
        expected
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a2_tail_groups_skip_overwritten_pages_and_empty_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "tail_groups").await;
    let mut model = BTreeMap::new();
    assert!(
        read(&table, indexed("SELECT * FROM tail_groups"))
            .await
            .is_empty()
    );
    let keys = vec![1, 2, 3];
    for revision in 0..3 {
        for &key in &keys {
            model.insert(key, revision);
        }
        put(&table, batch(keys.clone())).await;
    }
    put(&table, batch(vec![4])).await;
    model.insert(4, 3);
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    assert_eq!(snapshot.view().roots().live().len(), 2);
    let plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    let display = physical_plan::displayable(plan.as_ref())
        .one_line()
        .to_string();
    assert!(display.contains("tasks=1"), "{display}");
    drop(plan);
    assert_eq!(
        ids(&read(&table, indexed("SELECT id FROM tail_groups ORDER BY id")).await),
        model.keys().copied().collect::<Vec<_>>()
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a3_tail_timezone_and_struct_schema_and_dictionary_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let spec: TableSpec=serde_json::from_value(serde_json::json!({"name":"tail_types","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"nested","fields":{"at":{"type":"timestamp_us_utc"},"label":{"type":"utf8"}}}})).unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-types".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let mut model = BTreeMap::new();
    for (key, time, label) in [(1, 123, "old"), (2, 456, "second"), (1, 789, "new")] {
        let dictionary: DictionaryArray<Int8Type> = [label].into_iter().collect();
        let rejected = table.put(nested(key, time, Arc::new(dictionary))).await;
        assert!(
            matches!(
                rejected,
                Err(EngineError::Unsupported {
                    operation: "analytics physical row type"
                })
            ),
            "{rejected:?}"
        );
        put(
            &table,
            nested(key, time, Arc::new(StringArray::from(vec![label]))),
        )
        .await;
        model.insert(key, (time, label));
    }
    let expected_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "value",
            DataType::Struct(
                vec![
                    Field::new(
                        "at",
                        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        false,
                    ),
                    Field::new("label", DataType::Utf8, false),
                ]
                .into(),
            ),
            false,
        ),
    ]));
    let output = read(&table, indexed("SELECT * FROM tail_types ORDER BY id")).await;
    let mut actual = BTreeMap::new();
    for batch in output {
        assert_eq!(batch.schema(), expected_schema);
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let value = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let times = value
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let labels = value
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            actual.insert(
                keys.value(row),
                (times.value(row), labels.value(row).to_owned()),
            );
        }
    }
    assert_eq!(
        actual,
        model
            .into_iter()
            .map(|(key, (time, label))| (key, (time, label.to_owned())))
            .collect()
    );
    db.close().await.unwrap();
}

/// Canonical child order and timezone match the declaration.
fn nested(key: i64, time: i64, label: ArrayRef) -> Put {
    let at = TimestampMicrosecondArray::from(vec![time]).with_timezone("UTC");
    let value = StructArray::new(
        vec![
            Field::new("at", at.data_type().clone(), false),
            Field::new("label", label.data_type().clone(), false),
        ]
        .into(),
        vec![Arc::new(at), label],
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", value.data_type().clone(), false),
    ]));
    Put {
        records: RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![key])), Arc::new(value)],
        )
        .unwrap(),
        timeout: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a4_tail_corruption_is_sticky_error_and_cancellation_stops_between_pages() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "tail_bad").await;
    put(&table, batch(vec![1])).await;
    put(&table, batch(vec![2])).await;
    for missing in [true, false] {
        let mut view = table.read_view().unwrap().as_ref().clone();
        let revisions: Vec<_> = view.tail.root.keys().copied().collect();
        if missing {
            view.tail.root.remove(&revisions[0]);
        } else {
            let other = view.tail.root[&revisions[1]].clone();
            view.tail.root.insert(revisions[0], other);
        }
        let view = Arc::new(view);
        let mut cursor = table
            .inner
            .service
            .queries
            .query(
                table.inner.definition.clone(),
                Arc::default(),
                indexed("SELECT * FROM tail_bad"),
                table.inner.drop_started.subscribe(),
                move |_| Ok(QuerySnapshot::new(view.clone(), None)),
            )
            .await
            .unwrap();
        for _ in 0..2 {
            assert!(matches!(
                cursor.next().await,
                Err(EngineError::Corruption { .. })
            ));
        }
    }
    tail_tests::cancellation_between_pages(
        &table.inner.service.queries,
        table.capture(Visibility::Indexed).unwrap(),
    )
    .await;
    db.close().await.unwrap();
}
