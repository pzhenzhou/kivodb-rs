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
use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Visibility, Writer};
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
    table.await_indexed(result.commit_point()).await.unwrap();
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
    for (csn, keys) in [vec![5, 1, 5, 9, 11], vec![1, 7, 9], vec![2, 5, 9]]
        .into_iter()
        .enumerate()
    {
        let scores: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(row, _)| (csn * 100 + row) as i64)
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
    for csn in 0..3 {
        for &key in &keys {
            model.insert(key, csn);
        }
        put(&table, batch(keys.clone())).await;
    }
    put(&table, batch(vec![4])).await;
    model.insert(4, 3);
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    assert_eq!(snapshot.view().roots().live_pages().len(), 2);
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
    assert!(display.contains("lazy ranges, partitions=1"), "{display}");
    let before = table.read_sample().scan_tail_tasks;
    drop(plan);
    assert_eq!(
        ids(&read(&table, indexed("SELECT id FROM tail_groups ORDER BY id")).await),
        model.keys().copied().collect::<Vec<_>>()
    );
    assert_eq!(table.read_sample().scan_tail_tasks - before, 1);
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
        if missing {
            view.tail.records.clear();
        } else {
            let other = view.tail.records[1].clone();
            view.tail.records[0] = other;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t_tail_pruning_and_two_phase_dynamic_extraction() {
    use arrow_array::{BinaryArray, BooleanArray};
    use arrow_schema::Fields;

    use crate::ddl::parse_create_table;

    const HOUR_US: i64 = 3_600_000_000;
    const EPOCH_US: i64 = 1_735_689_600_000_000;

    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let ddl = r#"CREATE TABLE tail_events (
        event_id BIGINT PRIMARY KEY,
        "timestamp" TIMESTAMP NOT NULL,
        is_fault BOOLEAN NOT NULL,
        value DYNAMIC NULL,
        KEY by_time ("timestamp")
    ) WITH (model = 'hybrid') CLUSTER BY ("timestamp", event_id)"#;
    let spec = parse_create_table(ddl).unwrap().spec;
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-tail-events".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();

    // Insert 20 small uncheckpointed Tail batches (200 rows across hours 0..20).
    // 10% have is_fault=true, 10% have ab_group='exp-a', some have null/missing fields.
    let variant_fields: Fields = ["metadata", "value"]
        .into_iter()
        .map(|name| Field::new(name, DataType::Binary, false))
        .collect();
    let variant_field = Field::new("value", DataType::Struct(variant_fields.clone()), true)
        .with_metadata([
            ("ARROW:extension:name", "arrow.parquet.variant"),
            ("ARROW:extension:metadata", ""),
            ("kivodb.variant_encoding", "parquet.variant/1"),
        ]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("is_fault", DataType::Boolean, false),
        variant_field,
    ]));

    for hour in 0..20_i64 {
        let mut ids_vec = Vec::with_capacity(10);
        let mut ts_vec = Vec::with_capacity(10);
        let mut fault_vec = Vec::with_capacity(10);
        let mut jsons: Vec<Option<String>> = Vec::with_capacity(10);
        for offset in 0..10_i64 {
            let id = hour * 10 + offset;
            ids_vec.push(id);
            ts_vec.push(EPOCH_US + hour * HOUR_US + offset * 1_000);
            fault_vec.push(offset == 0);
            if offset == 9 {
                // SQL NULL Dynamic value.
                jsons.push(None);
            } else if offset == 8 {
                // Explicit JSON null and non-integer battery for strict variant_get check.
                jsons.push(Some(
                    r#"{"ab_group":null,"os_ver":"ios","battery":"bad"}"#.into(),
                ));
            } else if offset == 0 {
                jsons.push(Some(format!(
                    r#"{{"ab_group":"exp-a","os_ver":"ios-{hour}","app_ver":"4.1.0","battery":{},"lat_ms":12.5}}"#,
                    50 + hour
                )));
            } else {
                jsons.push(Some(format!(
                    r#"{{"ab_group":"exp-b","os_ver":"and-{hour}","app_ver":"4.2.0","battery":{},"lat_ms":20.0}}"#,
                    60 + offset
                )));
            }
        }
        let json_arr = StringArray::from(jsons);
        let encoded =
            parquet_variant_compute::json_to_variant(&(Arc::new(json_arr) as ArrayRef)).unwrap();
        let children: Vec<ArrayRef> = [encoded.metadata_column(), encoded.value_column()]
            .into_iter()
            .map(|child| {
                let cast = arrow_cast::cast(child, &DataType::Binary).unwrap();
                let binary = cast.as_any().downcast_ref::<BinaryArray>().unwrap();
                Arc::new(BinaryArray::new(
                    binary.offsets().clone(),
                    binary.values().clone(),
                    None,
                )) as ArrayRef
            })
            .collect();
        let value_col: ArrayRef = Arc::new(StructArray::new(
            variant_fields.clone(),
            children,
            encoded.nulls().cloned(),
        ));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids_vec)),
                Arc::new(TimestampMicrosecondArray::from(ts_vec).with_timezone("UTC")),
                Arc::new(BooleanArray::from(fault_vec)),
                value_col,
            ],
        )
        .unwrap();
        put(
            &table,
            Put {
                records: batch,
                timeout: None,
            },
        )
        .await;
    }

    let identity = table.identity().clone();

    // 1. Cold window outside [0..20h): all 20 Tail pages pruned, 0 Variant extractions.
    crate::query::reset_tail_counters(&identity);
    let cold = read(
        &table,
        indexed(
            "SELECT count(*), avg(try_variant_get(value, '$.lat_ms', 'DOUBLE')) \
             FROM tail_events \
             WHERE \"timestamp\" >= TIMESTAMP '2025-01-02 01:00:00' \
               AND \"timestamp\" < TIMESTAMP '2025-01-02 02:00:00'",
        ),
    )
    .await;
    assert_eq!(ids(&cold), vec![0]);
    let (pruned, calls, rows) = crate::query::tail_counters(&identity);
    assert_eq!(pruned, 20, "cold window must prune all 20 Tail pages");
    assert_eq!(calls, 0);
    assert_eq!(rows, 0);

    // 2. Selective real-column filter (is_fault matches 20/200 rows):
    //    extract_from_unshredded must run on only the 20 surviving rows.
    crate::query::reset_tail_counters(&identity);
    let fault = read(
        &table,
        indexed(
            "SELECT count(*), avg(try_variant_get(value, '$.lat_ms', 'DOUBLE')) \
             FROM tail_events \
             WHERE \"timestamp\" >= TIMESTAMP '2025-01-01 00:00:00' \
               AND \"timestamp\" < TIMESTAMP '2025-01-02 00:00:00' \
               AND is_fault",
        ),
    )
    .await;
    assert_eq!(ids(&fault), vec![20]);
    let (_, calls, rows) = crate::query::tail_counters(&identity);
    assert_eq!(calls, 1, "coalesced Tail chunk should extract in 1 call");
    assert_eq!(
        rows, 20,
        "only the 20 is_fault=true rows should decode Variant"
    );

    // 3. Hot-window two-phase dynamic filter (experiment-version pattern):
    //    Stage 2 extracts $.ab_group (200 rows), filters to 20 rows, then Stage 3
    //    extracts $.os_ver, $.app_ver, $.battery on only those 20 rows (200 + 3*20 = 260, not 800).
    crate::query::reset_tail_counters(&identity);
    let exp = read(
        &table,
        indexed(
            "SELECT count(*), avg(try_variant_get(value, '$.battery', 'BIGINT')), \
                    min(try_variant_get(value, '$.os_ver', 'VARCHAR')), \
                    max(try_variant_get(value, '$.app_ver', 'VARCHAR')) \
             FROM tail_events \
             WHERE \"timestamp\" >= TIMESTAMP '2025-01-01 00:00:00' \
               AND \"timestamp\" < TIMESTAMP '2025-01-02 00:00:00' \
               AND try_variant_get(value, '$.ab_group', 'VARCHAR') = 'exp-a'",
        ),
    )
    .await;
    assert_eq!(ids(&exp), vec![20]);
    let (_, calls, rows) = crate::query::tail_counters(&identity);
    assert_eq!(calls, 4);
    assert_eq!(
        rows, 260,
        "two-phase extraction must decode filter path (200) + 3 output paths on 20 survivors (60)"
    );

    // 4. Strict variant_get must still surface type cast errors (no unsafe pushdown).
    let mut strict_cursor = table
        .query(indexed(
            "SELECT count(*) FROM tail_events WHERE variant_get(value, '$.battery', 'BIGINT') > 0",
        ))
        .await
        .unwrap();
    let mut saw_error = false;
    while let Some(item) = strict_cursor.next().await.transpose() {
        if item.is_err() {
            saw_error = true;
            break;
        }
    }
    assert!(saw_error, "strict variant_get error must be preserved");

    // 5. Partial-live pages (updates + deletes) preserve 3-state Dynamic semantics
    //    (SQL NULL, explicit JSON null, missing path) across per-page slice extraction.
    let before_sample = table.read_sample();
    let update_json = StringArray::from(vec![Some(
        r#"{"ab_group":"exp-a","os_ver":"ios-updated","app_ver":"4.9.0","battery":99}"#,
    )]);
    let update_encoded =
        parquet_variant_compute::json_to_variant(&(Arc::new(update_json) as ArrayRef)).unwrap();
    let update_children: Vec<ArrayRef> = [
        update_encoded.metadata_column(),
        update_encoded.value_column(),
    ]
    .into_iter()
    .map(|child| {
        let cast = arrow_cast::cast(child, &DataType::Binary).unwrap();
        let binary = cast.as_any().downcast_ref::<BinaryArray>().unwrap();
        Arc::new(BinaryArray::new(
            binary.offsets().clone(),
            binary.values().clone(),
            None,
        )) as ArrayRef
    })
    .collect();
    let update_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![0_i64])),
            Arc::new(TimestampMicrosecondArray::from(vec![EPOCH_US]).with_timezone("UTC")),
            Arc::new(BooleanArray::from(vec![true])),
            Arc::new(StructArray::new(
                variant_fields.clone(),
                update_children,
                update_encoded.nulls().cloned(),
            )) as ArrayRef,
        ],
    )
    .unwrap();
    put(
        &table,
        Put {
            records: update_batch,
            timeout: None,
        },
    )
    .await;
    let del_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "event_id",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![10_i64]))],
    )
    .unwrap();
    let del_commit = table
        .delete(crate::api::Delete {
            keys: del_batch,
            timeout: None,
        })
        .await
        .unwrap();
    table
        .await_indexed(del_commit.commit_point())
        .await
        .unwrap();

    // 19 exp-a rows remain (id=10 deleted); 18 have $.lat_ms (id=0 updated without $.lat_ms).
    let partial = read(
        &table,
        indexed(
            "SELECT count(*), count(try_variant_get(value, '$.lat_ms', 'DOUBLE')), \
                    count(try_variant_get(value, '$.ab_group', 'VARCHAR')) \
             FROM tail_events \
             WHERE \"timestamp\" >= TIMESTAMP '2025-01-01 00:00:00' \
               AND \"timestamp\" < TIMESTAMP '2025-01-02 00:00:00' \
               AND is_fault",
        ),
    )
    .await;
    assert_eq!(partial.len(), 1);
    assert_eq!(
        partial[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        19
    );
    assert_eq!(
        partial[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        18
    );
    assert_eq!(
        partial[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        19
    );

    // Non-fault rows contain SQL NULL (offset 9) and explicit JSON null (offset 8) in $.ab_group.
    let null_check = read(
        &table,
        indexed(
            "SELECT count(*), count(try_variant_get(value, '$.ab_group', 'VARCHAR')) \
             FROM tail_events \
             WHERE \"timestamp\" >= TIMESTAMP '2025-01-01 00:00:00' \
               AND \"timestamp\" < TIMESTAMP '2025-01-02 00:00:00' \
               AND NOT is_fault",
        ),
    )
    .await;
    // 180 non-fault rows total (9 per hour * 20 hours); 40 have SQL NULL or JSON null ab_group -> 140 non-null.
    assert_eq!(
        null_check[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        180
    );
    assert_eq!(
        null_check[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        140
    );
    let after_sample = table.read_sample();
    assert!(after_sample.tail_chunks > before_sample.tail_chunks);
    assert!(after_sample.tail_stage1_survivor_rows > before_sample.tail_stage1_survivor_rows);
    assert!(after_sample.tail_dynamic_extract_rows > before_sample.tail_dynamic_extract_rows);

    db.close().await.unwrap();
}

fn encode_variant(jsons: Vec<Option<String>>) -> ArrayRef {
    use arrow_array::BinaryArray;
    let field = crate::storage::variant_field("value", true);
    let DataType::Struct(variant_fields) = field.data_type() else {
        unreachable!()
    };
    let json_arr = StringArray::from(jsons);
    let encoded =
        parquet_variant_compute::json_to_variant(&(Arc::new(json_arr) as ArrayRef)).unwrap();
    let children: Vec<ArrayRef> = [encoded.metadata_column(), encoded.value_column()]
        .into_iter()
        .map(|child| {
            let cast = arrow_cast::cast(child, &DataType::Binary).unwrap();
            let binary = cast.as_any().downcast_ref::<BinaryArray>().unwrap();
            Arc::new(BinaryArray::new(
                binary.offsets().clone(),
                binary.values().clone(),
                None,
            )) as ArrayRef
        })
        .collect();
    Arc::new(StructArray::new(
        variant_fields.clone(),
        children,
        encoded.nulls().cloned(),
    )) as ArrayRef
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_tail_virtual_paths_overlay_only_replacements() {
    use serde_json::json;

    use crate::api::{Delete, Update};
    use crate::storage;

    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "paths").await;
    let records = |ids: Vec<i64>, docs: Vec<Option<serde_json::Value>>| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                storage::variant_field("value", true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                encode_variant(
                    docs.into_iter()
                        .map(|doc| doc.map(|v| v.to_string()))
                        .collect(),
                ),
            ],
        )
        .unwrap()
    };
    for i in 0..64 {
        let keys = (i * 4..i * 4 + 4).collect::<Vec<_>>();
        let docs = keys
            .iter()
            .map(|id| Some(json!({"a":id,"b":"old","c":1})))
            .collect();
        put(&table, Put::new(records(keys, docs))).await;
    }
    let sql = "SELECT id, try_variant_get(value,'$.a','BIGINT') AS a,
        try_variant_get(value,'$.b','VARCHAR') AS b, try_variant_get(value,'$.c','BIGINT') AS c
        FROM paths WHERE id <> 5 ORDER BY id";
    let before = table.read_sample();
    read(&table, indexed(sql)).await;
    assert_eq!(
        table.read_sample().tail_dynamic_extract_rows - before.tail_dynamic_extract_rows,
        3 * 256
    );

    // 5 and 6 share a revision. Only 6 survives the predicate.
    for patch in [
        records(
            vec![5, 6],
            vec![
                Some(json!({"a":55})),
                Some(json!({"a":66,"b":"intermediate"})),
            ],
        ),
        records(vec![6], vec![Some(json!({"a":600,"c":9}))]),
    ] {
        let token = table.update(Update::new(patch)).await.unwrap();
        table.await_indexed(token.commit_point()).await.unwrap();
    }
    let keys = records(vec![4], vec![None]).project(&[0]).unwrap();
    let token = table.delete(Delete::new(keys)).await.unwrap();
    table.await_indexed(token.commit_point()).await.unwrap();
    let reference = read(
        &table,
        indexed(&sql.replace("try_variant_get", "variant_get")),
    )
    .await;
    let actual = read(&table, indexed(sql)).await;
    assert_eq!(actual, reference);
    assert_eq!(
        ids(&actual),
        (0..256).filter(|i| ![4, 5].contains(i)).collect::<Vec<_>>()
    );
    assert_eq!(
        actual[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(4),
        600
    );
    assert!(actual[0].column(2).is_null(4));
    assert_eq!(
        actual[0]
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(4),
        9
    );

    // The 254 survivors request 762 path values. Only row 6 needs extraction.
    let before = table.read_sample();
    assert_eq!(read(&table, QueryRequest::new(sql)).await, reference);
    let after = table.read_sample();
    assert_eq!(
        after.tail_dynamic_extract_rows - before.tail_dynamic_extract_rows,
        3
    );

    // A different span has a member edit only. Both sibling paths
    // must keep using their clean sealed values.
    let token = table
        .update_paths(crate::api::UpdatePaths {
            keys: records(vec![10], vec![None]).project(&[0]).unwrap(),
            field: "value".into(),
            edits: vec![crate::api::PathEdit::SetPath {
                path: vec!["a".into()],
                values: Arc::new(Int64Array::from(vec![777])),
            }],
            timeout: None,
        })
        .await
        .unwrap();
    table.await_indexed(token.commit_point()).await.unwrap();
    let reference = read(
        &table,
        indexed(&sql.replace("try_variant_get", "variant_get")),
    )
    .await;
    let before = table.read_sample();
    assert_eq!(read(&table, indexed(sql)).await, reference);
    assert_eq!(
        table.read_sample().tail_dynamic_extract_rows - before.tail_dynamic_extract_rows,
        4
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_tail_block_caches_virtual_dynamic_columns_and_respects_updates_deletes() {
    use arrow_array::BooleanArray;

    use crate::ddl::parse_create_table;

    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let ddl = r#"CREATE TABLE sealed_events (
        event_id BIGINT PRIMARY KEY,
        "timestamp" TIMESTAMP NOT NULL,
        is_fault BOOLEAN NOT NULL,
        value DYNAMIC NULL,
        KEY by_time ("timestamp")
    ) WITH (model = 'hybrid') CLUSTER BY ("timestamp", event_id)"#;
    let spec = parse_create_table(ddl).unwrap().spec;
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-sealed-events".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("is_fault", DataType::Boolean, false),
        crate::storage::variant_field("value", true),
    ]));

    let base_us: i64 = 1_735_689_600_000_000;
    // Insert 140 microbatches of 10 rows each: revisions 1..=128 form 2 sealed 64-revision
    // blocks (1,280 rows), while revisions 129..=140 remain unsealed (120 rows).
    for batch_idx in 0..140_i64 {
        if batch_idx == 32 {
            table
                .await_indexed(table.watermarks().unwrap().committed())
                .await
                .unwrap();
            table.request_checkpoint().unwrap().wait().await.unwrap();
        }
        let mut event_ids = Vec::with_capacity(10);
        let mut timestamps = Vec::with_capacity(10);
        let mut faults = Vec::with_capacity(10);
        let mut jsons = Vec::with_capacity(10);
        for offset in 0..10_i64 {
            let id = batch_idx * 10 + offset;
            event_ids.push(id);
            timestamps.push(base_us + batch_idx * 1_000_000 + offset);
            faults.push(offset % 2 == 0);
            jsons.push(Some(format!(
                r#"{{"lat_ms":{},"tag":"t{}"}}"#,
                id + 1,
                id % 4
            )));
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(event_ids)),
                Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone("UTC")),
                Arc::new(BooleanArray::from(faults)),
                encode_variant(jsons),
            ],
        )
        .unwrap();
        table
            .put(Put {
                records: batch,
                timeout: None,
            })
            .await
            .unwrap();
    }

    // Mutate rows inside sealed block 0 (event_id 5 updated to lat_ms=10000, event_id 7 deleted)
    // to verify snapshot live bitmaps apply accurately on top of cached sealed blocks.
    let update_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![5_i64])),
            Arc::new(TimestampMicrosecondArray::from(vec![base_us]).with_timezone("UTC")),
            Arc::new(BooleanArray::from(vec![true])),
            encode_variant(vec![Some(r#"{"lat_ms":10000,"tag":"upd"}"#.into())]),
        ],
    )
    .unwrap();
    table
        .put(Put {
            records: update_batch,
            timeout: None,
        })
        .await
        .unwrap();
    let delete_keys = RecordBatch::try_new(
        Arc::new(Schema::new(vec![schema.field(0).clone()])),
        vec![Arc::new(Int64Array::from(vec![7_i64]))],
    )
    .unwrap();
    let delete_token = table
        .delete(crate::api::Delete {
            keys: delete_keys,
            timeout: None,
        })
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(delete_token).await.unwrap();

    let sql = "SELECT count(*), sum(try_variant_get(value, '$.lat_ms', 'BIGINT')) \
               FROM sealed_events";
    // Original sum(1..=1400) = 1400 * 1401 / 2 = 980_700.
    // event_id=5 changed from 6 -> 10_000 (+9_994); event_id=7 (lat_ms=8) deleted (-8).
    let expected_count = 1_399_i64;
    let expected_sum = 980_700_i64 + 9_994 - 8;

    let identity = table.identity().clone();
    // Query 1 populates both sealed 64-revision blocks and caches $.lat_ms.
    crate::query::reset_tail_counters(&identity);
    let first = read(&table, indexed(sql)).await;
    assert_eq!(
        first[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_count
    );
    assert_eq!(
        first[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_sum
    );
    let (_, _, first_rows) = crate::query::tail_counters(&identity);
    assert!(
        first_rows >= 1_280,
        "first query must populate sealed blocks: {first_rows}"
    );

    // Query 2 (Indexed) and Query 3 (RealTime) must reuse cached sealed blocks with 0 sealed extracts.
    crate::query::reset_tail_counters(&identity);
    let second = read(&table, indexed(sql)).await;
    assert_eq!(
        second[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_count
    );
    assert_eq!(
        second[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_sum
    );
    let (_, _, second_rows) = crate::query::tail_counters(&identity);
    assert!(
        second_rows <= 150,
        "second query must reuse sealed virtual cache (only unsealed tip <= 150 rows), got {second_rows}"
    );

    crate::query::reset_tail_counters(&identity);
    let realtime = read(&table, QueryRequest::new(sql)).await;
    assert_eq!(
        realtime[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_count
    );
    assert_eq!(
        realtime[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_sum
    );
    let (_, _, realtime_rows) = crate::query::tail_counters(&identity);
    assert!(
        realtime_rows <= 150,
        "realtime query must reuse sealed virtual cache, got {realtime_rows}"
    );

    // Publishing T=32 splits the first sealed block. The second block
    // stays cached. Only the 320 surviving rows of block zero and the tip
    // need extraction. Both visibility modes must keep the same aggregate.
    let installed = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(installed.csn, 32);
    assert_eq!(table.read_view().unwrap().indexed_csn(), 142);
    for request in [indexed(sql), QueryRequest::new(sql)] {
        crate::query::reset_tail_counters(&identity);
        assert_eq!(read(&table, request).await, first);
        let (_, _, rows) = crate::query::tail_counters(&identity);
        assert!((320..=470).contains(&rows), "extracted {rows} rows");
    }

    db.close().await.unwrap();
}
