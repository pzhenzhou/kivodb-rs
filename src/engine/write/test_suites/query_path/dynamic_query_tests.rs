//! Dynamic SQL against an independent per-row Variant model.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use parquet_variant::{Variant, VariantPath};
use parquet_variant_compute as variant_compute;
use serde_json::{Value, json};

use super::drain;
use crate::api::{IndexTracker, Put, QueryRequest, Reader, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::common::config::DynamicLimits;
use crate::domain::error::EngineError;
use crate::storage;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::Memory;
use crate::write::{WriteTable, maintenance_tests, query_tests};

async fn released(db: &Database<Memory>, table: &WriteTable) {
    while !db.queries().unwrap().is_empty()
        || query_tests::readers(table) != 0
        || table.inner.service.queries.memory().reserved() != 0
    {
        tokio::task::yield_now().await;
    }
    assert!(db.queries().unwrap().is_empty());
    assert_eq!(query_tests::readers(table), 0);
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
}

async fn run(table: &WriteTable, sql: &str) -> Result<Vec<RecordBatch>, EngineError> {
    let mut cursor = table.query(QueryRequest::new(sql)).await?;
    drain(&mut cursor).await
}

fn cells(batches: &[RecordBatch], column: usize) -> Vec<ScalarValue> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(move |row| ScalarValue::try_from_array(batch.column(column), row).unwrap())
        })
        .collect()
}

pub(super) fn encoded_json(model: &[Option<Value>]) -> ArrayRef {
    let strings: Vec<_> = model
        .iter()
        .map(|v| v.as_ref().map(Value::to_string))
        .collect();
    let input: ArrayRef = Arc::new(StringArray::from(strings));
    let encoded = variant_compute::json_to_variant(&input).unwrap();
    // Construct the storage schema independently of the query normalizer.
    let columns = [encoded.metadata_column(), encoded.value_column()]
        .into_iter()
        .map(|column| {
            let binary = arrow_cast::cast(column, &DataType::Binary).unwrap();
            let binary = binary.as_any().downcast_ref::<BinaryArray>().unwrap();
            Arc::new(BinaryArray::new(
                binary.offsets().clone(),
                binary.values().clone(),
                None,
            )) as ArrayRef
        })
        .collect();
    let field = storage::variant_field("value", true);
    let DataType::Struct(fields) = field.data_type() else {
        unreachable!()
    };
    Arc::new(StructArray::new(
        fields.clone(),
        columns,
        encoded.nulls().cloned(),
    ))
}

fn variant_at(array: &ArrayRef, row: usize) -> Variant<'_, '_> {
    let array = array.as_any().downcast_ref::<StructArray>().unwrap();
    let metadata = array
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let values = array
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    Variant::try_new(metadata.value(row), values.value(row)).unwrap()
}

async fn put(
    table: &WriteTable,
    ids: Vec<i64>,
    values: ArrayRef,
) -> crate::common::identity::CommitPoint {
    put_result(table, ids, values).await.commit_point()
}

async fn put_result(
    table: &WriteTable,
    ids: Vec<i64>,
    values: ArrayRef,
) -> crate::api::CommitResult {
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![Arc::new(Int64Array::from(ids)), values],
    )
    .unwrap();
    table
        .put(Put {
            records,
            timeout: None,
        })
        .await
        .unwrap()
}

pub(super) async fn checkpoint(table: &WriteTable) {
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t19_states_match_on_base_tail_and_increment() {
    let model = vec![
        None,
        Some(json!({})),
        Some(json!({"a":{"b.c":[null]}})),
        Some(json!({"a":{"b.c":[{"x":1}]}})),
        Some(json!({"a":{"b.c":[[1,2]]}})),
        Some(json!({"a":{"b.c":[7]}})),
        Some(json!({"a":{"b.c":["oops"]}})),
    ];
    let input = encoded_json(&model);
    let path = VariantPath::try_from("a['b.c'][0]").unwrap();
    for source in ["tail", "base", "increment"] {
        let dir = tempfile::tempdir().unwrap();
        let db = query_tests::database(&dir).await;
        let table = maintenance_tests::create(&db, "states").await;
        if source == "increment" {
            table.inner.publication.lock().unwrap().index.pause = Some("Dynamic fixture".into());
        }
        let token = put(&table, (0..model.len() as i64).collect(), input.clone()).await;
        if source != "increment" {
            table.await_indexed(token.clone()).await.unwrap();
        }
        if source == "base" {
            checkpoint(&table).await;
        }
        let view = table.read_view().unwrap();
        match source {
            "base" => {
                assert_eq!(view.checkpoint_csn(), token.csn);
                assert_eq!(view.tail().records().count(), 0);
            }
            "tail" => {
                assert_eq!(view.checkpoint_csn(), 0);
                assert_eq!(view.tail().records().count(), 1);
            }
            _ => {
                assert!(table.watermarks().unwrap().indexed().csn < token.csn);
            }
        }
        drop(view);
        for (row, expected_json) in model.iter().enumerate() {
            let value = (!input.is_null(row)).then(|| variant_at(&input, row));
            let expected = if input.is_null(row) {
                None
            } else {
                value.as_ref().unwrap().get_path(&path)
            };
            let sql_path = "$.a[''b.c''][0]";
            let batches = run(
                &table,
                &format!("SELECT variant_get(value, '{sql_path}') FROM states WHERE id = {row}"),
            )
            .await
            .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            let actual = batches[0].column(0);
            assert_eq!(actual.is_null(0), expected.is_none(), "{source} row={row}");
            if let Some(expected) = expected.as_ref() {
                assert_eq!(&variant_at(actual, 0), expected);
            }
            let number = expected.as_ref().and_then(Variant::as_int64);
            let invalid = expected
                .as_ref()
                .is_some_and(|v| !matches!(v, Variant::Null) && number.is_none());
            let strict = run(
                &table,
                &format!(
                    "SELECT variant_get(value, '{sql_path}', 'BIGINT') FROM states WHERE id = {row}"
                ),
            )
            .await;
            if invalid {
                assert!(
                    matches!(strict, Err(EngineError::InvalidInput { .. })),
                    "T19 strict cast must fail: {source} row={row} {strict:?}"
                );
            } else {
                assert_eq!(cells(&strict.unwrap(), 0), vec![ScalarValue::Int64(number)]);
            }
            // Escaped result buffers retain their query-memory lease. Release
            // the validated result before asserting that all memory is free.
            drop(batches);
            released(&db, &table).await;
            let tolerant = run(&table, &format!("SELECT try_variant_get(value, '{sql_path}', 'BIGINT') FROM states WHERE id = {row}")).await;
            assert!(
                tolerant.is_ok(),
                "T19 try cast must return NULL: {source} row={row} {tolerant:?}"
            );
            assert_eq!(
                cells(&tolerant.unwrap(), 0),
                vec![ScalarValue::Int64(number)]
            );
            let json = run(
                &table,
                &format!("SELECT variant_to_json(value) FROM states WHERE id = {row}"),
            )
            .await
            .unwrap();
            let actual = cells(&json, 0);
            match (expected_json, &actual[0]) {
                (None, ScalarValue::Utf8(None)) => (),
                (Some(expected), ScalarValue::Utf8(Some(text))) => {
                    assert_eq!(&serde_json::from_str::<Value>(text).unwrap(), expected)
                }
                other => panic!("JSON state mismatch: {other:?}"),
            }
        }
        released(&db, &table).await;
        eprintln!(
            "T19 source={source} states={} readers=0 memory=0 registry=0",
            model.len()
        );
        if source == "increment" {
            table.inner.publication.lock().unwrap().index.pause = None;
            table.inner.service.index_lane.request(&table.inner);
            table.await_indexed(token).await.unwrap();
        }
        db.close().await.unwrap();
    }
}

fn scalar_inputs() -> Vec<ArrayRef> {
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![true, false])),
        Arc::new(Int8Array::from(vec![7, -8])),
        Arc::new(Int16Array::from(vec![320, -320])),
        Arc::new(Int32Array::from(vec![70000, -70000])),
        Arc::new(Int64Array::from(vec![5_000_000_000, i64::MIN])),
        Arc::new(Float32Array::from(vec![1.5, -1.5])),
        Arc::new(Float64Array::from(vec![2.5, -2.5])),
        Arc::new(StringArray::from(vec![
            "42",
            "a long string that exceeds the Variant short string representation by containing more than sixty-three bytes",
        ])),
        Arc::new(BinaryArray::from_vec(vec![b"42", b"\0\xff"])),
    ];
    for precision in [9, 18, 38] {
        arrays.push(Arc::new(
            Decimal128Array::from(vec![125, -125])
                .with_precision_and_scale(precision, 2)
                .unwrap(),
        ));
    }
    arrays.extend([
        Arc::new(TimestampMicrosecondArray::from(vec![1_234_567, -1_234_567]).with_timezone("UTC"))
            as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(vec![1_234_567, -1_234_567])),
        Arc::new(TimestampNanosecondArray::from(vec![1_234_567, -1_234_567]).with_timezone("UTC")),
        Arc::new(TimestampNanosecondArray::from(vec![1_234_567, -1_234_567])),
    ]);
    arrays
}

// Compute expected numbers from decoded values,
// without the upstream conversion methods that the query kernel also uses.
fn cast_model(value: &Variant<'_, '_>, target: &str) -> Option<ScalarValue> {
    let integral = match value {
        Variant::BooleanTrue => Some(1_i128),
        Variant::BooleanFalse => Some(0),
        Variant::Int8(v) => Some(i128::from(*v)),
        Variant::Int16(v) => Some(i128::from(*v)),
        Variant::Int32(v) => Some(i128::from(*v)),
        Variant::Int64(v) => Some(i128::from(*v)),
        // The fixture floats are finite and within i128. The integer cast truncates toward zero.
        Variant::Float(v) => Some(v.trunc() as i128),
        Variant::Double(v) => Some(v.trunc() as i128),
        Variant::Decimal4(v) => Some(i128::from(v.integer()) / 10_i128.pow(u32::from(v.scale()))),
        Variant::Decimal8(v) => Some(i128::from(v.integer()) / 10_i128.pow(u32::from(v.scale()))),
        Variant::Decimal16(v) => Some(v.integer() / 10_i128.pow(u32::from(v.scale()))),
        _ => None,
    };
    let real = match value {
        Variant::Float(v) => Some(f64::from(*v)),
        Variant::Double(v) => Some(*v),
        Variant::Decimal4(v) => Some(f64::from(v.integer()) / 10_f64.powi(i32::from(v.scale()))),
        Variant::Decimal8(v) => Some(v.integer() as f64 / 10_f64.powi(i32::from(v.scale()))),
        Variant::Decimal16(v) => Some(v.integer() as f64 / 10_f64.powi(i32::from(v.scale()))),
        _ => integral.map(|v| v as f64),
    };
    match target {
        "BOOLEAN" => match value {
            Variant::Decimal4(_) | Variant::Decimal8(_) | Variant::Decimal16(_) => None,
            _ => real.map(|v| ScalarValue::Boolean(Some(v != 0.0))),
        },
        "INT" => integral
            .and_then(|v| i32::try_from(v).ok())
            .map(|v| ScalarValue::Int32(Some(v))),
        "BIGINT" => integral
            .and_then(|v| i64::try_from(v).ok())
            .map(|v| ScalarValue::Int64(Some(v))),
        "DOUBLE" => real.map(|v| ScalarValue::Float64(Some(v))),
        "STRING" => value.as_string().map(|v| ScalarValue::Utf8(Some(v.into()))),
        "BINARY" => match value {
            Variant::Binary(v) => Some(ScalarValue::Binary(Some(v.to_vec()))),
            _ => None,
        },
        "TIMESTAMP" => match value {
            Variant::TimestampMicros(v) => Some(ScalarValue::TimestampMicrosecond(
                Some(v.timestamp_micros()),
                Some("UTC".into()),
            )),
            _ => None,
        },
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t20_scalar_conversion_matrix_matches_decoded_model() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "typed").await;
    let targets = [
        ("BOOLEAN", DataType::Boolean),
        ("INT", DataType::Int32),
        ("BIGINT", DataType::Int64),
        ("DOUBLE", DataType::Float64),
        ("STRING", DataType::Utf8),
        ("BINARY", DataType::Binary),
        (
            "TIMESTAMP",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
    ];
    let mut pairs = 0;
    for (index, input) in scalar_inputs().iter().enumerate() {
        let field = Field::new("value", input.data_type().clone(), true);
        let (_, encoded) =
            storage::convert_dynamic(&field, input, &DynamicLimits::default()).unwrap();
        let start = index as i64 * 2;
        let token = put(&table, vec![start, start + 1], encoded.clone()).await;
        table.await_indexed(token).await.unwrap();
        for row in 0..input.len() {
            let value = variant_at(&encoded, row);
            for (target, data_type) in &targets {
                let expected = cast_model(&value, target);
                let id = start + row as i64;
                let try_result = run(
                    &table,
                    &format!(
                        "SELECT try_variant_get(value, '$', '{target}') FROM typed WHERE id = {id}"
                    ),
                )
                .await;
                assert!(
                    try_result.is_ok(),
                    "T20 try cast must return a value or NULL: {value:?} -> {target}: {try_result:?}"
                );
                let try_result = try_result.unwrap();
                assert_eq!(try_result[0].schema().field(0).data_type(), data_type);
                let null = ScalarValue::try_from(data_type).unwrap();
                assert_eq!(
                    cells(&try_result, 0),
                    vec![expected.clone().unwrap_or(null)],
                    "{value:?} -> {target}"
                );
                let strict = run(
                    &table,
                    &format!(
                        "SELECT variant_get(value, '$', '{target}') FROM typed WHERE id = {id}"
                    ),
                )
                .await;
                match expected {
                    Some(value) => assert_eq!(cells(&strict.unwrap(), 0), vec![value]),
                    None => assert!(
                        matches!(strict, Err(EngineError::InvalidInput { .. })),
                        "{value:?} -> {target}: {strict:?}"
                    ),
                }
                released(&db, &table).await;
                pairs += 1;
            }
        }
    }
    eprintln!("T20 pairs={pairs} strict_and_try=true readers=0 memory=0 registry=0");
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t21_filters_aggregates_having_and_time_range_match_model() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let spec: TableSpec = serde_json::from_value(json!({
        "name":"events", "columns":{"id":{"type":"int64"},"ts":{"type":"timestamp_us_utc"},"event_key":{"type":"int64"}},
        "keys":{"pk":["id"],"time":["ts"],"group":["event_key"]}, "primary_key":"pk", "value":{"nullable":true}
    })).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "events".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    let model: Vec<_> = (0..18)
        .map(|id| json!({"time":1000+id,"key":id%3,"keep":id%2==0,"x":id*2}))
        .collect();
    let values = encoded_json(&model.iter().cloned().map(Some).collect::<Vec<_>>());
    let times = TimestampMicrosecondArray::from_iter_values(
        model.iter().map(|v| v["time"].as_i64().unwrap()),
    )
    .with_timezone("UTC");
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", times.data_type().clone(), false),
            Field::new("event_key", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..model.len() as i64)),
            Arc::new(times),
            Arc::new(Int64Array::from_iter_values(
                model.iter().map(|v| v["key"].as_i64().unwrap()),
            )),
            values,
        ],
    )
    .unwrap();
    let token = table
        .put(Put {
            records,
            timeout: None,
        })
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(token).await.unwrap();
    checkpoint(&table).await;
    let selected: Vec<_> = model
        .iter()
        .filter(|v| v["keep"].as_bool().unwrap())
        .map(|v| v["x"].as_i64().unwrap())
        .collect();
    let batches=run(&table,"SELECT sum(variant_get(value, '$.x', 'BIGINT')), avg(variant_get(value, '$.x', 'DOUBLE')), min(variant_get(value, '$.x', 'BIGINT')), max(variant_get(value, '$.x', 'BIGINT')), count(variant_get(value, '$.x')), count(variant_get(value, '$.missing')) FROM events WHERE variant_get(value, '$.keep', 'BOOLEAN')").await.unwrap();
    for (column, expected) in [
        ScalarValue::Int64(Some(selected.iter().sum())),
        ScalarValue::Float64(Some(
            selected.iter().sum::<i64>() as f64 / selected.len() as f64,
        )),
        ScalarValue::Int64(selected.iter().min().copied()),
        ScalarValue::Int64(selected.iter().max().copied()),
        ScalarValue::Int64(Some(selected.len() as i64)),
        ScalarValue::Int64(Some(0)),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(cells(&batches, column), vec![expected]);
    }
    let mut groups: BTreeMap<i64, i64> = BTreeMap::new();
    for value in &model {
        let time = value["time"].as_i64().unwrap();
        if (1004..1016).contains(&time) && value["keep"].as_bool().unwrap() {
            *groups.entry(value["key"].as_i64().unwrap()).or_default() +=
                value["x"].as_i64().unwrap();
        }
    }
    groups.retain(|_, total| *total > 30);
    let batches=run(&table,"SELECT event_key AS k, sum(variant_get(value, '$.x', 'BIGINT')) AS total FROM events WHERE ts >= arrow_cast(1004, 'Timestamp(Microsecond, Some(\"UTC\"))') AND ts < arrow_cast(1016, 'Timestamp(Microsecond, Some(\"UTC\"))') AND variant_get(value, '$.keep', 'BOOLEAN') GROUP BY k HAVING sum(variant_get(value, '$.x', 'BIGINT')) > 30 ORDER BY k").await.unwrap();
    assert_eq!(
        cells(&batches, 0),
        groups
            .keys()
            .map(|v| ScalarValue::Int64(Some(*v)))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        cells(&batches, 1),
        groups
            .values()
            .map(|v| ScalarValue::Int64(Some(*v)))
            .collect::<Vec<_>>()
    );
    released(&db, &table).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t22_whole_values_nested_results_and_json_preserve_logical_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "whole").await;
    let model = vec![
        None,
        Some(Value::Null),
        Some(json!({"nested":{"z":[null,1,"text"],"a":true}})),
        Some(json!([1, 2, 3])),
        Some(json!("hello")),
    ];
    let input = encoded_json(&model);
    let token = put(&table, (0..model.len() as i64).collect(), input.clone()).await;
    table.await_indexed(token).await.unwrap();
    checkpoint(&table).await;
    let batches=run(&table,"SELECT value, variant_get(value, '$'), variant_to_json(value), variant_get(value, '$.nested'), variant_to_json(variant_get(value, '$.nested')) FROM whole ORDER BY id").await.unwrap();
    let mut row = 0;
    for batch in batches {
        for col in [0, 1, 3] {
            assert_eq!(
                batch.schema().field(col).data_type(),
                storage::variant_field("value", true).data_type()
            );
            assert_eq!(
                batch.schema().field(col).metadata(),
                storage::variant_field("value", true).metadata()
            );
        }
        for at in 0..batch.num_rows() {
            for col in [0, 1] {
                assert_eq!(batch.column(col).is_null(at), input.is_null(row));
                if !input.is_null(row) {
                    assert_eq!(variant_at(batch.column(col), at), variant_at(&input, row));
                }
            }
            let json = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            match &model[row] {
                None => assert!(json.is_null(at)),
                Some(expected) => {
                    assert!(!json.is_null(at));
                    assert_eq!(
                        &serde_json::from_str::<Value>(json.value(at)).unwrap(),
                        expected
                    );
                }
            }
            let nested = model[row].as_ref().and_then(|v| v.get("nested"));
            assert_eq!(batch.column(3).is_null(at), nested.is_none());
            let json = batch
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            if let Some(expected) = nested {
                assert_eq!(
                    &serde_json::from_str::<Value>(json.value(at)).unwrap(),
                    expected
                );
            } else {
                assert!(json.is_null(at));
            }
            row += 1;
        }
    }
    assert_eq!(row, model.len());
    released(&db, &table).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shredded_checkpoint_and_restart_match_tail_and_pk() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let config = crate::write::publication_tests::configured(&dir);
    shredded_lifecycle(|_| objects.clone(), config).await;
}

pub(in crate::write) async fn shredded_lifecycle<
    S: crate::storage::analytics::file_write::DataObjects + 'static,
>(
    open_store: impl Fn(&crate::common::config::KivoConfig) -> Arc<S>,
    mut config: crate::common::config::KivoConfig,
) {
    config.analytics_write.shred_max_fields = 6;
    config.analytics_write.shred_min_percent = 1;
    config.analytics_write.shred_max_depth = 3;
    use crate::api::{OperationState, OperationTracker};
    use crate::database::Database;
    config.compaction.enabled = false;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(open_store(&config), config.clone(), "shredding".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(json!({"name":"devices","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-devices".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    async fn compact(table: &WriteTable) {
        table.set_compaction_enabled(true).unwrap();
        let result = table.request_compaction().unwrap().wait().await.unwrap();
        assert!(result.publication.is_some());
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let model = vec![
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(json!({"device":{}})),
        Some(json!({"device":{"id":null}})),
        Some(json!({"device":{"id":7,"os":"ios"}})),
        Some(json!({"device":{"id":"bad"}})),
        Some(json!({"device":{"id":8},"a..*":[4]})),
    ];
    let input = encoded_json(&model);
    let original = put_result(&table, (0..model.len() as i64).collect(), input.clone()).await;
    table.await_indexed(original.commit_point()).await.unwrap();
    async fn verify(table: &WriteTable, input: &ArrayRef) {
        let sql = "SELECT value, try_variant_get(value, '$.device.id', 'BIGINT'), variant_get(value, '$[''a..*''][0]', 'BIGINT') FROM devices ORDER BY id";
        let result = run(table, sql).await.unwrap();
        let mut row = 0;
        for b in result {
            for at in 0..b.num_rows() {
                assert_eq!(b.column(0).is_null(at), input.is_null(row));
                if !input.is_null(row) {
                    assert_eq!(variant_at(b.column(0), at), variant_at(input, row));
                }
                let expected = if input.is_valid(row) {
                    let root = variant_at(input, row);
                    root.get_path(&VariantPath::from_iter(["device".into(), "id".into()]))
                        .and_then(|v| cast_model(&v, "BIGINT"))
                } else {
                    None
                };
                assert_eq!(
                    ScalarValue::try_from_array(b.column(1), at).unwrap(),
                    expected.unwrap_or(ScalarValue::Int64(None))
                );
                assert_eq!(b.column(2).is_valid(at), row == 7);
                row += 1;
            }
        }
        assert_eq!(row, input.len());
        let missing = run(table, "SELECT id FROM devices WHERE id=-1")
            .await
            .unwrap();
        assert_eq!(missing.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        let count = run(table, "SELECT count(*) FROM devices").await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(count[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(input.len() as i64))
        );
        let hit = run(table, "SELECT value FROM devices WHERE id=5")
            .await
            .unwrap();
        assert_eq!(variant_at(hit[0].column(0), 0), variant_at(input, 5));
        assert!(matches!(
            run(
                table,
                "SELECT variant_get(value, '$.device.id','BIGINT') FROM devices WHERE id=6"
            )
            .await,
            Err(EngineError::InvalidInput { .. })
        ));
    }
    verify(&table, &input).await;
    checkpoint(&table).await;
    verify(&table, &input).await;
    let mut model = model;
    model[5] = Some(json!({"device":{"id":"7","os":"ios"}}));
    model[7] = Some(json!({"device":{"id":"8"},"a..*":[4]}));
    let input = encoded_json(&model);
    let csn = put(&table, vec![5, 6, 7], input.slice(5, 3)).await;
    table.await_indexed(csn).await.unwrap();
    checkpoint(&table).await;
    verify(&table, &input).await;
    compact(&table).await;
    verify(&table, &input).await;
    let identity = table.identity().clone();
    db.close().await.unwrap();
    drop((db, table));
    config.analytics_write.shred_max_fields = 0;
    let db = Database::open(open_store(&config), config, "shredding".into())
        .await
        .unwrap();
    let table = db.writer(&identity).unwrap();
    assert!(
        matches!(table.resolve_operation(original.operation.clone()).await.unwrap().state, OperationState::Committed(record) if record.result == original)
    );
    verify(&table, &input).await;
    let csn = put(&table, vec![5, 6, 7], input.slice(5, 3)).await;
    table.await_indexed(csn).await.unwrap();
    checkpoint(&table).await;
    compact(&table).await;
    verify(&table, &input).await;
    let view = table.read_view().unwrap();
    let directory = view.directories().unwrap().files.as_ref().unwrap();
    for shard in &directory.directory.test_shards() {
        let batch = shard.shard.batch();
        let stats = batch
            .column_by_name(crate::storage::shredding::statistics::COLUMN)
            .unwrap();
        assert_eq!(
            stats.null_count(),
            batch.num_rows(),
            "rewritten files use disabled shredding configuration"
        );
    }
    drop(view);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_path_scan_matches_full_scan_and_selects_files_and_columns() {
    use crate::query::path_probe::Trace;
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.analytics_write.shred_max_fields = 4;
    config.analytics_write.target_bytes = 12 << 10;
    config.analytics_write.shred_min_percent = 1;
    config.checkpoint.interval = std::time::Duration::ZERO;
    let db = Database::initialize(objects.clone(), config, "paths".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "scores").await;
    let scores = [
        json!(5000000010i64),
        json!(5000000020i64),
        json!(5000000070i64),
        json!(5000000080i64),
        json!(5000000005i64),
        json!("bad"),
    ];
    let values = scores.map(|score| Some(json!({"score":score,"unrelated":"x".repeat(4096)})));
    let rev = put(&table, (0..6).collect(), encoded_json(&values)).await;
    table.await_indexed(rev).await.unwrap();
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
    assert_eq!(
        files
            .iter()
            .map(|f| f.data().row_count())
            .collect::<Vec<_>>(),
        [2, 2, 2],
        "one checkpoint splits the three path distributions"
    );
    let trace = Trace::new(table.identity());
    for (filter, expected_files) in [
        (
            "try_variant_get(value,'$.score','BIGINT') > 5000000050",
            Some(2),
        ),
        ("try_variant_get(value,'$.score','BIGINT') IS NULL", Some(1)),
        (
            "try_variant_get(value,'$.score','BIGINT') IS NOT NULL",
            Some(3),
        ),
        (
            "try_variant_get(value,'$.score','BIGINT') < 5000000020 OR try_variant_get(value,'$.score','BIGINT') > 5000000070",
            Some(3),
        ),
        (
            "try_variant_get(value,'$.score','BIGINT') > 5000000000 AND try_variant_get(value,'$.score','BIGINT') < 5000000020",
            Some(2),
        ),
        ("variant_get(value,'$.score','BIGINT') > 5000000100", None),
        ("try_variant_get(value,'$.score','STRING')='bad'", Some(3)),
    ] {
        let sql = format!(
            "SELECT id, try_variant_get(value,'$.score','BIGINT') FROM scores WHERE {filter} ORDER BY id"
        );
        trace.reference(true);
        let full = run(&table, &sql).await;
        trace.scans();
        trace.reference(false);
        let narrow = run(&table, &sql).await;
        let scans = trace.scans();
        match (full, narrow) {
            (Ok(full), Ok(narrow)) => {
                assert_eq!(cells(&full, 0), cells(&narrow, 0), "{filter}");
                assert_eq!(cells(&full, 1), cells(&narrow, 1), "{filter}");
                assert_eq!(scans.len(), expected_files.unwrap(), "{filter} {scans:?}");
            }
            (Err(EngineError::InvalidInput { .. }), Err(EngineError::InvalidInput { .. }))
                if expected_files.is_none() => {}
            (full, narrow) => panic!("predicate {filter}: reference={full:?} projected={narrow:?}"),
        }
        if filter.ends_with("> 5000000050") {
            let pure = scans.iter().find(|s| s.2).expect("typed block predicate");
            let projection = pure.1.as_ref().expect("typed path projection");
            assert!(
                projection.contains("score") && !projection.contains("unrelated"),
                "{projection}"
            );
            assert!(scans.iter().any(|s| !s.2), "mixed file retains residual");
        }
    }
    let rev = put(
        &table,
        vec![5],
        encoded_json(&[Some(json!({"score":5000000099i64}))]),
    )
    .await;
    table.await_indexed(rev).await.unwrap();
    for query in [
        "SELECT variant_get(value,'$.score','BIGINT') FROM scores WHERE id=5",
        "SELECT id FROM scores WHERE variant_get(value,'$.score','BIGINT')=5000000099 LIMIT 1",
    ] {
        assert_eq!(cells(&run(&table, query).await.unwrap(), 0).len(), 1);
    }
    let sql = "WITH x AS (SELECT try_variant_get(value,'$.score','BIGINT') AS n FROM scores) SELECT n, count(*) AS c, row_number() OVER (ORDER BY n) AS r FROM x GROUP BY n ORDER BY n";
    assert_eq!(cells(&run(&table, sql).await.unwrap(), 0).len(), 6);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_block_filter_skips_payload_bytes_in_one_file() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 16_384;
    config.checkpoint.max_rows = 131_072;
    config.checkpoint.max_files = 8;
    config.checkpoint.memory_bytes = 256 << 20;
    config.write.maintenance_bytes += 256 << 20;
    config.compaction.target_rows = 32_768;
    config.analytics_write.shred_max_fields = 2;
    config.query.cache.disk_bytes = 0;
    config.write.index_retained_bytes = 64 << 30;
    config.write.index_retained_global_bytes = 128 << 30;
    config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
    config.write.index_handoff_pool_bytes = 256 << 30;
    let db = Database::initialize(objects.clone(), config, "blocks".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "blocks").await;
    for start in (0..16_384i64).step_by(256) {
        let ids: Vec<_> = (start..start + 256).collect();
        let values=ids.iter().map(|id| Some(json!({"score":5000000000i64+id,"payload":format!("{:016x}",(*id as u64).wrapping_mul(0x9e3779b97f4a7c15)).repeat(8)}))).collect::<Vec<_>>();
        let rev = put(&table, ids, encoded_json(&values)).await;
        table.await_indexed(rev).await.unwrap();
    }
    checkpoint(&table).await;
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let mut bytes = Vec::new();
    for reference in [true, false] {
        trace.reference(reference);
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        let result=run(&table,"SELECT id,value FROM blocks WHERE variant_get(value,'$.score','BIGINT') < 5000000128 ORDER BY id").await.unwrap();
        assert_eq!(
            cells(&result, 0),
            (0..128)
                .map(|id| ScalarValue::Int64(Some(id)))
                .collect::<Vec<_>>()
        );
        let scans = trace.scans();
        assert_eq!(scans.len(), 1, "one file spans both row blocks");
        assert_eq!(scans[0].2, !reference);
        bytes.push(
            objects
                .ranges
                .lock()
                .unwrap()
                .requests
                .iter()
                .map(|r| r.range.end - r.range.start)
                .sum::<u64>(),
        );
    }
    assert!(
        bytes[1] < bytes[0],
        "full scan and block filter origin bytes {bytes:?}"
    );
    eprintln!("Dynamic block probe origin bytes {bytes:?}");
    db.close().await.unwrap();
}

#[tokio::test]
async fn shredded_double_comparison_preserves_both_signed_zeros() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.analytics_write.shred_max_fields = 6;
    config.analytics_write.shred_min_percent = 1;
    let db =
        crate::database::Database::initialize(Arc::new(Memory::default()), config, "review".into())
            .await
            .unwrap();
    let table =
        crate::write::analytics_checkpoint_tests::availability::create(&db, "devices").await;
    let input = encoded_json(&[
        Some(json!({"x":-0.0,"y":0.0})),
        Some(json!({"x":0.0,"y":-0.0})),
        Some(json!({"x":0.25,"y":1.0})),
        Some(json!({})),
    ]);
    let r = put_result(&table, vec![1, 2, 3, 4], input).await;
    table.await_indexed(r.commit_point()).await.unwrap();
    for published in [false, true] {
        if published {
            checkpoint(&table).await;
        }
        for rhs in ["CAST(0 AS DOUBLE)", "variant_get(value, '$.y','DOUBLE')"] {
            let sql = format!(
                "SELECT id FROM devices WHERE variant_get(value, '$.x','DOUBLE') = {rhs} ORDER BY id"
            );
            assert_eq!(
                cells(&run(&table, &sql).await.unwrap(), 0),
                vec![ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(2))]
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nullif_requires_typed_dynamic_operands() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "events").await;
    for (id, value) in [
        (1, Arc::new(Int8Array::from(vec![7])) as ArrayRef),
        (2, Arc::new(Int64Array::from(vec![7])) as ArrayRef),
    ] {
        let records = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            ("value", value),
        ])
        .unwrap();
        let result = table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
    }
    for sql in [
        "SELECT NULLIF(a.value,b.value) IS NULL FROM events a CROSS JOIN events b WHERE a.id=1 AND b.id=2",
        "SELECT NULLIF(v,v) FROM (SELECT value AS v FROM events) t",
        "SELECT NULLIF(variant_get(value,'$'),value) FROM events",
    ] {
        let error = table.query(QueryRequest::new(sql)).await.unwrap_err();
        assert!(
            matches!(error, EngineError::Unsupported { .. }),
            "{sql}: {error:?}"
        );
    }
    let batches = run(
        &table,
        "SELECT NULLIF(x,y), NULLIF(x,y+1) FROM
        (SELECT variant_get(a.value,'$','BIGINT') AS x, variant_get(b.value,'$','BIGINT') AS y
         FROM events a CROSS JOIN events b WHERE a.id=1 AND b.id=2) t",
    )
    .await
    .unwrap();
    assert_eq!(cells(&batches, 0), [ScalarValue::Int64(None)]);
    assert_eq!(cells(&batches, 1), [ScalarValue::Int64(Some(7))]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correctness_dynamic_consumers_and_derived_fields() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(
        objects.clone(),
        crate::write::publication_tests::configured(&dir),
        "dynamic".into(),
    )
    .await
    .unwrap();
    let table = maintenance_tests::create(&db, "events").await;
    for (ids, value) in [
        (vec![1], Arc::new(Int8Array::from(vec![7])) as ArrayRef),
        (
            vec![2, 3, 4],
            Arc::new(Int64Array::from(vec![Some(7), Some(8), None])) as ArrayRef,
        ),
    ] {
        let records = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("value", value),
        ])
        .unwrap();
        let result = table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
    }
    checkpoint(&table).await;
    let before = objects.ranges.lock().unwrap().requests.len();
    let mut violations = Vec::new();
    for sql in [
        "SELECT id FROM events WHERE value IN (SELECT value FROM events WHERE id=2)",
        "SELECT id FROM events WHERE value NOT IN (SELECT value FROM events WHERE id=2)",
        "SELECT value FROM events GROUP BY GROUPING SETS ((value),())",
        "SELECT id FROM events WHERE named_struct('metadata',CAST('a' AS BYTEA),'value',CAST('b' AS BYTEA)) IN (SELECT coalesce(value,value) FROM events)",
        "SELECT CASE named_struct('metadata',CAST('a' AS BYTEA),'value',CAST('b' AS BYTEA)) WHEN value THEN 1 ELSE 0 END FROM events",
        "SELECT value FROM events GROUP BY ROLLUP(value)",
        "SELECT value FROM events GROUP BY CUBE(value)",
        "SELECT named_struct('n',a.value)=named_struct('n',b.value) FROM events a CROSS JOIN events b",
        "SELECT count(*) FROM events GROUP BY named_struct('n', value)",
        "SELECT v.metadata FROM (SELECT coalesce(value,value) AS v FROM events) t",
        "SELECT v.metadata FROM (SELECT CASE WHEN id=1 THEN value ELSE value END AS v FROM events) t",
        "SELECT UNNEST(v) FROM (SELECT coalesce(value,value) AS v FROM events) t",
        "SELECT s.n.metadata FROM (SELECT named_struct('n',value,'i',id) AS s FROM events) t",
        "SELECT DISTINCT v FROM (SELECT coalesce(value,value) AS v FROM events) t",
        "SELECT count(*) OVER (PARTITION BY v) FROM (SELECT coalesce(value,value) AS v FROM events) t",
        "SELECT id FROM (SELECT id,coalesce(value,value) AS v FROM events) t ORDER BY v",
    ] {
        let result = table.query(QueryRequest::new(sql)).await;
        if !matches!(&result, Err(EngineError::Unsupported { operation }) if operation.contains("Dynamic"))
        {
            violations.push(format!("{sql}: {result:?}"));
        }
    }
    assert!(violations.is_empty(), "{violations:?}");
    assert_eq!(objects.ranges.lock().unwrap().requests.len(), before);
    let typed = "WITH t AS (SELECT id, variant_get(value,'$','BIGINT') AS n FROM events)";
    for (query, expected) in [
        (
            "SELECT id FROM t WHERE n IN (SELECT n FROM t WHERE id=2) ORDER BY id",
            vec![1, 2],
        ),
        (
            "SELECT id FROM t WHERE n NOT IN (SELECT n FROM t WHERE id=2) ORDER BY id",
            vec![3],
        ),
        (
            "SELECT count(*) FROM (SELECT n FROM t WHERE id<=2 GROUP BY GROUPING SETS ((n),())) g",
            vec![2],
        ),
        (
            "SELECT count(*) FROM (SELECT named_struct('n',n) FROM t WHERE id<=2 GROUP BY named_struct('n',n)) g",
            vec![1],
        ),
        (
            "SELECT count(*) FROM t a CROSS JOIN t b WHERE a.id=1 AND b.id=2 AND named_struct('n',a.n)=named_struct('n',b.n)",
            vec![1],
        ),
        (
            "SELECT s.i FROM (SELECT named_struct('n',value,'i',id) AS s FROM events) u ORDER BY s.i",
            vec![1, 2, 3, 4],
        ),
        (
            "SELECT count(*) FROM (SELECT CASE WHEN value IS NULL THEN 0 ELSE 1 END AS i FROM events) u GROUP BY i ORDER BY i",
            vec![1, 3],
        ),
        ("SELECT count(value) FROM events", vec![3]),
    ] {
        let batches = run(&table, &format!("{typed} {query}")).await.unwrap();
        assert_eq!(
            cells(&batches, 0),
            expected
                .into_iter()
                .map(|v| ScalarValue::Int64(Some(v)))
                .collect::<Vec<_>>(),
            "{query}"
        );
    }
    db.close().await.unwrap();
}

#[path = "../write_path/dynamic_binding_tests.rs"]
mod binding;

#[path = "../write_path/decimal_tests.rs"]
mod decimal_tests;

#[path = "../cache/exact_demand.rs"]
mod exact_demand;

#[path = "dynamic_extract_tests.rs"]
mod extract_tests;

#[path = "../cache/resolved_block_tests.rs"]
mod resolved_block_tests;

#[path = "../analytics_compaction/compaction_rebase_tests.rs"]
mod compaction_rebase_tests;
