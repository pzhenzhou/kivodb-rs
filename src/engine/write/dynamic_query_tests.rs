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
use crate::api::{Put, QueryRequest, QueryableTracker, Reader, Writer};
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

fn encoded_json(model: &[Option<Value>]) -> ArrayRef {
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
) -> crate::common::identity::RevisionToken {
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![Arc::new(Int64Array::from(ids)), values],
    )
    .unwrap();
    table.put(Put { records }).await.unwrap().revision()
}

async fn checkpoint(table: &WriteTable) {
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
            table.await_queryable(token.clone()).await.unwrap();
        }
        if source == "base" {
            checkpoint(&table).await;
        }
        let view = table.read_view().unwrap();
        match source {
            "base" => {
                assert_eq!(view.checkpoint(), token.revision);
                assert_eq!(view.tail().records().count(), 0);
            }
            "tail" => {
                assert_eq!(view.checkpoint(), 0);
                assert_eq!(view.tail().records().count(), 1);
            }
            _ => {
                assert!(table.progress().unwrap().queryable().revision < token.revision);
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
            table.inner.service.scheduler.request(&table.inner);
            table.await_queryable(token).await.unwrap();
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

// Q8 fixes the permitted pairs. Compute expected numbers from decoded values,
// without the upstream conversion methods that the query kernel also uses.
fn cast_model(value: &Variant<'_, '_>, target: &str) -> Option<ScalarValue> {
    let integral = match value {
        Variant::BooleanTrue => Some(1_i128),
        Variant::BooleanFalse => Some(0),
        Variant::Int8(v) => Some(i128::from(*v)),
        Variant::Int16(v) => Some(i128::from(*v)),
        Variant::Int32(v) => Some(i128::from(*v)),
        Variant::Int64(v) => Some(i128::from(*v)),
        // The fixture floats are finite and within i128. Q8 truncates toward zero.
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
        table.await_queryable(token).await.unwrap();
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
    let token = table.put(Put { records }).await.unwrap().revision();
    table.await_queryable(token).await.unwrap();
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
    table.await_queryable(token).await.unwrap();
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
