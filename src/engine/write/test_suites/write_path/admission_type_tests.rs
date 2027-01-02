//! Typed admission and declaration-owned schemas through the real Put path.
use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use vortex::buffer::ByteBuffer;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::runtime::tokio::TokioRuntime;

use super::analytics_checkpoint_tests::database::Database;
use super::publication_tests::Memory;
use super::query_tests::{database, indexed};
use super::{WriteTable, input};
use crate::api::{IndexTracker, Put, Reader, RecordCursor, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::common::config::{DynamicLimits, StorageLimits};
use crate::domain::error::EngineError;
use crate::domain::record::CommitBody;
use crate::object_store::{MetadataObjects, ReadTarget};
use crate::storage::analytics::references;
use crate::storage::{self, VortexCodec, pk_columns, relation, segment_checksum};

#[derive(Clone, Copy, Debug)]
enum Form {
    Canonical,
    NoTimezone,
    OffsetTimezone,
    OtherTimezone,
    ChildOrder,
    ChildNullable,
    ChildMetadata,
    ListName,
    ListNullable,
    ListMetadata,
}

async fn nested_table(db: &Database<Memory>, name: &str) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk",
        "value":{"mode":"nested","fields":{
            "at":{"type":"timestamp_us_utc"},
            "items":{"type":"list","element":{"type":"int64"}},
            "label":{"type":"utf8"}
        }}
    }))
    .unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: format!("create-{name}"),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&created.identity).unwrap()
}

/// Values are derived from the input model; only field declarations vary.
fn records(rows: &[(i64, i64)], form: Form) -> RecordBatch {
    let timezone = match form {
        Form::NoTimezone => None,
        Form::OffsetTimezone => Some("+00:00"),
        Form::OtherTimezone => Some("Asia/Shanghai"),
        _ => Some("UTC"),
    };
    let at: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|(_, value)| *value))
            .with_timezone_opt(timezone),
    );
    let mut at_field = Field::new(
        "at",
        at.data_type().clone(),
        matches!(form, Form::ChildNullable),
    );
    if matches!(form, Form::ChildMetadata) {
        at_field = at_field.with_metadata([("external", "child")]);
    }
    let mut item = Field::new(
        if matches!(form, Form::ListName) {
            "element"
        } else {
            "item"
        },
        DataType::Int64,
        matches!(form, Form::ListNullable),
    );
    if matches!(form, Form::ListMetadata) {
        item = item.with_metadata([("external", "item")]);
    }
    let items: ArrayRef = Arc::new(ListArray::new(
        Arc::new(item),
        OffsetBuffer::new(ScalarBuffer::from(
            (0..=rows.len()).map(|n| (n * 2) as i32).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().flat_map(|(_, value)| [*value, *value + 1]),
        )),
        None,
    ));
    let label: ArrayRef = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(_, value)| format!("label-{value}")),
    ));
    let mut fields = vec![
        at_field,
        Field::new("items", items.data_type().clone(), false),
        Field::new("label", DataType::Utf8, false),
    ];
    let mut arrays = vec![at, items, label];
    if matches!(form, Form::ChildOrder) {
        fields.swap(0, 2);
        arrays.swap(0, 2);
    }
    let value = StructArray::new(fields.into(), arrays, None);
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", value.data_type().clone(), false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id))),
            Arc::new(value),
        ],
    )
    .unwrap()
}

async fn checkpoint(table: &WriteTable) {
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
}

fn invalid_type(error: EngineError, path: &str) {
    let EngineError::InvalidInput { reason } = error else {
        panic!("expected InvalidInput, got {error:?}")
    };
    assert!(
        reason.contains(path) && reason.contains("actual") && reason.contains("expected"),
        "{reason}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w1_nested_noncanonical_types_reject_before_revision() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = nested_table(&db, "strict_nested").await;
    let csn = table.watermarks().unwrap().committed();
    for form in [
        Form::NoTimezone,
        Form::OffsetTimezone,
        Form::OtherTimezone,
        Form::ChildOrder,
        Form::ChildNullable,
        Form::ChildMetadata,
        Form::ListName,
        Form::ListNullable,
        Form::ListMetadata,
    ] {
        let result = table
            .put(Put {
                records: records(&[(1, 123)], form),
                timeout: None,
            })
            .await;
        let path = if matches!(
            form,
            Form::ListName | Form::ListNullable | Form::ListMetadata
        ) {
            "value.items.item"
        } else {
            "value.at"
        };
        invalid_type(result.expect_err(&format!("{form:?} must reject")), path);
        assert_eq!(
            table.watermarks().unwrap().committed(),
            csn,
            "{form:?} wrote a revision"
        );
        assert_eq!(table.watermarks().unwrap().indexed(), csn);
    }
    let accepted = table
        .put(Put {
            records: records(&[(1, 123)], Form::Canonical),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(accepted.commit_point().csn, csn.csn + 1);
    table.await_indexed(accepted.commit_point()).await.unwrap();
    checkpoint(&table).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w2_key_timezones_reject_at_typed_admission() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let spec:TableSpec=serde_json::from_value(serde_json::json!({"name":"strict_key","columns":{"at":{"type":"timestamp_us_utc"}},"keys":{"pk":["at"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-key".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let csn = table.watermarks().unwrap().committed();
    for timezone in [None, Some("+00:00")] {
        let at: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![123]).with_timezone_opt(timezone));
        let records = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("at", at.data_type().clone(), false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![at, Arc::new(StringArray::from(vec![Some("value")]))],
        )
        .unwrap();
        invalid_type(
            table
                .put(Put {
                    records,
                    timeout: None,
                })
                .await
                .unwrap_err(),
            "at",
        );
        assert_eq!(table.watermarks().unwrap().committed(), csn);
    }
    db.close().await.unwrap();
}

fn observe(batch: &RecordBatch, model: &mut BTreeMap<i64, i64>) {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let times = values
        .column_by_name("at")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let labels = values
        .column_by_name("label")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let items = values
        .column_by_name("items")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    for row in 0..batch.num_rows() {
        let value = times.value(row);
        assert_eq!(labels.value(row), format!("label-{value}"));
        let item = items.value(row);
        assert_eq!(
            item.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[value, value + 1]
        );
        assert!(
            model.insert(ids.value(row), value).is_none(),
            "duplicate visible PK"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w3_stored_schemas_follow_declaration_and_rows_match_model() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = nested_table(&db, "declared_schema").await;
    let definition = table.inner.definition.clone();
    let declared = relation::table_schema(&definition);
    let mut model = BTreeMap::new();
    for (number, rows) in [vec![(1, 10), (2, 20)], vec![(2, 30), (3, 40)]]
        .into_iter()
        .enumerate()
    {
        let plain = records(&rows, Form::Canonical);
        let records = if number == 0 {
            let fields: Vec<_> = plain
                .schema_ref()
                .fields()
                .iter()
                .zip(definition.fields())
                .map(|(field, declared)| {
                    field.as_ref().clone().with_nullable(true).with_metadata([
                        ("kivodb.field_id", declared.id.to_string()),
                        ("external", "ignored".to_owned()),
                    ])
                })
                .collect();
            RecordBatch::try_new(
                Arc::new(Schema::new_with_metadata(fields, [("external", "schema")])),
                plain.columns().to_vec(),
            )
            .unwrap()
        } else {
            plain.clone()
        };
        let (prepared, _, digest) =
            input::prepare(&definition, records.clone(), &DynamicLimits::default()).unwrap();
        assert_eq!(
            digest,
            input::prepare(&definition, plain, &DynamicLimits::default())
                .unwrap()
                .2
        );
        for (before, after) in records.columns().iter().zip(prepared.columns()) {
            assert!(Arc::ptr_eq(before, after));
        }
        let accepted = table
            .put(Put {
                records,
                timeout: None,
            })
            .await
            .unwrap();
        table.await_indexed(accepted.commit_point()).await.unwrap();
        model.extend(rows);
    }
    let view = table.read_view().unwrap();
    for raw in view.tail().records() {
        let CommitBody::Data {
            payload: Some(payload),
            ..
        } = &raw.record.body
        else {
            panic!("expected payload")
        };
        assert_eq!(
            payload.schema(),
            declared,
            "Tail schema must come from the declaration"
        );
    }
    drop(view);
    let mut cursor = table
        .query(indexed("SELECT * FROM declared_schema"))
        .await
        .unwrap();
    let mut actual = BTreeMap::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        assert_eq!(batch.schema(), declared);
        observe(&batch, &mut actual);
    }
    drop(cursor);
    assert_eq!(actual, model);
    checkpoint(&table).await;
    assert_eq!(stored_rows(&db, &table).await, model);
    // An input identity must be checked before top-level metadata is replaced.
    let plain = records(&[(4, 50)], Form::Canonical);
    let mut fields: Vec<_> = plain.schema_ref().fields().iter().cloned().collect();
    fields[0] = Arc::new(
        fields[0]
            .as_ref()
            .clone()
            .with_metadata([("kivodb.field_id", "0")]),
    );
    let invalid =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), plain.columns().to_vec()).unwrap();
    let before = table.watermarks().unwrap().committed();
    assert!(
        matches!(table.put(Put{records:invalid, timeout: None }).await,Err(EngineError::InvalidInput{reason}) if reason.contains("field identity"))
    );
    assert_eq!(table.watermarks().unwrap().committed(), before);
    db.close().await.unwrap();
}

/// A timestamp outside the declared domain rejects before a revision, as a key
/// or as a nested value; both bounds pass Q and checkpoint unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w4_timestamp_domain_rejects_before_revision_and_bounds_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let (min, max) = (-9_223_372_036_854_775_i64, 9_223_372_036_854_775_i64);
    // `records` also stores value + 1, so the largest probe is i64::MAX - 1.
    let outside = [min - 1, max + 1, i64::MIN, i64::MAX - 1];
    let out_of_range = |error: EngineError, value: i64| {
        assert!(
            matches!(&error, EngineError::InvalidInput { reason }
                if reason.contains("timestamp out of range")),
            "{value}: {error:?}"
        );
    };

    let key: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"timestamp_key","columns":{"at":{"type":"timestamp_us_utc"}},
        "keys":{"pk":["at"]},"primary_key":"pk","value":{"nullable":true}
    }))
    .unwrap();
    let created = db
        .catalog()
        .create_table(
            key,
            CreateOptions {
                operation_id: "create-timestamp-key".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let keyed = db.writer(&created.identity).unwrap();
    let key_batch = |values: &[i64]| {
        let at: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from_iter_values(values.iter().copied())
                .with_timezone("UTC"),
        );
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("at", at.data_type().clone(), false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                at,
                Arc::new(StringArray::from(vec![None::<&str>; values.len()])),
            ],
        )
        .unwrap()
    };
    let receipt = keyed
        .put(Put {
            records: key_batch(&[min, max]),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(receipt.original.affected_rows, 2);
    keyed.await_indexed(receipt.commit_point()).await.unwrap();
    for value in outside {
        let before = keyed.watermarks().unwrap();
        out_of_range(
            keyed
                .put(Put {
                    records: key_batch(&[0, value]),
                    timeout: None,
                })
                .await
                .unwrap_err(),
            value,
        );
        assert_eq!(keyed.watermarks().unwrap().committed(), before.committed());
    }
    for persisted in [false, true] {
        if persisted {
            checkpoint(&keyed).await;
        }
        assert_timestamp_rows(
            &keyed,
            "SELECT at,to_char(at,'%Y') FROM timestamp_key ORDER BY at",
            &[(min, "1677"), (max, "2262")],
        )
        .await;
    }

    let table = nested_table(&db, "timestamp_domain").await;
    let csn = table.watermarks().unwrap().committed();
    for value in outside {
        let records = records(&[(99, 0), (100, value)], Form::Canonical);
        out_of_range(
            table
                .put(Put {
                    records,
                    timeout: None,
                })
                .await
                .unwrap_err(),
            value,
        );
        assert_eq!(table.watermarks().unwrap().committed(), csn);
    }
    let rows = [(1, min), (2, -1), (3, 0), (4, max)];
    let accepted = table
        .put(Put {
            records: records(&rows, Form::Canonical),
            timeout: None,
        })
        .await
        .unwrap();
    table.await_indexed(accepted.commit_point()).await.unwrap();
    for persisted in [false, true] {
        if persisted {
            checkpoint(&table).await;
        }
        assert_timestamp_rows(
            &table,
            "SELECT value.at,to_char(value.at,'%Y') FROM timestamp_domain ORDER BY id",
            &[(min, "1677"), (-1, "1969"), (0, "1970"), (max, "2262")],
        )
        .await;
    }
    assert_eq!(stored_rows(&db, &table).await, BTreeMap::from(rows));
    db.close().await.unwrap();
}

async fn assert_timestamp_rows(table: &WriteTable, sql: &str, expected: &[(i64, &str)]) {
    let mut cursor = table.query(indexed(sql)).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        let at = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(at.timezone(), Some("UTC"));
        for i in 0..batch.num_rows() {
            let year = arrow_cast::display::array_value_to_string(batch.column(1), i).unwrap();
            rows.push((at.value(i), year));
        }
    }
    assert_eq!(
        rows,
        expected
            .iter()
            .map(|(v, s)| (*v, s.to_string()))
            .collect::<Vec<_>>()
    );
}

async fn stored_rows(db: &Database<Memory>, table: &WriteTable) -> BTreeMap<i64, i64> {
    let definition = table.inner.definition.clone();
    let declared = relation::table_schema(&definition);
    // Independent authority: declaration -> storage schema -> physical names.
    // Never obtain the expected file schema from prepare or physical().
    let stored = storage::storage_schema(&declared);
    let mut fields: Vec<_> = stored
        .fields()
        .iter()
        .zip(definition.fields())
        .map(|(field, declared)| {
            field
                .as_ref()
                .clone()
                .with_name(format!("f_{}", declared.id))
        })
        .collect();
    fields.push(Field::new(pk_columns::REVISION, DataType::UInt64, false));
    fields.push(Field::new(pk_columns::MUTATION, DataType::UInt64, false));
    let expected: SchemaRef = Arc::new(Schema::new(fields));
    let view = table.read_view().unwrap();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert!(!files.is_empty());
    let mut restored = BTreeMap::new();
    for file in files {
        let object = file.data().data();
        let bytes = db
            .object_clients()
            .read
            .read(
                ReadTarget::Pinned(references::identity(object).unwrap()),
                object.length() as usize,
            )
            .await
            .unwrap();
        let session = segment_checksum::vortex_session(TokioRuntime::current());
        let opened = session
            .open_options()
            .include_metadata()
            .open_buffer(ByteBuffer::copy_from(bytes.bytes.as_slice()))
            .unwrap();
        let metadata = opened.metadata_segment("kivodb.arrow-schema/1").unwrap();
        let reader = StreamReader::try_new(Cursor::new(metadata.as_slice()), None).unwrap();
        assert_eq!(
            reader.schema(),
            expected,
            "recorded file schema differs from declaration"
        );
        let batch = VortexCodec::new(StorageLimits::default(), TokioRuntime::current())
            .unwrap()
            .restore(
                bytes.bytes.as_slice().to_vec(),
                expected.clone(),
                file.data().row_count() as usize,
            )
            .await
            .unwrap();
        observe(&batch, &mut restored);
    }
    drop(view);
    restored
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w3_single_file_schema_ignores_input_annotations() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = nested_table(&db, "file_annotations").await;
    let rows = [(1, 10), (2, 20)];
    let plain = records(&rows, Form::Canonical);
    let fields: Vec<_> = plain
        .schema_ref()
        .fields()
        .iter()
        .zip(table.inner.definition.fields())
        .map(|(field, declared)| {
            field.as_ref().clone().with_nullable(true).with_metadata([
                ("kivodb.field_id", declared.id.to_string()),
                ("external", "ignored".to_owned()),
            ])
        })
        .collect();
    let input = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, [("external", "schema")])),
        plain.columns().to_vec(),
    )
    .unwrap();
    let accepted = table
        .put(Put {
            records: input,
            timeout: None,
        })
        .await
        .unwrap();
    table.await_indexed(accepted.commit_point()).await.unwrap();
    checkpoint(&table).await;
    // This independent file assertion also runs when an old prepare retains
    // annotations; no Tail assertion or mixed-schema concat can mask it.
    assert_eq!(stored_rows(&db, &table).await, rows.into_iter().collect());
    db.close().await.unwrap();
}

async fn assert_extension_rejected(
    db: &Database<Memory>,
    table: &WriteTable,
    records: RecordBatch,
) {
    let before = table.watermarks().unwrap().committed();
    let result = table
        .put(Put {
            records,
            timeout: None,
        })
        .await;
    let after = table.watermarks().unwrap().committed();
    db.close().await.unwrap();
    assert!(
        matches!(
            result,
            Err(EngineError::Unsupported {
                operation: "typed extension"
            })
        ),
        "{result:?}"
    );
    assert_eq!(after, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn textension_top_level_rejects_before_revision() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"extension_key", "columns":{"id":{"type":"utf8"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create-extension-key".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false)
                .with_metadata([("ARROW:extension:name", "arrow.json")]),
            Field::new("value", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["{}"])),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    assert_extension_rejected(&db, &table, records).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn textension_nested_child_rejects_before_revision() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = nested_table(&db, "extension_child").await;
    let plain = records(&[(1, 123)], Form::Canonical);
    let value = plain
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let fields: Vec<_> = value
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "label" {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_metadata([("ARROW:extension:name", "arrow.json")]),
                )
            } else {
                field.clone()
            }
        })
        .collect();
    let value = StructArray::new(fields.into(), value.columns().to_vec(), None);
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            plain.schema_ref().field(0).clone(),
            Field::new("value", value.data_type().clone(), false),
        ])),
        vec![plain.column(0).clone(), Arc::new(value)],
    )
    .unwrap();
    assert_extension_rejected(&db, &table, records).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn physical_completion_nested_relocation_preserves_values() {
    use crate::domain::record::RemapDemand;
    for base in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = database(&dir).await;
        let w = nested_table(&db, "remap_array").await;
        let put = w
            .put(Put::new(records(&[(1, 1), (2, 2)], Form::Canonical)))
            .await
            .unwrap();
        w.await_indexed(put.commit_point()).await.unwrap();
        if base {
            checkpoint(&w).await;
        }
        let update = w
            .update(crate::api::Update::new(records(
                &[(1, 50), (2, 80)],
                Form::Canonical,
            )))
            .await
            .unwrap();
        w.await_indexed(update.commit_point()).await.unwrap();
        if !base {
            let raw = w
                .inner
                .publication
                .lock()
                .unwrap()
                .runs
                .run_at(update.original.csn)
                .unwrap()
                .clone();
            assert!(raw.record.is_patch());
            let d = RemapDemand::committed(&raw.record).unwrap();
            assert_eq!(d.member_cells, 0);
            let CommitBody::Data {
                payload: Some(batch),
                ..
            } = &raw.record.body
            else {
                panic!("expected assigned values")
            };
            let values = batch.column(0);
            assert!(matches!(values.data_type(), DataType::Struct(_)));
            let split = (0..2)
                .map(|i| crate::storage::analytics::ceiling::contribution(values, i, i + 1))
                .sum::<u64>();
            assert!(d.fixed >= 2 * 4096 + 3 * split as u128);
        } else {
            let v = w.read_view().unwrap();
            let files = v
                .directories()
                .unwrap()
                .files
                .as_ref()
                .unwrap()
                .files()
                .unwrap();
            assert_eq!(files.len(), 1);
            let limit = v.roots().physical_plan(&files, &files, 0).unwrap().required;
            let lease = crate::write::tests::handoff_lease(&w, limit, "nested remap");
            let (next, _) = v
                .roots()
                .remap_overlay(
                    v.schema(),
                    &files,
                    &files,
                    |i, r| Ok((i, 1 - r)),
                    lease,
                    limit,
                )
                .unwrap();
            let segment = next.updates();
            let (_, c) = segment.base_files().next().unwrap();
            let field = v
                .schema()
                .fields()
                .iter()
                .find(|f| f.name == "value")
                .unwrap()
                .id;
            let cells = segment.patched_rows(field, c).collect::<Vec<_>>();
            assert_eq!(cells.len(), 2);
            let expected = records(&[(2, 80), (1, 50)], Form::Canonical);
            assert_eq!(cells[0].1.to_data(), expected.column(1).to_data());
            let s = next.remap_sample;
            assert!(s.charged > 0 && s.charged <= limit && s.retained <= limit);
            drop((next, v));
        }
        db.close().await.unwrap();
    }
}
