use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, StructBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray, TimestampNanosecondArray, UInt16Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet_variant::{
    Variant, VariantBuilder, VariantDecimal4, VariantDecimal8, VariantDecimal16,
};
use vortex::io::runtime::tokio::TokioRuntime;

use super::{StorageError, VortexCodec};
use crate::common::config::StorageLimits;

fn variant_column() -> (Field, ArrayRef) {
    let children = vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ];
    let mut array = StructBuilder::new(
        children.clone(),
        vec![
            Box::new(BinaryBuilder::new()),
            Box::new(BinaryBuilder::new()),
        ],
    );
    for row in 0..8 {
        let mut value = VariantBuilder::new();
        match row {
            0 | 1 => value.try_append_value(Variant::Null).unwrap(),
            2 => value.try_new_object().unwrap().finish(),
            3 => value.try_new_list().unwrap().finish(),
            4 => {
                let mut object = value.try_new_object().unwrap();
                object.try_insert("present", Variant::Null).unwrap();
                object.try_insert("before", "out-of-byte-order").unwrap();
                object.finish();
            }
            5 => value.try_append_value(Variant::Binary(b"\0\xff")).unwrap(),
            6 => value.try_append_value(Variant::Int64(i64::MIN)).unwrap(),
            _ => {
                let mut list = value.try_new_list().unwrap();
                list.try_append_value("text").unwrap();
                list.try_append_value(Variant::Null).unwrap();
                for scalar in [
                    Variant::BooleanTrue,
                    Variant::BooleanFalse,
                    Variant::Int8(-1),
                    Variant::Int16(-2),
                    Variant::Int32(-3),
                    Variant::Float(1.25),
                    Variant::Double(-2.5),
                    Variant::Decimal4(VariantDecimal4::try_new(123, 2).unwrap()),
                    Variant::Decimal8(VariantDecimal8::try_new(-456, 3).unwrap()),
                    Variant::Decimal16(VariantDecimal16::try_new(789, 4).unwrap()),
                ] {
                    list.try_append_value(scalar).unwrap();
                }
                for tag in [12, 13, 18, 19] {
                    let mut encoded = vec![tag << 2];
                    encoded.extend_from_slice(&(-1_i64).to_le_bytes());
                    list.try_append_value(Variant::try_new(&[1, 0, 0], &encoded).unwrap())
                        .unwrap();
                }
                list.finish();
            }
        }
        let (metadata, value) = value.try_finish().unwrap();
        array
            .field_builder::<BinaryBuilder>(0)
            .unwrap()
            .append_value(metadata);
        array
            .field_builder::<BinaryBuilder>(1)
            .unwrap()
            .append_value(value);
        array.append(row != 0);
    }
    let field = Field::new("dynamic", DataType::Struct(children.into()), true).with_metadata(
        HashMap::from([
            (
                "ARROW:extension:name".into(),
                super::variant::EXTENSION.into(),
            ),
            ("ARROW:extension:metadata".into(), String::new()),
            ("kivodb.variant_encoding".into(), "parquet.variant/1".into()),
            ("kivodb.field_id".into(), "73".into()),
        ]),
    );
    (field, Arc::new(array.finish()))
}

fn physical_batch() -> RecordBatch {
    let scalar = [
        Some(-1),
        None,
        Some(0),
        Some(1),
        Some(17),
        Some(-7),
        Some(8),
        Some(9),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from_iter(scalar.map(|v| v.map(|n| n as i8)))),
        Arc::new(Int16Array::from_iter(scalar.map(|v| v.map(|n| n as i16)))),
        Arc::new(Int32Array::from_iter(scalar)),
        Arc::new(Int64Array::from_iter(scalar.map(|v| v.map(i64::from)))),
        Arc::new(UInt64Array::from(vec![u64::MAX; 8])),
        Arc::new(Float32Array::from_iter(scalar.map(|v| v.map(|n| n as f32)))),
        Arc::new(Float64Array::from_iter(scalar.map(|v| v.map(f64::from)))),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            Some(false),
            Some(true),
        ])),
        Arc::new(StringArray::from(vec![
            Some("界"),
            None,
            Some(""),
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
            Some("e"),
        ])),
        Arc::new(BinaryArray::from_vec(vec![b"\0\xff"; 8])),
        Arc::new(TimestampMicrosecondArray::from(vec![-1; 8]).with_timezone("UTC")),
        Arc::new(TimestampNanosecondArray::from(vec![1; 8])),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..8).map(|i| Some(vec![Some(i), None])),
        )),
    ];
    for precision in [9, 18, 38] {
        columns.push(Arc::new(
            Decimal128Array::from_iter(scalar.map(|v| v.map(i128::from)))
                .with_precision_and_scale(precision, 2)
                .unwrap(),
        ));
    }
    columns.push(Arc::new(arrow_array::NullArray::new(8)));
    columns.push(Arc::new(StructArray::from(vec![(
        Arc::new(
            Field::new("child", DataType::Utf8, true).with_metadata(HashMap::from([(
                "child-metadata".into(),
                "retained".into(),
            )])),
        ),
        Arc::new(StringArray::from(vec![
            Some("nested"),
            None,
            Some(""),
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
            Some("e"),
        ])) as ArrayRef,
    )])));
    let mut fields = columns
        .iter()
        .enumerate()
        .map(|(i, array)| {
            Field::new(format!("f{i}"), array.data_type().clone(), true)
                .with_metadata(HashMap::from([("kivodb.field_id".into(), i.to_string())]))
        })
        .collect::<Vec<_>>();
    let (dynamic_field, dynamic) = variant_column();
    fields.push(dynamic_field);
    columns.push(dynamic);
    let schema = Schema::new_with_metadata(
        fields,
        HashMap::from([("kivodb.schema_version".into(), "3".into())]),
    );
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

fn assert_values(expected: &RecordBatch, actual: &RecordBatch) {
    assert_eq!(actual.schema(), expected.schema());
    assert_eq!(actual.num_rows(), expected.num_rows());
    let last = expected.num_columns() - 1;
    for (a, b) in expected.columns()[..last]
        .iter()
        .zip(&actual.columns()[..last])
    {
        assert_eq!(a.to_data(), b.to_data());
    }
    let a = expected
        .column(last)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let b = actual
        .column(last)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    for row in 0..expected.num_rows() {
        assert_eq!(a.is_null(row), b.is_null(row));
        if a.is_null(row) {
            continue;
        }
        assert_eq!(variant_at(a, row), variant_at(b, row));
    }
}

fn variant_at(array: &StructArray, row: usize) -> Variant<'_, '_> {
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

#[test]
fn checkpoint_codec_preserves_physical_schema_and_dynamic_nulls() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let input = physical_batch();
        for batch in [input.clone(), input.slice(1, 4), input.slice(0, 0)] {
            let bytes = codec.encode(batch.clone()).await.unwrap();
            let restored = codec
                .restore(bytes, batch.schema(), batch.num_rows())
                .await
                .unwrap();
            assert_values(&batch, &restored);
        }
    });
}

#[test]
fn checkpoint_codec_rejects_bad_descriptors_types_and_limits() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let batch = physical_batch();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        assert!(matches!(
            codec.restore(bytes.clone(), batch.schema(), 7).await,
            Err(StorageError::Corruption(_))
        ));
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields[0] = Arc::new(fields[0].as_ref().clone().with_metadata(HashMap::new()));
        assert!(matches!(
            codec.restore(bytes, Arc::new(Schema::new(fields)), 8).await,
            Err(StorageError::Corruption(_))
        ));
        assert!(matches!(
            codec.restore(vec![1, 2, 3], batch.schema(), 8).await,
            Err(StorageError::Corruption(_))
        ));
        let unsupported =
            RecordBatch::try_from_iter([("u16", Arc::new(UInt16Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(matches!(
            codec.encode(unsupported).await,
            Err(StorageError::Unsupported(_))
        ));
        let bounded = VortexCodec::new(
            StorageLimits {
                max_variant_nodes: 1,
                ..StorageLimits::default()
            },
            TokioRuntime::current(),
        )
        .unwrap();
        assert!(matches!(
            bounded.encode(batch.clone()).await,
            Err(StorageError::ResourceExhausted {
                resource: "Variant nodes",
                ..
            })
        ));
        let limits = StorageLimits {
            max_file_bytes: 128,
            max_schema_bytes: 128,
            ..StorageLimits::default()
        };
        let small = VortexCodec::new(limits, TokioRuntime::current()).unwrap();
        assert!(matches!(
            small.encode(batch).await,
            Err(StorageError::ResourceExhausted { .. })
        ));
    });
}

fn converted(field: &Field, array: &ArrayRef) -> (Field, ArrayRef) {
    super::convert_dynamic(
        field,
        array,
        &crate::common::config::DynamicLimits::default(),
    )
    .unwrap()
}

#[test]
fn dynamic_typed_conversion_preserves_values_through_files_and_wal_restart() {
    use crate::common::config::WalConfig;
    use crate::wal::*;

    let physical = physical_batch();
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for (field, array) in physical.schema().fields().iter().zip(physical.columns()) {
        if field.data_type() == &DataType::UInt64 {
            continue;
        }
        let (field, array) = converted(field, array);
        fields.push(field);
        arrays.push(array);
    }
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            physical.schema().metadata().clone(),
        )),
        arrays,
    )
    .unwrap()
    .slice(1, 4);
    let value = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(value.is_null(0));
    assert_eq!(variant_at(value, 1), Variant::Int8(0));
    // Decimal class, coefficient and scale survive typed conversion.
    for (index, precision) in [(12, 9), (13, 18), (14, 38)] {
        let column = batch
            .column(index)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let expected = match precision {
            9 => Variant::Decimal4(VariantDecimal4::try_new(1, 2).unwrap()),
            18 => Variant::Decimal8(VariantDecimal8::try_new(1, 2).unwrap()),
            _ => Variant::Decimal16(VariantDecimal16::try_new(1, 2).unwrap()),
        };
        assert_eq!(variant_at(column, 2), expected);
    }
    let dir = tempfile::tempdir().unwrap();
    let config = WalConfig {
        dir: dir.path().join("wal").to_string_lossy().into_owned(),
        ..WalConfig::default()
    };
    let history = LogIdentity {
        table_id: "dynamic".into(),
        history_epoch: "history".into(),
    };
    let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
    store
        .create_history(
            history.clone(),
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::json!({"value": "dynamic"}),
            },
        )
        .unwrap();
    let original = DecidedRecord {
        revision: 1,
        schema_version: 1,
        body: RecordBody::Data {
            operation_id: "original".into(),
            request_digest: [17; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision: 1,
                observed_checkpoint: 0,
                affected_rows: 4,
            },
            mutations: (0..4)
                .map(|row| Mutation {
                    primary_key: vec![7],
                    kind: MutationKind::Put,
                    payload_row: Some(row),
                })
                .collect(),
            payload: Some(batch.clone()),
        },
    };
    store
        .append_group(AppendGroup {
            identity: history.clone(),
            records: vec![original.clone()],
        })
        .unwrap();
    store.close().unwrap();
    let store = WalStore::open(config, "db".into()).unwrap();
    let mut reader = store
        .recover(RecoveryBaseline {
            checkpoint: RevisionToken {
                identity: history,
                revision: 0,
            },
            manifest_generation: 0,
            schemas: vec![],
        })
        .unwrap();
    let recovered = reader.next().unwrap().unwrap();
    assert_eq!(recovered, original);
    assert!(reader.next().unwrap().is_none());
    store.finish_recovery(reader).unwrap();
    store.close().unwrap();
    let RecordBody::Data {
        payload: Some(replayed),
        ..
    } = recovered.body
    else {
        panic!()
    };
    // The actual recovered project batch gains a resident reservation. Its
    // escaped child must retain that reservation as well as the data.
    let capacity = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::new(capacity.clone().try_acquire_owned().unwrap());
    let replayed = super::retain_reservation(replayed, permit).unwrap();
    // A child escapes its RecordBatch and storage owner, as later ReadViews can.
    let child = replayed
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .column(1)
        .clone();
    drop(replayed);
    assert_eq!(capacity.available_permits(), 0);
    assert!(
        !child
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(1)
            .is_empty()
    );
    drop(child);
    assert_eq!(capacity.available_permits(), 1);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_eq!(restored.schema(), batch.schema());
        for (a, b) in batch.columns().iter().zip(restored.columns()) {
            let a = a.as_any().downcast_ref::<StructArray>().unwrap();
            let b = b.as_any().downcast_ref::<StructArray>().unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(a.is_null(row), b.is_null(row));
                if a.is_valid(row) {
                    assert_eq!(variant_at(a, row), variant_at(b, row));
                }
            }
        }
    });
}

#[test]
fn dynamic_union_distinguishes_missing_logical_null_and_empty_containers() {
    use arrow_array::{NullArray, UnionArray};
    use arrow_schema::UnionFields;
    let empty_object = Arc::new(StructArray::new_empty_fields(3, None)) as ArrayRef;
    let present_null = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("present", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![None; 3])) as ArrayRef,
    )])) as ArrayRef;
    let branches: Vec<ArrayRef> = vec![Arc::new(NullArray::new(3)), empty_object, present_null];
    let fields = UnionFields::try_new(
        [0, 2, 4],
        branches
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(i.to_string(), a.data_type().clone(), true)),
    )
    .unwrap();
    for offsets in [None, Some(vec![0_i32, 1, 2].into())] {
        let union = Arc::new(
            UnionArray::try_new(
                fields.clone(),
                vec![0_i8, 2, 4].into(),
                offsets,
                branches.clone(),
            )
            .unwrap(),
        ) as ArrayRef;
        let (field, column) = converted(
            &Field::new("value", union.data_type().clone(), true),
            &union,
        );
        let array = column.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(array.null_count(), 0);
        assert_eq!(variant_at(array, 0), Variant::Null);
        let Variant::Object(empty) = variant_at(array, 1) else {
            panic!()
        };
        assert!(empty.is_empty());
        assert!(empty.get("present").is_none());
        let Variant::Object(present) = variant_at(array, 2) else {
            panic!()
        };
        assert_eq!(present.get("present"), Some(Variant::Null));
        // Standard external Variant need not already carry a Kivo marker.
        let external_field = field.clone().with_metadata(HashMap::from([(
            "ARROW:extension:name".into(),
            super::variant::EXTENSION.into(),
        )]));
        let (_, again) = converted(&external_field, &column);
        assert_eq!(column.to_data(), again.to_data());
        let keys = Arc::new(Int64Array::from(vec![7, 7, 7])) as ArrayRef;
        let input = RecordBatch::try_new(
            Arc::new(Schema::new_with_metadata(
                vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", union.data_type().clone(), true),
                ],
                HashMap::from([("schema-version".into(), "1".into())]),
            )),
            vec![keys.clone(), union],
        )
        .unwrap();
        let normalized =
            super::convert_dynamic_batch(&input, &crate::common::config::DynamicLimits::default())
                .unwrap();
        assert!(Arc::ptr_eq(normalized.column(0), &keys));
        assert_eq!(normalized.schema().metadata(), input.schema().metadata());
        assert_eq!(normalized.column(1).to_data(), column.to_data());
    }
    let list = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
        None,
        Some(vec![]),
        Some(vec![None, Some(3)]),
    ])) as ArrayRef;
    let (_, column) = converted(&Field::new("value", list.data_type().clone(), true), &list);
    let array = column.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(array.is_null(0));
    let Variant::List(empty) = variant_at(array, 1) else {
        panic!()
    };
    assert!(empty.is_empty());
    let Variant::List(values) = variant_at(array, 2) else {
        panic!()
    };
    assert_eq!(values.get(0), Some(Variant::Null));
}

#[test]
fn dynamic_conversion_rejects_unsupported_input_and_complete_batch_limits() {
    use crate::common::config::DynamicLimits;
    let unsigned = Arc::new(UInt64Array::from(vec![None])) as ArrayRef;
    assert!(matches!(
        super::convert_dynamic(
            &Field::new("v", DataType::UInt64, true),
            &unsigned,
            &DynamicLimits::default()
        ),
        Err(StorageError::Unsupported(_))
    ));
    let values = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
    assert!(matches!(
        super::convert_dynamic(
            &Field::new("v", DataType::Int64, false),
            &values,
            &DynamicLimits {
                max_nodes: 1,
                ..DynamicLimits::default()
            }
        ),
        Err(StorageError::ResourceExhausted {
            resource: "Dynamic nodes",
            ..
        })
    ));
    let strings = Arc::new(StringArray::from(vec!["abcd"])) as ArrayRef;
    assert!(
        super::convert_dynamic(
            &Field::new("v", DataType::Utf8, false),
            &strings,
            &DynamicLimits {
                max_scalar_bytes: 3,
                ..DynamicLimits::default()
            }
        )
        .is_err()
    );
    assert!(
        super::convert_dynamic(
            &Field::new("v", DataType::Utf8, false),
            &strings,
            &DynamicLimits {
                max_output_bytes: 16,
                ..DynamicLimits::default()
            }
        )
        .is_err()
    );
    let timestamp = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX])) as ArrayRef;
    assert!(matches!(
        super::convert_dynamic(
            &Field::new("v", timestamp.data_type().clone(), false),
            &timestamp,
            &DynamicLimits::default()
        ),
        Err(StorageError::InvalidInput(_))
    ));
}

#[test]
fn checkpoint_decimal_precision_is_not_rounded() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let array = Decimal128Array::from(vec![Some(12345), None])
            .with_precision_and_scale(12, 3)
            .unwrap();
        let batch = RecordBatch::try_from_iter([("amount", Arc::new(array) as ArrayRef)]).unwrap();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_eq!(restored, batch);
    });
}

#[test]
fn analytics_physical_columns_preserve_stamps_row_order_and_variant() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let input = physical_batch();
        // Exercise the target top-level names and system columns. Final file
        // ordinals are implicit positions, never an extra business column.
        let mut fields = vec![
            Field::new("__kivo_revision", DataType::UInt64, false),
            Field::new("__kivo_mutation_ordinal", DataType::UInt64, false),
        ];
        fields.extend(
            input
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| field.as_ref().clone().with_name(format!("f_{}", i + 1))),
        );
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(UInt64Array::from(vec![u64::MAX; input.num_rows()])),
            Arc::new(UInt64Array::from(vec![7, 1, 5, 0, 6, 2, 4, 3])),
        ];
        arrays.extend(input.columns().iter().cloned());
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_values(&batch, &restored);
        assert_eq!(
            restored
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[7, 1, 5, 0, 6, 2, 4, 3]
        );
    });
}

#[test]
fn flat_vortex_probe_writes_nested_variant_without_default_compressor() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let session =
            vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
        let batch = physical_batch();
        let input = super::flat_probe::FlatInput::inspect(&batch).unwrap();
        assert!(
            input.retained_input > 0
                && input.array_nodes > 0
                && input.array_elements > 0
                && input.schema_bytes > 0
        );
        let bound = crate::common::config::FlatEncodingBound::derive(
            input.retained_input,
            input.array_nodes,
            input.schema_bytes,
            input.depth,
        )
        .unwrap();
        let (bytes, rows) = super::flat_probe::encode(&session, batch.clone())
            .await
            .unwrap();
        assert_eq!(rows, batch.num_rows() as u64);
        assert!(!bytes.is_empty());
        assert!(bytes.len() as u64 <= bound.file_bytes);

        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_values(&batch, &restored);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flat_file_probe_preserves_bytes_and_propagates_drained_io_failure() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    use vortex::io::{IoBuf, VortexWrite};
    let session = vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
    let batch = physical_batch();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("probe.vortex");
    let mut file = tokio::fs::File::create(&path).await.unwrap();
    let summary = super::flat_probe::encode_into(&session, batch.clone(), &mut file)
        .await
        .unwrap();
    file.sync_all().await.unwrap();
    drop(file);
    let bytes = tokio::fs::read(&path).await.unwrap();
    assert_eq!(bytes.len() as u64, summary.size());
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let restored = codec
        .restore(bytes, batch.schema(), batch.num_rows())
        .await
        .unwrap();
    assert_values(&batch, &restored);
    struct Failing {
        writes: usize,
    }
    impl VortexWrite for Failing {
        async fn write_all<B: IoBuf>(&mut self, buffer: B) -> std::io::Result<B> {
            self.writes += 1;
            if self.writes > 1 {
                Err(std::io::Error::other("injected payload I/O failure"))
            } else {
                Ok(buffer)
            }
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            panic!("failed sink must not be flushed")
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Failing { writes: 0 };
    let error = super::flat_probe::encode_into(&session, batch, &mut sink)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("injected payload I/O failure"));
    assert_eq!(sink.writes, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flat_probe_owner_outlives_cancelled_observer_and_joins_file_io() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    use vortex::io::{IoBuf, VortexWrite};
    struct PausedFile {
        file: tokio::fs::File,
        entered: Arc<tokio::sync::Semaphore>,
        resume: Arc<tokio::sync::Semaphore>,
        paused: bool,
    }
    impl VortexWrite for PausedFile {
        async fn write_all<B: IoBuf>(&mut self, buffer: B) -> std::io::Result<B> {
            if !self.paused {
                self.paused = true;
                self.entered.add_permits(1);
                self.resume.acquire().await.unwrap().forget();
            }
            self.file.write_all(buffer).await
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            VortexWrite::flush(&mut self.file).await
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            VortexWrite::shutdown(&mut self.file).await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owned.vortex");
    let file = tokio::fs::File::create(&path).await.unwrap();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let resume = Arc::new(tokio::sync::Semaphore::new(0));
    let mut sink = PausedFile {
        file,
        entered: entered.clone(),
        resume: resume.clone(),
        paused: false,
    };
    let lease = Arc::new(());
    let retained = Arc::downgrade(&lease);
    let (reply, observer) = tokio::sync::oneshot::channel();
    let session = vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
    let owner = tokio::spawn(async move {
        let _lease = lease;
        let result = super::flat_probe::encode_into(&session, physical_batch(), &mut sink).await;
        sink.file.sync_all().await.unwrap();
        drop(sink);
        let success = result.is_ok();
        let _ = reply.send(success);
        success
    });
    entered.acquire().await.unwrap().forget();
    drop(observer);
    assert!(retained.upgrade().is_some());
    assert!(!owner.is_finished());
    resume.add_permits(1);
    assert!(owner.await.unwrap());
    assert!(retained.upgrade().is_none());
    assert!(tokio::fs::metadata(path).await.unwrap().len() > 0);
}

#[tokio::test]
async fn flat_probe_single_row_bound_covers_nulls_offsets_padding_and_max_stamps() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    let session = vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    for width in [0, 1, 7, 8, 63, 64, 65, 4095, 4096, 65535, 65536, 1 << 20] {
        let value = vec![255; width];
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("f_1", DataType::Binary, false),
                Field::new("f_2", DataType::Int64, true),
                Field::new("__kivo_revision", DataType::UInt64, false),
                Field::new("__kivo_mutation_ordinal", DataType::UInt64, false),
            ])),
            vec![
                Arc::new(BinaryArray::from(vec![value.as_slice()])),
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                Arc::new(UInt64Array::from(vec![u64::MAX])),
            ],
        )
        .unwrap();
        let input = super::flat_probe::FlatInput::inspect(&batch).unwrap();
        let bound = crate::common::config::FlatEncodingBound::derive(
            input.retained_input,
            input.array_nodes,
            input.schema_bytes,
            input.depth,
        )
        .unwrap();
        let (bytes, rows) = super::flat_probe::encode(&session, batch.clone())
            .await
            .unwrap();
        assert_eq!(rows, 1);
        assert!(bytes.len() as u64 <= bound.file_bytes);
        let decoded = codec.restore(bytes, batch.schema(), 1).await.unwrap();
        assert_eq!(batch, decoded);
    }
    let physical = physical_batch();
    for row in 0..physical.num_rows() {
        let single = physical.slice(row, 1);
        let (bytes, _) = super::flat_probe::encode(&session, single.clone())
            .await
            .unwrap();
        let decoded = codec.restore(bytes, single.schema(), 1).await.unwrap();
        assert_values(&single, &decoded);
    }
}

#[tokio::test]
async fn flat_probe_deep_schema_and_wide_names_remain_inside_structural_bounds() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    assert!(std::mem::size_of::<arrow_data::ArrayData>() <= 256);
    let session = vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
    let mut array: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7)]));
    for depth in 1..=15 {
        let field = Field::new(
            format!("level_{depth}_{}", "x".repeat(256)),
            array.data_type().clone(),
            true,
        );
        array = Arc::new(StructArray::new(vec![field].into(), vec![array], None));
    }
    let schema = Arc::new(Schema::new(vec![Field::new(
        "f_1",
        array.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
    let (bytes, rows) = super::flat_probe::encode(&session, batch.clone())
        .await
        .unwrap();
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let decoded = codec
        .restore(bytes, batch.schema(), rows as usize)
        .await
        .unwrap();
    assert_eq!(batch, decoded);
    let child = batch.column(0).clone();
    let too_deep = Arc::new(StructArray::new(
        vec![Field::new("extra", child.data_type().clone(), true)].into(),
        vec![child],
        None,
    ));
    let rejected = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "f_1",
            too_deep.data_type().clone(),
            true,
        )])),
        vec![too_deep],
    )
    .unwrap();
    assert!(matches!(
        super::flat_probe::FlatInput::inspect(&rejected),
        Err(StorageError::Unsupported(_))
    ));
    let fields: Vec<_> = (0..128)
        .map(|i| Field::new(format!("f_{i}_{}", "n".repeat(256)), DataType::Binary, true))
        .collect();
    let columns: Vec<ArrayRef> = (0..128)
        .map(|_| Arc::new(BinaryArray::from(vec![Some(b"x".as_slice()), None])) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let (bytes, rows) = super::flat_probe::encode(&session, batch.clone())
        .await
        .unwrap();
    let decoded = codec
        .restore(bytes, batch.schema(), rows as usize)
        .await
        .unwrap();
    assert_eq!(batch, decoded);
}

#[tokio::test]
async fn flat_probe_checks_all_capacities_before_encoding_or_output() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;

    use crate::common::config::{FlatEncodingBound, FlatWriteLimits};
    let session = vortex::session::VortexSession::default().with_handle(TokioRuntime::current());
    let batch = physical_batch().slice(0, 1);
    assert!(super::flat_probe::FlatInput::inspect(&batch.slice(0, 0)).is_err());
    let input = super::flat_probe::FlatInput::inspect(&batch).unwrap();
    let bound = FlatEncodingBound::derive(
        input.retained_input,
        input.array_nodes,
        input.schema_bytes,
        input.depth,
    )
    .unwrap();
    let exact = FlatWriteLimits {
        file_bytes: bound.file_bytes,
        scratch_bytes: bound.scratch_bytes,
        footer_bytes: bound.footer_bytes,
    };
    for limits in [
        FlatWriteLimits {
            file_bytes: exact.file_bytes - 1,
            ..exact
        },
        FlatWriteLimits {
            scratch_bytes: exact.scratch_bytes - 1,
            ..exact
        },
        FlatWriteLimits {
            footer_bytes: exact.footer_bytes - 1,
            ..exact
        },
    ] {
        let mut output = Vec::new();
        assert!(matches!(
            super::flat_probe::encode_bounded(&session, batch.clone(), &mut output, limits).await,
            Err(StorageError::ResourceExhausted { .. })
        ));
        assert!(output.is_empty());
    }
    let mut output = Vec::new();
    let written = super::flat_probe::encode_bounded(&session, batch, &mut output, exact)
        .await
        .unwrap();
    assert_eq!(output.len() as u64, written.size());
    assert!(written.size() <= exact.file_bytes);
    for args in [
        (u64::MAX, 1, 1, 1),
        (1, u64::MAX, 1, 1),
        (1, 1, u64::MAX, 1),
        (1, 1, 1, 17),
    ] {
        assert!(FlatEncodingBound::derive(args.0, args.1, args.2, args.3).is_err());
    }
}
