use tokio::runtime::Builder;
use tokio::sync::Semaphore;

use super::super::variant::EXTENSION;
use super::*;
use crate::common::config::DynamicLimits;

fn converted(field: &Field, array: &ArrayRef) -> (Field, ArrayRef) {
    super::super::convert_dynamic(field, array, &DynamicLimits::default()).unwrap()
}

#[test]
fn dynamic_typed_conversion_preserves_values_through_files_and_wal_restart() {
    use crate::common::config::WalConfig;
    use crate::wal::{
        AppendGroup, DecidedRecord, LogIdentity, Mutation, MutationKind, OperationResult,
        OperationStatus, RecordBody, RecoveryBaseline, RecoveryReader, RevisionToken,
        SchemaDefinition, WalStorage, WalStore,
    };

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
            effect_digest: None,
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
    let capacity = Arc::new(Semaphore::new(1));
    let permit = Arc::new(capacity.clone().try_acquire_owned().unwrap());
    let replayed = super::super::retain_reservation(replayed, permit).unwrap();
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
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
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
            EXTENSION.into(),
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
            super::super::convert_dynamic_batch(&input, &DynamicLimits::default()).unwrap();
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
    let unsigned = Arc::new(UInt64Array::from(vec![None])) as ArrayRef;
    assert!(matches!(
        super::super::convert_dynamic(
            &Field::new("v", DataType::UInt64, true),
            &unsigned,
            &DynamicLimits::default()
        ),
        Err(StorageError::Unsupported(_))
    ));
    let negative_scale: ArrayRef = Arc::new(
        Decimal128Array::from(vec![None])
            .with_precision_and_scale(12, -1)
            .unwrap(),
    );
    assert!(matches!(
        super::super::convert_dynamic(
            &Field::new("v", negative_scale.data_type().clone(), true),
            &negative_scale,
            &DynamicLimits::default(),
        ),
        Err(StorageError::Unsupported(_))
    ));
    let values = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
    assert!(matches!(
        super::super::convert_dynamic(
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
        super::super::convert_dynamic(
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
        super::super::convert_dynamic(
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
        super::super::convert_dynamic(
            &Field::new("v", timestamp.data_type().clone(), false),
            &timestamp,
            &DynamicLimits::default()
        ),
        Err(StorageError::InvalidInput(_))
    ));
}

#[test]
fn dynamic_decimal_width_depends_on_coefficient_and_scale() {
    for p in 1..=38u8 {
        let edge = 10_i128.pow(u32::from(p)) - 1;
        for scale in [p.min(2), p, 0] {
            let input: ArrayRef = Arc::new(
                Decimal128Array::from(vec![None, Some(0), Some(-edge), Some(edge)])
                    .with_precision_and_scale(p, scale as i8)
                    .unwrap(),
            );
            let (_, value) = converted(
                &Field::new("value", input.data_type().clone(), true),
                &input,
            );
            let value = value.as_any().downcast_ref::<StructArray>().unwrap();
            assert!(value.is_null(0));
            for (row, coefficient) in [(1, 0), (2, -edge), (3, edge)] {
                let digits = if matches!(p, 9 | 18 | 38) || coefficient != 0 {
                    p
                } else {
                    scale
                };
                let expected_width = if digits <= 9 {
                    4
                } else if digits <= 18 {
                    8
                } else {
                    16
                };
                let (width, actual, s) = match variant_at(value, row) {
                    Variant::Decimal4(v) => (4, i128::from(v.integer()), v.scale()),
                    Variant::Decimal8(v) => (8, i128::from(v.integer()), v.scale()),
                    Variant::Decimal16(v) => (16, v.integer(), v.scale()),
                    other => panic!("unexpected {other:?}"),
                };
                assert_eq!(
                    (width, actual, s),
                    (expected_width, coefficient, scale),
                    "precision {p}"
                );
            }
        }
    }
}
