//! Canonical types and explicit corruption at the relation boundary.
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, Int32Array, Int64Array, ListArray, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use super::conform;
use crate::domain::error::EngineError;
use crate::storage;

fn one(array: ArrayRef, field: Field) -> ArrayRef {
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = conform::conform(vec![array], &schema).unwrap();
    assert_eq!(batch.schema(), schema);
    batch.column(0).clone()
}

#[test]
fn a3_conform_canonical_types_and_corruption() {
    let dictionary: DictionaryArray<Int8Type> = [Some("a"), None, Some("b"), Some("a")]
        .into_iter()
        .collect();
    let schema = Arc::new(Schema::new(vec![Field::new("label", DataType::Utf8, true)]));
    assert!(matches!(
        conform::conform(vec![Arc::new(dictionary)], &schema),
        Err(EngineError::Corruption { .. })
    ));
    for timezone in [None, Some("UTC"), Some("+00:00")] {
        let values = TimestampMicrosecondArray::from(vec![Some(123), None, Some(-7)])
            .with_timezone_opt(timezone);
        let pointer = values.values().as_ptr();
        let actual = one(
            Arc::new(values),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        );
        let actual = actual
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(
            actual.values().as_ptr(),
            pointer,
            "timezone mapping shares the values buffer"
        );
        assert_eq!(
            actual.iter().collect::<Vec<_>>(),
            vec![Some(123), None, Some(-7)]
        );
    }
    let integers: ArrayRef = Arc::new(Int64Array::from(vec![3, 5, 7]));
    let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let children = vec![
        Arc::new(Field::new("number", DataType::Int64, false)),
        Arc::new(Field::new("text", DataType::Utf8, false)),
    ];
    let physical = StructArray::new(
        vec![children[1].clone(), children[0].clone()].into(),
        vec![strings.clone(), integers.clone()],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let actual = one(
        Arc::new(physical.clone()),
        Field::new("nested", DataType::Struct(children.clone().into()), true),
    );
    let actual = actual.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(actual.nulls(), physical.nulls());
    assert!(Arc::ptr_eq(actual.column(0), &integers));
    assert!(Arc::ptr_eq(actual.column(1), &strings));

    let list = ListArray::new(
        Arc::new(Field::new("physical", physical.data_type().clone(), true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3])),
        Arc::new(physical),
        Some(NullBuffer::from(vec![true, false])),
    );
    let actual = one(
        Arc::new(list.clone()),
        Field::new(
            "list",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(children.into()),
                true,
            ))),
            true,
        ),
    );
    let actual = actual.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(
        actual.offsets().inner().as_ptr(),
        list.offsets().inner().as_ptr()
    );
    assert_eq!(actual.nulls(), list.nulls());

    let field = storage::variant_field("value", true);
    let DataType::Struct(children) = field.data_type() else {
        panic!("Variant type");
    };
    let binary: ArrayRef = Arc::new(BinaryArray::from(vec![b"x".as_slice()]));
    let variant = StructArray::new(children.clone(), vec![binary.clone(), binary], None);
    one(Arc::new(variant), field);

    let text: ArrayRef = Arc::new(StringArray::from(vec!["not binary"]));
    let invalid_variant = StructArray::new(
        vec![
            Field::new("metadata", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]
        .into(),
        vec![text.clone(), text],
        None,
    );
    for (array, target) in [
        (
            Arc::new(invalid_variant) as ArrayRef,
            storage::variant_field("value", true),
        ),
        (
            Arc::new(Int64Array::from(vec![None])) as ArrayRef,
            Field::new("required", DataType::Int64, false),
        ),
        (
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Field::new("wrong", DataType::Int64, true),
        ),
        (
            Arc::new(TimestampMicrosecondArray::from(vec![1]).with_timezone("Asia/Shanghai"))
                as ArrayRef,
            Field::new(
                "zone",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ),
    ] {
        let result = conform::conform(vec![array], &Arc::new(Schema::new(vec![target])));
        assert!(
            matches!(result, Err(EngineError::Corruption { .. })),
            "{result:?}"
        );
    }
}

#[test]
fn a3_file_schema_uses_field_ids_and_storage_types() {
    use super::table;
    use crate::catalog::TableSpec;
    use crate::common::config::SchemaLimits;
    use crate::common::identity::LogIdentity;
    let spec:TableSpec=serde_json::from_value(serde_json::json!({"name":"schema","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let table = spec
        .compile(
            LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap();
    let relation = table::table_schema(&table);
    let physical = conform::file_schema(&table, &relation);
    let stored = storage::storage_schema(&relation);
    assert_eq!(physical.fields().len(), table.fields().len());
    for ((actual, declared), expected) in physical
        .fields()
        .iter()
        .zip(table.fields())
        .zip(stored.fields())
    {
        assert_eq!(actual.name(), &format!("f_{}", declared.id));
        assert_eq!(actual.data_type(), expected.data_type());
        assert_eq!(actual.metadata(), expected.metadata());
    }
}
