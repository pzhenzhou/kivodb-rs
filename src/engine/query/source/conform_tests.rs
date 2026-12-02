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
    let batch = conform::conform(vec![array.clone()], &schema).unwrap();
    assert!(Arc::ptr_eq(batch.column(0), &array));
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
    {
        let values =
            TimestampMicrosecondArray::from(vec![Some(123), None, Some(-7)]).with_timezone("UTC");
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
            "canonical timestamp shares the values buffer"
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
        children.clone().into(),
        vec![integers.clone(), strings.clone()],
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
        Arc::new(Field::new("item", physical.data_type().clone(), true)),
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
    use crate::catalog::TableSpec;
    use crate::common::config::SchemaLimits;
    use crate::common::identity::LogIdentity;
    use crate::storage::relation;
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
    let relation = relation::table_schema(&table);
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

/// Admission owns normalization policy; the reader reports inconsistent state.
#[test]
fn w4_conform_rejects_noncanonical_types_without_copying() {
    let timestamp = Field::new(
        "at",
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        false,
    );
    for timezone in [None, Some("+00:00")] {
        let array: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![123]).with_timezone_opt(timezone));
        corrupt(array, timestamp.clone());
    }
    let canonical: ArrayRef =
        Arc::new(TimestampMicrosecondArray::from(vec![123]).with_timezone("UTC"));
    one(canonical, timestamp);

    let integers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let strings: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let fields = vec![
        Field::new("number", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ];
    let target = Field::new("value", DataType::Struct(fields.clone().into()), false);
    corrupt(
        Arc::new(StructArray::new(
            vec![fields[1].clone(), fields[0].clone()].into(),
            vec![strings.clone(), integers.clone()],
            None,
        )),
        target.clone(),
    );
    for changed in [
        fields[0].clone().with_nullable(true),
        fields[0]
            .clone()
            .with_metadata([("external".into(), "child".into())].into()),
    ] {
        corrupt(
            Arc::new(StructArray::new(
                vec![changed, fields[1].clone()].into(),
                vec![integers.clone(), strings.clone()],
                None,
            )),
            target.clone(),
        );
    }
    one(
        Arc::new(StructArray::new(
            fields.into(),
            vec![integers.clone(), strings],
            None,
        )),
        target,
    );
    let element = Field::new("item", DataType::Int64, false);
    let target = Field::new("items", DataType::List(Arc::new(element.clone())), false);
    for changed in [
        element.clone().with_name("physical"),
        element.clone().with_nullable(true),
        element
            .clone()
            .with_metadata([("external".into(), "item".into())].into()),
    ] {
        corrupt(
            Arc::new(ListArray::new(
                Arc::new(changed),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
                integers.clone(),
                None,
            )),
            target.clone(),
        );
    }
    one(
        Arc::new(ListArray::new(
            Arc::new(element),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
            integers,
            None,
        )),
        target,
    );
}

fn corrupt(array: ArrayRef, target: Field) {
    let result = conform::conform(vec![array], &Arc::new(Schema::new(vec![target.clone()])));
    let Err(EngineError::Corruption { reason }) = result else {
        panic!("expected Corruption, got {result:?}")
    };
    assert!(
        reason.contains(target.name()) && reason.contains("actual") && reason.contains("expected"),
        "{reason}"
    );
}
