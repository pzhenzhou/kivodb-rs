use arrow_array::NullArray;

use super::super::variant::EXTENSION;
use super::*;

pub(super) fn variant_column() -> (Field, ArrayRef) {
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
            ("ARROW:extension:name".into(), EXTENSION.into()),
            ("ARROW:extension:metadata".into(), String::new()),
            ("kivodb.variant_encoding".into(), "parquet.variant/1".into()),
            ("kivodb.field_id".into(), "73".into()),
        ]),
    );
    (field, Arc::new(array.finish()))
}

pub(super) fn physical_batch() -> RecordBatch {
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
    columns.push(Arc::new(NullArray::new(8)));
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

/// `physical_batch` repeated past one Vortex row block (8192 rows by default),
/// so every column spans more than one written chunk.
pub(super) fn over_block_batch() -> RecordBatch {
    let batch = physical_batch();
    let copies = vec![batch.clone(); 1025];
    arrow_select::concat::concat_batches(&batch.schema(), &copies).unwrap()
}

pub(super) fn assert_values(expected: &RecordBatch, actual: &RecordBatch) {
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

pub(super) fn variant_at(array: &StructArray, row: usize) -> Variant<'_, '_> {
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
