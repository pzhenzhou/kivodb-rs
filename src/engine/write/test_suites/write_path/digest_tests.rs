//! Dynamic Put identity and replay at the encoded input boundary.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Schema};

use crate::common::config::DynamicLimits;
use crate::storage;
use crate::write::tests::definition;
use crate::write::{allocation_probe, input};

const EMPTY: &[u8] = &[1, 0, 0];
// Dictionary order b, a, x. The object stores a then b and never uses x.
const NAMES: &[u8] = &[1, 3, 0, 1, 2, 3, b'b', b'a', b'x'];
const OBJECT: &[u8] = &[2, 2, 1, 0, 0, 1, 2, 4, 8];

fn encoded(names: &[u8], data: &[&[u8]], validity: Option<NullBuffer>) -> RecordBatch {
    let field = storage::variant_field("value", true);
    let DataType::Struct(fields) = field.data_type() else {
        panic!()
    };
    let children: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(
            names,
            data.len(),
        ))),
        Arc::new(BinaryArray::from_iter_values(data.iter().copied())),
    ];
    let array = StructArray::new(fields.clone(), children, validity);
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false), field]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..data.len() as i64)),
            Arc::new(array),
        ],
    )
    .unwrap()
}

#[test]
fn dynamic_digest_golden_and_replay() {
    // Nested list and object plus every admitted primitive tag. Cross the
    // staging boundary with a single large binary value.
    let mut data = vec![vec![3, 1, 0, OBJECT.len() as u8]];
    data[0].extend_from_slice(OBJECT);
    for (tag, width) in [
        (0, 0),
        (1, 0),
        (2, 0),
        (3, 1),
        (4, 2),
        (5, 4),
        (6, 8),
        (7, 8),
        (8, 5),
        (9, 9),
        (10, 17),
        (12, 8),
        (13, 8),
        (14, 4),
        (18, 8),
        (19, 8),
    ] {
        let mut item = vec![tag << 2];
        item.resize(width + 1, 0);
        data.push(item);
    }
    data.push(vec![5, b'a']);
    data.push(vec![64, 1, 0, 0, 0, b'z']);
    let mut binary = vec![60, 0, 2, 0, 0];
    binary.resize(517, 0xab);
    data.push(binary);
    let slices = data.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let def = definition("one");
    let limits = DynamicLimits::default();
    let (payload, mutations, digest) =
        input::prepare(&def, encoded(NAMES, &slices, None), &limits).unwrap();
    assert_eq!(
        input::recovered_effects(&def, &payload, &limits).unwrap(),
        (mutations, digest)
    );
    // Captured before buffering and streaming object fields.
    assert_eq!(
        digest,
        [
            165, 128, 177, 115, 226, 255, 73, 161, 101, 93, 14, 188, 178, 55, 178, 91, 69, 209, 41,
            228, 4, 136, 19, 65, 188, 76, 184, 153, 142, 28, 170, 164
        ]
    );
}

#[test]
fn dynamic_compact_ownership_and_allocations() {
    let limits = DynamicLimits::default();
    let batch = encoded(NAMES, &[OBJECT; 100], None);
    allocation_probe::start();
    let normalized = storage::convert_dynamic_batch(&batch, &limits).unwrap();
    let allocations = allocation_probe::stop();
    // One framing span vector per object plus a fixed batch overhead.
    assert!(Arc::ptr_eq(batch.column(1), normalized.column(1)));
    assert!(allocations.calls < 200, "{allocations:?}");
}

#[test]
fn dynamic_object_order_and_null_identity() {
    let def = definition("one");
    let limits = DynamicLimits::default();
    let digest = |batch| input::prepare(&def, batch, &limits).unwrap().2;
    let (valid, _, expected) =
        input::prepare(&def, encoded(NAMES, &[OBJECT], None), &limits).unwrap();
    let ordered = &[1, 2, 0, 1, 2, b'a', b'b'];
    // Object payload offsets need not follow field order.
    let reversed = &[2, 2, 0, 1, 1, 0, 2, 8, 4];
    assert_eq!(digest(encoded(ordered, &[reversed], None)), expected);
    for ids in [[0, 1], [1, 1]] {
        let mut corrupt = OBJECT.to_vec();
        corrupt[2..4].copy_from_slice(&ids);
        let batch = encoded(NAMES, &[&corrupt], None);
        let replay = RecordBatch::try_new(valid.schema(), batch.columns().to_vec()).unwrap();
        assert!(input::prepare(&def, batch, &limits).is_err());
        assert!(input::recovered_effects(&def, &replay, &limits).is_err());
    }
    let explicit = digest(encoded(EMPTY, &[&[0]], None));
    let null = encoded(EMPTY, &[&[255]], Some(NullBuffer::new_null(1)));
    let (normalized, _, container) = input::prepare(&def, null, &limits).unwrap();
    assert_ne!(container, explicit);
    let value = normalized.column(1).as_struct();
    assert!(value.is_null(0));
    for child in value.columns() {
        assert!(child.is_valid(0));
        assert!(child.as_binary::<i32>().value(0).is_empty());
    }
    assert_eq!(
        input::recovered_effects(&def, &normalized, &limits)
            .unwrap()
            .1,
        container
    );
}

#[test]
fn dynamic_floating_identity() {
    let def = definition("one");
    for tag in [7, 14] {
        let prepare = |number: f64| {
            let mut raw = vec![tag << 2];
            if tag == 7 {
                raw.extend_from_slice(&number.to_le_bytes());
            } else {
                raw.extend_from_slice(&(number as f32).to_le_bytes());
            }
            input::prepare(
                &def,
                encoded(EMPTY, &[&raw], None),
                &DynamicLimits::default(),
            )
        };
        assert_eq!(prepare(-0.0).unwrap().2, prepare(0.0).unwrap().2);
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(prepare(value).is_err());
        }
    }
}

#[test]
fn dynamic_slices_detach_parent_buffers() {
    let batch = encoded(NAMES, &[OBJECT; 8192], None);
    let limits = DynamicLimits::default();
    for start in [0, 4096, 8191] {
        let slice = batch.column(1).slice(start, 1);
        let (field, output) =
            storage::convert_dynamic(batch.schema_ref().field(1), &slice, &limits).unwrap();
        let single = |array| {
            RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![array]).unwrap()
        };
        assert_eq!(output.to_data(), slice.to_data());
        assert!(input::input_bytes(&single(output)) * 32 < input::input_bytes(&single(slice)));
    }
}

#[test]
fn dynamic_encoded_bounds_and_framing() {
    let batch = encoded(NAMES, &[OBJECT; 2], None);
    for limits in [
        DynamicLimits {
            max_rows: 1,
            ..Default::default()
        },
        DynamicLimits {
            max_input_bytes: 32,
            ..Default::default()
        },
        DynamicLimits {
            max_output_bytes: 64,
            ..Default::default()
        },
        DynamicLimits {
            max_fields: 2,
            ..Default::default()
        },
        DynamicLimits {
            max_name_bytes: 2,
            ..Default::default()
        },
        DynamicLimits {
            max_nodes: 5,
            ..Default::default()
        },
    ] {
        assert!(storage::convert_dynamic_batch(&batch, &limits).is_err());
    }
    let nested = encoded(NAMES, &[&[3, 1, 0, 5, 3, 1, 0, 1, 0]], None);
    let depth = DynamicLimits {
        max_depth: 1,
        ..Default::default()
    };
    assert!(storage::convert_dynamic_batch(&nested, &depth).is_err());
    let string = encoded(EMPTY, &[&[9, b'a', b'b']], None);
    let scalar = DynamicLimits {
        max_scalar_bytes: 1,
        ..Default::default()
    };
    assert!(storage::convert_dynamic_batch(&string, &scalar).is_err());
    let malformed: &[(&[u8], &[u8])] = &[
        (&[1, 0, 0, 0], &[0]),
        (EMPTY, &[0, 0]),
        (EMPTY, &[5, 255]),
        (&[1, 1, 0, 1, 255], &[0]),
        (&[1, 2, 0, 1, 2, 0xc3, 0xa9], &[0]),
        (EMPTY, &[44, 0, 0, 0, 0]),
        (EMPTY, &[3, 1, 2, 1, 0]),
        (NAMES, &[2, 2, 1, 0, 0, 0, 2, 4, 8]),
    ];
    for &(metadata, value) in malformed {
        let invalid = encoded(metadata, &[value], None);
        assert!(storage::convert_dynamic_batch(&invalid, &DynamicLimits::default()).is_err());
    }
}

#[test]
fn dynamic_disallows_nullable_binary_children() {
    let batch = encoded(EMPTY, &[&[0]], None);
    for index in 0..2 {
        let value = batch.column(1).as_struct();
        let mut fields = value.fields().to_vec();
        let mut columns = value.columns().to_vec();
        columns[index] = Arc::new(BinaryArray::new_null(1));
        assert!(StructArray::try_new(value.fields().clone(), columns.clone(), None).is_err());
        fields[index] = Arc::new(fields[index].as_ref().clone().with_nullable(true));
        let invalid: ArrayRef = Arc::new(StructArray::new(fields.into(), columns, None));
        let field = batch
            .schema_ref()
            .field(1)
            .clone()
            .with_data_type(invalid.data_type().clone());
        assert!(storage::convert_dynamic(&field, &invalid, &DynamicLimits::default()).is_err());
    }
}
