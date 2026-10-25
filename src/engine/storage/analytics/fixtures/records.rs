use std::{iter, slice};

use super::*;
use crate::object_store;
use crate::wal::OperationStatus;

#[test]
fn original_result_ipc_fixture_preserves_tags_nullability_and_full_width_outcomes() {
    use arrow_array::Array;
    use arrow_buffer::NullBuffer;
    let schema = result_schema();
    let D::Struct(object_fields) = schema.field(3).data_type() else {
        panic!("schema object type")
    };
    let object: ArrayRef = Arc::new(StructArray::new(
        object_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec!["rust-analytics-1/schema", "", ""])),
            Arc::new(StringArray::from(vec!["confirmed", "", ""])),
            Arc::new(UInt64Array::from(vec![1024, 0, 0])),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([[1; 32], [0; 32], [0; 32]].into_iter())
                    .unwrap(),
            ),
            Arc::new(UInt8Array::from(vec![ObjectKind::Schema as u8, 0, 0])),
            Arc::new(UInt64Array::from(vec![1, 0, 0])),
        ],
        Some(NullBuffer::from(vec![true, false, false])),
    ));
    let request = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [None, Some([255; 32]), Some([254; 32])].into_iter(),
        32,
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt64Array::from(vec![
                u64::MAX - 2,
                u64::MAX - 1,
                u64::MAX,
            ])),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[2; 32]; 3].into_iter()).unwrap()),
            Arc::new(UInt8Array::from(vec![
                ResultKind::Schema as u8,
                ResultKind::Data as u8,
                ResultKind::Data as u8,
            ])),
            object,
            Arc::new(StringArray::from(vec![
                None,
                Some("success"),
                Some("condition-not-met"),
            ])),
            Arc::new(request),
            Arc::new(UInt8Array::from(vec![
                None,
                Some(status_tag(OperationStatus::Succeeded)),
                Some(status_tag(OperationStatus::ConditionNotMet)),
            ])),
            Arc::new(UInt64Array::from(vec![None, Some(u64::MAX), Some(0)])),
            Arc::new(UInt64Array::from(vec![
                None,
                Some(u64::MAX - 1),
                Some(u64::MAX),
            ])),
            Arc::new(UInt64Array::from(vec![
                None,
                Some(u64::MAX - 1),
                Some(u64::MAX),
            ])),
        ],
    )
    .unwrap();
    let bytes = pack(slice::from_ref(&batch)).unwrap();
    assert!(bytes.starts_with(b"ARROW1"));
    let decoded = FileReader::try_new(Cursor::new(bytes), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(decoded, batch);
    assert!(!decoded.column(3).is_null(0));
    assert!(decoded.column(3).is_null(1));
    for column in 4..10 {
        assert!(decoded.column(column).is_null(0));
    }
    let first = Coverage::new(u64::MAX - 2, u64::MAX - 2, 1, 0, 1).unwrap();
    let second = Coverage::new(u64::MAX - 1, u64::MAX, 2, 2, 0).unwrap();
    assert_eq!(
        first.append(second).unwrap().fields(),
        [u64::MAX - 2, u64::MAX, 3, 2, 1]
    );
}

#[test]
fn selection_ipc_fixture_preserves_binary_payloads_and_exclusive_nullability() {
    use arrow_array::Array;
    use arrow_buffer::NullBuffer;
    let mut bitmap = Vec::new();
    roaring::RoaringBitmap::from_iter([0, 65535])
        .serialize_into(&mut bitmap)
        .unwrap();
    let payloads = [
        SelectionPayload::All,
        SelectionPayload::Ranges(vec![(0, 1), (65535, 65536)]),
        SelectionPayload::Positions(vec![0, 65535]),
        SelectionPayload::Bitmap(bitmap.clone()),
    ];
    let schema = selection_schema();
    let D::List(range_item) = schema.field(10).data_type() else {
        panic!()
    };
    let D::Struct(range_fields) = range_item.data_type() else {
        panic!()
    };
    let ranges = StructArray::new(
        range_fields.clone(),
        vec![
            Arc::new(UInt32Array::from(vec![0, 65535])),
            Arc::new(UInt32Array::from(vec![1, 65536])),
        ],
        None,
    );
    let ranges = ListArray::new(
        range_item.clone(),
        OffsetBuffer::new(vec![0, 0, 2, 2, 2].into()),
        Arc::new(ranges),
        Some(NullBuffer::from(vec![false, true, false, false])),
    );
    let D::List(position_item) = schema.field(11).data_type() else {
        panic!()
    };
    let positions = ListArray::new(
        position_item.clone(),
        OffsetBuffer::new(vec![0, 0, 0, 2, 2].into()),
        Arc::new(UInt16Array::from(vec![0, 65535])),
        Some(NullBuffer::from(vec![false, false, true, false])),
    );
    let input = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["t"; 4])),
            Arc::new(StringArray::from(vec!["h"; 4])),
            Arc::new(StringArray::from(vec!["file"; 4])),
            Arc::new(UInt64Array::from(vec![65536; 4])),
            Arc::new(UInt64Array::from(vec![0; 4])),
            Arc::new(UInt64Array::from(vec![0; 4])),
            Arc::new(UInt64Array::from(vec![65536; 4])),
            Arc::new(UInt64Array::from(vec![65536, 2, 2, 2])),
            Arc::new(UInt8Array::from(
                payloads
                    .iter()
                    .map(SelectionPayload::tag)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(UInt64Array::from(vec![1; 4])),
            Arc::new(ranges),
            Arc::new(positions),
            Arc::new(BinaryArray::from(vec![
                None,
                None,
                None,
                Some(bitmap.as_slice()),
            ])),
        ],
    )
    .unwrap();
    let bytes = pack(slice::from_ref(&input)).unwrap();
    let output = FileReader::try_new(Cursor::new(bytes), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(input, output);
    for (row, payload) in payloads.iter().enumerate() {
        payload
            .validate(65536, if row == 0 { 65536 } else { 2 })
            .unwrap();
        for column in 10..=12 {
            assert_eq!(
                output.column(column).is_valid(row),
                row + 9 == column && row != 0
            );
        }
    }
    let recovered = output
        .column(12)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    SelectionPayload::Bitmap(recovered.value(3).to_vec())
        .validate(65536, 2)
        .unwrap();
    assert!(
        SelectionPayload::Bitmap(recovered.value(3).to_vec())
            .validate(65535, 2)
            .is_err()
    );
}

#[test]
fn parent_ipc_freezes_final_child_pack_identity_and_child_minimum_separators() {
    use arrow_array::{Array, new_null_array};
    fn freeze(input: RecordBatch, key: &str, version: &str) -> (Vec<u8>, PageRef) {
        let bytes = pack(slice::from_ref(&input)).unwrap();
        let end = bytes.len() - 10;
        let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        let footer_bytes = &bytes[end - len..end];
        let footer = arrow_ipc::root_as_footer(footer_bytes).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        let start = block.offset() as usize;
        let size = block.metaDataLength() as usize + block.bodyLength() as usize;
        let object = Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/{key}"),
                version.into(),
                bytes.len() as u64,
                object_store::digest(&bytes),
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackRef::new(
                object,
                ByteRange::new((end - len) as u64, len as u64, bytes.len() as u64).unwrap(),
                object_store::digest(footer_bytes),
            )
            .unwrap(),
        );
        let reference = PageRef::new(
            pack,
            ByteRange::new(start as u64, size as u64, bytes.len() as u64).unwrap(),
            object_store::digest(&bytes[start..start + size]),
            schema_identity(&input.schema()).unwrap(),
            1 << 20,
            input.num_rows() as u64,
            SubtreeSummary::Count(input.num_rows() as u64),
        )
        .unwrap();
        (bytes, reference)
    }
    fn reference_array(field: &Field, refs: &[PageRef]) -> ArrayRef {
        let name = field.name().as_str();
        match field.data_type() {
            D::Struct(fields) => Arc::new(StructArray::new(
                fields.clone(),
                fields.iter().map(|f| reference_array(f, refs)).collect(),
                None,
            )),
            D::Utf8 => Arc::new(StringArray::from_iter_values(refs.iter().map(
                |r| match name {
                    "key" => r.pack().object().key(),
                    "version" => r.pack().object().version(),
                    _ => panic!(),
                },
            ))),
            D::UInt8 => Arc::new(UInt8Array::from(vec![
                ObjectKind::DirectoryPack as u8;
                refs.len()
            ])),
            D::UInt64 => Arc::new(UInt64Array::from(
                refs.iter()
                    .map(|r| match name {
                        "format_version" => 1,
                        "footer_offset" => r.pack().footer().offset(),
                        "footer_length" => r.pack().footer().length(),
                        "offset" => r.range().offset(),
                        "length" => r.range().length(),
                        "decoded_bytes" => r.decoded_bytes(),
                        "entry_count" | "count" => r.entries(),
                        _ => panic!("{name}"),
                    })
                    .collect::<Vec<_>>(),
            )),
            D::FixedSizeBinary(32) => Arc::new(
                FixedSizeBinaryArray::try_from_iter(refs.iter().map(|r| match name {
                    "footer_sha256" => r.pack().footer_digest(),
                    "sha256" => r.digest(),
                    "schema" => r.schema(),
                    _ => panic!(),
                }))
                .unwrap(),
            ),
            _ if field.is_nullable() => new_null_array(field.data_type(), refs.len()),
            _ => panic!("{name}"),
        }
    }
    // Object fields need the whole-pack identity, not the page's digest/length.
    fn parent(refs: &[PageRef], keys: &[Vec<u8>]) -> RecordBatch {
        let schema = page_schema(&binding(DirectoryKind::Operation, 1)).unwrap();
        let D::Struct(fields) = schema.field(1).data_type() else {
            panic!()
        };
        let mut columns: Vec<ArrayRef> = fields
            .iter()
            .map(|f| {
                if f.name() == "summary" {
                    let D::Struct(summary) = f.data_type() else {
                        panic!()
                    };
                    Arc::new(StructArray::new(
                        summary.clone(),
                        summary
                            .iter()
                            .map(|f| {
                                if f.name() == "count" {
                                    reference_array(f, refs)
                                } else {
                                    new_null_array(f.data_type(), refs.len())
                                }
                            })
                            .collect(),
                        None,
                    )) as ArrayRef
                } else {
                    reference_array(f, refs)
                }
            })
            .collect();
        let D::Struct(object) = fields[0].data_type() else {
            panic!()
        };
        let object_columns = object
            .iter()
            .map(|f| match f.name().as_str() {
                "length" => Arc::new(UInt64Array::from(
                    refs.iter()
                        .map(|r| r.pack().object().length())
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
                "sha256" => Arc::new(
                    FixedSizeBinaryArray::try_from_iter(
                        refs.iter().map(|r| r.pack().object().digest()),
                    )
                    .unwrap(),
                ),
                _ => reference_array(f, refs),
            })
            .collect();
        columns[0] = Arc::new(StructArray::new(object.clone(), object_columns, None));
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BinaryArray::from_iter(
                    keys.iter()
                        .enumerate()
                        .map(|(i, key)| (i != 0).then_some(key.as_slice())),
                )),
                Arc::new(StructArray::new(fields.clone(), columns, None)),
            ],
        )
        .unwrap()
    }
    let leaf_schema = page_schema(&binding(DirectoryKind::Operation, 0)).unwrap();
    let mut children = Vec::new();
    let mut keys = Vec::new();
    for i in 1..=4_u8 {
        let key = vec![i];
        let shape = PageShape {
            rows: 1,
            file_keys: 0,
            key_bytes: 1,
            object_bytes: 4096,
            selection_items: 0,
        };
        let mut columns = batch(leaf_schema.clone(), shape).columns().to_vec();
        columns[0] = Arc::new(BinaryArray::from_iter_values([&key]));
        let D::Struct(object_fields) = leaf_schema.field(1).data_type() else {
            panic!()
        };
        columns[1] = Arc::new(StructArray::new(
            object_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["rust-analytics-1/results"])),
                Arc::new(StringArray::from(vec!["results-version"])),
                Arc::new(UInt64Array::from(vec![1024])),
                Arc::new(FixedSizeBinaryArray::try_from_iter(iter::once([7_u8; 32])).unwrap()),
                Arc::new(UInt8Array::from(vec![ObjectKind::Results as u8])),
                Arc::new(UInt64Array::from(vec![1])),
            ],
            None,
        ));
        columns[2] = Arc::new(UInt64Array::from(vec![0]));
        columns[3] = Arc::new(UInt64Array::from(vec![u64::from(i)]));
        let leaf = RecordBatch::try_new(leaf_schema.clone(), columns).unwrap();
        let (bytes, reference) = freeze(leaf, &format!("child-{i}"), &format!("version-{i}"));
        assert_eq!(
            *reference.pack().object().digest(),
            object_store::digest(&bytes)
        );
        children.push(reference);
        keys.push(key);
    }
    assert!(
        ObjectRef::new(
            "rust-analytics-1/unconfirmed".into(),
            "".into(),
            1,
            [0; 32],
            ObjectKind::DirectoryPack
        )
        .is_err()
    );
    for count in [2, 4] {
        let input = parent(&children[..count], &keys[..count]);
        let (bytes, root) = freeze(input.clone(), "parent", "parent-version");
        let output = FileReader::try_new(Cursor::new(bytes), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(output, input);
        assert_ne!(
            root.pack().object().digest(),
            children[0].pack().object().digest()
        );
        // Separators name child minima; equality goes to that child.
        assert!(output.column(0).is_null(0));
        for probe in 0..=count as u8 {
            let index = keys[1..count].partition_point(|k| k.as_slice() <= [probe].as_slice());
            assert_eq!(index, usize::from(probe.saturating_sub(1)));
        }
        let refs = output
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let objects = refs
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let versions = objects
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (i, child) in children.iter().take(count).enumerate() {
            assert_eq!(versions.value(i), child.pack().object().version());
        }
    }
}

#[test]
fn primary_leaf_ipc_shares_one_file_key_table_and_has_nonnull_locations() {
    use arrow_array::Array;
    use arrow_buffer::NullBuffer;
    let schema = page_schema(&binding(DirectoryKind::Primary, 0)).unwrap();
    let shape = PageShape {
        rows: 3,
        file_keys: 1,
        key_bytes: 8,
        object_bytes: 4096,
        selection_items: 0,
    };
    let mut columns = batch(schema.clone(), shape).columns().to_vec();
    columns[0] = Arc::new(BinaryArray::from_iter_values([b"a", b"b", b"c"]));
    let D::Struct(location) = schema.field(2).data_type() else {
        panic!()
    };
    columns[2] = Arc::new(StructArray::new(
        location.clone(),
        vec![
            Arc::new(UInt32Array::from(vec![0, 0, 0])),
            Arc::new(UInt64Array::from(vec![0, 1, 0])),
        ],
        None,
    ));
    let table = columns[3].as_any().downcast_ref::<ListArray>().unwrap();
    columns[3] = Arc::new(ListArray::new(
        match schema.field(3).data_type() {
            D::List(child) => child.clone(),
            _ => panic!(),
        },
        table.offsets().clone(),
        table.values().clone(),
        Some(NullBuffer::from(vec![true, false, false])),
    ));
    let input = RecordBatch::try_new(schema, columns).unwrap();
    let bytes = pack(slice::from_ref(&input)).unwrap();
    let output = FileReader::try_new(Cursor::new(bytes), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(input, output);
    let table = output
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(table.value_length(0), 1);
    assert!(table.is_null(1) && table.is_null(2));
    let locations = output
        .column(2)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let refs = locations
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let ordinals = locations
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!((refs.value(0), refs.value(1)), (0, 0));
    assert_eq!((ordinals.value(0), ordinals.value(1)), (0, 1));
    assert_eq!(locations.null_count(), 0);
    // The descriptor uses the separate maximum-allocation fixture. This case
    // verifies table placement and locations, not remote descriptor existence.
}
