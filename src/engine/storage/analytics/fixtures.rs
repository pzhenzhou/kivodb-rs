//! Local format fixtures. This is not a remote reader or a production pack writer.
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, FixedSizeBinaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow_ipc::reader::{FileDecoder, FileReader};
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType as D, Field, SchemaRef};

use super::*;

struct StoredPage {
    bytes: bytes::Bytes,
    binding: PageSchema,
}
/// Pages stored as single-block fixture packs: exact IPC block bytes behind
/// controlled references. Every read decodes and verifies the bytes again,
/// as a remote source would. This is not a pack writer or an S3 reader.
pub(crate) struct StoredPages {
    pages: std::collections::HashMap<Arc<PageRef>, StoredPage>,
    key_cap: usize,
    caps: crate::common::config::ArtifactCaps,
}
impl StoredPages {
    pub(crate) fn new(key_cap: usize, caps: crate::common::config::ArtifactCaps) -> Self {
        Self {
            pages: Default::default(),
            key_cap,
            caps,
        }
    }

    /// Encode `page` and return the reference that its parent records.
    pub(crate) fn store(&mut self, page: &page::Page) -> Arc<PageRef> {
        self.store_with_version(page, "fixture-v1".into())
    }

    /// As `store`, with a chosen pack version token.
    pub(crate) fn store_with_version(
        &mut self,
        page: &page::Page,
        version: String,
    ) -> Arc<PageRef> {
        let frozen = page.encode().unwrap();
        let length = frozen.bytes().len() as u64;
        let object = Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/fixture/{}", self.pages.len()),
                version,
                length + 128,
                [0; 32],
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackRef::new(
                object,
                ByteRange::new(length + 8, 100, length + 128).unwrap(),
                [0; 32],
            )
            .unwrap(),
        );
        let reference = Arc::new(
            PageRef::new(
                pack,
                ByteRange::new(8, length, length + 128).unwrap(),
                frozen.digest(),
                frozen.schema(),
                page.bounds().decoded,
                page.shape().rows,
                page.summary().clone(),
            )
            .unwrap(),
        );
        self.pages.insert(
            reference.clone(),
            StoredPage {
                bytes: frozen.bytes().clone(),
                binding: page.binding().clone(),
            },
        );
        reference
    }

    pub(crate) fn verified(
        &self,
        reference: &Arc<PageRef>,
    ) -> Result<page::VerifiedPage, FormatError> {
        let stored = self
            .pages
            .get(reference)
            .ok_or(FormatError::Corruption("missing fixture page"))?;
        page::VerifiedPage::decode(
            reference.clone(),
            stored.bytes.clone(),
            stored.binding.clone(),
            self.key_cap,
            self.caps,
        )
    }

    pub(crate) fn level(&self, reference: &PageRef) -> u8 {
        self.pages[reference].binding.level
    }

    pub(crate) fn references(&self) -> impl Iterator<Item = &Arc<PageRef>> {
        self.pages.keys()
    }

    /// Every stored page, decoded and verified, for in-memory traversals.
    pub(crate) fn page_set(&self) -> tree::PageSet {
        let mut set = tree::PageSet::default();
        for reference in self.pages.keys() {
            set.insert(self.verified(reference).unwrap());
        }
        set
    }
}

/// Admit exactly `shape.rows` rows with no reference-recorded decoded limit.
fn expect(shape: PageShape) -> PageExpectation {
    PageExpectation {
        rows: shape.rows,
        decoded_bytes: u64::MAX,
    }
}

fn maximum(field: &Field, rows: usize, shape: PageShape) -> ArrayRef {
    match field.data_type() {
        D::UInt8 => Arc::new(UInt8Array::from(vec![1; rows])),
        D::UInt16 => Arc::new(UInt16Array::from(vec![65535; rows])),
        D::UInt32 => Arc::new(UInt32Array::from(vec![u32::MAX; rows])),
        D::UInt64 => Arc::new(UInt64Array::from(vec![u64::MAX; rows])),
        D::FixedSizeBinary(32) => {
            Arc::new(FixedSizeBinaryArray::try_from_iter((0..rows).map(|_| [255; 32])).unwrap())
        }
        D::Utf8 => {
            let cap = match field.name().as_str() {
                "key" | "version" => shape.object_bytes as usize,
                _ => 256,
            };
            let value = "x".repeat(cap);
            Arc::new(StringArray::from_iter_values((0..rows).map(|_| &value)))
        }
        D::Binary => {
            let cap = if field.name() == "bitmap" {
                131072
            } else {
                shape.key_bytes as usize
            };
            let value = vec![255; cap];
            Arc::new(BinaryArray::from_iter_values((0..rows).map(|_| &value)))
        }
        D::Struct(fields) => Arc::new(StructArray::new(
            fields.clone(),
            fields.iter().map(|f| maximum(f, rows, shape)).collect(),
            None,
        )),
        D::List(child) => {
            let count = if field.name() == "file_keys" {
                shape.file_keys
            } else {
                shape.selection_items
            } as usize;
            let values = maximum(child, count, shape);
            let mut offsets = vec![0];
            offsets.extend((0..rows).map(|_| count as i32));
            Arc::new(ListArray::new(
                child.clone(),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                values,
                None,
            ))
        }
        other => panic!("unsupported fixture type {other:?}"),
    }
}
fn batch(schema: SchemaRef, shape: PageShape) -> RecordBatch {
    let columns = schema
        .fields()
        .iter()
        .map(|f| maximum(f, shape.rows as usize, shape))
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}
fn pack(batches: &[RecordBatch]) -> Result<Vec<u8>, FormatError> {
    let mut bytes = Vec::new();
    let schema = batches[0].schema();
    let mut writer = FileWriter::try_new(&mut bytes, &schema).unwrap();
    for batch in batches {
        if batch.schema() != schema {
            return Err(FormatError::Corruption("mixed pack schema"));
        }
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    Ok(bytes)
}
fn binding(directory: DirectoryKind, level: u8) -> PageSchema {
    PageSchema {
        directory,
        level,
        table: "t".repeat(256),
        history: "h".repeat(256),
        comparator: [255; 32],
    }
}

#[test]
fn maximum_references_and_four_children_fit_derived_tuple_limit() {
    let limits = crate::common::config::AnalyticsFormatLimits::correctness_profile();
    let derived = derive_schema_limits(&limits).unwrap();
    assert!(derived.max_key_bytes < crate::common::config::SchemaLimits::default().max_key_bytes);
    for directory in [
        DirectoryKind::Primary,
        DirectoryKind::File,
        DirectoryKind::Operation,
        DirectoryKind::Revision,
        DirectoryKind::Selection,
    ] {
        for (level, rows, refs) in [(0, 1, 1), (1, 2, 0), (1, 4, 0)] {
            let schema = page_schema(&binding(directory, level)).unwrap();
            let shape = PageShape {
                rows,
                file_keys: refs,
                key_bytes: derived.max_key_bytes as u64,
                object_bytes: 4096,
                selection_items: 0,
            };
            let bound = IpcBounds::for_schema(&schema, shape).unwrap();
            let input = batch(schema.clone(), shape);
            let bytes = pack(std::slice::from_ref(&input)).unwrap();
            let end = bytes.len() - 10;
            let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
            let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
            let block = footer.recordBatches().unwrap().get(0);
            let actual = block.metaDataLength() as u64 + block.bodyLength() as u64;
            let start = block.offset() as usize;
            let page = &bytes[start..start + actual as usize];
            let observed = preflight_page(
                page,
                &crate::object_store::digest(page),
                &schema,
                expect(shape),
                limits.directory_page.encoded,
                limits.directory_page.decoded,
            )
            .unwrap();
            // The declared shape is an upper bound for every schema; lists and
            // object strings that a schema lacks are observed as zero.
            assert_eq!(
                (observed.rows, observed.key_bytes),
                (shape.rows, shape.key_bytes)
            );
            assert!(
                observed.file_keys <= shape.file_keys
                    && observed.object_bytes <= shape.object_bytes
            );
            // The decoded bound that the parent recorded caps admission.
            assert_eq!(
                preflight_page(
                    page,
                    &crate::object_store::digest(page),
                    &schema,
                    PageExpectation {
                        rows: shape.rows,
                        decoded_bytes: bound.decoded - 1,
                    },
                    limits.directory_page.encoded,
                    limits.directory_page.decoded,
                ),
                Err(FormatError::Corruption("page decoded bound"))
            );
            assert!(
                actual <= bound.encoded,
                "{directory:?}/{level}: {actual} > {}",
                bound.encoded
            );
            assert!(bound.fits(limits.directory_page.encoded, limits.directory_page.decoded));
            let output = FileReader::try_new(Cursor::new(bytes), None)
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(input, output);
        }
    }
}

#[test]
fn frozen_pack_authenticates_footer_and_single_page_without_reading_others() {
    let schema = page_schema(&binding(DirectoryKind::Operation, 0)).unwrap();
    let input = batch(
        schema.clone(),
        PageShape {
            rows: 2,
            file_keys: 0,
            key_bytes: 256,
            object_bytes: 4096,
            selection_items: 0,
        },
    );
    let bytes = pack(&[input.clone(), input.clone()]).unwrap();
    let end = bytes.len() - 10;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer_bytes = &bytes[end - footer_len..end];
    let footer_digest = crate::object_store::digest(footer_bytes);
    let footer = arrow_ipc::root_as_footer(footer_bytes).unwrap();
    assert_eq!(
        arrow_ipc::convert::fb_to_schema(footer.schema().unwrap()),
        *schema
    );
    let block = footer.recordBatches().unwrap().get(1);
    let start = block.offset() as usize;
    let stop = start + block.metaDataLength() as usize + block.bodyLength() as usize;
    let page = &bytes[start..stop];
    let page_digest = crate::object_store::digest(page);
    let verified = |bytes: &[u8], expected: [u8; 32]| -> Result<(), FormatError> {
        if crate::object_store::digest(bytes) != expected {
            Err(FormatError::Corruption("digest"))
        } else {
            Ok(())
        }
    };
    verified(footer_bytes, footer_digest).unwrap();
    verified(page, page_digest).unwrap();
    let decoder = FileDecoder::new(schema, footer.version());
    let output = decoder
        .read_record_batch(block, &Buffer::from(page))
        .unwrap()
        .unwrap();
    assert_eq!(input, output);
    let mut corrupt = page.to_vec();
    corrupt[0] ^= 1;
    assert!(verified(&corrupt, page_digest).is_err());
    let mut corrupt = footer_bytes.to_vec();
    corrupt[0] ^= 1;
    assert!(verified(&corrupt, footer_digest).is_err());
    let changed = batch(
        page_schema(&binding(DirectoryKind::Revision, 0)).unwrap(),
        PageShape {
            rows: 1,
            file_keys: 0,
            key_bytes: 256,
            object_bytes: 4096,
            selection_items: 0,
        },
    );
    assert!(pack(&[input, changed]).is_err());
}

#[test]
fn ipc_alignment_and_bound_overflow_are_checked() {
    for width in [0, 1, 7, 8, 63, 64, 65, 255, 256, 4096] {
        let schema = page_schema(&binding(DirectoryKind::Primary, 0)).unwrap();
        let shape = PageShape {
            rows: 1,
            file_keys: 1,
            key_bytes: width,
            object_bytes: 4096,
            selection_items: 0,
        };
        let input = batch(schema.clone(), shape);
        let bytes = pack(&[input]).unwrap();
        let end = bytes.len() - 10;
        let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        assert!(
            block.metaDataLength() as u64 + block.bodyLength() as u64
                <= IpcBounds::for_schema(&schema, shape).unwrap().encoded
        );
    }
    assert!(
        IpcBounds::for_schema(
            &result_schema(),
            PageShape {
                rows: u64::MAX,
                file_keys: 0,
                key_bytes: 1,
                object_bytes: 4096,
                selection_items: 0
            }
        )
        .is_err()
    );
}

#[test]
fn valid_digest_does_not_authorize_malformed_offsets_or_allocations() {
    let schema = page_schema(&binding(DirectoryKind::Primary, 0)).unwrap();
    let shape = PageShape {
        rows: 1,
        file_keys: 1,
        key_bytes: 17,
        object_bytes: 4096,
        selection_items: 0,
    };
    let bytes = pack(&[batch(schema.clone(), shape)]).unwrap();
    let end = bytes.len() - 10;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
    let block = footer.recordBatches().unwrap().get(0);
    let start = block.offset() as usize;
    let mut page = bytes
        [start..start + block.metaDataLength() as usize + block.bodyLength() as usize]
        .to_vec();
    let digest = crate::object_store::digest(&page);
    preflight_page(&page, &digest, &schema, expect(shape), 256 << 10, 1 << 20).unwrap();
    assert!(matches!(
        preflight_page(&page, &digest, &schema, expect(shape), 256 << 10, 1),
        Err(FormatError::ResourceExhausted(_))
    ));
    assert!(matches!(
        preflight_page(
            &page,
            &digest,
            &schema,
            expect(PageShape { rows: 2, ..shape }),
            256 << 10,
            1 << 20
        ),
        Err(FormatError::Corruption(_))
    ));
    let metadata = i32::from_le_bytes(page[4..8].try_into().unwrap()) as usize;
    let message = arrow_ipc::root_as_message(&page[8..8 + metadata]).unwrap();
    let offsets = message
        .header_as_record_batch()
        .unwrap()
        .buffers()
        .unwrap()
        .get(1)
        .offset() as usize;
    page[8 + metadata + offsets..12 + metadata + offsets].copy_from_slice(&(-1i32).to_le_bytes());
    let digest = crate::object_store::digest(&page);
    assert!(matches!(
        preflight_page(&page, &digest, &schema, expect(shape), 256 << 10, 1 << 20),
        Err(FormatError::Corruption("IPC offsets"))
    ));
}

#[test]
fn valid_utf8_buffer_cannot_hide_invalid_element_boundaries() {
    let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "version",
        D::Utf8,
        false,
    )]));
    let input = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["é", ""]))],
    )
    .unwrap();
    let bytes = pack(&[input]).unwrap();
    let end = bytes.len() - 10;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
    let block = footer.recordBatches().unwrap().get(0);
    let start = block.offset() as usize;
    let mut page = bytes
        [start..start + block.metaDataLength() as usize + block.bodyLength() as usize]
        .to_vec();
    let shape = PageShape {
        rows: 2,
        file_keys: 0,
        key_bytes: 0,
        object_bytes: 4096,
        selection_items: 0,
    };
    preflight_page(
        &page,
        &crate::object_store::digest(&page),
        &schema,
        expect(shape),
        256 << 10,
        1 << 20,
    )
    .unwrap();
    let metadata = i32::from_le_bytes(page[4..8].try_into().unwrap()) as usize;
    let message = arrow_ipc::root_as_message(&page[8..8 + metadata]).unwrap();
    let offsets = message
        .header_as_record_batch()
        .unwrap()
        .buffers()
        .unwrap()
        .get(1)
        .offset() as usize;
    page[12 + metadata + offsets..16 + metadata + offsets].copy_from_slice(&1i32.to_le_bytes());
    assert_eq!(
        preflight_page(
            &page,
            &crate::object_store::digest(&page),
            &schema,
            expect(shape),
            256 << 10,
            1 << 20
        ),
        Err(FormatError::Corruption("IPC UTF8 boundary"))
    );
    // Sizing uses actual lengths, but each object string keeps its format cap.
    let input = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["x".repeat(4097)]))],
    )
    .unwrap();
    let bytes = pack(&[input]).unwrap();
    let end = bytes.len() - 10;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
    let block = footer.recordBatches().unwrap().get(0);
    let start = block.offset() as usize;
    let page = &bytes[start..start + block.metaDataLength() as usize + block.bodyLength() as usize];
    assert_eq!(
        preflight_page(
            page,
            &crate::object_store::digest(page),
            &schema,
            expect(PageShape { rows: 1, ..shape }),
            256 << 10,
            1 << 20
        ),
        Err(FormatError::Corruption("IPC value capacity"))
    );
}

#[test]
fn actual_pack_sections_fit_independently_reserved_caps() {
    let limits = crate::common::config::AnalyticsFormatLimits::correctness_profile();
    let schema = page_schema(&binding(DirectoryKind::Primary, 1)).unwrap();
    let shape = PageShape {
        rows: 4,
        file_keys: 0,
        key_bytes: 64,
        object_bytes: 4096,
        selection_items: 0,
    };
    let bound = IpcBounds::for_schema(&schema, shape).unwrap();
    let input = batch(schema, shape);
    let mut budget = crate::common::config::PackBudget::new(
        &limits,
        limits.pack_header_bytes,
        limits.pack_footer.encoded,
        limits.pack_footer.decoded,
    )
    .unwrap();
    let mut batches = Vec::new();
    while budget.reserve_page(bound.encoded, bound.decoded).is_ok() {
        batches.push(input.clone());
    }
    let bytes = pack(&batches).unwrap();
    assert!(bytes.len() as u64 <= budget.bytes());
    let end = bytes.len() - 10;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    assert!(footer_len as u64 <= limits.pack_footer.encoded);
    let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
    let blocks = footer.recordBatches().unwrap();
    assert_eq!(blocks.len(), budget.pages() as usize);
    assert!(blocks.get(0).offset() as u64 <= limits.pack_header_bytes);
    for block in blocks {
        assert!(block.metaDataLength() as u64 + block.bodyLength() as u64 <= bound.encoded);
    }
}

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
                Some(status_tag(crate::wal::OperationStatus::Succeeded)),
                Some(status_tag(crate::wal::OperationStatus::ConditionNotMet)),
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
    let bytes = pack(std::slice::from_ref(&batch)).unwrap();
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
    let bytes = pack(std::slice::from_ref(&input)).unwrap();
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
        let bytes = pack(std::slice::from_ref(&input)).unwrap();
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
                crate::object_store::digest(&bytes),
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackRef::new(
                object,
                ByteRange::new((end - len) as u64, len as u64, bytes.len() as u64).unwrap(),
                crate::object_store::digest(footer_bytes),
            )
            .unwrap(),
        );
        let reference = PageRef::new(
            pack,
            ByteRange::new(start as u64, size as u64, bytes.len() as u64).unwrap(),
            crate::object_store::digest(&bytes[start..start + size]),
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
                Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once([7_u8; 32])).unwrap()),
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
            crate::object_store::digest(&bytes)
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
    let bytes = pack(std::slice::from_ref(&input)).unwrap();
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
