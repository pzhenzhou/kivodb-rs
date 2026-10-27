//! Local format fixtures. This is not a remote reader or a production pack writer.
use std::io::Cursor;
use std::slice;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, FixedSizeBinaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow_ipc::convert;
use arrow_ipc::reader::{FileDecoder, FileReader};
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType as D, Field, SchemaRef};

use super::*;
use crate::common::config::{AnalyticsFormatLimits, PackBudget, SchemaLimits};
use crate::object_store;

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
                SELECTION_BITMAP_BYTES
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
    let limits = AnalyticsFormatLimits::correctness_profile();
    let derived = derive_schema_limits(&limits).unwrap();
    assert!(derived.max_key_bytes < SchemaLimits::default().max_key_bytes);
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
            let bytes = pack(slice::from_ref(&input)).unwrap();
            let end = bytes.len() - 10;
            let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
            let footer = arrow_ipc::root_as_footer(&bytes[end - footer_len..end]).unwrap();
            let block = footer.recordBatches().unwrap().get(0);
            let actual = block.metaDataLength() as u64 + block.bodyLength() as u64;
            let start = block.offset() as usize;
            let page = &bytes[start..start + actual as usize];
            let observed = preflight_page(
                page,
                &object_store::digest(page),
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
                    &object_store::digest(page),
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
    let footer_digest = object_store::digest(footer_bytes);
    let footer = arrow_ipc::root_as_footer(footer_bytes).unwrap();
    assert_eq!(convert::fb_to_schema(footer.schema().unwrap()), *schema);
    let block = footer.recordBatches().unwrap().get(1);
    let start = block.offset() as usize;
    let stop = start + block.metaDataLength() as usize + block.bodyLength() as usize;
    let page = &bytes[start..stop];
    let page_digest = object_store::digest(page);
    let verified = |bytes: &[u8], expected: [u8; 32]| -> Result<(), FormatError> {
        if object_store::digest(bytes) != expected {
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
fn actual_pack_sections_fit_independently_reserved_caps() {
    let limits = AnalyticsFormatLimits::correctness_profile();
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
    let mut budget = PackBudget::new(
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

mod malformed;
mod records;

mod stored_pages;
pub(crate) use stored_pages::StoredPages;
