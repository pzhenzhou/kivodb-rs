use arrow_schema::Schema;

use super::*;
use crate::object_store;

#[test]
fn valid_digest_does_not_authorize_malformed_offsets_or_allocations() {
    let schema = page_schema(&binding(DirectoryKind::Operation, 0)).unwrap();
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
    let digest = object_store::digest(&page);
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
    let digest = object_store::digest(&page);
    assert!(matches!(
        preflight_page(&page, &digest, &schema, expect(shape), 256 << 10, 1 << 20),
        Err(FormatError::Corruption("IPC offsets"))
    ));
}

#[test]
fn valid_utf8_buffer_cannot_hide_invalid_element_boundaries() {
    let schema = Arc::new(Schema::new(vec![Field::new("version", D::Utf8, false)]));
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
        &object_store::digest(&page),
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
            &object_store::digest(&page),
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
            &object_store::digest(page),
            &schema,
            expect(PageShape { rows: 1, ..shape }),
            256 << 10,
            1 << 20
        ),
        Err(FormatError::Corruption("IPC value capacity"))
    );
}
