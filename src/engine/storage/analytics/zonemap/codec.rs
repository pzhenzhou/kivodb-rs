//! Single-batch IPC files. Check the trusted schema and allocation bound before
//! Arrow constructs arrays. Decoded arrays retain the authenticated input.
use std::io::Cursor;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::common::config::ArtifactCaps;
use crate::storage::analytics::{FormatError, PageExpectation, ipc_schema, page, preflight};

fn bad() -> FormatError {
    FormatError::Corruption("zonemap IPC file")
}

pub(in crate::storage::analytics) fn encode(
    batch: &RecordBatch,
    caps: ArtifactCaps,
) -> Result<Vec<u8>, FormatError> {
    let message = page::encode_batch(batch)?;
    let expected = PageExpectation {
        rows: batch.num_rows() as u64,
        decoded_bytes: caps.decoded,
    };
    preflight::authenticated_page(
        &message,
        batch.schema_ref(),
        expected,
        caps.encoded,
        caps.decoded,
    )?;
    let mut bytes = Cursor::new(Vec::new());
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, batch.schema_ref())
        .map_err(|_| bad())?;
    writer.write(batch).map_err(|_| bad())?;
    writer.finish().map_err(|_| bad())?;
    drop(writer);
    let bytes = bytes.into_inner();
    if bytes.len() as u64 > caps.encoded {
        return Err(FormatError::ResourceExhausted("zonemap encoded bytes"));
    }
    Ok(bytes)
}

pub(in crate::storage::analytics) fn decode(
    bytes: Bytes,
    digest: &[u8; 32],
    schema: SchemaRef,
    caps: ArtifactCaps,
    max_rows: usize,
) -> Result<RecordBatch, FormatError> {
    if bytes.len() as u64 > caps.encoded {
        return Err(FormatError::ResourceExhausted("zonemap encoded bytes"));
    }
    if &crate::object_store::digest(&bytes) != digest {
        return Err(FormatError::Corruption("zonemap digest"));
    }
    decode_authenticated(bytes, schema, caps, max_rows)
}

/// The caller must hold an authenticated whole-object value.
pub(in crate::storage::analytics) fn decode_authenticated(
    bytes: Bytes,
    schema: SchemaRef,
    caps: ArtifactCaps,
    max_rows: usize,
) -> Result<RecordBatch, FormatError> {
    if bytes.len() as u64 > caps.encoded {
        return Err(FormatError::ResourceExhausted("zonemap encoded bytes"));
    }
    if bytes.len() < 18 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err(bad());
    }
    let footer_length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(|_| bad())?,
    ) as usize;
    let footer_start = bytes
        .len()
        .checked_sub(footer_length + 10)
        .ok_or_else(bad)?;
    let footer =
        arrow_ipc::root_as_footer(&bytes[footer_start..bytes.len() - 10]).map_err(|_| bad())?;
    if footer.version() != arrow_ipc::MetadataVersion::V5
        || footer
            .dictionaries()
            .is_some_and(|values| !values.is_empty())
    {
        return Err(bad());
    }
    ipc_schema::check_schema(footer.schema().ok_or_else(bad)?, &schema).map_err(|_| bad())?;
    let blocks = footer.recordBatches().ok_or_else(bad)?;
    if blocks.len() != 1 {
        return Err(bad());
    }
    let block = blocks.get(0);
    let start = usize::try_from(block.offset()).map_err(|_| bad())?;
    let length = i64::from(block.metaDataLength())
        .checked_add(block.bodyLength())
        .ok_or_else(bad)?;
    let end = start
        .checked_add(usize::try_from(length).map_err(|_| bad())?)
        .ok_or_else(bad)?;
    if start < 8 || end > footer_start {
        return Err(bad());
    }
    let message = &bytes[start..end];
    let shape = preflight::observe_shape(message, &schema)?;
    if shape.rows > max_rows as u64 {
        return Err(FormatError::ResourceExhausted("zonemap rows"));
    }
    preflight::authenticated_page(
        message,
        &schema,
        PageExpectation {
            rows: shape.rows,
            decoded_bytes: caps.decoded,
        },
        caps.encoded,
        caps.decoded,
    )?;
    page::decode_batch(bytes.slice(start..end), schema)
}
