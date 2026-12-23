//! Single-batch IPC files. Check the trusted schema and allocation bound before
//! Arrow constructs arrays. Decoded arrays retain the authenticated input.
use std::io::Cursor;
use std::ops::Range;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::common::config::ArtifactCaps;
use crate::format::{FormatError, PageExpectation, ipc_schema, page, preflight};

fn bad() -> FormatError {
    FormatError::Corruption("zonemap IPC file")
}

pub(crate) fn encode(batch: &RecordBatch, caps: ArtifactCaps) -> Result<Vec<u8>, FormatError> {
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

pub(crate) fn decode(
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
pub(crate) fn decode_authenticated(
    bytes: Bytes,
    schema: SchemaRef,
    caps: ArtifactCaps,
    max_rows: usize,
) -> Result<RecordBatch, FormatError> {
    let page = stored_page(&bytes, &schema, caps, max_rows)?;
    page.decode(bytes, schema)
}

/// Older shards have no cell maxima. A missing ceiling requires exact
/// admission until the file is rewritten. Its authenticated statistics stand.
pub(crate) struct StoredPage {
    range: Range<usize>,
    decoded: u64,
    legacy: Option<SchemaRef>,
}
impl StoredPage {
    pub(crate) fn reservation(&self) -> u64 {
        self.decoded
    }

    pub(crate) fn decode(
        self,
        bytes: Bytes,
        schema: SchemaRef,
    ) -> Result<RecordBatch, FormatError> {
        let data = bytes.slice(self.range);
        let Some(old) = self.legacy else {
            return page::decode_batch(data, schema);
        };
        let batch = page::decode_batch(data, old)?;
        let unknown = std::sync::Arc::new(arrow_array::UInt64Array::from(vec![
            u64::MAX;
            batch.num_rows()
        ])) as arrow_array::ArrayRef;
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                batch
                    .column_by_name(field.name())
                    .cloned()
                    .unwrap_or_else(|| {
                        if field.name().starts_with("max_bytes_") {
                            unknown.clone()
                        } else {
                            arrow_array::new_null_array(field.data_type(), batch.num_rows())
                        }
                    })
            })
            .collect();
        RecordBatch::try_new(schema, columns).map_err(|_| bad())
    }
}

/// Validate the IPC layout and compute the allocation bound before Arrow decodes it.
pub(crate) fn inspect(
    bytes: &[u8],
    schema: &SchemaRef,
    caps: ArtifactCaps,
    max_rows: usize,
) -> Result<(Range<usize>, u64), FormatError> {
    let page = stored_page(bytes, schema, caps, max_rows)?;
    Ok((page.range, page.decoded))
}

pub(crate) fn stored_page(
    bytes: &[u8],
    schema: &SchemaRef,
    caps: ArtifactCaps,
    max_rows: usize,
) -> Result<StoredPage, FormatError> {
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
    let wire = footer.schema().ok_or_else(bad)?;
    let version = wire.custom_metadata().and_then(|m| {
        m.iter()
            .find(|kv| kv.key() == Some("kivodb.format"))
            .and_then(|kv| kv.value())
    });
    let legacy = if schema
        .metadata()
        .get("kivodb.format")
        .is_some_and(|s| s == "analytics-zonemap-shard/4")
        && matches!(
            version,
            Some(
                "analytics-zonemap-shard/1"
                    | "analytics-zonemap-shard/2"
                    | "analytics-zonemap-shard/3"
            )
        ) {
        let mut metadata = schema.metadata().clone();
        metadata.insert("kivodb.format".into(), version.unwrap().into());
        let fields = schema
            .fields()
            .iter()
            .take(
                schema.fields().len()
                    - if version == Some("analytics-zonemap-shard/3") {
                        2
                    } else {
                        5
                    },
            )
            .filter(|f| {
                version != Some("analytics-zonemap-shard/1") || !f.name().starts_with("max_bytes_")
            })
            .cloned()
            .collect::<Vec<_>>();
        Some(std::sync::Arc::new(
            arrow_schema::Schema::new_with_metadata(fields, metadata),
        ))
    } else {
        None
    };
    let schema = legacy.as_ref().unwrap_or(schema);
    ipc_schema::check_schema(wire, schema).map_err(|_| bad())?;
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
    let shape = preflight::observe_shape(message, schema)?;
    if shape.rows > max_rows as u64 {
        return Err(FormatError::ResourceExhausted("zonemap rows"));
    }
    let bound = preflight::admit(message, schema, shape, caps.encoded, caps.decoded)?;
    let decoded = bound.decoded.saturating_add(if legacy.is_some() {
        shape.rows as u64 * 256 + 4096
    } else {
        0
    });
    if decoded > caps.decoded {
        return Err(FormatError::ResourceExhausted("zonemap decoded bytes"));
    }
    Ok(StoredPage {
        range: start..end,
        decoded,
        legacy,
    })
}
