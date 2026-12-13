//! One immutable object per file. The payload retains the bounded selection
//! page codec, without a directory tree or external page references.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, BinaryArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;

use super::{bad, codec};
use crate::common::config::ArtifactCaps;
use crate::format::row_selection::{Domain, SelectionPage};
use crate::format::{FormatError, ObjectRef, PageShape};

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("number", DataType::UInt64, false),
            Field::new("payload", DataType::Binary, false),
        ],
        [("kivodb.format".into(), "analytics-file-selection/1".into())].into(),
    ))
}

pub fn encode(
    pages: &BTreeMap<u64, SelectionPage>,
    page_caps: ArtifactCaps,
    caps: ArtifactCaps,
) -> Result<Vec<u8>, FormatError> {
    if pages.is_empty() {
        return Err(bad());
    }
    let mut payloads = Vec::new();
    let mut total = 0;
    for (number, page) in pages {
        if *number != page.number()
            || pages
                .values()
                .next()
                .is_none_or(|first| first.domain() != page.domain())
        {
            return Err(bad());
        }
        let (bytes, _) = page.encode(page_caps)?;
        total += bytes.len() as u64;
        if total > caps.encoded {
            return Err(FormatError::ResourceExhausted("file selection bytes"));
        }
        payloads.push(bytes);
    }
    codec::encode(
        &RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(UInt64Array::from_iter_values(pages.keys().copied())),
                Arc::new(BinaryArray::from_iter_values(payloads.iter())),
            ],
        )
        .map_err(|_| bad())?,
        caps,
    )
}

pub fn decode(
    bytes: Bytes,
    object: &ObjectRef,
    domain: &Domain,
    page_caps: ArtifactCaps,
    caps: ArtifactCaps,
) -> Result<BTreeMap<u64, SelectionPage>, FormatError> {
    if &crate::object_store::digest(&bytes) != object.digest() {
        return Err(bad());
    }
    decode_authenticated(bytes, object, domain, page_caps, caps)
}

/// The caller has verified the enclosing object's digest.
pub(crate) fn decode_authenticated(
    bytes: Bytes,
    object: &ObjectRef,
    domain: &Domain,
    page_caps: ArtifactCaps,
    caps: ArtifactCaps,
) -> Result<BTreeMap<u64, SelectionPage>, FormatError> {
    if bytes.len() as u64 != object.length() {
        return Err(bad());
    }
    let batch = codec::decode_authenticated(bytes, schema(), caps, 65536)?;
    let numbers = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(bad)?;
    let payloads = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(bad)?;
    if numbers.null_count() != 0 || payloads.null_count() != 0 || batch.num_rows() == 0 {
        return Err(bad());
    }
    // The outer IPC preflight bounds the binary column. Nested decoded
    // entries also coexist with that column until the last page is valid.
    let mut remaining = caps.decoded;
    let mut pages = BTreeMap::new();
    for row in 0..batch.num_rows() {
        let number = numbers.value(row);
        if row > 0 && numbers.value(row - 1) >= number {
            return Err(bad());
        }
        let bytes = payloads.value(row);
        let page = SelectionPage::decode_authenticated(
            bytes,
            PageShape {
                rows: 1,
                file_keys: 0,
                key_bytes: 0,
                object_bytes: 4096,
                selection_items: 65536,
            },
            domain,
            number,
            page_caps,
        )?;
        remaining = charge_page(remaining, page.payload())?;
        pages.insert(number, page);
    }
    Ok(pages)
}

fn charge_page(
    remaining: u64,
    payload: &crate::format::SelectionPayload,
) -> Result<u64, FormatError> {
    use crate::format::SelectionPayload;
    let bytes = match payload {
        SelectionPayload::All => 0,
        SelectionPayload::Ranges(v) => v.capacity() * 8,
        SelectionPayload::Positions(v) => v.capacity() * 2,
        SelectionPayload::Bitmap(v) => v.capacity(),
    };
    remaining
        .checked_sub(512 + bytes as u64)
        .ok_or(FormatError::ResourceExhausted("nested selection entries"))
}

#[cfg(test)]
mod tests {
    use super::charge_page;
    use crate::format::{FormatError, SelectionPayload};

    #[test]
    fn nested_deletion_entries_charge_capacity_before_map_insertion() {
        let page = SelectionPayload::Positions(Vec::with_capacity(65536));
        let used = 512 + 65536 * 2;
        assert_eq!(charge_page(used, &page), Ok(0));
        assert!(matches!(
            charge_page(used - 1, &page),
            Err(FormatError::ResourceExhausted(_))
        ));
        assert_eq!(charge_page(512, &SelectionPayload::All), Ok(0));
    }
}
