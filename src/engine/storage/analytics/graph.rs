//! Owning references from authenticated analytics IPC artifacts.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, StructArray};

use super::page::{self, Page};
use super::{
    DirectoryKind, ObjectRef, PageExpectation, PageSchema, ipc_schema, preflight,
    references as edges,
};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::AnalyticsFormatLimits;
use crate::object_store::{ObjectIdentity, VerifiedBytes};

/// The caller verifies and reserves the entire object before calling this on
/// a bounded CPU worker. Each page is preflighted before Arrow allocation.
pub(crate) fn children(
    verified: &VerifiedBytes,
    limits: &AnalyticsFormatLimits,
    budget: u64,
) -> Result<Vec<ObjectIdentity>, EngineError> {
    let bytes = verified.bytes().as_slice();
    if bytes.len() < 10 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err(checkpoint::corrupt("graph IPC framing"));
    }
    let length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(checkpoint::corrupt)?,
    ) as usize;
    checkpoint::bound("graph footer", length as u64, limits.pack_footer.encoded)?;
    let start = bytes
        .len()
        .checked_sub(length + 10)
        .ok_or_else(|| checkpoint::corrupt("graph footer length"))?;
    let footer =
        arrow_ipc::root_as_footer(&bytes[start..start + length]).map_err(checkpoint::corrupt)?;
    if footer.version() != arrow_ipc::MetadataVersion::V5
        || footer.dictionaries().is_some_and(|items| !items.is_empty())
    {
        return Err(checkpoint::corrupt("graph IPC version or dictionaries"));
    }
    let wire = footer
        .schema()
        .ok_or_else(|| checkpoint::corrupt("graph IPC schema"))?;
    let metadata = wire
        .custom_metadata()
        .ok_or_else(|| checkpoint::corrupt("graph IPC metadata"))?;
    let value = |name: &str| {
        metadata
            .iter()
            .find(|item| item.key() == Some(name))
            .and_then(|item| item.value())
            .ok_or_else(|| checkpoint::corrupt("graph schema binding"))
    };
    let results = value("kivodb.format")? == "analytics-results/1";
    let binding = if results {
        None
    } else {
        let directory = match value("kivodb.directory")? {
            "1" => DirectoryKind::Primary,
            "2" => DirectoryKind::File,
            "3" => DirectoryKind::Operation,
            "4" => DirectoryKind::Revision,
            "5" => DirectoryKind::Selection,
            _ => return Err(checkpoint::corrupt("graph directory kind")),
        };
        let text = value("kivodb.comparator")?;
        if text.len() != 64 {
            return Err(checkpoint::corrupt("graph comparator length"));
        }
        let mut comparator = [0; 32];
        for (index, byte) in comparator.iter_mut().enumerate() {
            *byte = u8::from_str_radix(
                text.get(index * 2..index * 2 + 2)
                    .ok_or_else(|| checkpoint::corrupt("graph comparator encoding"))?,
                16,
            )
            .map_err(checkpoint::corrupt)?;
        }
        Some(PageSchema {
            directory,
            level: value("kivodb.level")?
                .parse()
                .map_err(checkpoint::corrupt)?,
            table: value("kivodb.table")?.into(),
            history: value("kivodb.history")?.into(),
            comparator,
        })
    };
    let schema = match &binding {
        Some(binding) => super::page_schema(binding).map_err(checkpoint::corrupt)?,
        None => super::result_schema(),
    };
    ipc_schema::check_schema(wire, &schema)?;
    let records = footer
        .recordBatches()
        .ok_or_else(|| checkpoint::corrupt("graph IPC blocks"))?;
    if records.is_empty() || records.len() > limits.pack_pages as usize {
        return Err(checkpoint::corrupt("graph block count"));
    }
    let caps = if results {
        limits.result_segment
    } else {
        limits.directory_page
    };
    let key_cap = super::derive_schema_limits(limits)
        .map_err(checkpoint::corrupt)?
        .max_key_bytes;
    let mut children = BTreeMap::new();
    let mut used = 0u64;
    let mut previous_end = 8;
    for block in records {
        let offset = usize::try_from(block.offset()).map_err(checkpoint::corrupt)?;
        let length = usize::try_from(
            i64::from(block.metaDataLength())
                .checked_add(block.bodyLength())
                .ok_or_else(|| checkpoint::corrupt("graph block overflow"))?,
        )
        .map_err(checkpoint::corrupt)?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| checkpoint::corrupt("graph block range"))?;
        if offset < previous_end || end > start {
            return Err(checkpoint::corrupt("graph block overlap"));
        }
        previous_end = end;
        let block_bytes = &bytes[offset..end];
        let shape = preflight::observe_shape(block_bytes, &schema).map_err(checkpoint::corrupt)?;
        let expected = PageExpectation {
            rows: shape.rows,
            decoded_bytes: caps.decoded.min(budget),
        };
        let outgoing = if let Some(binding) = &binding {
            let page = Page::from_pack(block_bytes, binding.clone(), expected, key_cap, caps)
                .map_err(checkpoint::corrupt)?;
            edges::page(&page)?
        } else {
            preflight::authenticated_page(
                block_bytes,
                &schema,
                expected,
                caps.encoded,
                caps.decoded.min(budget),
            )
            .map_err(checkpoint::corrupt)?;
            let batch =
                page::decode_batch(bytes::Bytes::copy_from_slice(block_bytes), schema.clone())
                    .map_err(checkpoint::corrupt)?;
            schema_objects(batch.column(3).as_ref())?
                .iter()
                .map(|object| edges::identity(object))
                .collect::<Result<Vec<_>, _>>()?
        };
        for object in outgoing {
            if let Some(old) = children.get(object.key.as_str()) {
                if old != &object {
                    return Err(checkpoint::corrupt("graph immutable identity conflict"));
                }
            } else {
                used = used.saturating_add(
                    object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256,
                );
                checkpoint::bound("graph children", used, budget)?;
                children.insert(object.key.as_str().to_owned(), object);
            }
        }
    }
    Ok(children.into_values().collect())
}
fn schema_objects(array: &dyn Array) -> Result<Vec<Arc<ObjectRef>>, EngineError> {
    let array = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| checkpoint::corrupt("result schema object column"))?;
    let mut objects = Vec::new();
    // Slice one non-null row so required children do not reject null placeholders
    // from Data records. The shared object decoder owns the wire contract.
    for row in 0..array.len() {
        if array.is_null(row) {
            continue;
        }
        let slice = array.slice(row, 1);
        let object = page::values::Objects::new(&slice)
            .map_err(checkpoint::corrupt)?
            .get(0)
            .map_err(checkpoint::corrupt)?;
        if object.kind() != super::ObjectKind::Schema {
            return Err(checkpoint::corrupt("result schema kind"));
        }
        objects.push(object);
    }
    Ok(objects)
}
