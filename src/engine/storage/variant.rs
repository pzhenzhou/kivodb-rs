//! Checks for the project's unshredded Variant physical representation.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, ListArray, StructArray};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet_variant::{Variant, VariantMetadata};

use super::{StorageError, bound, invalid};
use crate::common::config::StorageLimits;
use crate::domain::path::Shape;

pub(crate) const EXTENSION: &str = "arrow.parquet.variant";

pub(crate) fn validate_stored_variant(
    field: &Field,
    array: &ArrayRef,
    limits: &StorageLimits,
) -> Result<(), StorageError> {
    validate_field(field, EXTENSION)?;
    validate_array(field, array, limits)
}

/// The unshredded Variant field that `validate_field` accepts.
pub(crate) fn variant_field(name: &str, nullable: bool) -> Field {
    let children: Fields = ["metadata", "value"]
        .into_iter()
        .map(|child| Field::new(child, DataType::Binary, false))
        .collect();
    Field::new(name, DataType::Struct(children), nullable).with_metadata([
        (EXTENSION_TYPE_NAME_KEY, EXTENSION),
        (EXTENSION_TYPE_METADATA_KEY, ""),
        ("kivodb.variant_encoding", "parquet.variant/1"),
    ])
}

/// The schema that Vortex receives for a pinned Arrow schema.
///
/// Removing the extension keys preserves the plain struct layout used by
/// existing files. Vortex would otherwise import the field as `DType::Variant`.
/// Readers restore the extension from the pinned schema in the file metadata.
pub(crate) fn storage_schema(schema: &Schema) -> Schema {
    let fields: Fields = schema.fields().iter().map(|f| storage_field(f)).collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn storage_field(field: &Field) -> Arc<Field> {
    let data_type = match field.data_type() {
        DataType::Struct(children) => {
            DataType::Struct(children.iter().map(|c| storage_field(c)).collect())
        }
        DataType::List(child) => DataType::List(storage_field(child)),
        other => other.clone(),
    };
    let mut metadata = field.metadata().clone();
    if metadata.get(EXTENSION_TYPE_NAME_KEY).map(String::as_str) == Some(EXTENSION) {
        metadata.remove(EXTENSION_TYPE_NAME_KEY);
        metadata.remove(EXTENSION_TYPE_METADATA_KEY);
    }
    Arc::new(
        field
            .clone()
            .with_data_type(data_type)
            .with_metadata(metadata),
    )
}

pub(super) fn validate_field(field: &Field, extension: &str) -> Result<(), StorageError> {
    if extension != EXTENSION {
        return Err(StorageError::Unsupported(format!("extension {extension}")));
    }
    let DataType::Struct(children) = field.data_type() else {
        return Err(invalid("Variant must be an unshredded struct"));
    };
    if children.len() != 2
        || children
            .iter()
            .zip(["metadata", "value"])
            .any(|(child, name)| {
                child.name() != name
                    || child.data_type() != &DataType::Binary
                    || child.is_nullable()
                    || !child.metadata().is_empty()
            })
    {
        return Err(StorageError::Unsupported("Variant physical layout".into()));
    }
    if field
        .metadata()
        .get("ARROW:extension:metadata")
        .map(String::as_str)
        != Some("")
        || field
            .metadata()
            .get("kivodb.variant_encoding")
            .map(String::as_str)
            != Some("parquet.variant/1")
    {
        return Err(invalid("missing or unsupported Variant encoding metadata"));
    }
    Ok(())
}

pub(super) fn validate_array(
    field: &Field,
    array: &ArrayRef,
    limits: &StorageLimits,
) -> Result<(), StorageError> {
    if field
        .metadata()
        .get("ARROW:extension:name")
        .map(String::as_str)
        == Some(EXTENSION)
    {
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Variant array is not a struct"))?;
        let metadata = array
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("Variant metadata is not binary"))?;
        let values = array
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("Variant value is not binary"))?;
        for row in 0..array.len() {
            // Container NULL is carried by the outer struct, not Variant NULL.
            if array.is_null(row) {
                continue;
            }
            if metadata.is_null(row) || values.is_null(row) {
                return Err(invalid("null Variant metadata or value"));
            }
            inspect_value(metadata.value(row), values.value(row), limits)?;
        }
    } else if let DataType::Struct(fields) = field.data_type() {
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("struct array mismatch"))?;
        for (child, values) in fields.iter().zip(array.columns()) {
            validate_array(child, values, limits)?;
        }
    } else if let DataType::List(child) = field.data_type() {
        let array = array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| invalid("list array mismatch"))?;
        validate_array(child, array.values(), limits)?;
    }
    Ok(())
}

fn read_offset(bytes: &[u8], start: usize, width: usize) -> Result<usize, StorageError> {
    let end = start
        .checked_add(width)
        .ok_or_else(|| invalid("Variant offset overflow"))?;
    let bytes = bytes
        .get(start..end)
        .ok_or_else(|| invalid("truncated Variant offset"))?;
    let mut value = 0_u32;
    for (i, byte) in bytes.iter().enumerate() {
        value |= u32::from(*byte) << (i * 8);
    }
    usize::try_from(value).map_err(invalid)
}

fn offset_table_end(start: usize, count: usize, width: usize) -> Result<usize, StorageError> {
    count
        .checked_mul(width)
        .and_then(|size| start.checked_add(size))
        .ok_or_else(|| invalid("Variant offset table overflow"))
}

pub(super) struct Inspected<'m, 'v> {
    pub(super) value: Variant<'m, 'v>,
    pub(super) metadata: VariantMetadata<'m>,
    pub(super) nodes: usize,
    pub(super) shape: Shape,
    pub(super) ordered_name_bytes: Option<usize>,
}

pub(super) fn inspect_value<'m, 'v>(
    metadata: &'m [u8],
    value: &'v [u8],
    limits: &StorageLimits,
) -> Result<Inspected<'m, 'v>, StorageError> {
    let header = *metadata
        .first()
        .ok_or_else(|| invalid("empty Variant metadata"))?;
    let width = usize::from(header >> 6) + 1;
    let count = read_offset(metadata, 1, width)?;
    bound("Variant names", count, limits.max_fields)?;
    let name_bytes = read_offset(metadata, offset_table_end(1 + width, count, width)?, width)?;
    bound(
        "Variant name bytes",
        name_bytes,
        limits.max_variant_name_bytes,
    )?;
    let metadata_len = metadata.len();
    let metadata = VariantMetadata::try_new(metadata).map_err(invalid)?;
    if metadata.size() != metadata_len {
        return Err(invalid("trailing Variant metadata bytes"));
    }
    // The validated final offset bounds all dictionary bytes. An unsorted
    // dictionary can still have ordered entries. Check each UTF-8 boundary
    // and establish whether accounting needs to deduplicate names.
    let mut ordered = true;
    if !metadata.is_sorted() {
        let mut previous = None;
        for name in metadata.iter_try() {
            let name = name.map_err(invalid)?;
            ordered &= previous.is_none_or(|last| last < name);
            previous = Some(name);
        }
    }
    // Upstream's fallible constructor recursively validates values. Bound its
    // recursion and work first, since it has no public shallow fallible cursor.
    // Only framing is inspected here; upstream owns scalar/dictionary semantics.
    let mut shape = Shape([0, 0, count as u64, name_bytes as u64, 0, 0]);
    if preflight(value, &metadata, 0, &mut shape, limits)? != value.len() {
        return Err(invalid("trailing Variant value bytes"));
    }
    Ok(Inspected {
        value: Variant::try_new_with_metadata(metadata.clone(), value).map_err(invalid)?,
        metadata,
        nodes: shape.0[0] as usize,
        shape,
        ordered_name_bytes: ordered.then_some(name_bytes),
    })
}

fn preflight(
    value: &[u8],
    metadata: &VariantMetadata<'_>,
    depth: usize,
    shape: &mut Shape,
    limits: &StorageLimits,
) -> Result<usize, StorageError> {
    bound("Variant depth", depth, limits.max_depth)?;
    shape.0[0] += 1;
    shape.0[1] = shape.0[1].max(depth as u64);
    let nodes = shape.0[0] as usize;
    bound("Variant nodes", nodes, limits.max_variant_nodes)?;
    let header = *value
        .first()
        .ok_or_else(|| invalid("empty Variant value"))?;
    let kind = header & 3;
    if kind == 0 {
        // Date, time-of-day, and UUID are outside the admitted Dynamic types.
        let size = match header >> 2 {
            0..=2 => 1,
            3 => 2,
            4 => 3,
            5 | 14 => 5,
            6 | 7 | 12 | 13 | 18 | 19 => 9,
            8 => 6,
            9 => 10,
            10 => 18,
            15 | 16 => 5_usize
                .checked_add(read_offset(value, 1, 4)?)
                .ok_or_else(|| invalid("Variant scalar size overflow"))?,
            _ => return Err(StorageError::Unsupported("Variant scalar type".into())),
        };
        bound(
            "Variant scalar bytes",
            size.saturating_sub(5),
            limits.max_variant_scalar_bytes,
        )?;
        if size > value.len() {
            return Err(invalid("truncated Variant scalar"));
        }
        shape.0[4] = shape.0[4].max(size.saturating_sub(5) as u64);
        shape.0[5] += size as u64;
        return Ok(size);
    }
    if kind == 1 {
        let size = 1 + usize::from(header >> 2);
        bound(
            "Variant scalar bytes",
            size - 1,
            limits.max_variant_scalar_bytes,
        )?;
        if size > value.len() {
            return Err(invalid("truncated Variant string"));
        }
        shape.0[4] = shape.0[4].max((size - 1) as u64);
        shape.0[5] += size as u64;
        return Ok(size);
    }
    let object = kind == 2;
    let large_bit = if object { 0x40 } else { 0x10 };
    let count_width = if header & large_bit != 0 { 4 } else { 1 };
    let count = read_offset(value, 1, count_width)?;
    bound(
        "Variant nodes",
        nodes.saturating_add(count),
        limits.max_variant_nodes,
    )?;
    if object {
        bound("Variant fields", count, limits.max_fields)?;
    }
    let width = usize::from((header >> 2) & 3) + 1;
    let ids_width = if object {
        usize::from((header >> 4) & 3) + 1
    } else {
        0
    };
    let offsets = offset_table_end(1 + count_width, count, ids_width)?;
    let offset_count = count
        .checked_add(1)
        .ok_or_else(|| invalid("Variant count overflow"))?;
    let body_start = offset_table_end(offsets, offset_count, width)?;
    let last = read_offset(value, offset_table_end(offsets, count, width)?, width)?;
    let body_end = body_start
        .checked_add(last)
        .ok_or_else(|| invalid("Variant body overflow"))?;
    let body = value
        .get(body_start..body_end)
        .ok_or_else(|| invalid("truncated Variant body"))?;
    let mut spans = Vec::with_capacity(count);
    let mut previous_name = None;
    for i in 0..count {
        if object {
            let id = read_offset(
                value,
                offset_table_end(1 + count_width, i, ids_width)?,
                ids_width,
            )?;
            let name = metadata.get(id).map_err(invalid)?;
            if previous_name.is_some_and(|previous| previous >= name) {
                return Err(invalid("duplicate or unsorted Variant object field"));
            }
            previous_name = Some(name);
        }
        let start = read_offset(value, offset_table_end(offsets, i, width)?, width)?;
        // Object offsets follow field-name order, not necessarily byte order.
        // Use the same suffix boundary as the upstream object validator.
        let end = if object {
            last
        } else {
            read_offset(value, offset_table_end(offsets, i + 1, width)?, width)?
        };
        let child = body
            .get(start..end)
            .ok_or_else(|| invalid("invalid Variant child offset"))?;
        let size = preflight(child, metadata, depth + 1, shape, limits)?;
        spans.push((start, start + size));
    }
    if object {
        spans.sort_unstable();
    }
    let mut end = 0;
    for (start, next) in spans {
        if start != end {
            return Err(invalid("Variant child gap or overlap"));
        }
        end = next;
    }
    if end != last {
        return Err(invalid("unreferenced Variant container bytes"));
    }
    Ok(body_end)
}
