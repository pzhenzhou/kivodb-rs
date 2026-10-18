//! Conservative IPC v5 byte accounting for the fixed analytics schemas.
//! The model covers message framing, validity, offsets and per-buffer padding.
use arrow_schema::{DataType as D, Field, Schema};

use super::{DirectoryKind, FormatError, PageSchema, page_schema};
use crate::common::config::{AnalyticsFormatLimits, SchemaLimits};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IpcBounds {
    pub encoded: u64,
    pub decoded: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct PageShape {
    pub rows: u64,
    /// Total entries in the first-row PK file-reference list, not per PK row.
    pub file_refs: u64,
    pub key_bytes: u64,
    /// Total selected local positions or ranges in a selection-page batch.
    pub selection_items: u64,
}
fn add(a: u64, b: u64) -> Result<u64, FormatError> {
    a.checked_add(b)
        .ok_or(FormatError::ResourceExhausted("IPC bound overflow"))
}
fn mul(a: u64, b: u64) -> Result<u64, FormatError> {
    a.checked_mul(b)
        .ok_or(FormatError::ResourceExhausted("IPC bound overflow"))
}
fn aligned(n: u64) -> Result<u64, FormatError> {
    Ok(add(n, 63)? & !63)
}

impl IpcBounds {
    pub fn for_schema(schema: &Schema, shape: PageShape) -> Result<Self, FormatError> {
        if shape.rows > i32::MAX as u64
            || shape.file_refs > i32::MAX as u64
            || shape.selection_items > 65536
        {
            return Err(FormatError::ResourceExhausted("IPC row or list count"));
        }
        let mut nodes = 0;
        let mut body = 0;
        for field in schema.fields() {
            body = add(body, field_bound(field, shape.rows, shape, &mut nodes)?)?;
        }
        // FieldNode = 16 bytes; at most three Buffer descriptors (16 bytes
        // each) per node. The remaining 64/node plus 256 cover fixed FlatBuffer
        // tables, vector offsets, vtables and framing for these non-view types.
        let metadata = aligned(add(256, mul(128, nodes)?)?)?;
        let encoded = add(body, metadata)?;
        // Decoded arrays retain the body. Charge metadata verification/scratch
        // separately, plus allocation headers, arrays and buffer descriptors.
        // Local typed decoding can retain the IPC body, Arrow buffers, temporary
        // typed cells and final owned values at once. Reserve all four copies.
        let decoded = add(add(mul(4, body)?, mul(4, metadata)?)?, mul(1024, nodes)?)?;
        Ok(Self { encoded, decoded })
    }

    pub fn fits(self, encoded: u64, decoded: u64) -> bool {
        self.encoded <= encoded && self.decoded <= decoded
    }
}

fn field_bound(
    field: &Field,
    rows: u64,
    shape: PageShape,
    nodes: &mut u64,
) -> Result<u64, FormatError> {
    *nodes = add(*nodes, 1)?;
    // Charge validity even if the writer omits an all-valid bitmap.
    let mut body = aligned(add(rows, 7)? / 8)?;
    let width = match field.data_type() {
        D::UInt8 => Some(1),
        D::UInt16 => Some(2),
        D::UInt32 => Some(4),
        D::UInt64 => Some(8),
        D::FixedSizeBinary(32) => Some(32),
        _ => None,
    };
    if let Some(width) = width {
        return add(body, aligned(mul(rows, width)?)?);
    }
    match field.data_type() {
        D::Binary | D::Utf8 => {
            let cap = value_capacity(field, shape);
            body = add(body, aligned(mul(add(rows, 1)?, 4)?)?)?;
            add(body, aligned(mul(rows, cap)?)?)
        }
        D::Struct(fields) => {
            for child in fields {
                body = add(body, field_bound(child, rows, shape, nodes)?)?;
            }
            Ok(body)
        }
        D::List(child) => {
            body = add(body, aligned(mul(add(rows, 1)?, 4)?)?)?;
            let count = if field.name() == "file_refs" {
                shape.file_refs
            } else {
                shape.selection_items
            };
            add(body, field_bound(child, count, shape, nodes)?)
        }
        _ => Err(FormatError::Unsupported("IPC sizing type")),
    }
}

/// Derive one tuple cap that fits a PK leaf with a full FileRef, a file leaf,
/// and a four-child internal page. This also covers a two-child root. Complete
/// cluster tuples and logical PKs both use this limit; no overflow keys exist.
pub fn derive_schema_limits(limits: &AnalyticsFormatLimits) -> Result<SchemaLimits, FormatError> {
    limits
        .validate()
        .map_err(|_| FormatError::ResourceExhausted("format limits"))?;
    let mut pages = Vec::new();
    for (directory, level, rows, refs) in [
        (DirectoryKind::Primary, 0, 1, 1),
        (DirectoryKind::File, 0, 1, 0),
        (DirectoryKind::Primary, 1, 4, 0),
        (DirectoryKind::File, 1, 4, 0),
    ] {
        let binding = PageSchema {
            directory,
            level,
            table: "t".into(),
            history: "h".into(),
            comparator: [0; 32],
        };
        let schema = page_schema(&binding)?;
        let shape = PageShape {
            rows,
            file_refs: refs,
            key_bytes: 64
                + if directory == DirectoryKind::File {
                    super::IDENTITY_CAP as u64
                } else {
                    0
                },
            selection_items: 0,
        };
        let base = IpcBounds::for_schema(&schema, shape)?;
        let next = IpcBounds::for_schema(
            &schema,
            PageShape {
                key_bytes: shape.key_bytes + 64,
                ..shape
            },
        )?;
        // At multiples of 64 every tuple buffer is exactly aligned. The
        // difference counts tuple copies, including cluster envelopes. Add
        // 63 per copy for all future alignment residues (conservative when
        // several copies share a buffer).
        let copies = (next.encoded - base.encoded) / 64;
        pages.push(crate::common::config::TuplePageBudget {
            fixed_encoded: base.encoded - copies,
            fixed_decoded: base.decoded - copies * 4,
            key_copies: copies,
            decoded_key_copies: copies * 4,
        });
    }
    limits
        .derive_schema_limits(&pages)
        .map_err(|_| FormatError::ResourceExhausted("minimum directory page"))
}

/// The same per-value limits govern sizing and untrusted buffer admission.
pub(super) fn value_capacity(field: &Field, shape: PageShape) -> u64 {
    match field.name().as_str() {
        "key" if *field.data_type() == D::Utf8 => 4096,
        "version" => 4096,
        "table" | "history" | "file_id" | "operation_id" => 256,
        "bitmap" => 131072,
        _ => shape.key_bytes,
    }
}
