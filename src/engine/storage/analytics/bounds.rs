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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageShape {
    pub rows: u64,
    /// Total entries in the first-row PK file-key list, not per PK row.
    pub file_keys: u64,
    pub key_bytes: u64,
    /// Longest object key or version string in the page. Sizing uses this
    /// actual length; admission separately enforces the per-value format cap.
    pub object_bytes: u64,
    /// Total selected local positions or ranges in a selection-page batch.
    pub selection_items: u64,
}
/// Typed decoding builds owned entries directly from Arrow columns. At most
/// three copies are live at once: the IPC body, the Arrow buffers decoded from
/// it, and the final owned values.
pub(super) const DECODED_COPIES: u64 = 3;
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
            || shape.file_keys > i32::MAX as u64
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
        let decoded = add(
            add(mul(DECODED_COPIES, body)?, mul(DECODED_COPIES, metadata)?)?,
            mul(1024, nodes)?,
        )?;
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
    let width = fixed_width(field.data_type());
    if let Some(width) = width {
        return add(body, aligned(mul(rows, width)?)?);
    }
    match field.data_type() {
        D::Boolean => add(body, aligned(rows.div_ceil(8))?),
        D::Binary | D::Utf8 => {
            let width = value_width(field, shape);
            body = add(body, aligned(mul(add(rows, 1)?, 4)?)?)?;
            add(body, aligned(mul(rows, width)?)?)
        }
        D::Struct(fields) => {
            for child in fields {
                body = add(body, field_bound(child, rows, shape, nodes)?)?;
            }
            Ok(body)
        }
        D::List(child) => {
            body = add(body, aligned(mul(add(rows, 1)?, 4)?)?)?;
            let count = if field.name() == "file_keys" {
                shape.file_keys
            } else {
                shape.selection_items
            };
            add(body, field_bound(child, count, shape, nodes)?)
        }
        _ => Err(FormatError::Unsupported("IPC sizing type")),
    }
}

/// Preserve the history-bound tuple admission envelope after data trees retire.
/// The envelope is a sizing model only. No page encoder accepts these layouts.
/// Changing this bound requires a separate format/admission decision.
pub fn derive_schema_limits(limits: &AnalyticsFormatLimits) -> Result<SchemaLimits, FormatError> {
    limits
        .validate()
        .map_err(|_| FormatError::ResourceExhausted("format limits"))?;
    let mut pages = Vec::new();
    for (file, level, rows, refs) in [
        (false, 0, 1, 1),
        (true, 0, 1, 0),
        (false, 1, 4, 0),
        (true, 1, 4, 0),
    ] {
        let binding = PageSchema {
            directory: DirectoryKind::Operation,
            level,
            table: "t".into(),
            history: "h".into(),
            comparator: [0; 32],
        };
        let schema = tuple_envelope(&binding, file)?;
        let shape = PageShape {
            rows,
            file_keys: refs,
            key_bytes: 64 + if file { super::IDENTITY_CAP as u64 } else { 0 },
            // Key caps must hold for any adapter's references.
            object_bytes: super::OBJECT_STRING_CAP as u64,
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
            fixed_decoded: base.decoded - copies * DECODED_COPIES,
            key_copies: copies,
            decoded_key_copies: copies * DECODED_COPIES,
        });
    }
    limits
        .derive_schema_limits(&pages)
        .map_err(|_| FormatError::ResourceExhausted("minimum directory page"))
}

/// Object key and version strings: sized by their actual maximum length,
/// admitted up to the format cap (compare PostgreSQL `BTMaxItemSize` with
/// free-space accounting by actual tuple size).
pub(super) fn is_object_string(field: &Field) -> bool {
    matches!(field.name().as_str(), "version" | "after_key")
        || (field.name() == "key" && *field.data_type() == D::Utf8)
}

/// Per-value hard limit for untrusted admission. `None` means the page totals
/// bound the value; semantic tuple caps are checked when the page is built.
pub(super) fn value_limit(field: &Field) -> Option<u64> {
    if is_object_string(field) {
        return Some(super::OBJECT_STRING_CAP as u64);
    }
    match field.name().as_str() {
        "table" | "history" | "file_id" | "operation_id" => Some(256),
        "bitmap" => Some(super::SELECTION_BITMAP_BYTES as u64),
        _ => None,
    }
}

/// Per-value width that sizing charges. Object strings and tuples use the
/// shape's actual maxima; small identity fields use their fixed limits.
pub(super) fn value_width(field: &Field, shape: PageShape) -> u64 {
    if is_object_string(field) {
        return shape.object_bytes;
    }
    value_limit(field).unwrap_or(shape.key_bytes)
}

/// Shared physical widths for bounded, dictionary-free scalar IPC arrays.
pub(super) fn fixed_width(data_type: &D) -> Option<u64> {
    match data_type {
        D::Int8 | D::UInt8 => Some(1),
        D::Int16 | D::UInt16 => Some(2),
        D::Int32 | D::UInt32 => Some(4),
        D::Int64 | D::UInt64 | D::Timestamp(_, _) => Some(8),
        D::Decimal128(_, _) => Some(16),
        D::FixedSizeBinary(width) if *width > 0 => Some(*width as u64),
        _ => None,
    }
}

// These field shapes retain the previous tuple budget without retaining a
// decoder, encoder, or directory kind for retired data trees.
fn tuple_envelope(binding: &PageSchema, file: bool) -> Result<std::sync::Arc<Schema>, FormatError> {
    use std::sync::Arc;

    use super::schema::{data_file, selection_root};
    fn f(name: &str, ty: D, nullable: bool) -> Field {
        Field::new(name, ty, nullable)
    }
    fn u(name: &str) -> Field {
        f(name, D::UInt64, false)
    }
    fn structure(fields: Vec<Field>) -> D {
        D::Struct(fields.into())
    }
    fn list(ty: D) -> D {
        D::List(Arc::new(f("item", ty, false)))
    }
    fn stamp() -> D {
        structure(vec![u("revision"), u("mutation_ordinal")])
    }
    let base = page_schema(binding)?;
    if binding.level != 0 {
        return Ok(base);
    }
    let mut fields = vec![f("key", D::Binary, false)];
    fields.extend(if file {
        vec![
            f("data_file", data_file(), false),
            f("deleted", selection_root(), false),
        ]
    } else {
        vec![
            f("stamp", stamp(), false),
            f(
                "location",
                structure(vec![f("file_key", D::UInt32, false), u("ordinal")]),
                false,
            ),
            // Exactly the first row holds the complete page-local table;
            // subsequent rows are null. This is not an IPC dictionary.
            f(
                "file_keys",
                list(structure(vec![
                    f("cluster_min", D::Binary, false),
                    f("file_id", D::Utf8, false),
                ])),
                true,
            ),
        ]
    });
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        base.metadata().clone(),
    )))
}
