//! Bounded IPC page preflight. It inspects borrowed metadata and buffers before
//! Arrow materializes arrays. It performs no remote reads and constructs no pages.
use arrow_schema::{DataType as D, Field, Schema};

use super::bounds::{is_object_string, value_limit};
use super::{FormatError, IpcBounds, PageShape};

/// What an authenticated reference records about a page before decoding it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageExpectation {
    pub rows: u64,
    /// Upper bound for the decoded allocation of this page.
    pub decoded_bytes: u64,
}

/// Authenticate untrusted page bytes, observe their shape from the IPC
/// buffers, and admit them before any array is materialized. Each value is
/// checked against its per-value hard limit; sizing uses the observed actual
/// lengths. Returns the observed shape.
pub fn preflight_page(
    bytes: &[u8],
    digest: &[u8; 32],
    schema: &Schema,
    expected: PageExpectation,
    encoded_cap: u64,
    decoded_cap: u64,
) -> Result<PageShape, FormatError> {
    if bytes.len() as u64 > encoded_cap {
        return Err(FormatError::ResourceExhausted(
            "page bytes or decoded allocation",
        ));
    }
    if &crate::object_store::digest(bytes) != digest {
        return Err(FormatError::Corruption("page digest"));
    }
    authenticated_page(bytes, schema, expected, encoded_cap, decoded_cap)
}

/// The parent pack was authenticated before this bounded child is decoded.
pub(crate) fn authenticated_page(
    bytes: &[u8],
    schema: &Schema,
    expected: PageExpectation,
    encoded_cap: u64,
    decoded_cap: u64,
) -> Result<PageShape, FormatError> {
    let shape = observe_shape(bytes, schema)?;
    if shape.rows != expected.rows {
        return Err(FormatError::Corruption("IPC page entry count"));
    }
    let bound = admit(bytes, schema, shape, encoded_cap, decoded_cap)?;
    if bound.decoded > expected.decoded_bytes {
        return Err(FormatError::Corruption("page decoded bound"));
    }
    Ok(shape)
}

/// Check locally encoded bytes against the shape that their writer declared,
/// without hashing them. The encoder computes the digest once, afterward.
pub(crate) fn preflight_layout(
    bytes: &[u8],
    schema: &Schema,
    declared: PageShape,
    encoded_cap: u64,
    decoded_cap: u64,
) -> Result<(), FormatError> {
    if bytes.len() as u64 > encoded_cap {
        return Err(FormatError::ResourceExhausted(
            "page bytes or decoded allocation",
        ));
    }
    let observed = observe_shape(bytes, schema)?;
    if observed.rows != declared.rows
        || observed.file_keys != declared.file_keys
        || observed.selection_items > declared.selection_items
        || observed.key_bytes > declared.key_bytes
        || observed.object_bytes > declared.object_bytes
    {
        return Err(FormatError::Corruption("page exceeds declared shape"));
    }
    admit(bytes, schema, declared, encoded_cap, decoded_cap).map(|_| ())
}

pub(super) fn admit(
    bytes: &[u8],
    schema: &Schema,
    shape: PageShape,
    encoded_cap: u64,
    decoded_cap: u64,
) -> Result<IpcBounds, FormatError> {
    let bound = IpcBounds::for_schema(schema, shape)?;
    if !bound.fits(encoded_cap, decoded_cap) {
        return Err(FormatError::ResourceExhausted(
            "page bytes or decoded allocation",
        ));
    }
    if bytes.len() as u64 > bound.encoded {
        return Err(FormatError::Corruption("page exceeds declared shape"));
    }
    Ok(bound)
}

/// Read the shape that the IPC buffers declare. The caller has already bounded
/// the byte length; this walk reads offsets in place and allocates nothing.
pub(crate) fn observe_shape(bytes: &[u8], schema: &Schema) -> Result<PageShape, FormatError> {
    if bytes.len() < 8 || bytes[..4] != [255; 4] {
        return Err(FormatError::Corruption("IPC framing"));
    }
    let meta = i32::from_le_bytes(
        bytes[4..8]
            .try_into()
            .map_err(|_| FormatError::Corruption("IPC metadata length"))?,
    );
    if meta < 0 {
        return Err(FormatError::Corruption("IPC metadata length"));
    }
    let body_start = 8usize
        .checked_add(meta as usize)
        .filter(|n| *n <= bytes.len())
        .ok_or(FormatError::Corruption("IPC metadata range"))?;
    let message = arrow_ipc::root_as_message(&bytes[8..body_start])
        .map_err(|_| FormatError::Corruption("IPC metadata"))?;
    if message.version() != arrow_ipc::MetadataVersion::V5 {
        return Err(FormatError::Unsupported("IPC metadata version"));
    }
    if message.bodyLength() < 0 || message.bodyLength() as usize != bytes.len() - body_start {
        return Err(FormatError::Corruption("IPC body length"));
    }
    let batch = message
        .header_as_record_batch()
        .ok_or(FormatError::Corruption("IPC page must be a RecordBatch"))?;
    if batch.compression().is_some() || batch.variadicBufferCounts().is_some() {
        return Err(FormatError::Unsupported("compressed or variadic IPC page"));
    }
    if batch.length() < 0 {
        return Err(FormatError::Corruption("IPC page entry count"));
    }
    let rows = batch.length() as u64;
    let nodes = batch.nodes().ok_or(FormatError::Corruption("IPC nodes"))?;
    let buffers = batch
        .buffers()
        .ok_or(FormatError::Corruption("IPC buffers"))?;
    let mut cursor = Cursor {
        batch,
        body: &bytes[body_start..],
        node: 0,
        buffer: 0,
        shape: PageShape {
            rows,
            file_keys: 0,
            key_bytes: 0,
            object_bytes: 0,
            selection_items: 0,
        },
    };
    for field in schema.fields() {
        cursor.field(field, rows)?;
    }
    if cursor.node != nodes.len() || cursor.buffer != buffers.len() {
        return Err(FormatError::Corruption("extra IPC nodes or buffers"));
    }
    Ok(cursor.shape)
}
struct Cursor<'a> {
    batch: arrow_ipc::RecordBatch<'a>,
    body: &'a [u8],
    node: usize,
    buffer: usize,
    shape: PageShape,
}
impl<'a> Cursor<'a> {
    fn buffer(&mut self) -> Result<&'a [u8], FormatError> {
        let buffers = self
            .batch
            .buffers()
            .ok_or(FormatError::Corruption("IPC buffers"))?;
        if self.buffer >= buffers.len() {
            return Err(FormatError::Corruption("missing IPC buffer"));
        }
        let b = buffers.get(self.buffer);
        self.buffer += 1;
        if b.offset() < 0 || b.length() < 0 {
            return Err(FormatError::Corruption("negative IPC buffer"));
        }
        let end = (b.offset() as u64)
            .checked_add(b.length() as u64)
            .filter(|n| *n <= self.body.len() as u64)
            .ok_or(FormatError::Corruption("IPC buffer range"))?;
        Ok(&self.body[b.offset() as usize..end as usize])
    }

    fn field(&mut self, field: &Field, rows: u64) -> Result<(), FormatError> {
        let nodes = self
            .batch
            .nodes()
            .ok_or(FormatError::Corruption("IPC nodes"))?;
        if self.node >= nodes.len() {
            return Err(FormatError::Corruption("missing IPC node"));
        }
        let node = nodes.get(self.node);
        self.node += 1;
        if node.length() < 0
            || node.length() as u64 != rows
            || node.null_count() < 0
            || node.null_count() as u64 > rows
        {
            return Err(FormatError::Corruption("IPC array length or null count"));
        }
        let validity = self.buffer()?;
        if (!validity.is_empty() && validity.len() as u64 != rows.div_ceil(8))
            || (node.null_count() != 0 && validity.is_empty())
        {
            return Err(FormatError::Corruption("IPC validity length"));
        }
        if !validity.is_empty() {
            let valid = validity
                .iter()
                .enumerate()
                .map(|(index, byte)| {
                    let remaining = rows.saturating_sub(index as u64 * 8).min(8);
                    let mask = ((1u16 << remaining) - 1) as u8;
                    (byte & mask).count_ones() as u64
                })
                .sum::<u64>();
            if rows - valid != node.null_count() as u64 {
                return Err(FormatError::Corruption("IPC validity count"));
            }
        }
        let width = super::bounds::fixed_width(field.data_type());
        if let Some(width) = width {
            if self.buffer()?.len() as u64
                != rows
                    .checked_mul(width)
                    .ok_or(FormatError::Corruption("IPC fixed buffer overflow"))?
            {
                return Err(FormatError::Corruption("IPC fixed buffer length"));
            }
            return Ok(());
        }
        match field.data_type() {
            D::Boolean => {
                if self.buffer()?.len() as u64 != rows.div_ceil(8) {
                    return Err(FormatError::Corruption("IPC boolean buffer length"));
                }
                Ok(())
            }
            D::Struct(fields) => {
                for child in fields {
                    self.field(child, rows)?;
                }
                Ok(())
            }
            D::Binary | D::Utf8 => {
                let offsets = self.buffer()?;
                let values = self.buffer()?;
                validate_offsets(offsets, rows, values.len() as u64)?;
                let limit = value_limit(field);
                let mut previous = 0usize;
                let mut longest = 0usize;
                for offset in offsets.chunks_exact(4).skip(1) {
                    let end = i32::from_le_bytes(
                        offset
                            .try_into()
                            .map_err(|_| FormatError::Corruption("IPC offset"))?,
                    ) as usize;
                    if limit.is_some_and(|l| (end - previous) as u64 > l) {
                        return Err(FormatError::Corruption("IPC value capacity"));
                    }
                    if *field.data_type() == D::Utf8 {
                        std::str::from_utf8(&values[previous..end])
                            .map_err(|_| FormatError::Corruption("IPC UTF8 boundary"))?;
                    }
                    longest = longest.max(end - previous);
                    previous = end;
                }
                let longest = longest as u64;
                if is_object_string(field) {
                    self.shape.object_bytes = self.shape.object_bytes.max(longest);
                } else if limit.is_none() {
                    self.shape.key_bytes = self.shape.key_bytes.max(longest);
                }
                Ok(())
            }
            D::List(child) => {
                let offsets = self.buffer()?;
                let last = offsets
                    .get(offsets.len().saturating_sub(4)..)
                    .ok_or(FormatError::Corruption("list offsets"))?;
                let n = i32::from_le_bytes(
                    last.try_into()
                        .map_err(|_| FormatError::Corruption("list offsets"))?,
                );
                if n < 0 {
                    return Err(FormatError::Corruption("list offsets"));
                }
                let actual = n as u64;
                validate_offsets(offsets, rows, actual)?;
                if field.name() == "file_keys" {
                    self.shape.file_keys = actual;
                } else {
                    // Every selection list is sized by the same item count.
                    self.shape.selection_items = self.shape.selection_items.max(actual);
                }
                self.field(child, actual)
            }
            _ => Err(FormatError::Unsupported("IPC preflight type")),
        }
    }
}
fn validate_offsets(bytes: &[u8], rows: u64, values: u64) -> Result<(), FormatError> {
    if rows.checked_add(1).and_then(|n| n.checked_mul(4)) != Some(bytes.len() as u64) {
        return Err(FormatError::Corruption("IPC offset count"));
    }
    let mut previous = 0;
    for (i, chunk) in bytes.chunks_exact(4).enumerate() {
        let value = i32::from_le_bytes(
            chunk
                .try_into()
                .map_err(|_| FormatError::Corruption("IPC offset"))?,
        );
        if value < 0 || (i == 0 && value != 0) || value as u64 > values || value < previous {
            return Err(FormatError::Corruption("IPC offsets"));
        }
        previous = value;
    }
    if previous as u64 != values {
        return Err(FormatError::Corruption("IPC final offset"));
    }
    Ok(())
}
