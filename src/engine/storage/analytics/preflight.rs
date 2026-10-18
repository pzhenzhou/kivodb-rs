//! Bounded IPC page preflight. It inspects borrowed metadata and buffers before
//! Arrow materializes arrays. It performs no remote reads and constructs no pages.
use arrow_schema::{DataType as D, Field, Schema};

use super::{FormatError, IpcBounds, PageShape};

pub fn preflight_page(
    bytes: &[u8],
    digest: &[u8; 32],
    schema: &Schema,
    shape: PageShape,
    encoded_cap: u64,
    decoded_cap: u64,
) -> Result<(), FormatError> {
    let bound = IpcBounds::for_schema(schema, shape)?;
    if bytes.len() as u64 > encoded_cap || !bound.fits(encoded_cap, decoded_cap) {
        return Err(FormatError::ResourceExhausted(
            "page bytes or decoded allocation",
        ));
    }
    if bytes.len() as u64 > bound.encoded {
        return Err(FormatError::Corruption("page exceeds declared shape"));
    }
    if &crate::object_store::digest(bytes) != digest {
        return Err(FormatError::Corruption("page digest"));
    }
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
    if batch.length() < 0 || batch.length() as u64 != shape.rows {
        return Err(FormatError::Corruption("IPC page entry count"));
    }
    let nodes = batch.nodes().ok_or(FormatError::Corruption("IPC nodes"))?;
    let buffers = batch
        .buffers()
        .ok_or(FormatError::Corruption("IPC buffers"))?;
    let mut cursor = Cursor {
        batch,
        body: &bytes[body_start..],
        node: 0,
        buffer: 0,
    };
    for field in schema.fields() {
        cursor.field(field, shape.rows, shape)?;
    }
    if cursor.node != nodes.len() || cursor.buffer != buffers.len() {
        return Err(FormatError::Corruption("extra IPC nodes or buffers"));
    }
    Ok(())
}
struct Cursor<'a> {
    batch: arrow_ipc::RecordBatch<'a>,
    body: &'a [u8],
    node: usize,
    buffer: usize,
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

    fn field(&mut self, field: &Field, rows: u64, shape: PageShape) -> Result<(), FormatError> {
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
        let width = match field.data_type() {
            D::UInt8 => Some(1),
            D::UInt16 => Some(2),
            D::UInt32 => Some(4),
            D::UInt64 => Some(8),
            D::FixedSizeBinary(32) => Some(32),
            _ => None,
        };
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
            D::Struct(fields) => {
                for child in fields {
                    self.field(child, rows, shape)?;
                }
                Ok(())
            }
            D::Binary | D::Utf8 => {
                let offsets = self.buffer()?;
                let values = self.buffer()?;
                validate_offsets(offsets, rows, values.len() as u64)?;
                let cap = super::bounds::value_capacity(field, shape);
                let mut previous = 0usize;
                for offset in offsets.chunks_exact(4).skip(1) {
                    let end = i32::from_le_bytes(
                        offset
                            .try_into()
                            .map_err(|_| FormatError::Corruption("IPC offset"))?,
                    ) as usize;
                    if (end - previous) as u64 > cap {
                        return Err(FormatError::Corruption("IPC value capacity"));
                    }
                    if *field.data_type() == D::Utf8 {
                        std::str::from_utf8(&values[previous..end])
                            .map_err(|_| FormatError::Corruption("IPC UTF8 boundary"))?;
                    }
                    previous = end;
                }
                Ok(())
            }
            D::List(child) => {
                let offsets = self.buffer()?;
                let count = if field.name() == "file_keys" {
                    shape.file_keys
                } else {
                    shape.selection_items
                };
                let actual = if field.name() == "file_keys" {
                    count
                } else {
                    let last = offsets
                        .get(offsets.len().saturating_sub(4)..)
                        .ok_or(FormatError::Corruption("list offsets"))?;
                    let n = i32::from_le_bytes(
                        last.try_into()
                            .map_err(|_| FormatError::Corruption("list offsets"))?,
                    );
                    if n < 0 || n as u64 > count {
                        return Err(FormatError::Corruption("selection list capacity"));
                    }
                    n as u64
                };
                validate_offsets(offsets, rows, actual)?;
                self.field(child, actual, shape)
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
