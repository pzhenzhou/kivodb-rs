//! Each 36-byte record binds one original field window to a physical row span.
//! The object list stays visible to the authenticated GC graph.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, ListArray, RecordBatch, StructArray};

use super::{Entry, FormatError, Layout, arrays, bad, values};
use crate::format::{MAX_PATCH_OBJECTS, PatchPack};

const SIZE: usize = 36;
pub(super) fn append(
    columns: &mut Vec<ArrayRef>,
    layout: &Layout,
    entries: &[Entry],
) -> Result<(), FormatError> {
    let mut objects = Vec::new();
    let mut indices = Vec::new();
    for entry in entries {
        let mut bytes = Vec::new();
        let mut list = Vec::new();
        for (i, group) in entry.patches.groups().enumerate() {
            list.push(values::object(group[0].source().0));
            for p in group {
                for (block, start, len) in p.spans() {
                    bytes.extend_from_slice(&p.field().to_le_bytes());
                    bytes.extend([i as u8, u8::from(p.dense())]);
                    bytes.extend_from_slice(&(p.rows() as u32).to_le_bytes());
                    bytes.extend_from_slice(&block.to_le_bytes());
                    bytes.extend_from_slice(&start.to_le_bytes());
                    bytes.extend_from_slice(&len.to_le_bytes());
                    bytes.extend_from_slice(&p.original_blocks().to_le_bytes());
                    bytes.extend_from_slice(&(p.source().1 as u32).to_le_bytes());
                    bytes.extend_from_slice(&p.object_blocks().to_le_bytes());
                }
            }
        }
        objects.push(if list.is_empty() {
            arrays::Cell::Null
        } else {
            arrays::Cell::List(list)
        });
        indices.push((!bytes.is_empty()).then_some(bytes));
    }
    columns.push(arrays::array(layout.shard.field(columns.len()), &objects)?);
    columns.push(Arc::new(BinaryArray::from_iter(indices)));
    Ok(())
}
fn index(batch: &RecordBatch) -> Result<&BinaryArray, FormatError> {
    batch
        .column_by_name("patch_index")
        .and_then(|a| a.as_any().downcast_ref())
        .ok_or_else(bad)
}
pub(super) fn touches(batch: &RecordBatch, row: usize, field: u64) -> bool {
    index(batch).is_ok_and(|a| {
        a.is_valid(row)
            && a.value(row)
                .chunks_exact(SIZE)
                .any(|r| r[..8] == field.to_le_bytes())
    })
}
pub(super) fn decode(batch: &RecordBatch, row: usize) -> Result<Vec<PatchPack>, FormatError> {
    let ids = index(batch)?;
    let list = batch
        .column_by_name("patch_objects")
        .and_then(|a| a.as_any().downcast_ref::<ListArray>())
        .ok_or_else(bad)?;
    let cells = list.value(row);
    if ids.is_null(row) && list.is_null(row) && cells.is_empty() {
        return Ok(Vec::new());
    }
    if ids.is_null(row)
        || list.is_null(row)
        || cells.is_empty()
        || cells.len() > MAX_PATCH_OBJECTS
        || cells.null_count() != 0
    {
        return Err(bad());
    }
    let objects = values::Objects::new(
        cells
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(bad)?,
    )?;
    let bytes = ids.value(row);
    if !bytes.len().is_multiple_of(SIZE) {
        return Err(bad());
    }
    let mut records = bytes.chunks_exact(SIZE).peekable();
    let mut packs = Vec::new();
    for slot in 0..cells.len() {
        let object = objects.get(slot)?;
        if records.peek().is_none_or(|r| r[8] as usize != slot)
            || packs
                .last()
                .is_some_and(|p: &PatchPack| p.source().0 == &object)
        {
            return Err(bad());
        }
        while let Some(&header) = records.peek().filter(|r| r[8] as usize == slot) {
            if header[9] > 1 {
                return Err(bad());
            }
            let field = u64::from_le_bytes(header[..8].try_into().map_err(|_| bad())?);
            let rows = u32::from_le_bytes(header[10..14].try_into().map_err(|_| bad())?);
            let mut spans = Vec::new();
            while let Some(r) =
                records.next_if(|r| r[..14] == header[..14] && r[24..] == header[24..])
            {
                spans.push((
                    u32::from_le_bytes(r[14..18].try_into().map_err(|_| bad())?),
                    u32::from_le_bytes(r[18..22].try_into().map_err(|_| bad())?),
                    u16::from_le_bytes([r[22], r[23]]),
                ));
            }
            packs.push(PatchPack::new(
                object.clone(),
                field,
                header[9] == 1,
                rows,
                u32::from_le_bytes(header[24..28].try_into().map_err(|_| bad())?),
                (
                    u32::from_le_bytes(header[28..32].try_into().map_err(|_| bad())?),
                    u32::from_le_bytes(header[32..].try_into().map_err(|_| bad())?),
                ),
                spans,
            ));
        }
    }
    if records.next().is_some() {
        return Err(bad());
    }
    Ok(packs)
}

impl super::Shard {
    /// Both recovery and GC validate all object slots, including file-wide bindings.
    pub(super) fn patch_bindings(
        &self,
        row: usize,
        rows: u64,
    ) -> Result<crate::format::FilePatches, FormatError> {
        let start = self.batch.num_columns() - 5;
        let ids = self
            .batch
            .column(start + 2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(bad)?;
        let fixed = self.object(row, start)?;
        if ids.is_valid(row) != fixed.is_some() {
            return Err(bad());
        }
        let fields = ids
            .value(row)
            .chunks(8)
            .map(|bytes| Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| bad())?)))
            .collect::<Result<Vec<_>, FormatError>>()?;
        crate::format::FilePatches::new(fixed, fields.into(), self.object(row, start + 1)?)?
            .bind(decode(&self.batch, row)?, rows)
    }
}
