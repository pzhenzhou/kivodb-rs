//! Detach Arrow buffers from caller-owned allocations before queueing a query.
use std::collections::HashMap;
use std::ptr::NonNull;

use arrow_array::{ArrayRef, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer};
use arrow_data::{ArrayData, BufferSpec, layout};

use crate::domain::error::EngineError;

pub(super) fn owned(
    params: &[ArrayRef],
    mut remaining: usize,
) -> Result<Vec<ArrayRef>, EngineError> {
    let data: Vec<_> = params.iter().map(|p| p.to_data()).collect();
    let mut groups = HashMap::new();
    for array in &data {
        collect(array, &mut groups);
    }
    let mut copies = HashMap::with_capacity(groups.len());
    for (base, (alignment, mut views)) in groups {
        views.sort_unstable_by_key(|b| b.ptr_offset());
        let start_offset = views[0].ptr_offset();
        // A custom allocation can start unaligned while a typed view within
        // it is aligned. Preserve the alignment of all views sharing the copy.
        let padding = views[0].as_ptr().addr() % alignment;
        let end_offset = views
            .iter()
            .map(|b| b.ptr_offset() + b.len())
            .max()
            .unwrap_or(0);
        let size = (end_offset - start_offset).checked_add(padding).ok_or(
            EngineError::ResourceExhausted {
                resource: "query parameter bytes",
            },
        )?;
        remaining = remaining
            .checked_sub(size)
            .ok_or(EngineError::ResourceExhausted {
                resource: "query parameter bytes",
            })?;
        let mut copy = MutableBuffer::from_len_zeroed(size);
        let mut copied_end = 0;
        for buffer in views {
            let offset = buffer.ptr_offset() - start_offset + padding;
            let end = offset + buffer.len();
            let start = copied_end.max(offset);
            if start < end {
                copy[start..end].copy_from_slice(&buffer[start - offset..]);
                copied_end = end;
            }
        }
        copies.insert(base, (start_offset, Buffer::from(copy).slice(padding)));
    }
    data.into_iter()
        .map(|array| rebuild(&array, &copies).map(make_array))
        .collect()
}

type Views<'a> = HashMap<NonNull<u8>, (usize, Vec<&'a Buffer>)>;

fn collect<'a>(array: &'a ArrayData, groups: &mut Views<'a>) {
    let mut add = |buffer: &'a Buffer, alignment: usize| {
        let group = groups.entry(buffer.data_ptr()).or_default();
        group.0 = group.0.max(alignment);
        group.1.push(buffer);
    };
    let layout = layout(array.data_type());
    for (i, buffer) in array.buffers().iter().enumerate() {
        let alignment = match layout.buffers.get(i) {
            Some(BufferSpec::FixedWidth { alignment, .. }) => *alignment,
            _ => 1,
        };
        add(buffer, alignment);
    }
    if let Some(nulls) = array.nulls() {
        add(nulls.buffer(), 1);
    }
    for child in array.child_data() {
        collect(child, groups);
    }
}

fn rebuild(
    array: &ArrayData,
    copies: &HashMap<NonNull<u8>, (usize, Buffer)>,
) -> Result<ArrayData, EngineError> {
    let copied = |b: &Buffer| {
        let (start, copy) = &copies[&b.data_ptr()];
        copy.slice_with_length(b.ptr_offset() - start, b.len())
    };
    let nulls = array
        .nulls()
        .map(|n| NullBuffer::new(BooleanBuffer::new(copied(n.buffer()), n.offset(), n.len())));
    let children = array
        .child_data()
        .iter()
        .map(|child| rebuild(child, copies))
        .collect::<Result<Vec<_>, _>>()?;
    array
        .clone()
        .into_builder()
        .buffers(array.buffers().iter().map(copied).collect())
        .nulls(nulls)
        .child_data(children)
        .build()
        .map_err(|error| EngineError::InvalidInput {
            reason: error.to_string(),
        })
}
