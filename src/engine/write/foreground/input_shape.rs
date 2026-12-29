//! Size of a selected logical Arrow range before materialization.
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, downcast_dictionary_array};
use arrow_schema::DataType;

use crate::common::config::WriteShape;
use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MutationKind {
    Delete,
    Update,
}

pub(super) fn invalid(reason: impl ToString) -> EngineError {
    EngineError::InvalidInput {
        reason: reason.to_string(),
    }
}

pub(super) fn input_bytes(batch: &RecordBatch) -> u64 {
    retained_input_bytes(std::slice::from_ref(batch))
}

/// Source batches from a lookup can share an IPC allocation.
pub(super) fn retained_input_bytes(batches: &[RecordBatch]) -> u64 {
    let buffers = crate::resources::arrow_memory::retained_bytes(
        batches.iter().flat_map(RecordBatch::columns),
    );
    batches.iter().fold(buffers as u64, |bytes, batch| {
        let schema = batch.schema_ref();
        schema.metadata().iter().fold(
            bytes.saturating_add(schema.fields().size() as u64),
            |n, (k, v)| {
                n.saturating_add(k.capacity() as u64)
                    .saturating_add(v.capacity() as u64)
                    .saturating_add(64)
            },
        )
    })
}

pub(super) fn shape(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
) -> Result<WriteShape, EngineError> {
    let mut shape = WriteShape {
        rows: batch.num_rows() as u64,
        retained,
        schema: batch.schema_ref().fields().size() as u64,
        ..Default::default()
    };
    for (key, value) in batch.schema_ref().metadata() {
        shape.schema = shape
            .schema
            .saturating_add((key.capacity() + value.capacity() + 64) as u64);
    }
    let schema = batch.schema_ref();
    for (index, column) in batch.columns().iter().enumerate() {
        let name = schema.field(index).name();
        let is_dynamic = def
            .fields()
            .iter()
            .find(|field| field.name == *name)
            .is_some_and(|field| field.logical_type == LogicalType::Dynamic);
        measure_column(&mut shape, column, 0, column.len(), is_dynamic)?;
    }
    Ok(shape)
}

pub(super) fn selected(
    shape: &mut WriteShape,
    array: &ArrayRef,
    row: usize,
    is_dynamic: bool,
) -> Result<(), EngineError> {
    measure_column(shape, array, row, 1, is_dynamic)
}

pub(super) fn measure_column(
    shape: &mut WriteShape,
    array: &ArrayRef,
    start: usize,
    len: usize,
    is_dynamic: bool,
) -> Result<(), EngineError> {
    let prev_expanded = shape.expanded;
    let prev_cells = shape.cells;
    let prev_names = shape.names;
    range(shape, array, start, len, 0)?;
    if is_dynamic {
        let all_null = matches!(array.data_type(), DataType::Null)
            || (start == 0 && len == array.len() && array.null_count() == len)
            || (len == 1 && array.is_null(start));
        if all_null {
            // An all-null Dynamic column produces empty Variant buffers (validity + offsets only).
            let n = len as u64;
            shape.dynamic_expanded = shape
                .dynamic_expanded
                .saturating_add(n.div_ceil(8).saturating_add((n + 1).saturating_mul(8)));
        } else {
            shape.dynamic_expanded = shape
                .dynamic_expanded
                .saturating_add(shape.expanded.saturating_sub(prev_expanded));
            shape.dynamic_cells = shape
                .dynamic_cells
                .saturating_add(shape.cells.saturating_sub(prev_cells));
            shape.dynamic_names = shape
                .dynamic_names
                .saturating_add(shape.names.saturating_sub(prev_names));
        }
    }
    Ok(())
}

fn range(
    shape: &mut WriteShape,
    array: &ArrayRef,
    start: usize,
    len: usize,
    depth: usize,
) -> Result<(), EngineError> {
    if depth > 64 {
        return Err(invalid("input nesting exceeds 64"));
    }
    let n = len as u64;
    shape.cells = shape.cells.saturating_add(n);
    let bytes = match array.data_type() {
        DataType::Struct(fields) => {
            for (child, field) in array.as_struct().columns().iter().zip(fields) {
                shape.names = shape
                    .names
                    .saturating_add(n.saturating_mul(field.name().len() as u64 + 8));
                range(shape, child, start, len, depth + 1)?;
            }
            0
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let values = dictionary.values();
            if let Some(width) = values.data_type().primitive_width() {
                shape.cells = shape.cells.saturating_add(n);
                n.saturating_mul(width as u64)
            } else {
                let dict = array.as_ref();
                downcast_dictionary_array!(dict => {
                    for row in start..start + len {
                        if let Some(key) = dict.key(row) {
                            range(shape, values, key, 1, depth + 1)?;
                        } else {
                            shape.expanded = shape.expanded.saturating_add(8);
                        }
                    }
                }, _ => return Err(invalid("invalid Arrow dictionary")));
                0
            }
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let begin = offsets[start] as usize;
            range(
                shape,
                list.values(),
                begin,
                offsets[start + len] as usize - begin,
                depth + 1,
            )?;
            (n + 1).saturating_mul(4)
        }
        DataType::Utf8 => {
            let offsets = array.as_string::<i32>().value_offsets();
            (offsets[start + len] - offsets[start]) as u64 + (n + 1) * 4
        }
        DataType::Binary => {
            let offsets = array.as_binary::<i32>().value_offsets();
            (offsets[start + len] - offsets[start]) as u64 + (n + 1) * 4
        }
        DataType::Union(..) => {
            let union = array.as_union();
            for row in start..start + len {
                range(
                    shape,
                    union.child(union.type_id(row)),
                    union.value_offset(row),
                    1,
                    depth + 1,
                )?;
            }
            n.saturating_mul(5)
        }
        DataType::Boolean => n.div_ceil(8),
        DataType::Null => 0,
        dt if dt.primitive_width().is_some() => {
            n.saturating_mul(dt.primitive_width().unwrap_or_default() as u64)
        }
        _ => {
            // Other physical inputs can be presented for Dynamic conversion.
            // Keep a conservative full-child bound until the converter validates them.
            let data = array.to_data();
            for child in data.child_data() {
                let child = arrow_array::make_array(child.clone());
                range(shape, &child, 0, child.len(), depth + 1)?;
            }
            data.buffers()
                .iter()
                .fold(0u64, |sum, b| sum.saturating_add(b.len() as u64))
        }
    };
    shape.expanded = shape
        .expanded
        .saturating_add(bytes)
        .saturating_add(n.div_ceil(8));
    Ok(())
}
