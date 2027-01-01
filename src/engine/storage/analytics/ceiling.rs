//! Bounds for one compact Arrow row, including its canonical Vortex views.
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::DataType;

use crate::common::schema::{LogicalType, TableDef};
use crate::storage::data_write::DataInput;

pub(crate) fn variable(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Struct { fields } => fields.iter().any(|f| variable(&f.logical_type)),
        LogicalType::List { .. }
        | LogicalType::Dynamic
        | LogicalType::Utf8
        | LogicalType::Binary
        | LogicalType::Json => true,
        _ => false,
    }
}

// Array header, offsets and aligned validity and value buffers. Each element
// has room for its Arrow scalar and a 16-byte Vortex view.
const NODE: u64 = 512;
const ELEMENT: u64 = 48;

fn nodes(ty: &LogicalType) -> u128 {
    match ty {
        LogicalType::Struct { fields } => {
            1 + fields.iter().map(|f| nodes(&f.logical_type)).sum::<u128>()
        }
        LogicalType::List { element, .. } => 1 + nodes(element),
        LogicalType::Dynamic => 3, // Variant struct, metadata and value
        _ => 1,
    }
}

/// Header and scalar space per normalized row, including empty children.
pub(crate) fn normalized_row(ty: &LogicalType) -> u128 {
    u128::from(NODE + ELEMENT) * nodes(ty)
}

pub(crate) fn normalized_payload(cells: u64, bytes: u64) -> u128 {
    u128::from(ELEMENT) * u128::from(cells) + 2 * u128::from(bytes)
}

pub(crate) fn document(width: u64) -> u64 {
    3 * (NODE + ELEMENT) + 2 * width
}

pub(crate) fn contribution(array: &ArrayRef, start: usize, end: usize) -> u64 {
    let span = |offsets: &[i32]| (offsets[end] - offsets[start]) as u64;
    let children = match array.data_type() {
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|child| contribution(child, start, end))
            .sum(),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            contribution(
                list.values(),
                offsets[start] as usize,
                offsets[end] as usize,
            )
        }
        DataType::Utf8 => span(array.as_string::<i32>().value_offsets()) * 2,
        DataType::Binary => span(array.as_binary::<i32>().value_offsets()) * 2,
        _ => 0,
    };
    NODE + ELEMENT * (end - start) as u64 + children
}

pub(crate) fn maximum(array: &ArrayRef) -> u64 {
    fn offsets(values: &[i32]) -> u64 {
        values
            .windows(2)
            .map(|w| (w[1] - w[0]) as u64)
            .max()
            .map_or(0, |n| NODE + ELEMENT + 2 * n)
    }
    match array.data_type() {
        DataType::Utf8 => offsets(array.as_string::<i32>().value_offsets()),
        DataType::Binary => offsets(array.as_binary::<i32>().value_offsets()),
        DataType::Struct(_) => {
            let mut sizes = vec![NODE + ELEMENT; array.len()];
            fn add(array: &ArrayRef, sizes: &mut [u64]) {
                let offsets = match array.data_type() {
                    DataType::Utf8 => array.as_string::<i32>().value_offsets(),
                    DataType::Binary => array.as_binary::<i32>().value_offsets(),
                    DataType::Struct(_) => {
                        for n in sizes.iter_mut() {
                            *n += NODE + ELEMENT;
                        }
                        for child in array.as_struct().columns() {
                            add(child, sizes);
                        }
                        return;
                    }
                    DataType::List(_) => {
                        for (i, n) in sizes.iter_mut().enumerate() {
                            *n += contribution(array, i, i + 1);
                        }
                        return;
                    }
                    _ => {
                        for n in sizes {
                            *n += NODE + ELEMENT;
                        }
                        return;
                    }
                };
                for (n, w) in sizes.iter_mut().zip(offsets.windows(2)) {
                    *n += NODE + ELEMENT + 2 * (w[1] - w[0]) as u64;
                }
            }
            for child in array.as_struct().columns() {
                add(child, &mut sizes);
            }
            sizes.into_iter().max().unwrap_or_default()
        }
        _ => (0..array.len())
            .map(|i| contribution(array, i, i + 1))
            .max()
            .unwrap_or_default(),
    }
}

pub(crate) fn fixed(ty: &LogicalType) -> u64 {
    NODE + ELEMENT
        + match ty {
            LogicalType::Struct { fields } => {
                fields.iter().map(|field| fixed(&field.logical_type)).sum()
            }
            _ => 0,
        }
}

/// The establishing row already proved depth, node count and physical key
/// widths. The two version fields and root are absent from the logical patch.
pub(crate) fn admit_sparse_patch(
    def: &TableDef,
    patch: &RecordBatch,
    config: &crate::common::config::KivoConfig,
    omitted: impl Fn(u64) -> u64,
) -> bool {
    let Ok(shape) = DataInput::inspect(patch) else {
        return false;
    };
    let mut bytes = 3 * (NODE + ELEMENT)
        + shape.array_nodes * NODE
        + shape.array_elements * ELEMENT
        + shape.retained_input * 2;
    let primary = def.key(def.primary_key()).expect("validated primary key");
    for field in def.fields() {
        if patch.column_by_name(&field.name).is_none()
            || primary.fields.iter().any(|p| p.0[0] == field.id)
        {
            bytes = bytes.saturating_add(if variable(&field.logical_type) {
                omitted(field.id)
            } else {
                fixed(&field.logical_type)
            });
        }
    }
    let writer = &config.analytics_write;
    let shape = DataInput {
        retained_input: bytes,
        array_elements: 0,
        ..shape
    };
    bytes <= writer.file_bytes
        && super::file_write::admits(&shape, writer)
        && bytes.saturating_add(384 + 2 * def.limits().max_key_bytes as u64)
            <= config.checkpoint.analytics_materialize_bytes()
}

pub(crate) fn admit_path(
    def: &TableDef,
    id: u64,
    width: u64,
    config: &crate::common::config::KivoConfig,
    omitted: impl Fn(u64) -> u64,
) -> bool {
    let mut bytes = 3 * (NODE + ELEMENT) + document(width);
    for field in def.fields().iter().filter(|f| f.id != id) {
        bytes = bytes.saturating_add(if variable(&field.logical_type) {
            omitted(field.id)
        } else {
            fixed(&field.logical_type)
        });
    }
    let shape = DataInput {
        retained_input: bytes,
        array_elements: 0,
        array_nodes: 3,
        depth: 2,
    };
    let writer = &config.analytics_write;
    bytes <= writer.file_bytes
        && super::file_write::admits(&shape, writer)
        && bytes
            .saturating_mul(2)
            .saturating_add(document(width))
            .saturating_add(384 + 2 * def.limits().max_key_bytes as u64)
            <= config.checkpoint.analytics_materialize_bytes()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Int64Type;
    use arrow_array::{BinaryArray, Int64Array, ListArray, StringArray, StructArray, UInt64Array};
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn compact_cell_ceiling_dominates_inspected_rows() {
        let long = "a".repeat(65537);
        let strings = Arc::new(StringArray::from(vec![Some(long.as_str()), None])) as ArrayRef;
        let binary = Arc::new(BinaryArray::from(vec![Some(long.as_bytes()), None])) as ArrayRef;
        let list = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1); 4097]),
            None,
        ])) as ArrayRef;
        let nested = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("s", DataType::Utf8, true)),
                strings.clone(),
            ),
            (
                Arc::new(Field::new("l", list.data_type().clone(), true)),
                list.clone(),
            ),
        ])) as ArrayRef;
        let (_, variant) = crate::storage::convert_dynamic(
            &Field::new("value", DataType::Utf8, true),
            &strings,
            &Default::default(),
        )
        .unwrap();
        for input in [
            strings,
            binary,
            list,
            nested,
            variant,
            Arc::new(Int64Array::from(vec![Some(1), None])),
        ] {
            let bound = maximum(&input) + ELEMENT;
            let batch = RecordBatch::try_from_iter([("cell", input)]).unwrap();
            for row in 0..2 {
                let compact =
                    arrow_select::take::take_record_batch(&batch, &UInt64Array::from(vec![row]))
                        .unwrap();
                let shape = DataInput::inspect(&compact).unwrap();
                assert!(shape.canonical_bytes() <= bound, "{shape:?} > {bound}");
            }
        }
    }
}
