//! Size of a selected logical Arrow range before materialization.
use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, downcast_dictionary_array};
use arrow_schema::DataType;

use crate::common::config::WriteShape;
use crate::common::schema::{Field, FieldId, FieldPath, LogicalType, TableDef};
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

fn batch_shape(batch: &RecordBatch, retained: u64) -> WriteShape {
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
    shape
}

pub(super) fn shape(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
) -> Result<WriteShape, EngineError> {
    let mut shape = batch_shape(batch, retained);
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

/// A primary locator cannot be Dynamic. All Dynamic measurements therefore
/// belong to either the supplied patch or the SetPath values, never both.
pub(super) fn payload_bytes(shape: &WriteShape, columns: u64, plain: u64) -> u64 {
    plain
        .saturating_add(shape.dynamic_expanded)
        .saturating_add(shape.dynamic_cells.saturating_mul(32))
        .saturating_add(shape.dynamic_names)
        .saturating_add(columns.saturating_mul(512))
}

pub(super) fn primary_bytes(def: &TableDef, rows: u64, locator_bytes: u64) -> u64 {
    let primary = def.key(def.primary_key()).expect("validated primary key");
    let width = (primary.fields.len() as u64)
        .saturating_mul(17)
        .saturating_add(1);
    rows.saturating_mul(width)
        .saturating_add(locator_bytes.saturating_mul(2))
}

pub(super) fn key_bytes(rows: u64, expanded: u64, fields: u64) -> u64 {
    expanded
        .saturating_mul(2)
        .saturating_add(rows.saturating_mul(128))
        .saturating_mul(fields.saturating_add(3))
}

struct KeyLeaf {
    copies: u64,
    expanded: u64,
    width: u64,
    variable: bool,
}

// Each distinct leaf has its own tuple. Count its other appearances in
// named keys, the primary key and the partition/sort/primary timeline.
fn key_leaves(def: &TableDef) -> Result<BTreeMap<FieldId, KeyLeaf>, EngineError> {
    let mut leaves = BTreeMap::new();
    for key in def.keys() {
        let copies = 1
            + 2 * u64::from(key.id == def.primary_key())
            + u64::from(Some(key.id) == def.partition_key())
            + u64::from(key.id == def.sort_key());
        for path in &key.fields {
            let (field, _) = def.resolve(path).map_err(invalid)?;
            let width = match field.logical_type {
                LogicalType::Bool => 2,
                LogicalType::Int32 => 5,
                LogicalType::Int64 | LogicalType::Uint64 | LogicalType::Timestamp => 9,
                LogicalType::Decimal { .. } => 17,
                LogicalType::Utf8 | LogicalType::Binary => 3,
                _ => return Err(invalid("unsupported key type")),
            };
            let leaf = leaves.entry(field.id).or_insert(KeyLeaf {
                copies: 1,
                expanded: 0,
                width,
                variable: matches!(field.logical_type, LogicalType::Utf8 | LogicalType::Binary),
            });
            leaf.copies = leaf.copies.saturating_add(copies);
        }
    }
    Ok(leaves)
}

pub(super) struct UpdateShape {
    pub primary: u64,
    pub full: u64,
    pub patch_tiles: Option<u64>,
}

pub(super) fn update_shape<'a>(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
    columns: impl Iterator<Item = (&'a Field, &'a ArrayRef)>,
    cluster: &[FieldPath],
    key_fields: u64,
) -> Result<(WriteShape, UpdateShape), EngineError> {
    let mut shape = batch_shape(batch, retained);
    let primary = def.key(def.primary_key()).expect("validated primary key");
    let mut leaves = key_leaves(def)?;
    let mut locator_bytes = 0u64;
    let mut plain = 0u64;
    let mut count = 0u64;
    let mut relocation = false;
    for (field, column) in columns {
        let before = shape.expanded;
        let dynamic = field.logical_type == LogicalType::Dynamic;
        if dynamic {
            measure_column(&mut shape, column, 0, column.len(), true)?;
        } else {
            range(
                &mut shape,
                column,
                0,
                column.len(),
                0,
                Some((field, &mut leaves)),
            )?;
        }
        let expanded = shape.expanded.saturating_sub(before);
        if primary.fields.iter().any(|p| p.0[0] == field.id) {
            locator_bytes = locator_bytes.saturating_add(expanded);
        } else {
            count = count.saturating_add(1);
            relocation |= cluster.iter().any(|p| p.0[0] == field.id);
            if !dynamic {
                plain = plain.saturating_add(expanded);
            }
        }
    }
    let rows = shape.rows;
    let tuples = (def.keys().len() as u64)
        .saturating_add(leaves.len() as u64)
        .saturating_add(2);
    let mut occurrences = rows.saturating_mul(tuples);
    let mut expanded_keys = 0u64;
    for leaf in leaves.values() {
        expanded_keys = expanded_keys.saturating_add(leaf.expanded);
        let mut bytes = rows.saturating_mul(leaf.width);
        if leaf.variable {
            bytes = bytes.saturating_add(leaf.expanded.saturating_mul(2));
        }
        occurrences = occurrences.saturating_add(bytes.saturating_mul(leaf.copies));
    }
    let patch_tiles = (!relocation).then(|| {
        crate::index::snapshot::FileOverlay::tile_reservation(
            rows,
            count,
            payload_bytes(&shape, count, plain),
        )
    });
    Ok((
        shape,
        UpdateShape {
            primary: primary_bytes(def, rows, locator_bytes),
            full: key_bytes(rows, expanded_keys, key_fields).max(occurrences),
            patch_tiles,
        },
    ))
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
    range(shape, array, start, len, 0, None)?;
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
    mut projection: Option<(&Field, &mut BTreeMap<FieldId, KeyLeaf>)>,
) -> Result<(), EngineError> {
    if depth > 64 {
        return Err(invalid("input nesting exceeds 64"));
    }
    let n = len as u64;
    shape.cells = shape.cells.saturating_add(n);
    let before = shape.expanded;
    let bytes = match array.data_type() {
        DataType::Struct(fields) => {
            for (index, (child, field)) in
                array.as_struct().columns().iter().zip(fields).enumerate()
            {
                shape.names = shape
                    .names
                    .saturating_add(n.saturating_mul(field.name().len() as u64 + 8));
                let projected = projection.as_mut().and_then(|(parent, leaves)| {
                    let LogicalType::Struct { fields } = &parent.logical_type else {
                        return None;
                    };
                    fields.get(index).map(|field| (field, &mut **leaves))
                });
                range(shape, child, start, len, depth + 1, projected)?;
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
                            range(shape, values, key, 1, depth + 1, None)?;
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
                None,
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
                    None,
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
                range(shape, &child, 0, child.len(), depth + 1, None)?;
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
    if let Some((field, leaves)) = projection
        && let Some(leaf) = leaves.get_mut(&field.id)
    {
        leaf.expanded = shape.expanded.saturating_sub(before);
    }
    Ok(())
}
