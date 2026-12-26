//! File-local Variant layout. User names occur only inside typed object structs.
mod pack;
mod select;
pub(crate) mod statistics;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, BooleanArray, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use parquet_variant_compute::{VariantArray, shred_variant, unshred_variant};

use super::{StorageError as Error, invalid};
use crate::common::config::FileWriteConfig;

fn structure(array: &ArrayRef) -> Result<&StructArray, Error> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("expected shredded object"))
}

fn field(name: &str, column: ArrayRef, nullable: bool) -> (Arc<Field>, ArrayRef) {
    (
        Arc::new(Field::new(name, column.data_type().clone(), nullable)),
        column,
    )
}

fn node(
    columns: Vec<(Arc<Field>, ArrayRef)>,
    validity: Option<NullBuffer>,
    len: usize,
) -> Result<ArrayRef, Error> {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    // A path projection can remove every typed child while retaining the object rows.
    Ok(Arc::new(
        StructArray::try_new_with_length(fields.into(), arrays, validity, len).map_err(invalid)?,
    ))
}

fn binary(array: &ArrayRef) -> Result<ArrayRef, Error> {
    if array.data_type() == &DataType::Binary {
        return Ok(array.clone());
    }
    arrow_cast::cast(array, &DataType::Binary).map_err(invalid)
}

fn part<'a>(array: &'a StructArray, name: &str) -> Result<&'a ArrayRef, Error> {
    array
        .column_by_name(name)
        .ok_or_else(|| invalid(format!("missing shredded field {name}")))
}

/// Allow two live builders with a 16-byte scalar or view, residual
/// offset, masks and alignment, including growth to the next capacity.
const PATH_ROW_BYTES: u64 = 2 * 2 * (16 + 4 + 4);
/// Gathered replacements retain the existing read-side workspace envelope.
const REPLACEMENT_ROW_BYTES: usize = 128;
/// Path-survey allowance for one encoding attempt (unchanged from the old fixed 16 MiB).
const SURVEY_BYTES: u64 = 16 << 20;

fn is_variant_field(field: &Field) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|v| v == super::VARIANT_EXTENSION)
}

/// The only estimate of the transient bytes that `encode` uses for one Variant column.
fn column_workspace(column: &ArrayRef, rows: usize, config: &FileWriteConfig) -> u64 {
    (column.get_array_memory_size() as u64)
        .saturating_mul(4)
        .saturating_add(
            (rows as u64)
                .saturating_mul(config.shred_max_fields as u64)
                .saturating_mul(PATH_ROW_BYTES),
        )
}

/// Bytes that the caller reserves, besides two copies of the input, before `encode` runs.
/// Zero when shredding is disabled or the batch has no Variant column.
pub(crate) fn workspace_bytes(batch: &RecordBatch, config: &FileWriteConfig) -> u64 {
    if config.shred_max_fields == 0 {
        return 0;
    }
    let mut has_variant = false;
    let mut total = 0_u64;
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if !is_variant_field(field) {
            continue;
        }
        has_variant = true;
        total = total.saturating_add(column_workspace(column, batch.num_rows(), config));
    }
    if has_variant {
        total.saturating_add(SURVEY_BYTES)
    } else {
        0
    }
}

/// Why a file keeps or loses its typed Variant layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShredOutcome {
    Shredded,
    NoCandidatePaths,
    WorkspaceExceeded,
}

pub(crate) fn encode(
    batch: &RecordBatch,
    config: &FileWriteConfig,
    workspace: u64,
) -> Result<(RecordBatch, ShredOutcome), Error> {
    if config.shred_max_fields == 0 {
        return Ok((batch.clone(), ShredOutcome::NoCandidatePaths));
    }
    let mut fields = batch.schema_ref().fields().to_vec();
    let mut columns = batch.columns().to_vec();
    let mut shredded_any = false;
    let mut workspace_exceeded = false;
    for (f, column) in fields.iter_mut().zip(&mut columns) {
        if !is_variant_field(f) {
            continue;
        }
        let work = column_workspace(column, batch.num_rows(), config);
        let Some(remaining) = workspace.checked_sub(work) else {
            workspace_exceeded = true;
            continue;
        };
        let input = VariantArray::try_new(column.as_ref()).map_err(invalid)?;
        match select::select(&input, config, remaining.min(usize::MAX as u64) as usize)? {
            select::Selection::Schema(schema) => {
                let shredded = shred_variant(&input, &schema).map_err(invalid)?;
                *column = pack::pack(shredded.inner(), &input)?;
                *f = Arc::new(Field::new(f.name(), column.data_type().clone(), false));
                shredded_any = true;
            }
            select::Selection::BudgetExceeded => {
                workspace_exceeded = true;
            }
            select::Selection::NoCandidatePaths => {}
        }
    }
    let outcome = if shredded_any {
        ShredOutcome::Shredded
    } else if workspace_exceeded {
        ShredOutcome::WorkspaceExceeded
    } else {
        ShredOutcome::NoCandidatePaths
    };
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema_ref().metadata().clone(),
        )),
        columns,
    )
    .map_err(invalid)?;
    Ok((batch, outcome))
}

fn logical_scalar(physical: &DataType) -> DataType {
    match physical {
        DataType::Decimal128(9, s) => DataType::Decimal32(9, *s),
        DataType::Decimal128(18, s) => DataType::Decimal64(18, *s),
        other => other.clone(),
    }
}

/// Recover the schema selected for the Base file without surveying replacement rows.
fn replacement_type(physical: &DataType) -> Result<DataType, Error> {
    let DataType::Struct(parts) = physical else {
        return Err(invalid("shredded node"));
    };
    let (_, typed) = parts
        .find("typed_value")
        .ok_or_else(|| invalid("missing typed value"))?;
    let DataType::Struct(children) = typed.data_type() else {
        return Ok(logical_scalar(typed.data_type()));
    };
    let fields = children
        .iter()
        .map(|child| {
            Ok(Field::new(
                child.name(),
                replacement_type(child.data_type())?,
                true,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(DataType::Struct(fields.into()))
}

pub(crate) fn replacement_workspace(values: &ArrayRef, physical: &DataType) -> usize {
    fn paths(data_type: &DataType) -> usize {
        match data_type {
            DataType::Struct(fields) => {
                1 + fields.iter().map(|f| paths(f.data_type())).sum::<usize>()
            }
            _ => 0,
        }
    }
    values
        .get_array_memory_size()
        .saturating_mul(4)
        .saturating_add(
            values
                .len()
                .saturating_mul(paths(physical))
                .saturating_mul(REPLACEMENT_ROW_BYTES),
        )
        .saturating_add(physical.size().saturating_mul(4))
}

/// Only the gathered replacements enter the Variant kernel. The Base stays packed.
pub(crate) fn shred_replacements(
    values: &ArrayRef,
    physical: &DataType,
) -> Result<ArrayRef, Error> {
    let input = VariantArray::try_new(values.as_ref()).map_err(invalid)?;
    let shredded = shred_variant(&input, &replacement_type(physical)?).map_err(invalid)?;
    let result = pack::pack(shredded.inner(), &input)?;
    if result.data_type() != physical {
        return Err(invalid("replacement layout differs from Base"));
    }
    Ok(result)
}

fn unpack(array: &StructArray, root: bool) -> Result<ArrayRef, Error> {
    let mut columns = Vec::new();
    let validity = if root {
        let bytes = binary(part(array, "metadata")?)?;
        let meta = bytes
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("metadata type"))?;
        if meta.null_count() != 0 {
            return Err(invalid("null shredded metadata"));
        }
        let valid = NullBuffer::from_iter(meta.iter().map(|m| m.is_some_and(|m| !m.is_empty())));
        columns.push(field("metadata", bytes, false));
        (valid.null_count() != 0).then_some(valid)
    } else {
        None
    };
    columns.push(field("value", binary(part(array, "value")?)?, true));
    let typed = part(array, "typed_value")?;
    let typed = if let DataType::Struct(_) = typed.data_type() {
        let present = part(array, "object_present")?
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid("shredded object validity"))?;
        if present.null_count() != 0 {
            return Err(invalid("null object presence"));
        }
        let object = structure(typed)?;
        let mut children = Vec::new();
        for (f, child) in object.fields().iter().zip(object.columns()) {
            children.push(field(f.name(), unpack(structure(child)?, false)?, false));
        }
        node(
            children,
            Some(NullBuffer::new(present.values().clone())),
            object.len(),
        )?
    } else {
        let logical = logical_scalar(typed.data_type());
        if &logical == typed.data_type() {
            typed.clone()
        } else {
            arrow_cast::cast(typed, &logical).map_err(invalid)?
        }
    };
    columns.push(field("typed_value", typed, true));
    node(columns, validity, array.len())
}

/// Normalize the persisted shredded layout for upstream Variant kernels. The
/// caller reserves conversion workspace before this function can allocate.
pub(crate) fn variant_view(column: &ArrayRef) -> Result<ArrayRef, Error> {
    unpack(structure(column)?, true)
}

pub(crate) fn decode(column: ArrayRef, target: &Field) -> Result<ArrayRef, Error> {
    if !is_shredded(target, column.data_type()) {
        return Ok(column);
    }
    let logical = unpack(structure(&column)?, true)?;
    let logical = VariantArray::try_new(logical.as_ref()).map_err(invalid)?;
    let result = unshred_variant(&logical).map_err(invalid)?;
    let mut children = Vec::new();
    for child in [result.metadata_column(), result.value_column()] {
        let values = binary(child)?;
        let values = values
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("unshredded binary"))?;
        children.push(Arc::new(BinaryArray::new(
            values.offsets().clone(),
            values.values().clone(),
            None,
        )) as ArrayRef);
    }
    let DataType::Struct(fields) = target.data_type() else {
        return Err(invalid("logical Variant schema"));
    };
    Ok(Arc::new(
        StructArray::try_new(fields.clone(), children, result.nulls().cloned()).map_err(invalid)?,
    ))
}

/// Unshred one scalar leaf struct `{value, typed_value}` using the root Variant metadata
/// without touching any sibling shredded fields.
pub(crate) fn variant_leaf_view(metadata: &ArrayRef, leaf: &ArrayRef) -> Result<ArrayRef, Error> {
    let leaf = structure(leaf)?;
    let bytes = binary(metadata)?;
    let meta = bytes
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("metadata type"))?;
    if meta.null_count() != 0 {
        return Err(invalid("null shredded metadata"));
    }
    let value = binary(part(leaf, "value")?)?;
    let typed = part(leaf, "typed_value")?;
    let valid =
        NullBuffer::from_iter((0..leaf.len()).map(|row| {
            !meta.value(row).is_empty() && (value.is_valid(row) || typed.is_valid(row))
        }));
    let validity = (valid.null_count() != 0).then_some(valid);
    let typed = match typed.data_type() {
        DataType::Decimal128(9, s) => {
            arrow_cast::cast(typed, &DataType::Decimal32(9, *s)).map_err(invalid)?
        }
        DataType::Decimal128(18, s) => {
            arrow_cast::cast(typed, &DataType::Decimal64(18, *s)).map_err(invalid)?
        }
        _ => typed.clone(),
    };
    let columns = vec![
        field("metadata", bytes, false),
        field("value", value, true),
        field("typed_value", typed, true),
    ];
    node(columns, validity, leaf.len())
}

pub(crate) fn decode_leaf(metadata: &ArrayRef, leaf: &ArrayRef) -> Result<ArrayRef, Error> {
    let logical = variant_leaf_view(metadata, leaf)?;
    let logical = VariantArray::try_new(logical.as_ref()).map_err(invalid)?;
    let result = unshred_variant(&logical).map_err(invalid)?;
    let mut children = Vec::new();
    for child in [result.metadata_column(), result.value_column()] {
        let values = binary(child)?;
        let values = values
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("unshredded binary"))?;
        children.push(Arc::new(BinaryArray::new(
            values.offsets().clone(),
            values.values().clone(),
            None,
        )) as ArrayRef);
    }
    let variant_fields = Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ]);
    Ok(Arc::new(
        StructArray::try_new(variant_fields, children, result.nulls().cloned()).map_err(invalid)?,
    ))
}

pub(crate) fn is_shredded(field: &Field, physical: &DataType) -> bool {
    field.metadata().contains_key("kivodb.variant_encoding")
        && matches!(physical, DataType::Struct(children) if children.find("typed_value").is_some())
}

/// Preserve the pinned Arrow types for ordinary columns. A shredded column's
/// layout is determined by this file's footer.
pub(crate) fn file_schema(expected: &SchemaRef, physical: &Schema) -> SchemaRef {
    let fields: Fields = expected
        .fields()
        .iter()
        .map(|f| {
            if let Ok(actual) = physical.field_with_name(f.name())
                && is_shredded(f, actual.data_type())
            {
                return Arc::new(actual.clone());
            }
            f.clone()
        })
        .collect();
    Arc::new(Schema::new_with_metadata(
        fields,
        expected.metadata().clone(),
    ))
}
