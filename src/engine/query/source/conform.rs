//! Validate stored and ingested columns against the canonical relation.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};

use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage;

/// Storage column names and types, without internal columns.
pub(in crate::query) fn file_schema(table: &TableDef, relation: &SchemaRef) -> SchemaRef {
    let stored = storage::storage_schema(relation);
    let fields: Vec<_> = stored
        .fields()
        .iter()
        .zip(table.fields())
        .map(|(field, declared)| {
            field
                .as_ref()
                .clone()
                .with_name(format!("f_{}", declared.id))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, stored.metadata().clone()))
}

/// Input columns are already in target declaration order. The target owns
/// names, nullability and metadata. Empty projections carry row counts at
/// the scan boundary because no array can carry their length.
pub(in crate::query) fn conform(
    columns: Vec<ArrayRef>,
    target: &SchemaRef,
) -> Result<RecordBatch, EngineError> {
    if columns.len() != target.fields().len() {
        return Err(failure::corrupt("relation column count"));
    }
    let columns = columns
        .into_iter()
        .zip(target.fields())
        .map(|(column, field)| column_to(column, field))
        .collect::<Result<Vec<_>, _>>()?;
    if columns.is_empty() {
        return Ok(RecordBatch::new_empty(target.clone()));
    }
    RecordBatch::try_new(target.clone(), columns).map_err(failure::corrupt)
}

fn column_to(column: ArrayRef, field: &Field) -> Result<ArrayRef, EngineError> {
    let column = storage::shredding::decode(column, field).map_err(failure::corrupt)?;
    let column = if column.data_type() == &arrow_schema::DataType::Utf8
        && field.data_type() == &arrow_schema::DataType::Utf8View
    {
        arrow_cast::cast(&column, field.data_type()).map_err(failure::corrupt)?
    } else {
        column
    };
    let mismatch = || {
        failure::corrupt(format!(
            "column {}: actual {:?}, expected {:?}",
            field.name(),
            column.data_type(),
            field.data_type()
        ))
    };
    if !field.is_nullable() && column.logical_null_count() != 0 {
        return Err(failure::corrupt(format!(
            "column {}: null in non-nullable {:?}",
            field.name(),
            field.data_type()
        )));
    }
    if column.data_type() != field.data_type() {
        return Err(mismatch());
    }
    Ok(column)
}
