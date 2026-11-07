//! Stored and ingested columns mapped to the table's canonical relation.
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage;

/// Storage column names and types, without internal columns.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "schema mapping for the planned base scan")
)]
pub(super) fn file_schema(table: &TableDef, relation: &SchemaRef) -> SchemaRef {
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
pub(super) fn conform(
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
    if field
        .metadata()
        .get("ARROW:extension:name")
        .map(String::as_str)
        == Some("arrow.parquet.variant")
        && !matches!(column.data_type(), DataType::Struct(_))
    {
        return Err(mismatch());
    }
    // Recurse even when container types match to validate child nullability.
    match (column.data_type(), field.data_type()) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let array = column
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(mismatch)?;
            if array.num_columns() != fields.len() {
                return Err(mismatch());
            }
            if field
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str)
                == Some("arrow.parquet.variant")
                && array
                    .columns()
                    .iter()
                    .any(|child| child.data_type() != &DataType::Binary)
            {
                return Err(mismatch());
            }
            let mut children = Vec::with_capacity(fields.len());
            for child in fields {
                let mut matches = array
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, actual)| actual.name() == child.name());
                let Some((index, _)) = matches.next() else {
                    return Err(mismatch());
                };
                if matches.next().is_some() {
                    return Err(mismatch());
                }
                children.push(column_to(array.column(index).clone(), child)?);
            }
            Ok(Arc::new(
                StructArray::try_new(fields.clone(), children, array.nulls().cloned())
                    .map_err(failure::corrupt)?,
            ))
        }
        (DataType::List(_), DataType::List(element)) => {
            let array = column
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(mismatch)?;
            let values = column_to(array.values().clone(), element)?;
            Ok(Arc::new(
                ListArray::try_new(
                    element.clone(),
                    array.offsets().clone(),
                    values,
                    array.nulls().cloned(),
                )
                .map_err(failure::corrupt)?,
            ))
        }
        (
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
            DataType::Timestamp(TimeUnit::Microsecond, target),
        ) if timezone
            .as_deref()
            .is_none_or(|zone| zone == "UTC" || zone == "+00:00")
            && target.as_deref() == Some("UTC") =>
        {
            let array = column
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(mismatch)?;
            Ok(Arc::new(array.clone().with_timezone("UTC")))
        }
        (actual, expected) if actual == expected => Ok(column),
        _ => Err(mismatch()),
    }
}
