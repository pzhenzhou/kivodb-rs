//! Canonical Arrow representation of declared relations.
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

use super::variant_field;
use crate::common::schema::{Field as DeclaredField, LogicalType, TableDef};

/// The canonical Arrow schema of a table. It holds only declared
/// fields, never internal columns.
pub(crate) fn table_schema(table: &TableDef) -> SchemaRef {
    Arc::new(Schema::new(
        table.fields().iter().map(arrow_field).collect::<Fields>(),
    ))
}

pub(crate) fn arrow_field(field: &DeclaredField) -> Field {
    match &field.logical_type {
        LogicalType::Dynamic => variant_field(&field.name, field.nullable),
        logical => Field::new(&field.name, arrow_type(logical), field.nullable),
    }
}

/// The canonical Arrow type of a declared type. Put accepts these physical
/// types (`write::input::Columns::bind`); Json values are UTF-8 text.
pub(crate) fn arrow_type(logical: &LogicalType) -> DataType {
    match logical {
        LogicalType::Bool => DataType::Boolean,
        LogicalType::Int32 => DataType::Int32,
        LogicalType::Int64 => DataType::Int64,
        LogicalType::Uint64 => DataType::UInt64,
        LogicalType::Float64 => DataType::Float64,
        LogicalType::Utf8 | LogicalType::Json => DataType::Utf8,
        LogicalType::Binary => DataType::Binary,
        LogicalType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        LogicalType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        LogicalType::Struct { fields } => {
            DataType::Struct(fields.iter().map(arrow_field).collect())
        }
        LogicalType::List {
            element,
            element_nullable,
        } => DataType::List(Arc::new(Field::new(
            "item",
            arrow_type(element),
            *element_nullable,
        ))),
        // Only the root `value` field is Dynamic; `arrow_field` handles it.
        LogicalType::Dynamic => variant_field("value", true).data_type().clone(),
    }
}
