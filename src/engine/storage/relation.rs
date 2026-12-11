//! Canonical Arrow representation of declared relations.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

use super::{StorageError, variant_field};
use crate::common::config::DynamicLimits;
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

pub(crate) struct ColumnCast {
    pub index: usize,
    pub target: Option<DataType>,
}

/// Immutable arrays checked at the input boundary. Only checked transformations
/// can replace them; callers cannot attach the proof to another batch.
#[derive(Clone)]
pub(crate) struct ValidatedBatch {
    batch: RecordBatch,
}

impl ValidatedBatch {
    pub(crate) fn try_new(batch: RecordBatch) -> Result<Self, ArrowError> {
        for array in batch.columns() {
            #[cfg(test)]
            validation_probe::array();
            array.to_data().validate_full()?;
        }
        Ok(Self { batch })
    }

    pub(crate) fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    /// Select declaration order and decode key dictionaries with Arrow's checked cast.
    pub(crate) fn select_cast(self, columns: &[ColumnCast]) -> Result<Self, ArrowError> {
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for ColumnCast { index, target } in columns {
            let field = self
                .batch
                .schema_ref()
                .fields()
                .get(*index)
                .ok_or_else(|| {
                    ArrowError::InvalidArgumentError("column outside validated batch".into())
                })?;
            let array = self.batch.column(*index);
            match target {
                Some(target) => {
                    arrays.push(arrow_cast::cast(array, target)?);
                    fields.push(Arc::new(
                        field.as_ref().clone().with_data_type(target.clone()),
                    ));
                }
                None => {
                    fields.push(field.clone());
                    arrays.push(array.clone());
                }
            }
        }
        let schema = Schema::new_with_metadata(fields, self.batch.schema_ref().metadata().clone());
        Ok(Self {
            batch: RecordBatch::try_new(Arc::new(schema), arrays)?,
        })
    }

    pub(crate) fn normalize_dynamic(self, limits: &DynamicLimits) -> Result<Self, StorageError> {
        Ok(Self {
            batch: super::convert_dynamic_batch(&self.batch, limits)?,
        })
    }

    pub(crate) fn with_schema(self, schema: SchemaRef) -> Result<Self, ArrowError> {
        Ok(Self {
            batch: RecordBatch::try_new(schema, self.batch.columns().to_vec())?,
        })
    }

    pub(crate) fn into_batch(self) -> RecordBatch {
        self.batch
    }
}

#[cfg(test)]
pub(crate) mod validation_probe {
    //! Scope Arrow boundary-validation counts to one synchronous test operation.
    use std::cell::Cell;
    thread_local! {
        static ARRAYS: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(crate) fn array() {
        ARRAYS.set(ARRAYS.get().map(|count| count + 1));
    }

    pub(crate) fn measure<T>(run: impl FnOnce() -> T) -> (T, usize) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                ARRAYS.set(None);
            }
        }
        assert!(ARRAYS.replace(Some(0)).is_none());
        let _reset = Reset;
        let result = run();
        (result, ARRAYS.get().unwrap())
    }
}
