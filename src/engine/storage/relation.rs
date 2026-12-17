//! Canonical Arrow representation of declared relations.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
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

enum UpdateColumn<'a> {
    Patch(&'a ArrayRef),
    Stored(Vec<&'a ArrayRef>),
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

    /// Keep matched rows of the declared non-locator columns in request order.
    pub(crate) fn assignment(&self, def: &TableDef, rows: UInt64Array) -> Result<Self, ArrowError> {
        let primary = def.key(def.primary_key()).expect("validated primary key");
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for field in def.fields() {
            if !primary.fields.iter().any(|p| p.0[0] == field.id)
                && let Some(array) = self.batch.column_by_name(&field.name)
            {
                let mut target = arrow_field(field);
                target
                    .metadata_mut()
                    .insert("kivodb.field_id".into(), field.id.to_string());
                fields.push(target);
                columns.push(if rows.len() == self.batch.num_rows() {
                    array.clone()
                } else {
                    arrow_select::take::take(array, &rows, None)?
                });
            }
        }
        Ok(Self {
            batch: RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?,
        })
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

    /// The stored projection supplies the locator roots and all omitted
    /// columns. Bind it once for both reservation sizing and Arrow selection.
    pub(crate) fn select_update<'a>(
        &'a self,
        schema: SchemaRef,
        batches: &'a [RecordBatch],
        stored_fields: impl Iterator<Item = usize>,
        patch: UInt64Array,
        stored: Vec<(usize, usize)>,
    ) -> Result<UpdateSelection<'a>, ArrowError> {
        let mut fields = stored_fields.enumerate().peekable();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let source = if let Some((slot, _)) = fields.next_if(|&(_, i)| i == index) {
                UpdateColumn::Stored(batches.iter().map(|b| b.column(slot)).collect())
            } else {
                let slot = self.batch.schema_ref().index_of(field.name())?;
                UpdateColumn::Patch(self.batch.column(slot))
            };
            columns.push(source);
        }
        Ok(UpdateSelection {
            schema,
            columns,
            patch,
            stored,
        })
    }

    pub(crate) fn into_batch(self) -> RecordBatch {
        self.batch
    }
}

/// Only a bound selection can produce another validated batch.
pub(crate) struct UpdateSelection<'a> {
    schema: SchemaRef,
    columns: Vec<UpdateColumn<'a>>,
    patch: UInt64Array,
    stored: Vec<(usize, usize)>,
}

impl UpdateSelection<'_> {
    pub(crate) fn visit<E>(
        &self,
        mut cell: impl FnMut(usize, &ArrayRef, usize) -> Result<(), E>,
    ) -> Result<(), E> {
        for (index, column) in self.columns.iter().enumerate() {
            match column {
                UpdateColumn::Patch(array) => {
                    for &row in self.patch.values() {
                        cell(index, array, row as usize)?;
                    }
                }
                UpdateColumn::Stored(arrays) => {
                    for &(batch, row) in &self.stored {
                        cell(index, arrays[batch], row)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn gather(self) -> Result<ValidatedBatch, ArrowError> {
        let arrays = self
            .columns
            .into_iter()
            .map(|column| match column {
                UpdateColumn::Patch(array) => {
                    arrow_select::take::take(array.as_ref(), &self.patch, None)
                }
                UpdateColumn::Stored(arrays) => {
                    let sources: Vec<_> = arrays.iter().map(|a| a.as_ref()).collect();
                    arrow_select::interleave::interleave(&sources, &self.stored)
                }
            })
            .collect::<Result<_, _>>()?;
        Ok(ValidatedBatch {
            batch: RecordBatch::try_new(self.schema, arrays)?,
        })
    }
}

#[cfg(test)]
pub(crate) mod validation_probe {
    //! Scope Arrow boundary-validation counts to one synchronous test operation.
    use std::cell::Cell;
    thread_local! {
        static ARRAYS: Cell<Option<usize>> = const { Cell::new(None) };
    }

    thread_local! {
        static CONVERSIONS: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn conversion() {
        CONVERSIONS.set(CONVERSIONS.get() + 1);
    }

    pub(crate) fn conversions() -> usize {
        CONVERSIONS.get()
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
