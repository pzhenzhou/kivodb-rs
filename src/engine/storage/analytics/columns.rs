//! Physical override projections share the original file's ordinal domain.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use futures_util::StreamExt;
use vortex::array::VortexSessionExecute;
use vortex::array::expr::{col, pack};
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::Nullability;
use vortex::file::VortexFile;
use vortex::session::VortexSession;

use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::storage::relation::arrow_field;

pub(crate) fn fixed_schema(def: &TableDef, ids: &[u64]) -> Result<Schema, EngineError> {
    let fields = ids
        .iter()
        .map(|id| {
            let f = def
                .fields()
                .iter()
                .find(|f| f.id == *id && !matches!(f.logical_type, LogicalType::Dynamic))
                .ok_or_else(|| corrupt("fixed override field"))?;
            Ok(arrow_field(f).with_name(format!("f_{id}")))
        })
        .collect::<Result<Vec<_>, EngineError>>()?;
    Ok(Schema::new(fields))
}

pub(crate) fn sparse_schema(def: &TableDef) -> Result<Schema, EngineError> {
    let f = def
        .fields()
        .iter()
        .find(|f| matches!(f.logical_type, LogicalType::Dynamic))
        .ok_or_else(|| corrupt("sparse override field"))?;
    Ok(Schema::new(vec![
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("new_variant", arrow_field(f).data_type().clone(), true),
    ]))
}

pub(crate) async fn project(
    file: &VortexFile,
    session: &VortexSession,
    schema: Schema,
    range: Range<u64>,
    limit: u64,
) -> Result<RecordBatch, EngineError> {
    let projection = pack(
        schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), col(f.name().as_str()))),
        Nullability::NonNullable,
    );
    let mut stream = file
        .scan()
        .map_err(corrupt)?
        .with_row_range(range.clone())
        .with_projection(projection.bind(file.dtype()).map_err(corrupt)?)
        .with_concurrency(1)
        .with_ordered(true)
        .into_array_stream()
        .map_err(corrupt)?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let mut chunks = Vec::new();
    let mut bytes = 0u64;
    while let Some(chunk) = stream.next().await {
        let a = session
            .arrow()
            .execute_arrow(
                chunk.map_err(corrupt)?,
                Some(&target),
                &mut session.create_execution_ctx(),
            )
            .map_err(corrupt)?;
        bytes = bytes.saturating_add(a.get_array_memory_size() as u64);
        crate::domain::failure::bound("override projection", bytes, limit)?;
        chunks.push(RecordBatch::from(a.as_struct()));
    }
    let batch =
        arrow_select::concat::concat_batches(&Arc::new(schema), &chunks).map_err(corrupt)?;
    if batch.num_rows() as u64 != range.end - range.start {
        return Err(corrupt("short column projection"));
    }
    Ok(batch)
}

pub(crate) struct Sparse {
    ordinals: UInt64Array,
    values: ArrayRef,
}

impl Sparse {
    pub(crate) fn decode(batch: &RecordBatch, rows: u64) -> Result<Self, EngineError> {
        let ordinals = batch
            .column(0)
            .as_primitive::<arrow_array::types::UInt64Type>();
        if ordinals.null_count() != 0
            || ordinals.values().last().is_none_or(|&n| n >= rows)
            || ordinals.values().windows(2).any(|p| p[0] >= p[1])
        {
            return Err(corrupt("sparse override ordinals"));
        }
        Ok(Self {
            ordinals: ordinals.clone(),
            values: batch.column(1).clone(),
        })
    }

    pub(crate) fn apply(&self, base: ArrayRef, ids: &[u64]) -> Result<ArrayRef, EngineError> {
        if ids.is_empty() {
            return Ok(base);
        }
        let ords = self.ordinals.values();
        let mut offset = ords.partition_point(|o| *o < ids[0]);
        if offset == ords.len() || ords[offset] > ids[ids.len() - 1] {
            return Ok(base);
        }
        let mut rows = Vec::with_capacity(ids.len());
        for (i, &id) in ids.iter().enumerate() {
            while offset < ords.len() && ords[offset] < id {
                offset += 1;
            }
            rows.push(if ords.get(offset) == Some(&id) {
                (1, offset)
            } else {
                (0, i)
            });
        }
        arrow_select::interleave::interleave(&[base.as_ref(), self.values.as_ref()], &rows)
            .map_err(corrupt)
    }
}
