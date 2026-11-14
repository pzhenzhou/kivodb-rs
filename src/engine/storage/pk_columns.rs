//! Physical PK projection for write-side resolution. The caller owns the full
//! encoded object and its reservation until projection and parsing complete.
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use vortex::array::dtype::{DType, Nullability};
use vortex::array::expr::BoundExpression;
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{VortexSessionExecute, expr};
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::runtime::tokio::TokioRuntime;

use super::{relation, segment_checksum};
use crate::common::schema::{FieldPath, PhysicalLayout, TableDef};
use crate::domain::error::EngineError;

pub(crate) const REVISION: &str = "__kivo_revision";
pub(crate) const MUTATION: &str = "__kivo_mutation_ordinal";

/// Project scalar leaves, including nested PK fields, without exporting other
/// business columns to Arrow. Existing flat files still require all input bytes.
pub(crate) async fn decode(
    bytes: Vec<u8>,
    definition: &TableDef,
    layout: &PhysicalLayout,
    rows: u64,
    decoded_bytes: u64,
) -> Result<RecordBatch, EngineError> {
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .map_err(corrupt)?;
    segment_checksum::require_checksums(&file).map_err(corrupt)?;
    if file.row_count() != rows || rows == 0 || !layout.matches(definition) {
        return Err(corrupt("PK file row/schema identity"));
    }
    // Every PK and both stamps require at least a value/offset per row. Reject
    // an impossible row domain before requesting decoded arrays.
    if rows.saturating_mul((layout.primary_fields().len() as u64 + 2) * 8) > decoded_bytes {
        return Err(capacity());
    }
    let (projection, target) =
        projection(file.dtype(), definition, layout, /* stamps= */ true)?;
    let array = file
        .scan()
        .map_err(corrupt)?
        .with_projection(projection)
        .into_array_stream()
        .map_err(corrupt)?
        .read_all()
        .await
        .map_err(corrupt)?;
    let arrow = session
        .arrow()
        .execute_arrow(array, Some(&target), &mut session.create_execution_ctx())
        .map_err(corrupt)?;
    let root = arrow
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| corrupt("PK projection root"))?;
    if root.len() as u64 != rows || root.null_count() != 0 {
        return Err(corrupt("PK projection row domain"));
    }
    if root.get_array_memory_size() as u64 > decoded_bytes {
        return Err(capacity());
    }
    for column in root.columns() {
        column.to_data().validate_full().map_err(corrupt)?;
    }
    RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(root.fields().clone())),
        root.columns().to_vec(),
    )
    .map_err(corrupt)
}

/// Project the declared PK leaves and optional revision stamps.
pub(crate) fn projection(
    dtype: &DType,
    definition: &TableDef,
    layout: &PhysicalLayout,
    stamps: bool,
) -> Result<(BoundExpression, Field), EngineError> {
    let mut fields = Vec::new();
    for (index, path) in layout.primary_fields().iter().enumerate() {
        let mut value = expr::root();
        for (depth, id) in path.0.iter().enumerate() {
            let name = if depth == 0 {
                format!("f_{id}")
            } else {
                definition
                    .resolve(&FieldPath(path.0[..=depth].to_vec()))
                    .map_err(corrupt)?
                    .0
                    .name
                    .clone()
            };
            value = expr::get_item(name, value);
        }
        fields.push((format!("pk_{index}"), value));
    }
    if stamps {
        for name in [REVISION, MUTATION] {
            fields.push((name.to_owned(), expr::get_item(name, expr::root())));
        }
    }
    let projection = expr::pack(fields, Nullability::NonNullable)
        .bind(dtype)
        .map_err(corrupt)?
        .optimize_recursive()
        .map_err(corrupt)?;
    let mut fields = Vec::with_capacity(layout.primary_fields().len() + 2);
    for (index, path) in layout.primary_fields().iter().enumerate() {
        let (field, _) = definition.resolve(path).map_err(corrupt)?;
        fields.push(Field::new(
            format!("pk_{index}"),
            relation::arrow_type(&field.logical_type),
            false,
        ));
    }
    if stamps {
        for name in [REVISION, MUTATION] {
            fields.push(Field::new(name, DataType::UInt64, false));
        }
    }
    Ok((
        projection,
        Field::new("", DataType::Struct(fields.into()), false),
    ))
}

fn capacity() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "PK decoded columns",
    }
}
fn corrupt(error: impl std::fmt::Display) -> EngineError {
    EngineError::Corruption {
        reason: error.to_string(),
    }
}
