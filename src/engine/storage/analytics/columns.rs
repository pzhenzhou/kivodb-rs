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
use vortex::error::VortexError;
use vortex::file::VortexFile;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::storage::relation::arrow_field;

pub(crate) fn scan_error(error: VortexError) -> EngineError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(current) = cause {
        if let Some(engine) = current.downcast_ref::<EngineError>() {
            return engine.clone();
        }
        cause = current.source();
    }
    corrupt(error)
}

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

pub(crate) fn scan(
    file: &VortexFile,
    schema: &Schema,
) -> Result<vortex::layout::scan::scan_builder::ScanBuilder<vortex::array::ArrayRef>, EngineError> {
    let projection = pack(
        schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), col(f.name().as_str()))),
        Nullability::NonNullable,
    );
    Ok(file
        .scan()
        .map_err(scan_error)?
        .with_projection(projection.bind(file.dtype()).map_err(scan_error)?))
}

pub(crate) async fn project(
    file: &VortexFile,
    session: &VortexSession,
    schema: Schema,
    range: Range<u64>,
    indices: Option<&StrictSortedBuffer<u64>>,
    limit: u64,
) -> Result<RecordBatch, EngineError> {
    let scan = scan(file, &schema)?;
    let (scan, expected) = match indices {
        Some(ids) => (scan.with_row_indices(ids.clone()), ids.len() as u64),
        None => (scan.with_row_range(range.clone()), range.end - range.start),
    };
    let mut stream = scan
        .with_concurrency(1)
        .with_ordered(true)
        .into_array_stream()
        .map_err(scan_error)?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let mut chunks = Vec::new();
    let mut bytes = 0u64;
    while let Some(chunk) = stream.next().await {
        let a = session
            .arrow()
            .execute_arrow(
                chunk.map_err(scan_error)?,
                Some(&target),
                &mut session.create_execution_ctx(),
            )
            .map_err(scan_error)?;
        bytes = bytes.saturating_add(a.get_array_memory_size() as u64);
        crate::domain::failure::bound("override projection", bytes, limit)?;
        chunks.push(RecordBatch::from(a.as_struct()));
    }
    let batch = if chunks.len() == 1 {
        chunks.pop().unwrap()
    } else {
        arrow_select::concat::concat_batches(&Arc::new(schema), &chunks).map_err(corrupt)?
    };
    if batch.num_rows() as u64 != expected {
        return Err(corrupt("short column projection"));
    }
    Ok(batch)
}

pub(crate) struct SparseDynamicPatch {
    ordinals: UInt64Array,
    values: ArrayRef,
}

impl SparseDynamicPatch {
    pub(crate) fn decode(batch: &RecordBatch, rows: u64) -> Result<Self, EngineError> {
        let ordinals = batch
            .column(0)
            .as_primitive::<arrow_array::types::UInt64Type>();
        if ordinals.is_empty()
            || ordinals.null_count() != 0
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

    pub(crate) fn intersects(&self, range: Range<u64>) -> bool {
        let ords = self.ordinals.values();
        ords.get(ords.partition_point(|id| *id < range.start))
            .is_some_and(|id| *id < range.end)
    }

    pub(crate) fn apply(&self, base: ArrayRef, ids: &[u64]) -> Result<ArrayRef, EngineError> {
        self.apply_with(base, ids, Ok)
    }

    /// A replacement masks the old value even if its requested path is absent.
    pub(crate) fn apply_with(
        &self,
        base: ArrayRef,
        ids: &[u64],
        transform: impl FnOnce(ArrayRef) -> Result<ArrayRef, EngineError>,
    ) -> Result<ArrayRef, EngineError> {
        if ids.is_empty() || !self.intersects(ids[0]..ids[ids.len() - 1].saturating_add(1)) {
            return Ok(base);
        }
        let ords = self.ordinals.values();
        let mut offset = ords.partition_point(|o| *o < ids[0]);
        let mut hits = Vec::new();
        let mut rows = Vec::with_capacity(ids.len());
        for (i, &id) in ids.iter().enumerate() {
            while offset < ords.len() && ords[offset] < id {
                offset += 1;
            }
            if ords.get(offset) == Some(&id) {
                rows.push((1, hits.len()));
                hits.push(offset as u64);
            } else {
                rows.push((0, i));
            }
        }
        if hits.is_empty() {
            return Ok(base);
        }
        let selected =
            arrow_select::take::take(self.values.as_ref(), &UInt64Array::from(hits), None)
                .map_err(corrupt)?;
        let values = transform(selected)?;
        let values = if values.data_type() == base.data_type() {
            values
        } else {
            arrow_cast::cast(&values, base.data_type()).map_err(corrupt)?
        };
        arrow_select::interleave::interleave(&[base.as_ref(), values.as_ref()], &rows)
            .map_err(corrupt)
    }
}

#[test]
fn projection_keeps_the_origin_failure() {
    let err = EngineError::MaintenanceDeadline {
        phase: "analytics reader",
    };
    let external = VortexError::External(
        Box::new(err),
        Box::new(std::backtrace::Backtrace::disabled()),
    );
    assert!(matches!(
        scan_error(external),
        EngineError::MaintenanceDeadline {
            phase: "analytics reader"
        }
    ));
}

#[test]
fn m9_sparse_ranges_and_ordinals() {
    let batch = |ids: Vec<u64>| {
        RecordBatch::try_from_iter([
            (
                "ordinal",
                Arc::new(UInt64Array::from(ids.clone())) as ArrayRef,
            ),
            ("new_variant", Arc::new(UInt64Array::from(ids)) as ArrayRef),
        ])
        .unwrap()
    };
    for ids in [vec![], vec![2, 1], vec![1, 1], vec![16384]] {
        assert!(SparseDynamicPatch::decode(&batch(ids), 16384).is_err());
    }
    let sparse = SparseDynamicPatch::decode(&batch(vec![8192, 16383]), 16384).unwrap();
    assert!(!sparse.intersects(0..8192));
    assert!(sparse.intersects(8192..8193));
    let base: ArrayRef = Arc::new(UInt64Array::from(vec![1, 2]));
    let clean = sparse
        .apply_with(base.clone(), &[0, 1], |_| panic!("clean block"))
        .unwrap();
    assert!(Arc::ptr_eq(&base, &clean));
    let dirty = sparse
        .apply_with(base, &[8192, 8193], |v| {
            assert_eq!(v.len(), 1);
            Ok(v)
        })
        .unwrap();
    assert_eq!(
        dirty
            .as_primitive::<arrow_array::types::UInt64Type>()
            .values()
            .as_ref(),
        &[8192, 2]
    );
}
