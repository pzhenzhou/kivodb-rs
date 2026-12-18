//! Cold Vortex projections use the original row index after selection and filtering.
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{Field, Schema};
use datafusion::execution::memory_pool::MemoryReservation;
use futures_util::{StreamExt, stream};
use vortex::buffer::Buffer;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::source::{
    BaseScan, FileScan, OutputBuild, SendableRecordBatchStream, VirtualDynamicColumn,
    dynamic_extract, from_datafusion, to_datafusion,
};
use crate::storage::analytics::columns::{Sparse, fixed_schema, sparse_schema};

#[derive(Default)]
pub(in crate::query::source) struct Persisted {
    start: u64,
    selected: Option<StrictSortedBuffer<u64>>,
    fixed: Option<RecordBatch>,
    dynamic: Option<Sparse>,
}

// Range tasks can return chunks out of order. Cache a dense projection in the
// original domain, or gather only the current sparse chunk in physical order.
pub(super) struct Projection {
    file: FileScan,
    range: Range<u64>,
    fixed: Option<Schema>,
    dynamic: bool,
    charge: Arc<MemoryReservation>,
    data: Persisted,
}

impl BaseScan {
    pub(super) fn persisted(
        &self,
        file: &FileScan,
        builds: &[OutputBuild],
        range: Range<u64>,
        exact: Option<&Selection>,
        charge: Arc<MemoryReservation>,
    ) -> Result<Projection, EngineError> {
        let ids = builds
            .iter()
            .filter_map(|build| {
                if let OutputBuild::Dense(id, _) = build {
                    Some(*id)
                } else {
                    None
                }
            })
            .collect::<BTreeSet<_>>();
        let fixed = if ids.is_empty() {
            None
        } else {
            Some(fixed_schema(
                &file.visibility.schema,
                &ids.into_iter().collect::<Vec<_>>(),
            )?)
        };
        Ok(Projection {
            file: file.clone(),
            fixed,
            dynamic: builds.iter().any(|b| matches!(b, OutputBuild::Sparse(..))),
            charge,
            data: Persisted {
                start: range.start,
                selected: match exact {
                    Some(Selection::IncludeByIndex(ids)) => Some(ids.clone()),
                    _ => None,
                },
                ..Default::default()
            },
            range,
        })
    }
}

fn sparse_indices(ids: &[u64]) -> Result<StrictSortedBuffer<u64>, EngineError> {
    let mut sorted = ids.to_vec();
    if !ids.is_sorted() {
        sorted.sort_unstable();
    }
    StrictSortedBuffer::try_new(Buffer::from(sorted)).map_err(failure::corrupt)
}

impl BaseScan {
    pub(super) fn project_batches(
        self,
        projection: Projection,
        batches: SendableRecordBatchStream,
        ordinal: Option<usize>,
        selective: bool,
        map: impl Fn(RecordBatch, &Persisted) -> datafusion::error::Result<RecordBatch> + Send + 'static,
    ) -> impl futures_util::Stream<Item = datafusion::error::Result<RecordBatch>> + Send {
        stream::try_unfold(
            (batches, self, projection, map),
            move |(mut batches, base, mut projection, map)| async move {
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(|error| to_datafusion(from_datafusion(error)))?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let scratch = projection.charge.new_empty();
                    let transient = base
                        .load_overrides(&mut projection, &batch, ordinal, selective, &scratch)
                        .await
                        .map_err(to_datafusion)?;
                    let result = map(batch, &projection.data)?;
                    if transient {
                        projection.data.fixed = None;
                        projection.data.selected = None;
                    }
                    return Ok(Some((result, (batches, base, projection, map))));
                }
                Ok(None)
            },
        )
    }

    async fn load_overrides(
        &self,
        projection: &mut Projection,
        batch: &RecordBatch,
        ordinal: Option<usize>,
        selective: bool,
        scratch: &MemoryReservation,
    ) -> Result<bool, EngineError> {
        let registration = &self.reads.registration;
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        let state = projection.file.visibility.file();
        let session = self.executor.session();
        if projection.dynamic && projection.data.dynamic.is_none() {
            let opened = self
                .open_object(
                    state.overrides().dynamic().expect("sparse column object"),
                    &projection.file.footers.dynamic,
                    projection.charge.clone(),
                )
                .await?;
            let data = crate::storage::analytics::columns::project(
                &opened,
                session,
                sparse_schema(&projection.file.visibility.schema)?,
                0..opened.row_count(),
                None,
                crate::common::config::ANALYTICS_DATA_MAX_BYTES,
            )
            .await?;
            projection
                .charge
                .try_grow(data.get_array_memory_size())
                .map_err(from_datafusion)?;
            projection.data.dynamic = Some(Sparse::decode(&data, state.data().row_count())?);
        }
        let Some(schema) = &projection.fixed else {
            return Ok(false);
        };
        if projection.data.fixed.is_some() {
            return Ok(false);
        }
        let ids = batch
            .column(ordinal.expect("dense ordinals"))
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| failure::corrupt("dense ordinal type"))?;
        if ids.null_count() != 0 || ids.values().iter().any(|id| !projection.range.contains(id)) {
            return Err(failure::corrupt("dense ordinal outside range"));
        }
        let transient = projection.data.selected.is_none()
            && selective
            && (ids.len() as u64).saturating_mul(4) < projection.range.end - projection.range.start;
        if transient {
            scratch
                .try_grow(ids.len().saturating_mul(16))
                .map_err(from_datafusion)?;
            projection.data.selected = Some(sparse_indices(ids.values())?);
        }
        let opened = self.open_fixed(&projection.file).await?;
        let data = crate::storage::analytics::columns::project(
            opened,
            session,
            schema.clone(),
            projection.range.clone(),
            projection.data.selected.as_ref(),
            crate::common::config::ANALYTICS_DATA_MAX_BYTES,
        )
        .await?;
        // Output slices can retain projected buffers after this chunk.
        projection
            .charge
            .try_grow(data.get_array_memory_size())
            .map_err(from_datafusion)?;
        #[cfg(test)]
        crate::query::dynamic::probe::fixed_projection(
            projection.file.visibility.schema.identity(),
            data.num_rows(),
        );
        projection.data.fixed = Some(data);
        Ok(transient)
    }
}

fn output(
    values: ArrayRef,
    path: Option<&VirtualDynamicColumn>,
    target: &Field,
) -> Result<ArrayRef, EngineError> {
    let values = match path {
        Some(spec) => dynamic_extract::extract_from_unshredded(&values, spec)?,
        None => values,
    };
    if values.data_type() == target.data_type() {
        Ok(values)
    } else {
        arrow_cast::cast(&values, target.data_type()).map_err(failure::corrupt)
    }
}

impl Persisted {
    pub(in crate::query::source) fn dense(
        &self,
        id: u64,
        path: Option<&VirtualDynamicColumn>,
        ids: Option<&ArrayRef>,
        target: &Field,
    ) -> Result<ArrayRef, EngineError> {
        let ids = ids
            .expect("override plan has row indices")
            .as_primitive::<UInt64Type>();
        let array = self
            .fixed
            .as_ref()
            .and_then(|b| b.column_by_name(&format!("f_{id}")))
            .ok_or_else(|| failure::corrupt("dense field"))?;
        let local = if let Some(selected) = &self.selected {
            let first = ids
                .values()
                .first()
                .map_or(0, |n| selected.partition_point(|i| i < n));
            if selected.get(first..first + ids.len()) == Some(ids.values().as_ref()) {
                return output(array.slice(first, ids.len()), path, target);
            }
            let positions = ids
                .values()
                .iter()
                .map(|id| {
                    selected
                        .binary_search(id)
                        .map(|pos| pos as u64)
                        .map_err(|_| failure::corrupt("missing dense ordinal"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            UInt64Array::from(positions)
        } else {
            UInt64Array::from_iter_values(ids.values().iter().map(|n| n - self.start))
        };
        output(
            arrow_select::take::take(array, &local, None).map_err(failure::corrupt)?,
            path,
            target,
        )
    }

    pub(in crate::query::source) fn sparse(
        &self,
        raw: &ArrayRef,
        source: &Field,
        path: Option<&VirtualDynamicColumn>,
        ids: Option<&ArrayRef>,
        target: &Field,
    ) -> Result<ArrayRef, EngineError> {
        let ids = ids
            .expect("override plan has row indices")
            .as_primitive::<UInt64Type>();
        let decoded =
            crate::storage::shredding::decode(raw.clone(), source).map_err(failure::corrupt)?;
        let values = self
            .dynamic
            .as_ref()
            .expect("sparse column")
            .apply(decoded, ids.values())?;
        output(values, path, target)
    }
}

#[test]
fn filtered_range_uses_physical_dense_positions() {
    use arrow_schema::{DataType, Schema};
    let field = Field::new("f_7", DataType::UInt64, false);
    let fixed = RecordBatch::try_new(
        Arc::new(Schema::new(vec![field.clone()])),
        vec![Arc::new(UInt64Array::from_iter_values(100..110))],
    )
    .unwrap();
    let dense = Persisted {
        start: 100,
        fixed: Some(fixed),
        ..Default::default()
    };
    // Visibility includes 100, 103, 105, 107. A pushed predicate removes 103.
    let ids: ArrayRef = Arc::new(UInt64Array::from(vec![100, 105, 107]));
    assert_eq!(
        dense.dense(7, None, Some(&ids), &field).unwrap().as_ref(),
        ids.as_ref()
    );
}

#[test]
fn sparse_chunks_restore_original_order() {
    use arrow_schema::DataType;
    let field = Field::new("f_7", DataType::UInt64, false);
    for values in [vec![16383], vec![70, 1, 22], vec![6, 8]] {
        let selected = sparse_indices(&values).unwrap();
        let fixed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field.clone()])),
            vec![Arc::new(UInt64Array::from_iter_values(
                selected.iter().copied(),
            ))],
        )
        .unwrap();
        let dense = Persisted {
            selected: Some(selected),
            fixed: Some(fixed),
            ..Default::default()
        };
        let ids: ArrayRef = Arc::new(UInt64Array::from(values));
        assert_eq!(
            dense.dense(7, None, Some(&ids), &field).unwrap().as_ref(),
            ids.as_ref()
        );
    }
}
