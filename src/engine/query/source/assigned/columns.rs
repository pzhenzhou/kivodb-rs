//! Cold Vortex projections use the original row index after selection and filtering.
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::Field;
use datafusion::execution::memory_pool::MemoryReservation;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::source::{
    BaseScan, FileScan, OutputBuild, VirtualDynamicColumn, dynamic_extract, from_datafusion,
};
use crate::storage::analytics::columns::{Sparse, fixed_schema, sparse_schema};

#[derive(Default)]
pub(in crate::query::source) struct Persisted {
    start: u64,
    selected: Option<StrictSortedBuffer<u64>>,
    fixed: Option<RecordBatch>,
    dynamic: Option<Sparse>,
}

impl BaseScan {
    pub(in crate::query::source) async fn persisted(
        &self,
        file: &FileScan,
        builds: &[OutputBuild],
        range: Range<u64>,
        exact: Option<&Selection>,
        charge: &Arc<MemoryReservation>,
    ) -> Result<Persisted, EngineError> {
        let state = file.visibility.file();
        let refs = state.overrides();
        let def = &file.visibility.schema;
        let mut result = Persisted {
            start: range.start,
            // A range scan may also have an inclusion mask. Pushdown can
            // remove arbitrary visible rows there, so preserve physical ordinals.
            selected: match exact {
                Some(Selection::IncludeByIndex(ids)) => Some(ids.clone()),
                _ => None,
            },
            ..Default::default()
        };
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
        for (object, footer, schema, span) in [
            if ids.is_empty() {
                None
            } else {
                Some((
                    refs.fixed().expect("fixed column object"),
                    &file.footers.fixed,
                    fixed_schema(def, &ids.into_iter().collect::<Vec<_>>())?,
                    Some(range),
                ))
            },
            if builds.iter().any(|b| matches!(b, OutputBuild::Sparse(..))) {
                Some((
                    refs.dynamic().expect("sparse column object"),
                    &file.footers.dynamic,
                    sparse_schema(def)?,
                    None,
                ))
            } else {
                None
            },
        ]
        .into_iter()
        .flatten()
        {
            let opened = self.open_object(object, footer, charge.clone()).await?;
            if span.is_some() && opened.row_count() != state.data().row_count() {
                return Err(failure::corrupt("dense row count"));
            }
            let rows = span.clone().unwrap_or(0..opened.row_count());
            let data = crate::storage::analytics::columns::project(
                &opened,
                self.executor.session(),
                schema,
                rows,
                span.as_ref().and(result.selected.as_ref()),
                crate::common::config::ANALYTICS_DATA_MAX_BYTES,
            )
            .await?;
            charge
                .try_grow(data.get_array_memory_size())
                .map_err(from_datafusion)?;
            if span.is_some() {
                result.fixed = Some(data);
            } else {
                result.dynamic = Some(Sparse::decode(&data, state.data().row_count())?);
            }
        }
        Ok(result)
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
            // Exact scans have no residual predicate. Each output chunk is
            // contiguous in the selection, even across physical split boundaries.
            let first = ids
                .values()
                .first()
                .map_or(0, |n| selected.partition_point(|i| i < n));
            return output(array.slice(first, ids.values().len()), path, target);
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
