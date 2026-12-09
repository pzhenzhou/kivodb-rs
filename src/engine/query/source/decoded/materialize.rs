//! Native selected output and Variant conversion under one query allocation ledger.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray};
use arrow_buffer::BooleanBuffer;
use arrow_data::ArrayData;
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;
use parquet_variant::VariantPath;

use super::selection::{Selection, own, own_shared_view};
use super::{FieldRead, Materialization, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::BorrowedColumn;
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::{ReadCache, strings};
use crate::query::dynamic::extract;
use crate::query::error::from_datafusion;
use crate::storage::{self, Provenance};

fn unchanged(input: &ArrayRef, read: &FieldRead) -> bool {
    match &read.materialization {
        Materialization::Declared(field) => {
            !storage::shredding::is_shredded(field, input.data_type())
        }
        Materialization::Typed(target) => {
            input.data_type() == target
                || matches!(
                    (target, input.data_type()),
                    (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8)
                )
        }
        _ => false,
    }
}

pub(super) fn predicate(
    array: ArrayRef,
    read: &FieldRead,
    charge: &MemoryReservation,
    work: &ReadCache,
) -> Result<ArrayRef, EngineError> {
    if unchanged(&array, read) {
        return Ok(array);
    }
    let selection = Selection::new(BooleanBuffer::new_set(array.len()), usize::MAX, charge)?;
    let target = match &read.materialization {
        Materialization::Declared(field) => field.data_type(),
        Materialization::Typed(target) => target,
        Materialization::Path(_, spec) | Materialization::Partial(spec) => &spec.target_type,
    };
    let target = if target == &DataType::Utf8 {
        &DataType::Utf8View
    } else {
        target
    };
    selected(
        array,
        &selection,
        read,
        target,
        charge,
        work,
        ColumnPhase::Predicate,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn cached(
    column: &BorrowedColumn,
    part: usize,
    offset: usize,
    selection: &Selection,
    read: &FieldRead,
    target: &DataType,
    charge: &MemoryReservation,
    work: &ReadCache,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    let source = column.part(part);
    if unchanged(source, read) {
        // Canonical conversion detaches its validity, offsets and payload. It
        // does not need a LogicalPin, including one-row selections.
        if target == &DataType::Utf8 && source.data_type() == &DataType::Utf8View && selection.all()
        {
            return strings::canonical(source.slice(offset, selection.len()), charge, provenance);
        }
        if source.data_type() == target
            && let Some(input) = selection.borrow(column, part, offset)?
        {
            if selection.all() {
                return Ok(input);
            }
            let owner = charge.new_empty();
            owner
                .try_grow(selection.allocation_bound(source)?)
                .map_err(from_datafusion)?;
            let array = selection.filter(&input)?;
            return own_shared_view(array, owner, provenance);
        }
    }
    selected(
        source.slice(offset, selection.len()),
        selection,
        read,
        target,
        charge,
        work,
        ColumnPhase::Output,
        provenance,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn selected(
    input: ArrayRef,
    selection: &Selection,
    read: &FieldRead,
    target: &DataType,
    charge: &MemoryReservation,
    work: &ReadCache,
    phase: ColumnPhase,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    if selection.count() == 0 {
        return Ok(arrow_array::new_empty_array(input.data_type()));
    }
    let gather = charge.new_empty();
    gather
        .try_grow(selection.allocation_bound(&input)?)
        .map_err(from_datafusion)?;
    let taken = selection.detached_selection(&input)?;
    if unchanged(&taken, read) {
        if target == &DataType::Utf8 && taken.data_type() == &DataType::Utf8View {
            return strings::canonical(taken, charge, provenance);
        }
        if taken.data_type() == target
            && (target.primitive_width().is_some()
                || matches!(
                    target,
                    DataType::Boolean | DataType::Utf8 | DataType::Binary
                ))
        {
            return own(taken, gather, provenance);
        }
        let materialization = charge.new_empty();
        materialization
            .try_grow(
                taken
                    .to_data()
                    .get_slice_memory_size()
                    .map_err(failure::corrupt)?
                    .saturating_add(sizing::view_payload_bytes(&taken.to_data()))
                    .saturating_add(1024)
                    .saturating_mul(2),
            )
            .map_err(from_datafusion)?;
        let result = if matches!(
            (target, taken.data_type()),
            (DataType::Utf8View, DataType::Utf8)
        ) {
            arrow_cast::cast(&taken, target).map_err(failure::corrupt)?
        } else {
            arrow_array::make_array(strings::compact_views(taken.to_data())?)
        };
        drop(taken);
        drop(input);
        let result = own(result, materialization, provenance)?;
        drop(gather);
        return Ok(result);
    }
    let materialization = charge.new_empty();
    materialization
        .try_grow(conversion_bound(&taken)?)
        .map_err(from_datafusion)?;
    let whole_rows = match &read.materialization {
        Materialization::Declared(field)
            if storage::shredding::is_shredded(field, taken.data_type()) =>
        {
            taken.len()
        }
        _ => 0,
    };
    let timer = work.column_conversion(phase, whole_rows);
    let result = match &read.materialization {
        Materialization::Declared(field) => {
            storage::shredding::decode(taken.clone(), field).map_err(failure::corrupt)?
        }
        Materialization::Typed(target) => extract::widen_typed_array(&taken, target)?,
        Materialization::Path(root, spec) => {
            if storage::shredding::is_shredded(root, taken.data_type()) {
                let variant = storage::shredding::variant_view(&taken).map_err(failure::corrupt)?;
                extract::extract_variant_path(
                    &variant,
                    spec.variant_path(),
                    &spec.target_type,
                    &spec.name,
                )?
            } else {
                extract::extract_from_unshredded(&taken, spec)?
            }
        }
        Materialization::Partial(spec) => {
            let parts = taken
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| failure::corrupt("partial path struct"))?;
            {
                let variant =
                    storage::shredding::variant_leaf_view(parts.column(0), parts.column(1))
                        .map_err(failure::corrupt)?;
                extract::extract_variant_path(
                    &variant,
                    VariantPath::default(),
                    &spec.target_type,
                    &spec.name,
                )?
            }
        }
    };
    let result = if target == &DataType::Utf8View && result.data_type() == &DataType::Utf8 {
        arrow_cast::cast(&result, target).map_err(failure::corrupt)?
    } else {
        result
    };
    drop(timer);
    // The converter can reuse selected metadata or validity. Keep both charges
    // until it finishes, then transfer all surviving capacity to one owner.
    drop(taken);
    drop(input);
    let result = arrow_array::make_array(strings::compact_views(result.to_data())?);
    let result = own(result, materialization, provenance)?;
    drop(gather);
    Ok(result)
}

/// Reserve the selected physical payload plus Variant framing and builder
/// capacity growth. Each physical node contributes at most 32 framing bytes
/// per row (scalar tags, object/list headers and 32-bit entry offsets). A cast
/// to text uses the same eightfold scalar envelope (256 bytes per slot).
/// Eight copies cover normalization, builder growth and the returned buffers.
fn conversion_bound(array: &ArrayRef) -> Result<usize, EngineError> {
    fn slots(data: &ArrayData) -> usize {
        data.child_data()
            .iter()
            .fold(data.len().saturating_add(1), |n, child| {
                n.saturating_add(slots(child))
            })
    }
    let data = array.to_data();
    // Arrow counts only selected offset ranges and view descriptors. Add the
    // referenced view payload, not the capacity of borrowed cache buffers.
    let selected = data.get_slice_memory_size().map_err(failure::corrupt)?;
    Ok(selected
        .saturating_add(sizing::view_payload_bytes(&data))
        .saturating_add(slots(&data).saturating_mul(32))
        .saturating_add(1024)
        .saturating_mul(8))
}

#[cfg(test)]
#[path = "materialize_tests.rs"]
mod tests;
