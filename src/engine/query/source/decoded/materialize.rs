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

/// Retain the same Arrow width as a native Int32 leaf when all values
/// fit. The cached reader widens the part back to the SQL result type.
pub(super) fn compact(array: ArrayRef) -> Result<ArrayRef, EngineError> {
    if let Some(values) = array.as_any().downcast_ref::<arrow_array::Int64Array>()
        && values.iter().flatten().all(|v| i32::try_from(v).is_ok())
    {
        return arrow_cast::cast(&array, &DataType::Int32).map_err(failure::corrupt);
    }
    Ok(array)
}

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

pub(super) fn all(
    array: ArrayRef,
    read: &FieldRead,
    charge: &MemoryReservation,
    work: &ReadCache,
    phase: ColumnPhase,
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
    selected(array, &selection, read, target, charge, work, phase, None)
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
                strings::slice_bytes(&taken.to_data())?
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
    let result = convert(&taken, read, target, work, phase)?;

    // The converter can reuse selected metadata or validity. Keep both charges
    // until it finishes, then transfer all surviving capacity to one owner.
    drop(taken);
    drop(input);
    let result = arrow_array::make_array(strings::compact_views(result.to_data())?);
    let result = own(result, materialization, provenance)?;
    drop(gather);
    Ok(result)
}

/// Convert selected physical rows. Callers own the input through conversion and
/// transfer or compact surviving buffers before returning a batch.
pub(super) fn for_cache(
    input: ArrayRef,
    read: &FieldRead,
    charge: &MemoryReservation,
    work: &ReadCache,
    phase: ColumnPhase,
) -> Result<ArrayRef, EngineError> {
    if read.extraction().is_none() {
        return Ok(input);
    }
    charge
        .try_grow(conversion_bound(&input)?)
        .map_err(from_datafusion)?;
    compact(convert(&input, read, &read.key.target, work, phase)?)
}

fn convert(
    input: &ArrayRef,
    read: &FieldRead,
    target: &DataType,
    work: &ReadCache,
    phase: ColumnPhase,
) -> Result<ArrayRef, EngineError> {
    let whole_rows = match &read.materialization {
        Materialization::Declared(field)
            if storage::shredding::is_shredded(field, input.data_type()) =>
        {
            input.len()
        }
        _ => 0,
    };
    #[cfg(test)]
    if matches!(
        read.materialization,
        Materialization::Path(..) | Materialization::Partial(_)
    ) {
        work.observations().extraction(input.len());
    }
    let timer = work.column_conversion(phase, whole_rows);
    let result = match &read.materialization {
        Materialization::Declared(field) => {
            storage::shredding::decode(input.clone(), field).map_err(failure::corrupt)?
        }
        Materialization::Typed(target) => extract::widen_typed_array(input, target)?,
        Materialization::Path(root, spec) => {
            if storage::shredding::is_shredded(root, input.data_type()) {
                let variant = storage::shredding::variant_view(input).map_err(failure::corrupt)?;
                extract::extract_from_unshredded(&variant, spec)?
            } else {
                extract::extract_from_unshredded(input, spec)?
            }
        }
        Materialization::Partial(spec) => {
            let parts = input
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
    let selected = strings::slice_bytes(&data)?;
    Ok(selected
        .saturating_add(sizing::view_payload_bytes(&data))
        .saturating_add(slots(&data).saturating_mul(32))
        .saturating_add(1024)
        .saturating_mul(8))
}

/// Missing-field exports already contain precisely the requested rows. A Vortex
/// export can still reference an external segment or dictionary arena.
pub(super) fn exported(
    input: ArrayRef,
    read: &FieldRead,
    target: &DataType,
    charge: &MemoryReservation,
    cache: &ReadCache,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    let conversion = charge.new_empty();
    let unchanged = unchanged(&input, read);
    let output = if unchanged && input.data_type() == target {
        input
    } else {
        conversion
            .try_grow(conversion_bound(&input)?)
            .map_err(from_datafusion)?;
        if unchanged {
            arrow_cast::cast(&input, target).map_err(failure::corrupt)?
        } else {
            convert(&input, read, target, cache, ColumnPhase::Output)?
        }
    };
    let data = output.into_data();
    let logical = strings::slice_bytes(&data)?.saturating_add(sizing::view_payload_bytes(&data));
    let owner = charge.new_empty();
    let headers = data
        .get_array_memory_size()
        .saturating_sub(data.get_buffer_memory_size());
    let bound = logical
        .saturating_add(headers)
        .saturating_add(1024)
        .saturating_mul(4);
    owner.try_grow(bound).map_err(from_datafusion)?;
    let data = if data.get_array_memory_size() > bound {
        // A slice or view may retain far more than the selected bytes. Rebase it
        // before transferring buffers. Arrow GC handles variadic view arenas.
        let mut selected =
            arrow_data::transform::MutableArrayData::new(vec![&data], false, data.len());
        selected
            .try_extend(0, 0, data.len())
            .map_err(failure::corrupt)?;
        strings::compact_views(selected.freeze())?
    } else {
        data
    };
    let array = arrow_array::make_array(owned_export_buffers(data)?);
    own(array, owner, provenance)
}

fn owned_export_buffers(data: ArrayData) -> Result<ArrayData, EngineError> {
    use arrow_buffer::{Buffer, NullBuffer};
    fn owned(buffer: Buffer) -> Buffer {
        // into_mutable succeeds only for unique Arrow allocations with zero
        // pointer offset. An external owner's reported capacity can hide a parent.
        match buffer.into_mutable() {
            Ok(buffer) => buffer.into(),
            Err(buffer) => Buffer::from_slice_ref(&buffer),
        }
    }
    let (dtype, len, nulls, offset, buffers, children) = data.into_parts();
    let nulls = nulls.map(|n| {
        let bits = n.into_inner();
        let (offset, len) = (bits.offset(), bits.len());
        NullBuffer::new(BooleanBuffer::new(owned(bits.into_inner()), offset, len))
    });
    ArrayData::builder(dtype)
        .len(len)
        .offset(offset)
        .nulls(nulls)
        .buffers(buffers.into_iter().map(owned).collect())
        .child_data(
            children
                .into_iter()
                .map(owned_export_buffers)
                .collect::<Result<_, _>>()?,
        )
        .build()
        .map_err(failure::corrupt)
}

#[cfg(test)]
#[path = "materialize_tests.rs"]
mod tests;
