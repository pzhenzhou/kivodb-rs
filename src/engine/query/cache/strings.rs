//! Private Arrow string representation and canonical scan output.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryViewArray, StringViewArray};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::error;
use crate::storage::{self, Provenance};

/// Arrow 60 charges the entire variadic arena for a sliced view. Detaching
/// copies the selected descriptors plus only the payload they reference.
pub(in crate::query) fn slice_bytes(data: &ArrayData) -> Result<usize, EngineError> {
    fn arenas(data: &ArrayData) -> usize {
        match data.data_type() {
            DataType::Utf8View | DataType::BinaryView => data
                .buffers()
                .iter()
                .skip(1)
                .map(|buffer| buffer.capacity())
                .sum(),
            _ => data.child_data().iter().map(arenas).sum(),
        }
    }
    Ok(data.get_slice_memory_size().map_err(failure::corrupt)? - arenas(data))
}

/// Detach one string result under the producing query's memory reservation.
pub(in crate::query) fn canonical(
    array: ArrayRef,
    charge: &MemoryReservation,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    let Some(view) = array.as_any().downcast_ref::<StringViewArray>() else {
        return Ok(array);
    };
    // Match Arrow cast capacity, including lengths in null slots.
    let bytes = view
        .views()
        .iter()
        .map(|v| *v as u32 as usize)
        .sum::<usize>();
    let owner = charge.new_empty();
    owner
        .try_grow(
            bytes
                .saturating_add(size_of::<arrow_array::StringArray>())
                .saturating_add(arrow_buffer::bit_util::round_upto_multiple_of_64(
                    (view.len() + 1) * size_of::<i32>(),
                ))
                .saturating_add(view.len().div_ceil(8)),
        )
        .map_err(error::from_datafusion)?;
    let compact = arrow_cast::cast(array.as_ref(), &DataType::Utf8).map_err(failure::corrupt)?;
    let actual = compact.get_array_memory_size();
    owner.try_resize(actual).map_err(error::from_datafusion)?;
    let owner = Arc::new(AssertUnwindSafe(owner));
    let data = if let Some(provenance) = provenance {
        provenance
            .pin(
                compact.to_data(),
                owner.clone(),
                storage::LeaseKey::of(&owner),
                actual,
                |_| true,
            )
            .map_err(error::from_datafusion)?
    } else {
        storage::pin_data(compact.to_data(), &mut |_| Ok(owner.clone()))
            .map_err(failure::corrupt)?
    };
    Ok(arrow_array::make_array(data))
}
pub(in crate::query) fn private_strings(array: ArrayRef) -> Result<ArrayRef, EngineError> {
    if array.data_type() == &DataType::Utf8 {
        arrow_cast::cast(&array, &DataType::Utf8View).map_err(failure::corrupt)
    } else {
        Ok(array)
    }
}

/// Native filtering detaches descriptors and validity. GC detaches byte-view
/// payloads, including views nested in a converted struct or list.
pub(in crate::query) fn compact_views(data: ArrayData) -> Result<ArrayData, EngineError> {
    fn contains_view(data: &ArrayData) -> bool {
        matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView)
            || data.child_data().iter().any(contains_view)
    }
    if !contains_view(&data) {
        return Ok(data);
    }
    match data.data_type() {
        DataType::Utf8View => return Ok(StringViewArray::from(data).gc().to_data()),
        DataType::BinaryView => return Ok(BinaryViewArray::from(data).gc().to_data()),
        _ if data.child_data().is_empty() => return Ok(data),
        _ => {}
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(compact_views)
        .collect::<Result<Vec<_>, _>>()?;
    data.into_builder()
        .child_data(children)
        .build()
        .map_err(failure::corrupt)
}
