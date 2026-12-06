//! Private Arrow string representation and canonical scan output.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage;
/// Detach one string result under the producing query's memory reservation.
pub(in crate::query) fn canonical(
    array: ArrayRef,
    charge: &MemoryReservation,
) -> Result<ArrayRef, EngineError> {
    let Some(view) = array
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
    else {
        return Ok(array);
    };
    let bytes = view.iter().flatten().map(str::len).sum::<usize>();
    let owner = charge.new_empty();
    owner
        .try_grow(bytes.saturating_add((view.len() + 1) * 5 + 192))
        .map_err(crate::query::error::from_datafusion)?;
    let mut builder = arrow_array::builder::StringBuilder::with_capacity(view.len(), bytes);
    builder.extend(view.iter());
    let compact = builder.finish();
    let owner = Arc::new(AssertUnwindSafe(owner));
    let data = storage::pin_data(compact.to_data(), &mut |_| Ok(owner.clone()))
        .map_err(failure::corrupt)?;
    Ok(arrow_array::make_array(data))
}
pub(in crate::query) fn private_strings(array: ArrayRef) -> Result<ArrayRef, EngineError> {
    if array.data_type() == &DataType::Utf8 {
        arrow_cast::cast(&array, &DataType::Utf8View).map_err(failure::corrupt)
    } else {
        Ok(array)
    }
}
