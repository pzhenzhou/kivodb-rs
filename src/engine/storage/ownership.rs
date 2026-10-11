//! Attach the existing resident reservation to Arrow backing storage without
//! copying its contents. Descendant arrays can escape their BaseState owner.
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_array::{RecordBatch, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::ArrowError;
use tokio::sync::OwnedSemaphorePermit;

struct Owner {
    _buffer: Buffer,
    _reservation: Arc<OwnedSemaphorePermit>,
}
fn buffer(value: &Buffer, reservation: &Arc<OwnedSemaphorePermit>) -> Result<Buffer, ArrowError> {
    let pointer = NonNull::new(value.as_ptr().cast_mut())
        .ok_or_else(|| ArrowError::InvalidArgumentError("null Arrow buffer pointer".into()))?;
    let owner = Arc::new(Owner {
        _buffer: value.clone(),
        _reservation: reservation.clone(),
    });
    // SAFETY: The immutable original Buffer owns this exact pointer and byte
    // length, including its slice offset. Owner retains it until the custom
    // allocation's last reference drops. This wrapper never mutates/frees the
    // pointer itself. Arrow propagates this owner through slices and children.
    Ok(unsafe { Buffer::from_custom_allocation(pointer, value.len(), owner) })
}
fn data(
    value: ArrayData,
    reservation: &Arc<OwnedSemaphorePermit>,
) -> Result<ArrayData, ArrowError> {
    let buffers = value
        .buffers()
        .iter()
        .map(|b| buffer(b, reservation))
        .collect::<Result<Vec<_>, _>>()?;
    let children = value
        .child_data()
        .iter()
        .map(|d| data(d.clone(), reservation))
        .collect::<Result<Vec<_>, _>>()?;
    let nulls = value
        .nulls()
        .map(|n| {
            Ok::<_, ArrowError>(NullBuffer::new(BooleanBuffer::new(
                buffer(n.inner().inner(), reservation)?,
                n.offset(),
                n.len(),
            )))
        })
        .transpose()?;
    value
        .into_builder()
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls)
        .build()
}
pub(crate) fn retain_reservation(
    batch: RecordBatch,
    reservation: Arc<OwnedSemaphorePermit>,
) -> Result<RecordBatch, ArrowError> {
    let arrays = batch
        .columns()
        .iter()
        .map(|a| data(a.to_data(), &reservation).map(make_array))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(batch.schema(), arrays)
}
