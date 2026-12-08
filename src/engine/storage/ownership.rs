//! Attach the existing resident reservation to Arrow backing storage without
//! copying its contents. Descendant arrays can escape their original owner.
use std::collections::HashMap;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::ArrowError;
use tokio::sync::OwnedSemaphorePermit;

/// A single debt charge follows every shared buffer owner. Retirement is idempotent.
#[derive(Debug)]
pub(crate) struct Retention {
    _lease: Option<Arc<crate::resources::Lease>>,
    _permit: Option<Arc<OwnedSemaphorePermit>>,
    debt: Mutex<Option<(Arc<AtomicU64>, u64)>>,
}
impl Retention {
    pub(crate) fn new(permit: Option<Arc<OwnedSemaphorePermit>>) -> Self {
        Self {
            _lease: None,
            _permit: permit,
            debt: Mutex::new(None),
        }
    }

    pub(crate) fn leased(lease: Arc<crate::resources::Lease>) -> Self {
        Self {
            _lease: Some(lease),
            _permit: None,
            debt: Mutex::new(None),
        }
    }

    pub(crate) fn retire(&self, counter: &Arc<AtomicU64>, bytes: u64) {
        let mut debt = self.debt.lock().unwrap_or_else(|e| e.into_inner());
        if debt.is_none() {
            counter.fetch_add(bytes, Ordering::AcqRel);
            *debt = Some((counter.clone(), bytes));
        }
    }
}
impl Drop for Retention {
    fn drop(&mut self) {
        if let Some((counter, bytes)) = self
            .debt
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            counter.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}

struct Owner<T> {
    _buffer: Buffer,
    _reservation: Arc<T>,
}
fn buffer<T: Send + Sync + std::panic::RefUnwindSafe + 'static>(
    value: &Buffer,
    reservation: &Arc<T>,
) -> Result<Buffer, ArrowError> {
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
/// Attach separate owners to the backings of one validated Arrow array. The
/// callback can only supply a lease. It cannot replace or shorten a buffer.
pub(crate) fn pin_data<T: Send + Sync + std::panic::RefUnwindSafe + 'static>(
    value: ArrayData,
    pin: &mut impl FnMut(&Buffer) -> Result<Arc<T>, ArrowError>,
) -> Result<ArrayData, ArrowError> {
    remap(value, &mut |value| buffer(value, &pin(value)?))
}

/// Copy an array into allocations with known capacities. Admission accounts
/// for the buffers before the copy. Notify the caller of each actual capacity.
pub(crate) fn copy_data(
    value: ArrayData,
    mut copied: impl FnMut(&Buffer) -> Result<(), ArrowError>,
) -> Result<ArrayData, ArrowError> {
    let mut copies = HashMap::new();
    remap(value, &mut |buf| {
        let key = (buf.as_ptr() as usize, buf.len());
        if let Some(owned) = copies.get(&key) {
            return Ok(Buffer::clone(owned));
        }
        let owned = Buffer::from_slice_ref(buf.as_slice());
        copied(&owned)?;
        copies.insert(key, owned.clone());
        Ok(owned)
    })
}

// Both callers preserve bytes, alignment and logical length of each buffer.
fn remap(
    value: ArrayData,
    wrap: &mut impl FnMut(&Buffer) -> Result<Buffer, ArrowError>,
) -> Result<ArrayData, ArrowError> {
    let buffers = value
        .buffers()
        .iter()
        .map(&mut *wrap)
        .collect::<Result<Vec<_>, _>>()?;
    let children = value
        .child_data()
        .iter()
        .map(|d| remap(d.clone(), wrap))
        .collect::<Result<Vec<_>, _>>()?;
    let nulls = value
        .nulls()
        .map(|n| {
            Ok::<_, ArrowError>(NullBuffer::new(BooleanBuffer::new(
                wrap(n.inner().inner())?,
                n.offset(),
                n.len(),
            )))
        })
        .transpose()?;
    let builder = value
        .into_builder()
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls);
    // SAFETY: Both private transformations keep all bytes and their alignment.
    // The existing Arrow array supplies the validated offsets, lengths and types.
    Ok(unsafe { builder.build_unchecked() })
}
pub(crate) fn retain_reservation<T: Send + Sync + std::panic::RefUnwindSafe + 'static>(
    batch: RecordBatch,
    reservation: Arc<T>,
) -> Result<RecordBatch, ArrowError> {
    let arrays = batch
        .columns()
        .iter()
        .map(|a| pin_data(a.to_data(), &mut |_| Ok(reservation.clone())).map(make_array))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(batch.schema(), arrays)
}
