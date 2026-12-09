//! Allocation ownership and query-scoped provenance follow Arrow buffers.
mod provenance;
use std::collections::HashMap;
use std::panic::RefUnwindSafe;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::ArrowError;
pub(crate) use provenance::{LeaseKey, Provenance};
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

struct Owner<T, A> {
    // Unregister before releasing the original buffer and allowing address reuse.
    _attachment: Option<Arc<A>>,
    _buffer: Buffer,
    _reservation: Arc<T>,
}
fn buffer<T: Send + Sync + RefUnwindSafe + 'static>(
    value: &Buffer,
    reservation: &Arc<T>,
) -> Result<Buffer, ArrowError> {
    tracked_buffer::<T, ()>(value, reservation, None)
}
pub(super) fn tracked_buffer<
    T: Send + Sync + RefUnwindSafe + 'static,
    A: Send + Sync + RefUnwindSafe + 'static,
>(
    value: &Buffer,
    reservation: &Arc<T>,
    attachment: Option<Arc<A>>,
) -> Result<Buffer, ArrowError> {
    let pointer = NonNull::new(value.as_ptr().cast_mut())
        .ok_or_else(|| ArrowError::InvalidArgumentError("null Arrow buffer pointer".into()))?;
    let owner = Arc::new(Owner {
        _attachment: attachment,
        _buffer: value.clone(),
        _reservation: reservation.clone(),
    });
    // SAFETY: Owner retains the original immutable span and unregisters its
    // provenance before releasing that span. Slices retain this same Owner.
    // The wrapper never mutates or frees the pointer itself.
    Ok(unsafe { Buffer::from_custom_allocation(pointer, value.len(), owner) })
}
/// Attach separate owners to the backings of one validated Arrow array. The
/// callback can only supply a lease. It cannot replace or shorten a buffer.
pub(crate) fn pin_data<T: Send + Sync + RefUnwindSafe + 'static>(
    value: ArrayData,
    pin: &mut impl FnMut(&Buffer) -> Result<Arc<T>, ArrowError>,
) -> Result<ArrayData, ArrowError> {
    remap(value, &mut |value| buffer(value, &pin(value)?))
}

pub(crate) fn pin_array_buffers<T: Send + Sync + RefUnwindSafe + 'static>(
    value: ArrayData,
    owner: &Arc<T>,
    owns: impl Fn(&Buffer) -> bool,
) -> Result<ArrayData, ArrowError> {
    remap(value, &mut |value| {
        if owns(value) {
            buffer(value, owner)
        } else {
            Ok(value.clone())
        }
    })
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
pub(super) fn remap<E>(
    value: ArrayData,
    wrap: &mut impl FnMut(&Buffer) -> Result<Buffer, E>,
) -> Result<ArrayData, E> {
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
            Ok::<_, E>(NullBuffer::new(BooleanBuffer::new(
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
pub(crate) fn retain_reservation<T: Send + Sync + RefUnwindSafe + 'static>(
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
