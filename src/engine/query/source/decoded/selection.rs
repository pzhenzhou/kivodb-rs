//! One native Arrow selection per window, with pre-reserved output allocations.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_buffer::{BooleanBuffer, Buffer};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::{DataType, Fields};
use arrow_select::filter::{FilterBuilder, FilterPredicate};
use datafusion::execution::memory_pool::MemoryReservation;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::BorrowedColumn;
use crate::query::error::from_datafusion;
use crate::storage::{self, Provenance};

pub(super) struct Selection {
    mask: BooleanBuffer,
    predicate: FilterPredicate,
    _scratch: MemoryReservation,
}

enum IndexPreparation {
    Direct,
    Reusable,
}

impl Selection {
    pub(super) fn new(
        mask: BooleanBuffer,
        fetch: usize,
        charge: &MemoryReservation,
    ) -> Result<Self, EngineError> {
        Self::prepare(mask, fetch, charge, IndexPreparation::Reusable)
    }

    pub(super) fn output(
        mask: BooleanBuffer,
        fetch: usize,
        charge: &MemoryReservation,
        fields: &Fields,
    ) -> Result<Self, EngineError> {
        let preparation = if fields.len() > 1
            || fields
                .first()
                .is_some_and(|f| FilterBuilder::is_optimize_beneficial(f.data_type()))
        {
            IndexPreparation::Reusable
        } else {
            IndexPreparation::Direct
        };
        Self::prepare(mask, fetch, charge, preparation)
    }

    fn prepare(
        mask: BooleanBuffer,
        fetch: usize,
        charge: &MemoryReservation,
        preparation: IndexPreparation,
    ) -> Result<Self, EngineError> {
        let available = mask.count_set_bits();
        let count = available.min(fetch);
        let end = if count == 0 {
            0
        } else if count < available {
            mask.set_indices()
                .nth(count - 1)
                .expect("capped selected row")
                + 1
        } else {
            mask.len()
        };
        let mask = mask.slice(0, end);
        let scratch = charge.new_empty();
        // Arrow may materialize usize indices or pairs of slice endpoints.
        if count != mask.len() && matches!(preparation, IndexPreparation::Reusable) {
            scratch
                .try_grow(
                    mask.len()
                        .saturating_mul(2 * size_of::<usize>())
                        .saturating_add(128),
                )
                .map_err(from_datafusion)?;
        }
        let builder = FilterBuilder::new(&BooleanArray::new(mask.clone(), None));
        let predicate = match preparation {
            IndexPreparation::Direct => builder,
            IndexPreparation::Reusable => builder.optimize(),
        }
        .build();
        Ok(Self {
            mask,
            predicate,
            _scratch: scratch,
        })
    }

    pub(super) fn ordinals(&self, start: usize) -> impl Iterator<Item = u64> {
        self.mask.set_indices().map(move |i| (start + i) as u64)
    }

    #[cfg(test)]
    pub(super) fn mask(&self) -> &BooleanBuffer {
        &self.mask
    }

    /// Pin only escaping slices or shared view arenas that satisfy the complete
    /// column bound. Native filtering owns partial fixed-width output itself.
    pub(super) fn borrow(
        &self,
        column: &BorrowedColumn,
        part: usize,
        offset: usize,
    ) -> Result<Option<ArrayRef>, EngineError> {
        if (!self.all()
            && !matches!(
                column.part(part).data_type(),
                DataType::Utf8View | DataType::BinaryView
            ))
            || !column.can_retain(part, offset, &self.mask, self.count())
        {
            return Ok(None);
        }
        Ok(Some(column.pin_part(part)?.slice(offset, self.len())))
    }

    pub(super) fn len(&self) -> usize {
        self.mask.len()
    }

    pub(super) fn count(&self) -> usize {
        self.predicate.count()
    }

    pub(super) fn all(&self) -> bool {
        self.count() == self.mask.len()
    }

    pub(super) fn filter(&self, input: &ArrayRef) -> Result<ArrayRef, EngineError> {
        self.predicate
            .filter(input.as_ref())
            .map_err(failure::corrupt)
    }

    /// Fixed/view kernels allocate only descriptors/values and a validity bitmap.
    /// Variable and nested arrays use Arrow's selected slice size as a bound.
    pub(super) fn allocation_bound(&self, input: &ArrayRef) -> Result<usize, EngineError> {
        fn bound(data: &ArrayData) -> Result<usize, EngineError> {
            Ok(data
                .get_slice_memory_size()
                .map_err(failure::corrupt)?
                .saturating_add(super::sizing::view_payload_bytes(data))
                .saturating_add(1024)
                .saturating_mul(4))
        }
        let fixed = match input.data_type() {
            DataType::Utf8View | DataType::BinaryView => Some(16),
            DataType::Boolean => Some(1),
            other => other.primitive_width(),
        };
        if let Some(width) = fixed {
            return Ok(self.count().saturating_mul(width + 1).saturating_add(1024));
        }
        self.mask.set_slices().try_fold(0usize, |bytes, (lo, hi)| {
            Ok(bytes.saturating_add(bound(&input.slice(lo, hi - lo).to_data())?))
        })
    }

    /// Native All returns a slice. MutableArrayData is required when that slice
    /// must release its parent's fixed-width, view-header, or validity buffers.
    pub(super) fn detached_selection(&self, input: &ArrayRef) -> Result<ArrayRef, EngineError> {
        if !self.all() {
            return self.filter(input);
        }
        let data = input.to_data();
        let mut output = MutableArrayData::new(vec![&data], false, self.count());
        output
            .try_extend(0, 0, self.count())
            .map_err(failure::corrupt)?;
        Ok(arrow_array::make_array(output.freeze()))
    }
}

/// Account only newly allocated descriptors and validity; shared arenas retain
/// their existing LogicalPin. Every escaping buffer keeps this one allocation owner.
pub(super) fn own_shared_view(
    array: ArrayRef,
    owner: MemoryReservation,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    let data = array.to_data();
    let actual = data.buffers()[0].capacity()
        + data.nulls().map_or(0, |n| n.inner().inner().capacity())
        + array
            .get_array_memory_size()
            .saturating_sub(array.get_buffer_memory_size());
    let views = data.buffers()[0].as_ptr();
    let validity = data.nulls().map(|n| n.inner().inner().as_ptr());
    own_bytes(array, owner, actual, provenance, |buffer| {
        buffer.as_ptr() == views || Some(buffer.as_ptr()) == validity
    })
}

pub(super) fn own(
    array: ArrayRef,
    owner: MemoryReservation,
    provenance: Option<&Arc<Provenance>>,
) -> Result<ArrayRef, EngineError> {
    let actual = array.get_array_memory_size();
    own_bytes(array, owner, actual, provenance, |_| true)
}

fn own_bytes(
    array: ArrayRef,
    owner: MemoryReservation,
    actual: usize,
    provenance: Option<&Arc<Provenance>>,
    owns: impl Fn(&Buffer) -> bool,
) -> Result<ArrayRef, EngineError> {
    if actual > owner.size() {
        return Err(failure::corrupt(
            "selected conversion exceeded reserved bound",
        ));
    }
    owner.shrink(owner.size() - actual);
    let owner = Arc::new(AssertUnwindSafe(owner));
    let data = if let Some(provenance) = provenance {
        provenance
            .pin(
                array.to_data(),
                owner.clone(),
                storage::LeaseKey::of(&owner),
                actual,
                owns,
            )
            .map_err(from_datafusion)?
    } else {
        storage::pin_array_buffers(array.to_data(), &owner, owns).map_err(failure::corrupt)?
    };
    Ok(arrow_array::make_array(data))
}
