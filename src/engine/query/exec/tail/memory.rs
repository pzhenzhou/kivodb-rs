//! Query ownership for selected Tail arrays and their source aliases.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::exec::views::retained;
use crate::query::registry::Registration;
use crate::query::{error, memory};
use crate::storage::{LeaseKey, Provenance};

pub(super) struct TailMemory {
    charge: MemoryReservation,
    provenance: Arc<Provenance>,
}

impl TailMemory {
    pub(super) fn new(registration: &Registration) -> Self {
        let pool = registration.memory();
        Self {
            charge: MemoryConsumer::new("Tail selection").register(pool),
            provenance: memory::provenance(pool)
                .unwrap_or_else(|| Provenance::new(Arc::downgrade(pool))),
        }
    }

    pub(super) fn into_charge(self) -> MemoryReservation {
        self.charge
    }

    // This single escaping alias passed the complete record-weight test. Retain
    // its real lease weight so a later SQL LIMIT can check it again.
    pub(super) fn raw_alias(
        &self,
        array: ArrayRef,
        raw: &crate::storage::runs::RawRecord,
    ) -> Result<ArrayRef, EngineError> {
        let owner = &raw.retention;
        self.provenance
            .pin(
                array.into_data(),
                owner.clone(),
                LeaseKey::of(owner),
                raw.logical_bytes as usize,
                |_| true,
            )
            .map(arrow_array::make_array)
            .map_err(error::from_datafusion)
    }

    pub(super) fn window(&self) -> Self {
        Self {
            charge: self.charge.new_empty(),
            provenance: self.provenance.clone(),
        }
    }

    pub(super) fn scratch(&self, bytes: usize) -> Result<(), EngineError> {
        if bytes == 0 {
            return Ok(());
        }
        self.charge.try_grow(bytes).map_err(error::from_datafusion)
    }

    pub(super) fn output(&self, batch: RecordBatch) -> Result<RecordBatch, EngineError> {
        retained::output(batch, &self.provenance, &self.charge)
    }

    /// Filter already copied the descriptors and validity. GC drops unselected
    /// arenas. It can reuse those freshly allocated descriptors for inline data.
    pub(super) fn compact_filtered_view(&self, array: ArrayRef) -> Result<ArrayRef, EngineError> {
        let owner = self.reserve(allocation(value_bytes(&array)?, &array))?;
        let compact = crate::query::cache::strings::compact_views(array.into_data())?;
        self.own(arrow_array::make_array(compact), owner)
    }

    pub(super) fn can_keep_slice(&self, array: &ArrayRef) -> Result<bool, EngineError> {
        retained::fits_tracked(array, &self.provenance)
    }

    pub(super) fn canonical(&self, array: ArrayRef) -> Result<ArrayRef, EngineError> {
        crate::query::cache::strings::canonical(array, &self.charge, Some(&self.provenance))
    }

    pub(super) fn reserve(&self, bytes: usize) -> Result<MemoryReservation, EngineError> {
        let owner = self.charge.new_empty();
        if bytes != 0 {
            owner.try_grow(bytes).map_err(error::from_datafusion)?;
        }
        Ok(owner)
    }

    pub(super) fn detach(&self, array: &ArrayRef) -> Result<ArrayRef, EngineError> {
        retained::detach(array, &self.charge)
    }

    /// The caller proves that every result buffer is fresh. The query owner
    /// follows its buffers through SQL slicing, cancellation and cursor release.
    pub(super) fn own(
        &self,
        array: ArrayRef,
        owner: MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        let actual = array.get_array_memory_size();
        self.attach(array, owner, actual, |_| true)
    }

    /// A filtered byte view still owns the cache lease on its variadic buffers.
    pub(super) fn own_headers(
        &self,
        array: ArrayRef,
        owner: MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        let data = array.to_data();
        let headers = &data.buffers()[0];
        let validity = data.nulls().map(|v| v.inner().inner());
        let actual = headers.capacity()
            + validity.map_or(0, |v| v.capacity())
            + data
                .get_array_memory_size()
                .saturating_sub(data.get_buffer_memory_size());
        self.attach(array, owner, actual, |b| {
            b.as_ptr() == headers.as_ptr() || validity.is_some_and(|v| v.as_ptr() == b.as_ptr())
        })
    }

    fn attach(
        &self,
        array: ArrayRef,
        owner: MemoryReservation,
        actual: usize,
        owns: impl Fn(&arrow_buffer::Buffer) -> bool,
    ) -> Result<ArrayRef, EngineError> {
        owner.try_resize(actual).map_err(error::from_datafusion)?;
        let owner = Arc::new(AssertUnwindSafe(owner));
        self.provenance
            .pin(
                array.into_data(),
                owner.clone(),
                LeaseKey::of(&owner),
                actual,
                owns,
            )
            .map(arrow_array::make_array)
            .map_err(error::from_datafusion)
    }

    /// A single part may alias a borrowed clean block. Multi-part byte views
    /// can also share input arenas. Detach either before dropping the inputs.
    pub(super) fn assemble(&self, parts: &[ArrayRef]) -> Result<ArrayRef, EngineError> {
        if let [only] = parts {
            return self.detach(only);
        }
        let bytes = parts.iter().try_fold(0usize, |sum, a| {
            value_bytes(a).map(|n| sum.saturating_add(n))
        })?;
        let owner = self.reserve(allocation(bytes, &parts[0]))?;
        let arrays = parts.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let result = arrow_select::concat::concat(&arrays).map_err(failure::corrupt)?;
        if copies_values(result.data_type()) {
            self.own(result, owner)
        } else {
            self.detach(&result)
        }
    }

    pub(super) fn extract(
        &self,
        input: &ArrayRef,
        spec: &crate::query::dynamic::extract::VirtualDynamicColumn,
    ) -> Result<ArrayRef, EngineError> {
        if spec.json_root() {
            return crate::query::dynamic::extract::extract_from_unshredded(input, spec);
        }
        let owner = self.reserve(extract_bound(input)?)?;
        let array = crate::query::dynamic::extract::extract_from_unshredded(input, spec)?;
        if spec.declared_path {
            return self.detach(&array);
        }
        self.own(array, owner)
    }
}

/// Upper bound for native filter/concat value storage and builder capacity.
/// Nested sizing includes referenced byte views and expanded dictionary keys.
pub(super) fn value_bytes(input: &ArrayRef) -> Result<usize, EngineError> {
    let len = input.len();
    let bytes = match input.data_type() {
        DataType::Boolean => len.div_ceil(8),
        t if t.primitive_width().is_some() => {
            len.saturating_mul(t.primitive_width().expect("fixed width"))
        }
        DataType::Utf8 => {
            let off = input.as_string::<i32>().value_offsets();
            (off[len] - off[0]) as usize + (len + 1) * 4
        }
        DataType::Binary => {
            let off = input.as_binary::<i32>().value_offsets();
            (off[len] - off[0]) as usize + (len + 1) * 4
        }
        _ => retained::copy_bytes(input)?,
    };
    Ok(bytes.saturating_add(len.div_ceil(8)))
}

pub(super) fn allocation(bytes: usize, input: &ArrayRef) -> usize {
    // Size each Arrow node and buffer descriptor, including empty children.
    let metadata = match input.data_type() {
        t if copies_values(t) && !t.is_nested() => 512,
        _ => {
            let data = input.to_data();
            data.get_array_memory_size()
                .saturating_sub(data.get_buffer_memory_size())
                .saturating_add(512)
        }
    };
    bytes.saturating_add(metadata).saturating_mul(4)
}

pub(super) fn extract_bound(input: &ArrayRef) -> Result<usize, EngineError> {
    fn slots(data: &arrow_data::ArrayData) -> usize {
        data.child_data()
            .iter()
            .fold(data.len().saturating_add(1), |n, c| {
                n.saturating_add(slots(c))
            })
    }
    Ok(value_bytes(input)?
        .saturating_add(slots(&input.to_data()).saturating_mul(32))
        .saturating_add(1024)
        .saturating_mul(8))
}

/// Multi-array Arrow concat copies ordinary values and offsets for these types.
pub(super) fn copies_values(dtype: &DataType) -> bool {
    if let DataType::Struct(fields) = dtype {
        return fields.iter().all(|f| copies_values(f.data_type()));
    }
    dtype.is_primitive()
        || matches!(
            dtype,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
        )
}
