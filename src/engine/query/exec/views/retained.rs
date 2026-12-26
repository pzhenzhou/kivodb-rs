//! Enforce slice retention after DataFusion's final filter, limit and projection.
use std::mem;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{ArrowDictionaryKeyType, ByteArrayType, ByteViewType};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, GenericByteArray, GenericByteViewArray, RecordBatch,
    RecordBatchOptions, downcast_dictionary_array,
};
use arrow_buffer::{ArrowNativeType, Buffer};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::strings;
use crate::query::error::from_datafusion;
use crate::storage;

const HEADER_ALLOWANCE: usize = 4096;
// Arrow dictionary builders allocate a hash table even for one selected value.
const DICTIONARY_SCRATCH: usize = 8192;

pub(in crate::query::exec) fn output(
    batch: RecordBatch,
    provenance: &storage::Provenance,
    charge: &MemoryReservation,
) -> Result<RecordBatch, EngineError> {
    let mut inspected = Inspection::new(!provenance.is_empty());
    for array in batch.columns() {
        inspected.array(array)?;
    }
    let leased = provenance
        .retained(&inspected.addresses[..inspected.address_count])
        .map_err(from_datafusion)?;
    if !inspected.detach
        && inspected.retained.max(leased)
            <= inspected
                .logical
                .saturating_mul(2)
                .saturating_add(HEADER_ALLOWANCE)
    {
        return Ok(batch);
    }
    let arrays = batch
        .columns()
        .iter()
        .map(|array| detach(array, charge))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(failure::corrupt)
}

/// Visible payload, including referenced view and dictionary values, for kernel staging.
pub(in crate::query::exec) fn copy_bytes(array: &ArrayRef) -> Result<usize, EngineError> {
    let data = array.to_data();
    logical_bytes(&data, 0, data.len(), Measure::Copy, &mut false)
}

pub(in crate::query::exec) fn fits_column(
    array: &ArrayRef,
    lease_bytes: usize,
) -> Result<bool, EngineError> {
    let mut inspection = Inspection::new(false);
    inspection.array(array)?;
    Ok(!inspection.detach
        && inspection.retained.max(lease_bytes)
            <= inspection
                .logical
                .saturating_mul(2)
                .saturating_add(HEADER_ALLOWANCE))
}

pub(in crate::query::exec) fn fits_tracked(
    array: &ArrayRef,
    tracker: &storage::Provenance,
) -> Result<bool, EngineError> {
    let mut inspected = Inspection::new(!tracker.is_empty());
    inspected.array(array)?;
    let leased = tracker
        .retained(&inspected.addresses[..inspected.address_count])
        .map_err(from_datafusion)?;
    Ok(!inspected.detach
        && inspected.retained.max(leased)
            <= inspected
                .logical
                .saturating_mul(2)
                .saturating_add(HEADER_ALLOWANCE))
}

pub(in crate::query::exec) fn detach(
    array: &ArrayRef,
    charge: &MemoryReservation,
) -> Result<ArrayRef, EngineError> {
    let data = array.to_data();
    let mut needs_compaction = false;
    let logical = logical_bytes(&data, 0, data.len(), Measure::Copy, &mut needs_compaction)?;
    let owner = charge.new_empty();
    let dictionary = contains_dictionary(&data);
    owner
        .try_grow(
            logical
                .saturating_mul(if dictionary { 16 } else { 4 })
                .saturating_add(if dictionary {
                    DICTIONARY_SCRATCH
                } else {
                    HEADER_ALLOWANCE
                }),
        )
        .map_err(from_datafusion)?;
    let selected = if matches!(data.data_type(), DataType::Dictionary(_, _)) {
        data
    } else {
        let mut selected = MutableArrayData::new(vec![&data], false, array.len());
        selected
            .try_extend(0, 0, array.len())
            .map_err(failure::corrupt)?;
        selected.freeze()
    };
    let compact = arrow_array::make_array(compact(selected)?);
    let actual = compact.get_array_memory_size();
    if actual > owner.size() {
        return Err(failure::corrupt("output detachment exceeded reservation"));
    }
    owner.shrink(owner.size() - actual);
    let owner = Arc::new(AssertUnwindSafe(owner));
    let data = storage::pin_data(compact.to_data(), &mut |_| Ok(owner.clone()))
        .map_err(failure::corrupt)?;
    Ok(arrow_array::make_array(data))
}

struct Inspection {
    logical: usize,
    retained: usize,
    detach: bool,
    track: bool,
    // A larger buffer graph takes the conservative native detachment path.
    addresses: [usize; 256],
    address_count: usize,
}

impl Inspection {
    fn new(track: bool) -> Self {
        Self {
            logical: 0,
            retained: 0,
            detach: false,
            track,
            addresses: [0; 256],
            address_count: 0,
        }
    }

    fn buffer(&mut self, buffer: &Buffer) {
        self.retained = self.retained.saturating_add(buffer.capacity());
        if self.track {
            if let Some(address) = self.addresses.get_mut(self.address_count) {
                *address = buffer.data_ptr().as_ptr() as usize;
                self.address_count += 1;
            } else {
                self.detach = true;
            }
        }
    }

    fn nulls(&mut self, array: &dyn Array) {
        if let Some(nulls) = array.nulls() {
            self.buffer(nulls.inner().inner());
            self.logical = self.logical.saturating_add(array.len().div_ceil(8));
        }
    }

    fn bytes<T: ByteArrayType>(&mut self, array: &GenericByteArray<T>) {
        self.buffer(array.offsets().inner().inner());
        self.buffer(array.values());
        let offsets = array.value_offsets();
        self.logical = self
            .logical
            .saturating_add((array.len() + 1) * size_of::<T::Offset>())
            .saturating_add(offsets[array.len()].as_usize() - offsets[0].as_usize());
        self.nulls(array);
    }

    fn views<T: ByteViewType>(&mut self, array: &GenericByteViewArray<T>) {
        self.buffer(array.views().inner());
        let mut arena = 0usize;
        for buffer in array.data_buffers().iter() {
            self.buffer(buffer);
            arena = arena.saturating_add(buffer.capacity());
        }
        let payload = if arena == 0 {
            0
        } else {
            array
                .views()
                .iter()
                .enumerate()
                .fold(0usize, |sum, (row, view)| {
                    let length = *view as u32 as usize;
                    sum.saturating_add(if length > 12 && array.is_valid(row) {
                        length
                    } else {
                        0
                    })
                })
        };
        self.detach |= arena > payload.saturating_mul(2);
        self.logical = self
            .logical
            .saturating_add(array.len() * 16)
            .saturating_add(payload);
        self.nulls(array);
    }

    fn array(&mut self, array: &ArrayRef) -> Result<(), EngineError> {
        arrow_array::downcast_primitive_array!(array => {
            self.buffer(array.values().inner());
            self.logical = self.logical.saturating_add(mem::size_of_val(array.values().as_ref()));
            self.nulls(array);
            Ok(())
        }
            DataType::Boolean => {
                self.buffer(array.as_boolean().values().inner());
                self.logical = self.logical.saturating_add(array.len().div_ceil(8));
                self.nulls(array.as_ref());
                Ok(())
            },
            DataType::Utf8View => { self.views(array.as_string_view()); Ok(()) },
            DataType::BinaryView => { self.views(array.as_binary_view()); Ok(()) },
            DataType::Utf8 => { self.bytes(array.as_string::<i32>()); Ok(()) },
            DataType::LargeUtf8 => { self.bytes(array.as_string::<i64>()); Ok(()) },
            DataType::Binary => { self.bytes(array.as_binary::<i32>()); Ok(()) },
            DataType::LargeBinary => { self.bytes(array.as_binary::<i64>()); Ok(()) },
            _ => {
                let data = array.to_data();
                self.backing(&data);
                self.logical = self.logical.saturating_add(logical_bytes(&data, 0, data.len(), Measure::Retained, &mut self.detach)?);
                Ok(())
            }
        )
    }

    fn backing(&mut self, data: &ArrayData) {
        for buffer in data.buffers() {
            self.buffer(buffer);
        }
        if let Some(nulls) = data.nulls() {
            self.buffer(nulls.inner().inner());
        }
        for child in data.child_data() {
            self.backing(child);
        }
    }
}

#[derive(Clone, Copy)]
enum Measure {
    Retained,
    Copy,
}

fn logical_bytes(
    data: &ArrayData,
    offset: usize,
    len: usize,
    measure: Measure,
    detach: &mut bool,
) -> Result<usize, EngineError> {
    let start = data.offset() + offset;
    let nulls = if data.nulls().is_some() {
        len.div_ceil(8)
    } else {
        0
    };
    let child = |index: usize, offset, len, detach: &mut bool| {
        logical_bytes(&data.child_data()[index], offset, len, measure, detach)
    };
    let values = match data.data_type() {
        DataType::Null => 0,
        DataType::Boolean => len.div_ceil(8),
        DataType::Utf8 | DataType::Binary => {
            let offsets = data.buffers()[0].typed_data::<i32>();
            (len + 1) * 4 + (offsets[start + len] - offsets[start]) as usize
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let offsets = data.buffers()[0].typed_data::<i64>();
            (len + 1) * 8 + (offsets[start + len] - offsets[start]) as usize
        }
        DataType::Utf8View | DataType::BinaryView => {
            let views = data.buffers()[0].typed_data::<u128>();
            let payload =
                views[start..start + len]
                    .iter()
                    .enumerate()
                    .fold(0usize, |sum, (row, view)| {
                        let length = *view as u32 as usize;
                        sum.saturating_add(
                            if length > 12 && data.nulls().is_none_or(|n| n.is_valid(offset + row))
                            {
                                length
                            } else {
                                0
                            },
                        )
                    });
            let arena = data
                .buffers()
                .iter()
                .skip(1)
                .map(Buffer::capacity)
                .sum::<usize>();
            *detach |= arena > payload.saturating_mul(2);
            len * 16 + payload
        }
        DataType::List(_) | DataType::Map(_, _) => {
            let offsets = data.buffers()[0].typed_data::<i32>();
            let lo = offsets[start] as usize;
            let hi = offsets[start + len] as usize;
            (len + 1) * 4 + child(0, lo, hi - lo, detach)?
        }
        DataType::LargeList(_) => {
            let offsets = data.buffers()[0].typed_data::<i64>();
            let lo = offsets[start] as usize;
            let hi = offsets[start + len] as usize;
            (len + 1) * 8 + child(0, lo, hi - lo, detach)?
        }
        DataType::FixedSizeList(_, width) => {
            child(0, start * *width as usize, len * *width as usize, detach)?
        }
        DataType::Struct(_) => data.child_data().iter().try_fold(0usize, |sum, child| {
            Ok::<_, EngineError>(
                sum.saturating_add(logical_bytes(child, offset, len, measure, detach)?),
            )
        })?,
        DataType::Dictionary(key, _) => {
            let keys = len * key.primitive_width().expect("dictionary key width");
            // Key bytes are a safe lower bound. Counting the complete value table
            // would accept invisible values after LIMIT. Copy sizing follows keys.
            if matches!(measure, Measure::Retained) {
                *detach |= contains_view(data);
                keys
            } else {
                let array = arrow_array::make_array(data.slice(offset, len));
                let array = array.as_ref();
                downcast_dictionary_array!(array => {
                    let values = array.values().to_data();
                    array.keys().iter().flatten().try_fold(keys, |sum, key| {
                        Ok::<_, EngineError>(sum.saturating_add(logical_bytes(&values, key.as_usize(), 1, measure, detach)?))
                    })?
                }, _ => unreachable!("dictionary array"))
            }
        }
        DataType::FixedSizeBinary(width) => len * *width as usize,
        other if other.primitive_width().is_some() => {
            len * other.primitive_width().expect("primitive width")
        }
        _ => data
            .slice(offset, len)
            .get_slice_memory_size()
            .map_err(failure::corrupt)?
            .saturating_sub(nulls),
    };
    Ok(values.saturating_add(nulls))
}

fn contains_dictionary(data: &ArrayData) -> bool {
    matches!(data.data_type(), DataType::Dictionary(_, _))
        || data.child_data().iter().any(contains_dictionary)
}

fn contains_view(data: &ArrayData) -> bool {
    matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView)
        || data.child_data().iter().any(contains_view)
}

fn compact(data: ArrayData) -> Result<ArrayData, EngineError> {
    if matches!(data.data_type(), DataType::Dictionary(_, _)) {
        let array = arrow_array::make_array(data);
        let array = array.as_ref();
        return downcast_dictionary_array!(array => compact_dictionary(array), _ => unreachable!("dictionary array"));
    }
    if !contains_dictionary(&data) {
        return strings::compact_views(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(compact)
        .collect::<Result<Vec<_>, _>>()?;
    let data = data
        .into_builder()
        .child_data(children)
        .build()
        .map_err(failure::corrupt)?;
    strings::compact_views(data)
}

fn compact_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
) -> Result<ArrayData, EngineError> {
    use arrow_array::builder::FixedSizeBinaryDictionaryBuilder;
    use arrow_array::types::{BinaryType, LargeBinaryType, LargeUtf8Type, Utf8Type};
    let target = array.data_type();
    let values = array.values().data_type();
    let plain_type = match values {
        DataType::Utf8View => &DataType::Utf8,
        DataType::BinaryView => &DataType::Binary,
        other => other,
    };
    // Decode selected keys before changing representation. Casting a view
    // dictionary directly to UTF-8 first converts its entire value table.
    let decoded = arrow_cast::cast(array, values).map_err(failure::corrupt)?;
    let decoded = if plain_type == values {
        decoded
    } else {
        arrow_cast::cast(decoded.as_ref(), plain_type).map_err(failure::corrupt)?
    };
    let packed: ArrayRef = match plain_type {
        DataType::Utf8 => pack_bytes::<K, Utf8Type>(decoded.as_string::<i32>())?,
        DataType::LargeUtf8 => pack_bytes::<K, LargeUtf8Type>(decoded.as_string::<i64>())?,
        DataType::Binary => pack_bytes::<K, BinaryType>(decoded.as_binary::<i32>())?,
        DataType::LargeBinary => pack_bytes::<K, LargeBinaryType>(decoded.as_binary::<i64>())?,
        DataType::FixedSizeBinary(width) => {
            let mut builder = FixedSizeBinaryDictionaryBuilder::<K>::with_capacity(
                decoded.len(),
                decoded.len() - decoded.null_count(),
                *width,
            );
            for value in decoded.as_fixed_size_binary().iter() {
                if let Some(value) = value {
                    builder.append(value).map_err(failure::corrupt)?;
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        _ => arrow_cast::cast(decoded.as_ref(), target).map_err(failure::corrupt)?,
    };
    let packed = if packed.data_type() == target {
        packed
    } else {
        arrow_cast::cast(packed.as_ref(), target).map_err(failure::corrupt)?
    };
    // Native dictionary builders reserve for the selected row count. Repeated
    // keys can leave spare value capacity; copy only their live buffers.
    let data = strings::compact_views(packed.to_data())?;
    let payload = data.get_slice_memory_size().map_err(failure::corrupt)?;
    if data.get_buffer_memory_size() <= payload.saturating_mul(2).saturating_add(HEADER_ALLOWANCE) {
        Ok(data)
    } else {
        storage::copy_data(data, |_| Ok(())).map_err(failure::corrupt)
    }
}

fn pack_bytes<K: ArrowDictionaryKeyType, T: ByteArrayType>(
    array: &GenericByteArray<T>,
) -> Result<ArrayRef, EngineError> {
    use arrow_array::builder::GenericByteDictionaryBuilder;
    let offsets = array.value_offsets();
    let bytes = offsets[array.len()].as_usize() - offsets[0].as_usize();
    let mut builder = GenericByteDictionaryBuilder::<K, T>::with_capacity(
        array.len(),
        array.len() - array.null_count(),
        bytes,
    );
    for value in array.iter() {
        if let Some(value) = value {
            builder.append(value).map_err(failure::corrupt)?;
        } else {
            builder.append_null();
        }
    }
    Ok(Arc::new(builder.finish()))
}
