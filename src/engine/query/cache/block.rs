//! Owned Arrow block data and its backing leases.
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, make_array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};

use crate::common::schema::FieldId;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::memory::pins::{BackingStats, BufferPins, LogicalPin};
use crate::query::{error, memory};
use crate::storage;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(in crate::query) struct SparseKey {
    pub digest: [u8; 32],
    pub length: u64,
    pub span: std::ops::Range<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(in crate::query) struct ColumnKey {
    pub sparse: Option<Box<SparseKey>>,
    pub digest: [u8; 32],
    pub length: u64,
    pub schema: [u8; 32],
    pub block: u64,
    pub field: FieldId,
    pub path: Vec<String>,
    pub nested: Vec<FieldId>,
    pub target: DataType,
}

impl ColumnKey {
    pub(in crate::query) fn resident_bytes(&self) -> usize {
        // The unified store owns one key allocation, shared with phase flights.
        let names = self.nested.capacity() * size_of::<FieldId>()
            + self.path.capacity() * size_of::<String>()
            + self.path.iter().map(String::capacity).sum::<usize>();
        let patch = self.sparse.as_deref().map_or(0, size_of_val);
        // Arrow's size includes the DataType already stored inline in the key.
        let target = self.target.size() - size_of::<DataType>();
        size_of::<ColumnKey>() + patch + names + target
    }
}
struct Part {
    start: usize,
    array: ArrayRef,
}

enum Ownership {
    Producer {
        pool: Arc<dyn MemoryPool>,
        reservation: MemoryReservation,
    },
    Published(BufferPins),
}

pub(in crate::query) struct PhysicalColumn {
    parts: Vec<Part>,
    rows: usize,
    bytes: usize,
    detached_bytes: usize,
    non_inline_bytes: usize,
    arena_bytes: usize,
    #[cfg(test)]
    header_visits: std::sync::atomic::AtomicUsize,
    owner: Ownership,
}

impl PhysicalColumn {
    pub(in crate::query) fn new(pool: &Arc<dyn MemoryPool>, staging: &MemoryReservation) -> Self {
        Self {
            parts: Vec::new(),
            rows: 0,
            bytes: 0,
            detached_bytes: 0,
            non_inline_bytes: 0,
            arena_bytes: 0,
            #[cfg(test)]
            header_visits: std::sync::atomic::AtomicUsize::new(0),
            owner: Ownership::Producer {
                pool: pool.clone(),
                reservation: staging.new_empty(),
            },
        }
    }

    /// Copy the parts into known capacities. One producer reservation covers
    /// all parts, including the upper bound for the copy in progress.
    pub(in crate::query) fn append(
        &mut self,
        array: &ArrayRef,
        limit: usize,
    ) -> Result<bool, EngineError> {
        if self.rows.saturating_add(array.len()) > super::BLOCK_ROWS {
            return Ok(false);
        }
        fn copy_bound(data: &ArrayData) -> usize {
            let local = data
                .buffers()
                .iter()
                .chain(data.nulls().map(|n| n.inner().inner()))
                .fold(0usize, |sum, buffer| {
                    sum.saturating_add(buffer.len().next_multiple_of(64))
                });
            data.child_data()
                .iter()
                .fold(local, |sum, child| sum.saturating_add(copy_bound(child)))
        }
        let data = array.to_data();
        // The column header includes the inline BufferPins and its shared backing.
        let header = if self.parts.is_empty() {
            size_of::<Self>() + 64
        } else {
            0
        };
        let metadata = header
            + 2 * size_of::<Part>()
            + array
                .get_array_memory_size()
                .saturating_sub(array.get_buffer_memory_size());
        let bound = copy_bound(&data).saturating_add(metadata);
        if self.bytes.saturating_add(bound) > limit {
            return Ok(false);
        }
        let Ownership::Producer { reservation, .. } = &self.owner else {
            return Err(failure::corrupt("cannot append to a published column"));
        };
        reservation
            .try_grow(bound)
            .map_err(error::from_datafusion)?;
        let mut retained = metadata;
        let copied = storage::copy_data(data, |buffer| {
            retained += buffer.capacity();
            Ok(())
        });
        let data = match copied {
            Ok(data) if retained <= bound => data,
            Ok(_) => {
                reservation.shrink(bound);
                return Err(failure::corrupt("Arrow copy exceeded reserved capacity"));
            }
            Err(error) => {
                reservation.shrink(bound);
                return Err(failure::corrupt(error));
            }
        };
        let payload = match data.data_type() {
            DataType::Utf8View => {
                arrow_array::StringViewArray::from(data.clone()).total_buffer_bytes_used()
            }
            DataType::BinaryView => {
                arrow_array::BinaryViewArray::from(data.clone()).total_buffer_bytes_used()
            }
            _ => 0,
        };
        let simple = matches!(
            data.data_type(),
            DataType::Boolean | DataType::Utf8View | DataType::BinaryView
        ) || data.data_type().primitive_width().is_some();
        if simple {
            self.detached_bytes += data
                .get_slice_memory_size()
                .map_err(failure::corrupt)?
                .saturating_add(payload);
        }
        self.non_inline_bytes += payload;
        if matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView) {
            self.arena_bytes += data
                .buffers()
                .iter()
                .skip(1)
                .map(|b| b.capacity())
                .sum::<usize>();
        }
        reservation.shrink(bound - retained);
        self.bytes += retained;
        self.parts.push(Part {
            start: self.rows,
            array: make_array(data),
        });
        self.rows += array.len();
        Ok(true)
    }

    pub(super) fn published(
        mut self,
        stats: Arc<BackingStats>,
    ) -> Result<BorrowedColumn, EngineError> {
        let Ownership::Producer { pool, reservation } = &self.owner else {
            return Err(failure::corrupt("column already published"));
        };
        let pins = BufferPins::decoded(self.bytes, stats);
        reservation.free();
        let pin = pins
            .acquire(pool)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        let provenance = memory::provenance(pool);
        self.owner = Ownership::Published(pins);
        Ok(BorrowedColumn {
            provenance,
            column: Arc::new(self),
            pin,
        })
    }

    pub(in crate::query) fn borrow(
        self: &Arc<Self>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<BorrowedColumn, EngineError> {
        let Ownership::Published(pins) = &self.owner else {
            return Err(failure::corrupt("cannot borrow an unpublished column"));
        };
        let pin = pins
            .acquire(pool)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        Ok(BorrowedColumn {
            provenance: memory::provenance(pool),
            column: self.clone(),
            pin,
        })
    }

    /// The lease covers all parts. A full hit uses fill-time sizes only; partial
    /// view hits inspect selected headers, never string payload pointers.
    pub(in crate::query) fn can_retain(
        &self,
        part: usize,
        offset: usize,
        selected: &arrow_buffer::BooleanBuffer,
        count: usize,
    ) -> bool {
        if count.saturating_mul(2) < self.rows || count == 0 {
            return false;
        }
        let array = &self.parts[part].array;
        let is_view = matches!(array.data_type(), DataType::Utf8View | DataType::BinaryView);
        let fixed = match array.data_type() {
            DataType::Utf8View | DataType::BinaryView => Some(16),
            DataType::Boolean => Some(1),
            other => other.primitive_width(),
        };
        let Some(width) = fixed else {
            return false;
        };
        let (detached, payload) = if count == self.rows {
            (self.detached_bytes, self.non_inline_bytes)
        } else {
            let payload = if is_view && self.arena_bytes > 0 {
                let views = if let Some(view) = array
                    .as_any()
                    .downcast_ref::<arrow_array::StringViewArray>()
                {
                    view.views()
                } else {
                    array
                        .as_any()
                        .downcast_ref::<arrow_array::BinaryViewArray>()
                        .expect("byte view")
                        .views()
                };
                selected.set_indices().fold(0usize, |sum, row| {
                    #[cfg(test)]
                    self.header_visits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let length = views[offset + row] as u32 as usize;
                    sum.saturating_add(if array.is_valid(offset + row) && length > 12 {
                        length
                    } else {
                        0
                    })
                })
            } else {
                0
            };
            let values = if array.data_type() == &DataType::Boolean {
                count.div_ceil(8)
            } else {
                count.saturating_mul(width)
            };
            (values.saturating_add(payload), payload)
        };
        self.bytes <= detached.saturating_mul(2).saturating_add(4096)
            && (!is_view || self.arena_bytes <= payload.saturating_mul(2))
    }

    pub(in crate::query) fn weight(&self) -> usize {
        self.bytes
    }

    pub(in crate::query) fn rows(&self) -> usize {
        self.rows
    }

    pub(in crate::query) fn locate(&self, pos: usize) -> (usize, usize, usize) {
        let index = self.parts.partition_point(|part| part.start <= pos) - 1;
        let part = &self.parts[index];
        (index, pos - part.start, part.start + part.array.len())
    }
}

/// One shared lease covers all parts. Only escaping arrays need buffer owners.
#[derive(Clone)]
#[must_use]
pub(in crate::query) struct BorrowedColumn {
    provenance: Option<Arc<storage::Provenance>>,
    pub(super) column: Arc<PhysicalColumn>,
    pin: LogicalPin,
}

impl BorrowedColumn {
    pub(in crate::query) fn part(&self, index: usize) -> &ArrayRef {
        &self.column.parts[index].array
    }

    pub(in crate::query) fn pin_part(&self, index: usize) -> Result<ArrayRef, EngineError> {
        if let Some(provenance) = &self.provenance {
            provenance
                .pin(
                    self.part(index).to_data(),
                    self.pin.clone(),
                    storage::LeaseKey::of(&self.pin.0),
                    self.weight(),
                    |_| true,
                )
                .map(make_array)
                .map_err(error::from_datafusion)
        } else {
            storage::pin_data(self.part(index).to_data(), &mut |_| Ok(self.pin.clone()))
                .map(make_array)
                .map_err(failure::corrupt)
        }
    }

    pub(in crate::query) fn reborrow(
        &self,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, EngineError> {
        self.column.borrow(pool)
    }
}

impl Deref for BorrowedColumn {
    type Target = PhysicalColumn;

    fn deref(&self) -> &PhysicalColumn {
        &self.column
    }
}

impl fmt::Debug for PhysicalColumn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PhysicalColumn")
            .field("rows", &self.rows)
            .field("bytes", &self.bytes)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, StructArray};
    use arrow_schema::Field;
    use datafusion::execution::memory_pool::MemoryConsumer;

    use super::*;
    use crate::query::tests;

    #[test]
    fn composite_parts_share_one_lease_until_the_last_child_drops() {
        let registration = tests::registration();
        let pool = registration.memory();
        let stats = Arc::new(BackingStats::default());
        let copy = MemoryConsumer::new("column test").register(pool);
        let mut column = PhysicalColumn::new(pool, &copy);
        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let array: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("child", DataType::Int32, true)),
            values,
        )]));
        for _ in 0..2 {
            assert!(column.append(&array, usize::MAX).unwrap());
        }
        let weight = column.weight();
        assert_eq!(pool.reserved(), weight);
        assert_eq!(stats.live(), 0, "unpublished parts belong to the producer");
        let borrowed = column.published(stats.clone()).unwrap();
        let part = borrowed.pin_part(0).unwrap();
        let child = part
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .slice(0, 1);
        drop(part);
        drop(borrowed);
        assert_eq!(stats.retained(), weight);
        let metadata = memory::provenance(pool).unwrap().metadata_bytes();
        assert_eq!(pool.reserved(), weight + metadata);
        drop(child);
        assert_eq!(stats.live(), 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn m9_full_column_retention_uses_fill_sizes_without_header_visits() {
        use std::sync::atomic::Ordering;

        use arrow_array::StringViewArray;
        use arrow_buffer::BooleanBuffer;
        let registration = tests::registration();
        let charge = MemoryConsumer::new("retention sizes").register(registration.memory());
        let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..8192).map(|row| format!("device-{row:032}")),
        ));
        let mut column = PhysicalColumn::new(registration.memory(), &charge);
        assert!(column.append(&values, usize::MAX).unwrap());
        assert!(column.can_retain(0, 0, &BooleanBuffer::new_set(8192), 8192));
        assert_eq!(column.header_visits.load(Ordering::Relaxed), 0);
        let dense = BooleanBuffer::from_iter((0..8192).map(|row| row % 20 != 1));
        assert!(column.can_retain(0, 0, &dense, dense.count_set_bits()));
        assert_eq!(
            column.header_visits.load(Ordering::Relaxed),
            dense.count_set_bits()
        );
        column.header_visits.store(0, Ordering::Relaxed);
        assert!(!column.can_retain(0, 0, &BooleanBuffer::new_set(16), 16));
        assert_eq!(column.header_visits.load(Ordering::Relaxed), 0);
        drop(column);
        let huge = StringViewArray::from_iter_values(
            std::iter::once("x".repeat(256 << 10)).chain((0..8192).map(|_| "inline".to_owned())),
        );
        let mut bloated = PhysicalColumn::new(registration.memory(), &charge);
        assert!(
            bloated
                .append(&(Arc::new(huge.slice(1, 8192)) as ArrayRef), usize::MAX)
                .unwrap()
        );
        assert!(!bloated.can_retain(0, 0, &BooleanBuffer::new_set(8192), 8192));
        assert_eq!(bloated.header_visits.load(Ordering::Relaxed), 0);
        drop(bloated);
        // A part-local density check would incorrectly accept this tiny window.
        let mut multipart = PhysicalColumn::new(registration.memory(), &charge);
        assert!(multipart.append(&values.slice(0, 32), usize::MAX).unwrap());
        assert!(
            multipart
                .append(&values.slice(32, 8160), usize::MAX)
                .unwrap()
        );
        assert!(!multipart.can_retain(0, 0, &BooleanBuffer::new_set(16), 16));
        assert_eq!(multipart.header_visits.load(Ordering::Relaxed), 0);
    }
}
