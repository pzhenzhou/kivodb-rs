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
use crate::query::error;
use crate::query::memory::pins::{BackingStats, BufferPins, LogicalPin};
use crate::storage;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(in crate::query) struct ColumnKey {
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
        size_of::<ColumnKey>() + names + self.target.size()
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
    owner: Ownership,
}

impl PhysicalColumn {
    pub(in crate::query) fn new(pool: &Arc<dyn MemoryPool>, staging: &MemoryReservation) -> Self {
        Self {
            parts: Vec::new(),
            rows: 0,
            bytes: 0,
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
        let pins = BufferPins::new(self.bytes, stats);
        reservation.free();
        let pin = pins
            .acquire(pool)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        self.owner = Ownership::Published(pins);
        Ok(BorrowedColumn {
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
            column: self.clone(),
            pin,
        })
    }

    pub(in crate::query) fn weight(&self) -> usize {
        self.bytes
    }

    #[cfg(test)]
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
    pub(super) column: Arc<PhysicalColumn>,
    pin: LogicalPin,
}

impl BorrowedColumn {
    pub(in crate::query) fn part(&self, index: usize) -> &ArrayRef {
        &self.column.parts[index].array
    }

    pub(in crate::query) fn pin_part(&self, index: usize) -> Result<ArrayRef, EngineError> {
        storage::pin_data(self.part(index).to_data(), &mut |_| Ok(self.pin.clone()))
            .map(make_array)
            .map_err(failure::corrupt)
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
        assert_eq!(pool.reserved(), weight);
        drop(child);
        assert_eq!(stats.live(), 0);
        assert_eq!(pool.reserved(), 0);
    }
}
