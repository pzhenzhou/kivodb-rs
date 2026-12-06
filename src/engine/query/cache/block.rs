//! Owned Arrow block data and its backing leases.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, make_array};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use tokio::sync::OwnedSemaphorePermit;

use crate::common::schema::FieldId;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::memory::pins::BufferPins;
use crate::storage;

#[derive(Clone, Eq, PartialEq, Hash)]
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
        // Both the FIFO and hash table retain a key. Include their buckets,
        // owned strings, object identity and conversion descriptors.
        let names = self.nested.capacity() * size_of::<FieldId>()
            + self.path.capacity() * size_of::<String>()
            + self.path.iter().map(String::capacity).sum::<usize>();
        2 * (size_of::<ColumnKey>() + names + 64) + self.target.size() + size_of::<PhysicalColumn>()
    }
}
struct Part {
    start: usize,
    array: ArrayRef,
    pins: HashMap<usize, BufferPins>,
}

#[derive(Default)]
pub(in crate::query) struct PhysicalColumn {
    _residency: Option<OwnedSemaphorePermit>,
    parts: Vec<Part>,
    rows: usize,
    bytes: usize,
}

impl PhysicalColumn {
    pub(in crate::query) fn for_key(key: &ColumnKey) -> Self {
        Self {
            bytes: key.resident_bytes(),
            ..Self::default()
        }
    }

    /// Own each backing separately. Vortex can return a small view of an
    /// external allocation whose capacity Arrow cannot report.
    pub(in crate::query) fn append(
        &mut self,
        array: &ArrayRef,
        limit: usize,
        claim: impl FnOnce(usize) -> Option<OwnedSemaphorePermit>,
        staging: &MemoryReservation,
    ) -> Result<bool, EngineError> {
        if self.rows.saturating_add(array.len()) > super::BLOCK_ROWS {
            return Ok(false);
        }
        let mut pins = HashMap::new();
        let data = array.to_data();
        // Include child buffers in the reservation before copying composite data.
        // Arrow copies in 64-byte allocation units. Reject before allocating.
        fn copy_bound(data: &arrow_data::ArrayData) -> usize {
            let local = data
                .buffers()
                .iter()
                .chain(data.nulls().map(|n| n.inner().inner()))
                .fold(0usize, |sum, buffer| {
                    sum.saturating_add(buffer.len().next_multiple_of(64))
                        .saturating_add(size_of::<BufferPins>() + 64)
                });
            data.child_data()
                .iter()
                .fold(local, |sum, child| sum.saturating_add(copy_bound(child)))
        }
        let copy_bytes = copy_bound(&data);
        let metadata = 2 * size_of::<Part>()
            + array
                .get_array_memory_size()
                .saturating_sub(array.get_buffer_memory_size());
        let charge = copy_bytes.saturating_add(metadata);
        if self.bytes.saturating_add(charge) > limit {
            return Ok(false);
        }
        staging
            .try_grow(charge)
            .map_err(crate::query::error::from_datafusion)?;
        let Some(mut resident) = claim(charge) else {
            return Err(EngineError::ResourceExhausted {
                resource: "decoded residency",
            });
        };
        let mut retained = metadata;
        let initial = resident.num_permits();
        let data = storage::copy_data(data, |buffer| {
            let bytes = buffer.capacity();
            let permit = resident.split(bytes).ok_or_else(|| {
                arrow_schema::ArrowError::MemoryError(
                    "decoded allocation exceeded reservation".into(),
                )
            })?;
            retained += bytes + size_of::<BufferPins>() + 64;
            pins.insert(buffer.as_ptr() as usize, BufferPins::new(permit));
            Ok(())
        })
        .map_err(failure::corrupt)?;
        if retained > charge {
            return Err(failure::corrupt("Arrow copy exceeded reserved capacity"));
        }
        drop(resident.split(initial - retained));
        if let Some(permit) = &mut self._residency {
            permit.merge(resident);
        } else {
            self._residency = Some(resident);
        }
        staging.shrink(charge);
        self.bytes += retained;
        self.parts.push(Part {
            start: self.rows,
            array: make_array(data),
            pins,
        });
        self.rows += array.len();
        Ok(true)
    }

    pub(super) fn hold_key(&mut self, header: OwnedSemaphorePermit) {
        if let Some(permit) = &mut self._residency {
            permit.merge(header);
        } else {
            self._residency = Some(header);
        }
    }

    pub(in crate::query) fn weight(&self) -> usize {
        self.bytes
    }

    pub(in crate::query) fn rows(&self) -> usize {
        self.rows
    }

    pub(in crate::query) fn pin_part(
        &self,
        index: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<ArrayRef> {
        let part = &self.parts[index];
        storage::pin_data(part.array.to_data(), &mut |buffer| {
            part.pins
                .get(&(buffer.as_ptr() as usize))
                .ok_or_else(|| {
                    arrow_schema::ArrowError::MemoryError("missing decoded buffer lease".into())
                })?
                .acquire(pool)
        })
        .ok()
        .map(make_array)
    }

    pub(in crate::query) fn locate(&self, pos: usize) -> (usize, usize, usize) {
        let index = self.parts.partition_point(|part| part.start <= pos) - 1;
        let part = &self.parts[index];
        (index, pos - part.start, part.start + part.array.len())
    }
}
