//! Authenticated bytes and leases for deliveries that can outlive cache residency.
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use vortex::buffer::{Alignment, ByteBuffer};

use crate::domain::error::EngineError;
use crate::query::error;
use crate::query::memory::pins::{BackingStats, BufferPins, LogicalPin, RetentionPin};

#[derive(Debug)]
struct Allocation {
    bytes: ByteBuffer,
    pins: BufferPins,
}

impl Allocation {
    fn copy(bytes: &[u8], alignment: Alignment, stats: Arc<BackingStats>) -> Arc<Self> {
        Arc::new(Self {
            bytes: ByteBuffer::copy_from_aligned(bytes, alignment),
            pins: BufferPins::new(VerifiedBytes::weight_for(bytes.len()), stats),
        })
    }

    fn borrow(self: &Arc<Self>, pool: &Arc<dyn MemoryPool>) -> Result<ByteBuffer, EngineError> {
        let pin = self.pins.acquire(pool).map_err(|_| exhausted())?;
        let owner = BorrowedBytes {
            allocation: self.clone(),
            _pin: pin,
        };
        Ok(ByteBuffer::from_bytes_aligned(
            bytes::Bytes::from_owner(owner),
            self.bytes.alignment(),
        ))
    }
}

/// A verified value and the decoder output share the prepared, pinned backing.
pub(super) struct VerifiedRead<T> {
    pub(super) delivery: SharedBytes,
    pub(super) value: T,
}

/// Only a boundary verifier may construct this value. Disk decoding never does.
#[derive(Debug)]
pub(in crate::query) struct VerifiedBytes {
    allocation: Arc<Allocation>,
}

impl VerifiedBytes {
    /// Reserve and pin the independent backing before running boundary checks.
    /// Publish its proof only after the decoder succeeds.
    pub(super) fn decode<T>(
        bytes: &ByteBuffer,
        alignment: Alignment,
        pool: &Arc<dyn MemoryPool>,
        stats: Arc<BackingStats>,
        decode: impl FnOnce(&ByteBuffer) -> Result<T, EngineError>,
    ) -> Result<VerifiedRead<T>, EngineError> {
        let scratch = MemoryConsumer::new("cache byte copy").register(pool);
        scratch
            .try_grow(Self::weight_for(bytes.len()))
            .map_err(error::from_datafusion)?;
        let allocation = Allocation::copy(bytes.as_slice(), alignment, stats);
        let pinned = allocation.borrow(pool)?;
        drop(scratch);
        let value = decode(&pinned)?;
        let verified = Arc::new(Self { allocation });
        let delivery = verified.shared(pool)?;
        Ok(VerifiedRead { delivery, value })
    }

    pub(super) fn copy_verified(
        bytes: &[u8],
        alignment: Alignment,
        stats: Arc<BackingStats>,
    ) -> Arc<Self> {
        Arc::new(Self {
            allocation: Allocation::copy(bytes, alignment, stats),
        })
    }

    pub(super) fn weight_for(length: usize) -> usize {
        length
            .next_multiple_of(64)
            .saturating_add(size_of::<Self>() + size_of::<Allocation>() + 64)
    }

    pub(super) fn bytes(&self) -> &ByteBuffer {
        &self.allocation.bytes
    }

    pub(super) fn shared(
        self: &Arc<Self>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<SharedBytes, EngineError> {
        let lease = self.allocation.pins.retain(pool).map_err(|_| exhausted())?;
        Ok(SharedBytes {
            value: self.clone(),
            _lease: lease,
        })
    }

    pub(super) fn borrow(&self, pool: &Arc<dyn MemoryPool>) -> Result<ByteBuffer, EngineError> {
        self.allocation.borrow(pool)
    }
}

/// A flight publishes the global lease before any waiter can receive the bytes.
#[must_use]
#[derive(Clone)]
pub(super) struct SharedBytes {
    pub(super) value: Arc<VerifiedBytes>,
    _lease: RetentionPin,
}

struct BorrowedBytes {
    allocation: Arc<Allocation>,
    _pin: LogicalPin,
}

impl AsRef<[u8]> for BorrowedBytes {
    fn as_ref(&self) -> &[u8] {
        self.allocation.bytes.as_slice()
    }
}

fn exhausted() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "query memory",
    }
}
