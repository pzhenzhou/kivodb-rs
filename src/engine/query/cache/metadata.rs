//! Decoded metadata shares a backing; each borrower carries its resource owner.
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};

use crate::domain::error::EngineError;
use crate::query::memory::pins::{BackingStats, BufferPins, LogicalPin};
use crate::resources::Retained;

struct Backing<T> {
    value: T,
    pins: Option<BufferPins>,
}

pub(crate) struct Metadata<T> {
    backing: Arc<Backing<T>>,
    _borrower: Option<Retained>,
}

impl<T: Default> Default for Metadata<T> {
    fn default() -> Self {
        T::default().into()
    }
}

impl<T> From<T> for Metadata<T> {
    fn from(value: T) -> Self {
        Self {
            backing: Arc::new(Backing { value, pins: None }),
            _borrower: None,
        }
    }
}

impl<T> Metadata<T> {
    pub(super) fn new(value: T, bytes: usize, stats: Arc<BackingStats>) -> Arc<Self> {
        Arc::new(Self {
            backing: Arc::new(Backing {
                value,
                pins: Some(BufferPins::new(
                    bytes.saturating_add(
                        size_of::<Backing<T>>() - size_of::<T>() + size_of::<Self>() + 64,
                    ),
                    stats,
                )),
            }),
            _borrower: None,
        })
    }

    pub(in crate::query) fn weight(&self) -> usize {
        self.backing.pins.as_ref().map_or(0, BufferPins::weight)
    }

    pub(super) fn borrow(&self, pool: &Arc<dyn MemoryPool>) -> Result<Arc<Self>, EngineError> {
        let pin = self.pin(pool, None)?;
        Ok(Arc::new(Self {
            backing: self.backing.clone(),
            _borrower: pin.map(Retained::new),
        }))
    }

    /// Background readers supply their already-reserved service-class work lease.
    pub(super) fn retain(&self, lease: Retained) -> Arc<Self> {
        Arc::new(Self {
            backing: self.backing.clone(),
            _borrower: Some(lease),
        })
    }

    pub(in crate::query) fn pin(
        &self,
        pool: &Arc<dyn MemoryPool>,
        decoded_scratch: Option<&MemoryReservation>,
    ) -> Result<Option<LogicalPin>, EngineError> {
        let pin = self
            .backing
            .pins
            .as_ref()
            .map(|pins| pins.acquire(pool))
            .transpose()
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        // Acquire the replacement owner before releasing decode scratch.
        if pin.is_some()
            && let Some(scratch) = decoded_scratch
        {
            scratch.free();
        }
        Ok(pin)
    }
}

impl<T> Deref for Metadata<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.backing.value
    }
}

impl<T: fmt::Debug> fmt::Debug for Metadata<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.backing.value.fmt(formatter)
    }
}
