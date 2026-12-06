//! The cache index and its borrowers share the charge for decoded metadata.
use std::ops::Deref;
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;

#[derive(Default)]
pub(crate) struct Metadata<T> {
    value: T,
    permit: Option<crate::query::memory::pins::BufferPins>,
}

impl<T> From<T> for Metadata<T> {
    fn from(value: T) -> Self {
        Self {
            value,
            permit: None,
        }
    }
}

impl<T> Metadata<T> {
    pub(super) fn new(value: T, permit: Option<OwnedSemaphorePermit>) -> Arc<Self> {
        Arc::new(Self {
            value,
            permit: permit.map(crate::query::memory::pins::BufferPins::new),
        })
    }

    pub(in crate::query) fn pin(
        &self,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        decoded_scratch: Option<&datafusion::execution::memory_pool::MemoryReservation>,
    ) -> Result<Option<crate::query::memory::pins::LogicalPin>, crate::domain::error::EngineError>
    {
        self.permit
            .as_ref()
            .map(|p| {
                // The cache already owns these bytes. Transfer the query's
                // decode reservation to a logical pin without counting it twice.
                if let Some(scratch) = decoded_scratch {
                    scratch.free();
                }
                p.acquire(pool)
            })
            .transpose()
            .map_err(|_| crate::domain::error::EngineError::ResourceExhausted {
                resource: "query memory",
            })
    }

    pub(super) fn resident(&self) -> bool {
        self.permit.is_some()
    }
}

impl<T> Deref for Metadata<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Metadata<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.value.fmt(f)
    }
}
