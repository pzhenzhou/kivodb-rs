//! Bounded backend-neutral metadata I/O. Callers own publication protocols.
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use super::{
    Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, WriteCondition,
};

/// Evidence from one bounded metadata read.
#[derive(Debug)]
pub enum BoundedRead {
    /// Complete object within the caller's limit.
    Object(Object),
    /// The store reported a length greater than the limit before body transfer.
    ExceedsLimit,
}

impl BoundedRead {
    pub(crate) fn into_object(self) -> Result<Object, ObjectError> {
        match self {
            Self::Object(object) => Ok(object),
            Self::ExceedsLimit => Err(ObjectError::ResourceExhausted),
        }
    }
}

pub trait MetadataObjects: Send + Sync + 'static {
    /// True when read_range enforces the requested immutable version and byte range.
    fn supports_pinned_range(&self) -> bool {
        false
    }

    /// Create a client for another executor, preserving the shared limits and
    /// Close domain. Adapters with connection pools must return a fresh pool.
    /// Adapters without a transport can share their existing instance.
    fn sibling(self: &Arc<Self>) -> Result<Arc<Self>, ObjectError> {
        Ok(self.clone())
    }

    fn read(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> impl Future<Output = Result<Object, ObjectError>> + Send;

    /// Preserve proven length mismatches separately from allocation failures.
    /// Stores without length evidence must propagate the original error.
    fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> impl Future<Output = Result<BoundedRead, ObjectError>> + Send {
        async move { self.read(target, limit).await.map(BoundedRead::Object) }
    }

    /// Read one nonempty half-open range of a pinned object version.
    /// One attempt, no hidden retry. Unsupported adapters fail explicitly.
    fn read_range(
        &self,
        _pin: &ObjectIdentity,
        _start: u64,
        _end: u64,
        _limit: usize,
    ) -> impl Future<Output = Result<Bytes, ObjectError>> + Send {
        async { Err(ObjectError::Unsupported("Range read".into())) }
    }

    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    fn close(&self) -> impl Future<Output = ()> + Send;
}
