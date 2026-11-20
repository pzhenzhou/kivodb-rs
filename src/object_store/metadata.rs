//! Bounded backend-neutral metadata I/O. Callers own publication protocols.
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use super::{
    Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, S3Store,
    WriteCondition,
};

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
impl MetadataObjects for S3Store {
    fn supports_pinned_range(&self) -> bool {
        true
    }

    fn sibling(self: &Arc<Self>) -> Result<Arc<Self>, ObjectError> {
        S3Store::sibling(self).map(Arc::new)
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read(target, limit).await
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        self.read_range(pin, start, end, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.close().await
    }
}
