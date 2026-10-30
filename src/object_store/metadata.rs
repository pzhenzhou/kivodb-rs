//! Bounded backend-neutral metadata I/O. Callers own publication protocols.
use std::future::Future;

use super::{
    Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, S3Store,
    WriteCondition,
};

pub trait MetadataObjects: Send + Sync + 'static {
    fn read(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> impl Future<Output = Result<Object, ObjectError>> + Send;
    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    fn close(&self) -> impl Future<Output = ()> + Send;
}
impl MetadataObjects for S3Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read(target, limit).await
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
