//! Bounded control object transport.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::domain::error::EngineError;
use crate::object_store::control::{self, ControlBounds, ControlError};
use crate::object_store::{
    BoundedRead, MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey,
    ReadTarget, WriteCondition,
};

type IoFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, ObjectError>> + Send + 'a>>;

/// Erased checkpoint consumer boundary. Composition supplies the concrete store.
pub(in crate::write) trait Objects: Send + Sync {
    fn read_bounded(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, BoundedRead>;
    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity>;
}

impl<O: MetadataObjects> Objects for O {
    fn read_bounded(&self, target: ReadTarget, limit: usize) -> IoFuture<'_, BoundedRead> {
        Box::pin(MetadataObjects::read_bounded(self, target, limit))
    }

    fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> IoFuture<'_, ObjectIdentity> {
        Box::pin(MetadataObjects::put(self, key, bytes, condition))
    }
}

/// Control-object bounds of checkpoint publication. Composition derives them
/// once from configuration; publication code never reads Catalog limits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RemoteBounds {
    pub control: ControlBounds,
    pub operation_timeout: Duration,
}

impl RemoteBounds {
    /// Deadline of one remote operation that starts now.
    pub fn deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.operation_timeout
    }

    /// The same bounds with one request per resolution round. The caller owns
    /// the retry loop and its shared allowance.
    pub fn single_attempt(&self) -> ControlBounds {
        ControlBounds {
            attempts: 1,
            ..self.control
        }
    }
}

pub(in crate::write) struct Remote {
    objects: Arc<dyn Objects>,
    pub(super) bounds: RemoteBounds,
}

impl Remote {
    pub(in crate::write) fn new<O: MetadataObjects>(objects: Arc<O>, bounds: RemoteBounds) -> Self {
        Self { objects, bounds }
    }

    pub(in crate::write) async fn put_immutable(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        deadline: tokio::time::Instant,
    ) -> Result<ObjectIdentity, ControlError> {
        let bounds = self.bounds.single_attempt();
        control::immutable(self, key, bytes, &bounds, deadline).await
    }

    pub(in crate::write) async fn put_conditional(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
        deadline: tokio::time::Instant,
    ) -> Result<ObjectIdentity, ObjectError> {
        let bounds = self.bounds.single_attempt();
        control::put(self, key, bytes, condition, &bounds, deadline).await
    }

    pub(in crate::write) async fn read_latest(
        &self,
        key: ObjectKey,
        limit: usize,
        deadline: tokio::time::Instant,
    ) -> Result<Object, ObjectError> {
        let bounds = self.bounds.single_attempt();
        control::read(self, ReadTarget::Latest(key), limit, &bounds, deadline).await
    }
}

impl MetadataObjects for Remote {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.objects
            .read_bounded(target, limit)
            .await?
            .into_object()
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        self.objects.read_bounded(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.objects.put(key, bytes, condition).await
    }

    async fn close(&self) {} // Composition closes the shared adapter after all owners drain.
}

/// Map a control-object outcome of checkpoint publication to `EngineError`.
pub(in crate::write) fn remote_error(e: ControlError) -> EngineError {
    match e {
        ControlError::Object(e) => EngineError::Object(e),
        ControlError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "checkpoint remote metadata",
        },
        ControlError::InvalidInput(reason) => EngineError::InvalidInput { reason },
        ControlError::Corruption(reason) => EngineError::Corruption { reason },
        ControlError::Conflict(reason) => EngineError::Conflict { reason },
        ControlError::OutcomeUnknown { key } => {
            EngineError::Object(ObjectError::OutcomeUnknown(key))
        }
    }
}
