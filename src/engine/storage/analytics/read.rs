//! Consumer-owned positioned input boundary and pinned object adapter.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::{ByteRange, ObjectRef, references};
use crate::domain::error::EngineError;
use crate::object_store::{MetadataObjects, ObjectError};
use crate::resources::Retained;

/// Cancellation stops new work. It does not revoke accepted I/O ownership.
#[derive(Clone, Default)]
pub struct ReadCancellation(Arc<AtomicBool>);
impl ReadCancellation {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error(transparent)]
    Object(#[from] ObjectError),
    #[error("read cancelled")]
    Cancelled,
    #[error("read deadline expired")]
    Deadline,
}

/// Per-call bounds, not a replacement for the service's resource reservation.
#[derive(Clone)]
pub struct ReadRequest {
    pub object: Arc<ObjectRef>,
    pub range: ByteRange,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub deadline: Instant,
    pub cancellation: ReadCancellation,
}
impl ReadRequest {
    pub fn validate(&self) -> Result<(), ReadError> {
        if self.cancellation.is_cancelled() {
            return Err(ReadError::Cancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(ReadError::Deadline);
        }
        if self.range.end() > self.object.length() {
            return Err(ObjectError::InvalidInput("range exceeds pinned object".into()).into());
        }
        if self.range.length() > self.input_bytes || self.range.length() > self.output_bytes {
            return Err(ObjectError::ResourceExhausted.into());
        }
        Ok(())
    }
}

struct ReadOwner {
    bytes: Bytes,
    _object: Arc<ObjectRef>,
    _lease: Retained,
}
impl AsRef<[u8]> for ReadOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// A returned slice retains the input allocation, object pin and original lease.
/// This transport result does not assert whole-object or block verification.
pub struct ReadBytes(Bytes);
impl ReadBytes {
    pub fn new(request: &ReadRequest, bytes: Bytes, lease: Retained) -> Result<Self, ReadError> {
        request.validate()?;
        if bytes.len() as u64 != request.range.length() {
            return Err(ObjectError::Corruption("short or oversized range body".into()).into());
        }
        Ok(Self(Bytes::from_owner(ReadOwner {
            bytes,
            _object: request.object.clone(),
            _lease: lease,
        })))
    }

    pub fn bytes(&self) -> &Bytes {
        &self.0
    }
}

/// Used by the directory-page prefetch consumer. Implementations retain the
/// exact object pin and charged input through actual completion, including when
/// an observer drops its future. Missing referenced objects are errors.
pub trait RangeSource: Send + Sync {
    fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>>;
}

/// Positioned object reads. Retry policy and collector registration belong to
/// the consumer; returned bytes retain the immutable identity.
pub struct ObjectRangeSource<O: MetadataObjects> {
    objects: Arc<O>,
}

impl<O: MetadataObjects> ObjectRangeSource<O> {
    /// Use the database's object client for the read executor.
    pub fn new(objects: Arc<O>) -> Self {
        Self { objects }
    }
}

impl<O: MetadataObjects> RangeSource for ObjectRangeSource<O> {
    fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
        Box::pin(async move {
            request.validate()?;
            let pin = references::identity(&request.object).map_err(|error| match error {
                EngineError::Object(error) => error,
                error => ObjectError::Corruption(error.to_string()),
            })?;
            let limit = usize::try_from(request.range.length())
                .map_err(|_| ObjectError::ResourceExhausted)?;
            let bytes = self
                .objects
                .read_range(&pin, request.range.offset(), request.range.end(), limit)
                .await
                .map_err(|error| match error {
                    ObjectError::NotFound => {
                        ObjectError::Corruption("referenced object missing".into())
                    }
                    error => error,
                })?;
            ReadBytes::new(&request, bytes, Retained::from_arc(request.object.clone()))
        })
    }
}

/// Explicit capability boundary for consumers without an object adapter.
pub struct UnavailableRangeSource;
impl RangeSource for UnavailableRangeSource {
    fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
        Box::pin(async move {
            request.validate()?;
            Err(ObjectError::Unsupported("analytics Range source is not installed".into()).into())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::storage::analytics::ObjectKind;

    fn request() -> ReadRequest {
        ReadRequest {
            object: Arc::new(
                ObjectRef::new(
                    "rust-analytics-1/p".into(),
                    "v1".into(),
                    16,
                    [1; 32],
                    ObjectKind::DirectoryPack,
                )
                .unwrap(),
            ),
            range: ByteRange::new(4, 8, 16).unwrap(),
            input_bytes: 8,
            output_bytes: 8,
            deadline: Instant::now() + Duration::from_secs(60),
            cancellation: ReadCancellation::default(),
        }
    }

    #[tokio::test]
    async fn unavailable_and_request_errors_cannot_be_negative_lookup_evidence() {
        let mut r = request();
        assert!(matches!(
            UnavailableRangeSource.read(r.clone()).await,
            Err(ReadError::Object(ObjectError::Unsupported(_)))
        ));
        r.input_bytes = 7;
        assert!(matches!(
            r.validate(),
            Err(ReadError::Object(ObjectError::ResourceExhausted))
        ));
        r = request();
        r.range = ByteRange::new(15, 2, 17).unwrap();
        assert!(matches!(
            r.validate(),
            Err(ReadError::Object(ObjectError::InvalidInput(_)))
        ));
        r = request();
        r.deadline = Instant::now();
        assert!(matches!(r.validate(), Err(ReadError::Deadline)));
        r = request();
        r.cancellation.cancel();
        assert!(matches!(
            UnavailableRangeSource.read(r).await,
            Err(ReadError::Cancelled)
        ));
    }

    #[test]
    fn escaped_slice_retains_pin_and_lease_and_short_reads_fail() {
        let r = request();
        let lease = Arc::new(());
        let weak_lease = Arc::downgrade(&lease);
        let weak_pin = Arc::downgrade(&r.object);
        assert!(
            ReadBytes::new(
                &r,
                Bytes::from_static(b"short"),
                Retained::from_arc(lease.clone())
            )
            .is_err()
        );
        let result = ReadBytes::new(
            &r,
            Bytes::from_static(b"01234567"),
            Retained::from_arc(lease),
        )
        .unwrap();
        let slice = result.bytes().slice(2..4);
        drop(result);
        drop(r);
        assert_eq!(&slice[..], b"23");
        assert!(weak_lease.upgrade().is_some());
        assert!(weak_pin.upgrade().is_some());
        drop(slice);
        assert!(weak_lease.upgrade().is_none());
        assert!(weak_pin.upgrade().is_none());
    }

    // Controlled consumer fixture only. Production composition never installs it.
    struct PausedSource {
        entered: Arc<tokio::sync::Semaphore>,
        resume: Arc<tokio::sync::Semaphore>,
        finished: Arc<tokio::sync::Semaphore>,
        lease: Retained,
    }
    impl RangeSource for PausedSource {
        fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
            let entered = self.entered.clone();
            let resume = self.resume.clone();
            let finished = self.finished.clone();
            let lease = self.lease.clone();
            Box::pin(async move {
                request.validate()?;
                let (send, receive) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    entered.add_permits(1);
                    resume.acquire().await.unwrap().forget();
                    let result = ReadBytes::new(&request, Bytes::from_static(b"01234567"), lease);
                    drop(request);
                    drop(send.send(result));
                    finished.add_permits(1);
                });
                receive
                    .await
                    .map_err(|_| ReadError::Object(ObjectError::Closed))?
            })
        }
    }

    #[tokio::test]
    async fn cancelled_observer_does_not_release_controlled_accepted_io() {
        let entered = Arc::new(tokio::sync::Semaphore::new(0));
        let resume = Arc::new(tokio::sync::Semaphore::new(0));
        let finished = Arc::new(tokio::sync::Semaphore::new(0));
        let lease = Arc::new(());
        let weak = Arc::downgrade(&lease);
        let source = PausedSource {
            entered: entered.clone(),
            resume: resume.clone(),
            finished: finished.clone(),
            lease: Retained::from_arc(lease),
        };
        let observer = tokio::spawn(async move { source.read(request()).await });
        entered.acquire().await.unwrap().forget();
        observer.abort();
        assert!(matches!(observer.await, Err(e) if e.is_cancelled()));
        assert!(weak.upgrade().is_some());
        resume.add_permits(1);
        finished.acquire().await.unwrap().forget();
        assert!(weak.upgrade().is_none());
    }
}
