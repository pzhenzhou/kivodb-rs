//! Cache-miss object reads.
//!
//! `ReadRetry` is the only retrier of query reads. `FileReader` gives
//! Vortex positioned reads of one pinned data object through the `RangeSource`
//! that composition installs.
use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::time::Instant;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::VortexResult;
use vortex::io::{CoalesceConfig, VortexReadAt};

use super::error::to_vortex;
use super::registry::Registration;
use crate::common::config::ReadRetryConfig;
use crate::domain::error::{EngineError, RetryClass};
use crate::domain::failure;
use crate::object_store::{ObjectError, RetryQuota};
use crate::storage::analytics::read::{RangeSource, ReadError, ReadRequest};
use crate::storage::analytics::{ByteRange, ObjectRef};

/// Retry policy of one database's query reads.
pub(super) struct ReadRetry {
    config: ReadRetryConfig,
    quota: Arc<RetryQuota>,
}

impl ReadRetry {
    pub(super) fn new(config: ReadRetryConfig, quota: Arc<RetryQuota>) -> Self {
        Self { config, quota }
    }

    /// The latest deadline of one read that starts now.
    fn deadline(&self) -> Instant {
        Instant::now() + self.config.total
    }

    /// Run `attempt` until it succeeds or the read must stop.
    /// `deadline` is the read's own deadline from `deadline()`, which its
    /// requests also carry.
    ///
    /// Only `Transient` errors retry. A retry needs a free attempt, time
    /// before the deadline and a quota token. Backoff holds no request slot or
    /// buffer, and cancellation ends it. A non-transient error returns as it
    /// is; an exhausted transient error names the read and the attempt count.
    pub(super) async fn run<T, Attempt, Output>(
        &self,
        registration: &Registration,
        read: &str,
        deadline: Instant,
        attempt: Attempt,
    ) -> Result<T, EngineError>
    where
        Attempt: FnMut() -> Output,
        Output: Future<Output = Result<T, EngineError>>,
    {
        self.verified(registration, read, deadline, attempt, Ok)
            .await
    }

    /// A verification reread consumes the same deadline, quota and attempt
    /// count as a transient origin failure. Only a decoder can request it.
    pub(super) async fn verified<T, V, F: Future<Output = Result<T, EngineError>>>(
        &self,
        registration: &Registration,
        read: &str,
        deadline: Instant,
        mut fetch: impl FnMut() -> F,
        mut verify: impl FnMut(T) -> Result<V, EngineError>,
    ) -> Result<V, EngineError> {
        let mut reread = false;
        for attempt in 1..=self.config.attempts {
            if registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(read_error(ReadError::Deadline));
            }
            if attempt > 1 {
                registration.record_read_retry();
            }
            let result = fetch().await;
            if registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(read_error(ReadError::Deadline));
            }
            let error = match result {
                Ok(raw) => match verify(raw) {
                    Ok(value) => {
                        self.quota.succeeded(attempt > 1);
                        return Ok(value);
                    }
                    Err(EngineError::Corruption { reason }) => {
                        if reread {
                            return Err(failure::corrupt(format!(
                                "{read}: {reason} after one re-read"
                            )));
                        }
                        if attempt == self.config.attempts || !self.quota.try_retry() {
                            return Err(failure::corrupt(format!("{read}: {reason}")));
                        }
                        reread = true;
                        continue;
                    }
                    Err(error) => return Err(error),
                },
                Err(error) => error,
            };
            if error.retry_class() != RetryClass::Transient {
                return Err(error);
            }
            let delay = self.config.backoff(attempt, entropy());
            if attempt == self.config.attempts
                || Instant::now() + delay >= deadline
                || !self.quota.try_retry()
            {
                return Err(EngineError::Object(ObjectError::Transient(format!(
                    "{read}: unavailable after {attempt} attempts: {error}"
                ))));
            }
            tokio::select! {
                () = registration.cancelled() => return Err(EngineError::Cancelled),
                () = tokio::time::sleep(delay) => {}
            }
        }
        Err(read_error(ReadError::Deadline))
    }
}

fn entropy() -> u64 {
    let id = crate::common::identity::fresh_id();
    u64::from_le_bytes(*id.as_bytes().first_chunk::<8>().unwrap_or(&[0; 8]))
}

/// The object reads of one query. Each in-flight read holds the
/// registration, so Close waits for accepted reads.
#[derive(Clone)]
pub(super) struct QueryReads {
    pub source: Arc<dyn RangeSource>,
    pub retry: Arc<ReadRetry>,
    pub registration: Arc<Registration>,
    /// In-flight reads per opened file. This is the object client's request
    /// bound (`objects.concurrent_requests`).
    pub concurrency: usize,
}

impl QueryReads {
    /// The deadline of a read that starts now.
    pub(super) fn deadline(&self) -> Instant {
        self.retry.deadline()
    }

    /// Read `range` of `object` with retries.
    async fn read(
        &self,
        object: &Arc<ObjectRef>,
        range: ByteRange,
    ) -> Result<bytes::Bytes, EngineError> {
        let deadline = self.retry.deadline();
        let name = format!(
            "object {} bytes {}..{}",
            object.key(),
            range.offset(),
            range.end()
        );
        self.retry
            .run(&self.registration, &name, deadline, || {
                self.once(object, range, deadline)
            })
            .await
    }

    pub(super) async fn once(
        &self,
        object: &Arc<ObjectRef>,
        range: ByteRange,
        deadline: Instant,
    ) -> Result<bytes::Bytes, EngineError> {
        let request = ReadRequest {
            object: object.clone(),
            range,
            input_bytes: range.length(),
            output_bytes: range.length(),
            deadline,
            cancellation: self.registration.reads().clone(),
        };
        Ok(self
            .source
            .read(request)
            .await
            .map_err(read_error)?
            .bytes()
            .clone())
    }
}

fn read_error(error: ReadError) -> EngineError {
    match error {
        ReadError::Object(error) => EngineError::Object(error),
        ReadError::Cancelled => EngineError::Cancelled,
        ReadError::Deadline => {
            EngineError::Object(ObjectError::Transient("read deadline expired".into()))
        }
    }
}

pub(super) fn range_error(error: impl std::fmt::Display) -> EngineError {
    EngineError::InvalidInput {
        reason: format!("read range: {error}"),
    }
}

/// Vortex positioned reads of one pinned data object. The object size
/// comes from the pin, so opening a file needs no size request.
#[derive(Clone)]
pub(super) struct FileReader {
    object: Arc<ObjectRef>,
    reads: QueryReads,
    single_attempt: bool,
    adjacent: bool,
}

impl FileReader {
    pub(super) fn new(object: Arc<ObjectRef>, reads: QueryReads) -> Self {
        Self {
            object,
            reads,
            single_attempt: false,
            adjacent: false,
        }
    }

    pub(super) fn segment(object: Arc<ObjectRef>, reads: QueryReads, adjacent: bool) -> Self {
        Self {
            object,
            reads,
            single_attempt: true,
            adjacent,
        }
    }
}

impl VortexReadAt for FileReader {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        // Merge adjacent patch segments only. Never bridge unrelated payloads.
        self.adjacent
            .then(|| CoalesceConfig::new(0, CoalesceConfig::in_memory().max_size))
    }

    fn concurrency(&self) -> usize {
        self.reads.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let length = self.object.length();
        Box::pin(async move { Ok(length) })
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        self.positioned(
            offset,
            length,
            alignment,
            self.single_attempt.then(|| self.reads.deadline()),
        )
    }
}

impl FileReader {
    pub(super) fn positioned(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
        deadline: Option<Instant>,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let object = self.object.clone();
        let reads = self.reads.clone();
        Box::pin(async move {
            let range = ByteRange::new(offset, length as u64, object.length())
                .map_err(range_error)
                .map_err(to_vortex)?;
            let bytes = if let Some(deadline) = deadline {
                reads.once(&object, range, deadline).await
            } else {
                reads.read(&object, range).await
            }
            .map_err(to_vortex)?;
            let buffer = if alignment.is_ptr_aligned(bytes.as_ptr()) {
                ByteBuffer::from_bytes_aligned(bytes, alignment)
            } else {
                ByteBuffer::copy_from_aligned(&bytes, alignment)
            };
            Ok(BufferHandle::new_host(buffer))
        })
    }
}

#[cfg(test)]
mod range_http_tests;
#[cfg(test)]
mod range_tests;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::object_store::RETRY_QUOTA_TOKENS;
    use crate::query::tests::registration;

    fn retry(attempts: u32, quota: Arc<RetryQuota>) -> ReadRetry {
        ReadRetry::new(
            ReadRetryConfig {
                attempts,
                total: Duration::from_secs(60),
                backoff_base: Duration::from_millis(1),
                backoff_max: Duration::from_millis(2),
            },
            quota,
        )
    }

    fn transient() -> EngineError {
        EngineError::Object(ObjectError::Transient("503 SlowDown".into()))
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_retry_until_the_quota_is_empty() {
        let registration = registration();
        // A quota with tokens for one retry.
        let quota = Arc::new(RetryQuota::new(5));
        let reads = retry(8, quota.clone());
        let calls = AtomicU32::new(0);
        let result: Result<(), _> = reads
            .run(&registration, "object a", reads.deadline(), || {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(transient()) }
            })
            .await;
        // The first attempt is free; the quota pays for one retry only.
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert!(matches!(
            result,
            Err(EngineError::Object(ObjectError::Transient(reason))) if reason.contains("2 attempts")
        ));
        // An empty quota does not stop a first attempt.
        calls.store(0, Ordering::Relaxed);
        let result = reads
            .run(&registration, "object b", reads.deadline(), || {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Ok(7) }
            })
            .await;
        assert_eq!((calls.load(Ordering::Relaxed), result.ok()), (1, Some(7)));
        assert_eq!(registration.metrics_sample().query_read_retry_attempts, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_errors_and_cancellation_stop_retries() {
        let registration = registration();
        let reads = retry(8, Arc::new(RetryQuota::new(RETRY_QUOTA_TOKENS)));
        let calls = AtomicU32::new(0);
        let result: Result<(), _> = reads
            .run(&registration, "object a", reads.deadline(), || {
                calls.fetch_add(1, Ordering::Relaxed);
                async {
                    Err(EngineError::Object(ObjectError::Unsupported(
                        "Range source".into(),
                    )))
                }
            })
            .await;
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(matches!(
            result,
            Err(EngineError::Object(ObjectError::Unsupported(_)))
        ));
        // Attempts are bounded.
        calls.store(0, Ordering::Relaxed);
        let bounded = retry(3, Arc::new(RetryQuota::default()));
        let result: Result<(), _> = bounded
            .run(&registration, "object c", bounded.deadline(), || {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(transient()) }
            })
            .await;
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert!(result.is_err());
        // Cancellation stops before the next attempt.
        registration.cancel();
        let result: Result<(), _> = reads
            .run(&registration, "object d", reads.deadline(), || async {
                Err(transient())
            })
            .await;
        assert!(matches!(result, Err(EngineError::Cancelled)));
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn checksum_and_transient_failures_share_attempts_and_deadline() {
    use std::cell::Cell;
    use std::time::Duration;
    let registration = crate::query::tests::registration();
    let retry = ReadRetry::new(
        ReadRetryConfig {
            attempts: 3,
            total: Duration::from_secs(2),
            backoff_base: Duration::from_millis(1),
            backoff_max: Duration::from_millis(1),
        },
        Arc::default(),
    );
    let calls = Cell::new(0);
    let result = retry
        .verified(
            &registration,
            "data",
            retry.deadline(),
            || {
                let n = calls.get() + 1;
                calls.set(n);
                async move {
                    if n == 1 {
                        Err(EngineError::Object(ObjectError::Transient("slow".into())))
                    } else {
                        Ok(n)
                    }
                }
            },
            |n| {
                if n == 2 {
                    Err(failure::corrupt("crc"))
                } else {
                    Ok(n)
                }
            },
        )
        .await;
    assert_eq!(result.unwrap(), 3);
    assert_eq!(registration.metrics_sample().query_read_retry_attempts, 2);
    calls.set(0);
    let deadline = retry.deadline();
    let result = retry
        .verified(
            &registration,
            "data",
            deadline,
            || {
                calls.set(calls.get() + 1);
                async {
                    tokio::time::sleep_until(deadline).await;
                    Ok(())
                }
            },
            |_| Err::<(), _>(failure::corrupt("crc")),
        )
        .await;
    assert!(matches!(
        result,
        Err(EngineError::Object(ObjectError::Transient(_)))
    ));
    assert_eq!(calls.get(), 1);
    assert_eq!(registration.metrics_sample().query_read_retry_attempts, 2);
}
