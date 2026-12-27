//! Per-connection-pool HTTP observations. Counters are independent, so an
//! in-flight request can span two samples. Sampling never resets the pool.
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

use bytes::Bytes;
use object_store_client::client::HttpRequest;
use serde::Serialize;

/// The SDK must not replay conditional writes.
pub(super) const SDK_RETRIES: usize = 0;

/// Cumulative attempts dispatched to S3 by one client, including logical retries.
/// HTTP counters include unsuccessful responses, even expected 404 and 412.
#[derive(Clone, Copy, Debug, Default, Serialize)]
#[non_exhaustive]
pub struct TransportSample {
    pub get: u64,
    pub put: u64,
    pub head: u64,
    pub delete: u64,
    /// ListObjectsV2 HTTP requests, including continuation pages.
    pub list: u64,
    /// Includes bucket capability requests.
    pub other: u64,
    /// Object payload consumed by GET readers, including partial transfers.
    pub get_body_bytes: u64,
    /// Payload offered to HTTP, which may exceed actual bytes sent on failure.
    pub put_attempt_bytes: u64,
    /// PUT payload with an HTTP success response.
    pub put_success_bytes: u64,
    pub http_4xx: u64,
    /// Subset of http_4xx.
    pub http_429: u64,
    pub http_5xx: u64,
    /// HTTP execution returned an error before a response was available.
    pub transport_errors: u64,
    /// Object GET streams that returned an error while reading a body.
    pub body_errors: u64,
    /// Disabled by the S3 adapter. Logical retries are separate requests.
    pub sdk_transport_retries: u64,
}

#[derive(Debug, Default)]
pub(super) struct TransportMetrics {
    get: AtomicU64,
    put: AtomicU64,
    head: AtomicU64,
    delete: AtomicU64,
    list: AtomicU64,
    other: AtomicU64,
    get_body_bytes: AtomicU64,
    put_attempt_bytes: AtomicU64,
    put_success_bytes: AtomicU64,
    http_4xx: AtomicU64,
    http_429: AtomicU64,
    http_5xx: AtomicU64,
    transport_errors: AtomicU64,
    body_errors: AtomicU64,
}

impl TransportMetrics {
    pub(super) fn sample(&self) -> TransportSample {
        TransportSample {
            get: self.get.load(Relaxed),
            put: self.put.load(Relaxed),
            head: self.head.load(Relaxed),
            delete: self.delete.load(Relaxed),
            list: self.list.load(Relaxed),
            other: self.other.load(Relaxed),
            get_body_bytes: self.get_body_bytes.load(Relaxed),
            put_attempt_bytes: self.put_attempt_bytes.load(Relaxed),
            put_success_bytes: self.put_success_bytes.load(Relaxed),
            http_4xx: self.http_4xx.load(Relaxed),
            http_429: self.http_429.load(Relaxed),
            http_5xx: self.http_5xx.load(Relaxed),
            transport_errors: self.transport_errors.load(Relaxed),
            body_errors: self.body_errors.load(Relaxed),
            sdk_transport_retries: 0,
        }
    }

    pub(super) fn dispatch(&self, request: &HttpRequest) -> Attempt<'_> {
        let mut put_bytes = 0;
        let counter = match request.method().as_str() {
            "GET" => {
                let mut params = request.uri().query().unwrap_or_default().split('&');
                if params.clone().any(|p| p == "list-type=2") {
                    &self.list
                } else if params.any(|p| matches!(p, "versioning" | "versioning=")) {
                    &self.other
                } else {
                    &self.get
                }
            }
            "PUT" => {
                put_bytes = request.body().content_length() as u64;
                self.put_attempt_bytes.fetch_add(put_bytes, Relaxed);
                &self.put
            }
            "HEAD" => &self.head,
            "DELETE" => &self.delete,
            _ => &self.other,
        };
        counter.fetch_add(1, Relaxed);
        Attempt {
            metrics: self,
            put_bytes,
        }
    }

    pub(super) fn body(&self) -> GetBody<'_> {
        GetBody {
            metrics: self,
            bytes: 0,
        }
    }
}

pub(super) struct Attempt<'a> {
    metrics: &'a TransportMetrics,
    put_bytes: u64,
}

impl Attempt<'_> {
    pub(super) fn finish(self, status: Option<u16>) {
        let metrics = self.metrics;
        match status {
            Some(200..=299) if self.put_bytes != 0 => {
                metrics.put_success_bytes.fetch_add(self.put_bytes, Relaxed);
            }
            Some(code @ 400..=499) => {
                metrics.http_4xx.fetch_add(1, Relaxed);
                if code == 429 {
                    metrics.http_429.fetch_add(1, Relaxed);
                }
            }
            Some(500..=599) => {
                metrics.http_5xx.fetch_add(1, Relaxed);
            }
            None => {
                metrics.transport_errors.fetch_add(1, Relaxed);
            }
            _ => {}
        }
    }
}

/// Publish once even if a deadline drops a partially consumed stream.
#[must_use]
pub(super) struct GetBody<'a> {
    metrics: &'a TransportMetrics,
    bytes: u64,
}

impl GetBody<'_> {
    pub(super) fn observe(&mut self, chunk: &object_store_client::Result<Bytes>) {
        match chunk {
            Ok(bytes) => self.bytes += bytes.len() as u64,
            Err(_) => {
                self.metrics.body_errors.fetch_add(1, Relaxed);
            }
        }
    }
}

impl Drop for GetBody<'_> {
    fn drop(&mut self) {
        self.metrics.get_body_bytes.fetch_add(self.bytes, Relaxed);
    }
}
