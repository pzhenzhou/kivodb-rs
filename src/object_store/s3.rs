mod maintenance;
mod telemetry;
#[cfg(test)]
mod telemetry_tests;
use telemetry::TransportMetrics;
pub use telemetry::TransportSample;
#[cfg(test)]
mod sibling_tests;

use std::path::Path;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store_client::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store_client::{
    ClientOptions, GetOptions, GetRange, ObjectStore, PutMode, RetryConfig, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use super::*;
use crate::common::config::{ObjectLimits, S3Config};

/// Explicit credentials for composition/tests. Debug intentionally omits secrets.
pub struct S3Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub token: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectVersionTag {
    scope: String,
    etag: String,
    version: Option<String>,
}
struct Gate {
    closed: bool,
    active: usize,
}
struct Shared {
    #[cfg(test)]
    read_peak: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    chunk_peak: std::sync::atomic::AtomicUsize,
    gate: Mutex<Gate>,
    changed: watch::Sender<usize>,
}
struct Entered(Arc<Shared>);
struct RequestLease {
    _entered: Entered,
    _slot: OwnedSemaphorePermit,
    _bytes: Option<OwnedSemaphorePermit>,
}

/// Raw ETag and version-ID lengths that a version tag may carry. S3 documents
/// version IDs of at most 1,024 bytes; ETags are quoted digests far below 128.
const ETAG_MAX_BYTES: usize = 128;
const VERSION_ID_MAX_BYTES: usize = 1024;

/// Longest version tag that `version_tag` can produce for `scope`. JSON escaping
/// at most doubles the printable ETag and version-ID characters.
pub(crate) fn version_tag_bound(scope: &str) -> usize {
    serde_json::to_string(&ObjectVersionTag {
        scope: scope.into(),
        etag: String::new(),
        version: Some(String::new()),
    })
    .map_or(usize::MAX, |token| token.len())
    .saturating_add(2 * (ETAG_MAX_BYTES + VERSION_ID_MAX_BYTES))
}
/// How a PUT obtains the body digest that its returned identity records.
enum BodyDigest {
    Compute,
    /// Hash the body and require this digest (a reopened caller-owned file).
    Expect([u8; 32]),
    /// The digest of these exact immutable bytes, from `VerifiedBytes`.
    Verified([u8; 32]),
}
impl Drop for Entered {
    fn drop(&mut self) {
        let mut gate = self.0.gate.lock().unwrap_or_else(|e| e.into_inner());
        gate.active -= 1;
        self.0.changed.send_replace(gate.active);
    }
}

/// No transport retries and no publication policy. Each PUT uses one atomic
/// backend condition. Caller cancellation cannot establish remote rejection.
/// Single PUTs and owned outputs are bounded; multipart is not enabled.
pub struct S3Store {
    backend: AmazonS3,
    metrics: Arc<TransportMetrics>,
    http: Arc<object_store_client::client::HttpClient>,
    // The resolved builder freezes environment configuration before siblings exist.
    // It contains no connector, so a sibling cannot inherit a connection pool.
    builder: AmazonS3Builder,
    client_options: ClientOptions,
    allow_http: bool,
    bucket_url: String,
    region: String,
    prefix: String,
    scope: String,
    limits: ObjectLimits,
    slots: Arc<Semaphore>,
    data_slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    shared: Arc<Shared>,
}
impl S3Store {
    pub fn new(
        config: &S3Config,
        limits: ObjectLimits,
        credentials: Option<S3Credentials>,
    ) -> Result<Self, ObjectError> {
        config
            .validate()
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        limits
            .validate()
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        let allow_http = config.endpoint.starts_with("http://");
        // Allow HTTP at the underlying reqwest layer so AWS EC2 IMDSv2 / ECS local
        // credential endpoints can run over link-local HTTP. ClassifiedHttp enforces
        // HTTPS for all non-metadata requests whenever `allow_http` is false.
        let client = ClientOptions::new()
            .with_timeout(limits.timeout)
            .with_connect_timeout(limits.timeout)
            .with_allow_http(true);
        use object_store_client::client::{HttpClient, HttpConnector, ReqwestConnector};
        let metrics = Arc::new(TransportMetrics::default());
        let http = HttpClient::new(ClassifiedHttp {
            metrics: metrics.clone(),
            inner: ReqwestConnector::default()
                .connect(&client)
                .map_err(|e| ObjectError::Configuration(e.to_string()))?,
            allow_http,
        });
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .with_virtual_hosted_style_request(!config.force_path_style)
            .with_client_options(client.clone())
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(RetryConfig {
                max_retries: telemetry::SDK_RETRIES,
                retry_timeout: limits.timeout,
                ..RetryConfig::default()
            });
        if !config.region.is_empty() {
            builder = builder.with_region(&config.region);
        }
        if !config.endpoint.is_empty() {
            builder = builder.with_endpoint(&config.endpoint);
        }
        if let Some(c) = credentials {
            builder = builder
                .with_access_key_id(c.access_key)
                .with_secret_access_key(c.secret_key);
            if let Some(token) = c.token {
                builder = builder.with_token(token);
            }
        }
        // Capability requests must use the same resolved configuration as the
        // SDK, including values inherited by AmazonS3Builder::from_env.
        let region = builder
            .get_config_value(&object_store_client::aws::AmazonS3ConfigKey::Region)
            .unwrap_or_else(|| "us-east-1".into());
        let endpoint =
            builder.get_config_value(&object_store_client::aws::AmazonS3ConfigKey::Endpoint);
        let backend = builder
            .clone()
            .with_http_connector(ClassifiedConnector(http.clone()))
            .build()
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        let prefix = config.prefix.trim_end_matches('/').to_owned();
        if !prefix.is_empty() {
            ObjectKey::new(prefix.clone())?;
        }
        let scope = format!("{}/{}/{}", config.endpoint, config.bucket, prefix);
        // The SDK expects an explicit virtual-hosted endpoint to include the
        // bucket already. Preserve that contract for signed maintenance calls.
        let bucket_endpoint = match (endpoint, config.force_path_style) {
            (Some(endpoint), true) => {
                format!("{}/{}", endpoint.trim_end_matches('/'), config.bucket)
            }
            (Some(endpoint), false) => endpoint,
            (None, true) => format!("https://s3.{region}.amazonaws.com/{}", config.bucket),
            (None, false) => format!("https://{}.s3.{region}.amazonaws.com", config.bucket),
        };
        let bucket_url = format!("{}/?versioning", bucket_endpoint.trim_end_matches('/'));
        Ok(Self {
            backend,
            metrics,
            http: Arc::new(http),
            builder,
            client_options: client,
            allow_http,
            bucket_url,
            region,
            prefix,
            scope,
            slots: Arc::new(Semaphore::new(limits.concurrent_requests)),
            data_slots: Arc::new(Semaphore::new(limits.concurrent_requests)),
            bytes: Arc::new(Semaphore::new(limits.io_bytes as usize)),
            limits,
            shared: Arc::new(Shared {
                #[cfg(test)]
                read_peak: Default::default(),
                #[cfg(test)]
                chunk_peak: Default::default(),
                gate: Mutex::new(Gate {
                    closed: false,
                    active: 0,
                }),
                changed: watch::channel(0).0,
            }),
        })
    }

    /// Sample only this connection pool. Each sibling owns independent counters.
    pub fn transport_sample(&self) -> TransportSample {
        self.metrics.sample()
    }

    /// Build an independent connection pool with the same resolved configuration.
    /// All siblings share request limits, byte limits, admission, and Close drain.
    pub fn sibling(&self) -> Result<Self, ObjectError> {
        use object_store_client::client::{HttpClient, HttpConnector, ReqwestConnector};
        let metrics = Arc::new(TransportMetrics::default());
        let http = HttpClient::new(ClassifiedHttp {
            metrics: metrics.clone(),
            inner: ReqwestConnector::default()
                .connect(&self.client_options)
                .map_err(|e| ObjectError::Configuration(e.to_string()))?,
            allow_http: self.allow_http,
        });
        let backend = self
            .builder
            .clone()
            .with_http_connector(ClassifiedConnector(http.clone()))
            .build()
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        Ok(Self {
            backend,
            metrics,
            http: Arc::new(http),
            builder: self.builder.clone(),
            client_options: self.client_options.clone(),
            allow_http: self.allow_http,
            bucket_url: self.bucket_url.clone(),
            region: self.region.clone(),
            prefix: self.prefix.clone(),
            scope: self.scope.clone(),
            limits: self.limits.clone(),
            slots: self.slots.clone(),
            data_slots: self.data_slots.clone(),
            bytes: self.bytes.clone(),
            shared: self.shared.clone(),
        })
    }

    fn enter(&self) -> Result<Entered, ObjectError> {
        let mut gate = self.shared.gate.lock().map_err(|_| ObjectError::Closed)?;
        if gate.closed {
            return Err(ObjectError::Closed);
        }
        gate.active += 1;
        Ok(Entered(self.shared.clone()))
    }

    fn path(&self, key: &ObjectKey) -> Result<object_store_client::path::Path, ObjectError> {
        let key = if self.prefix.is_empty() {
            key.as_str().to_owned()
        } else {
            format!("{}/{}", self.prefix, key.as_str())
        };
        object_store_client::path::Path::parse(key)
            .map_err(|e| ObjectError::InvalidInput(e.to_string()))
    }

    fn version_tag(
        &self,
        etag: Option<String>,
        version: Option<String>,
    ) -> Result<ObjectVersion, ObjectError> {
        let etag = etag
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ObjectError::Unsupported("missing ETag condition token".into()))?;
        if etag.len() > ETAG_MAX_BYTES
            || version
                .as_ref()
                .is_some_and(|v| v.len() > VERSION_ID_MAX_BYTES)
        {
            return Err(ObjectError::Unsupported(
                "oversized ETag or version ID".into(),
            ));
        }
        let token = serde_json::to_string(&ObjectVersionTag {
            scope: self.scope.clone(),
            etag,
            version,
        })
        .map_err(|e| ObjectError::Corruption(e.to_string()))?;
        // Directory pages are sized with `version_tag_bytes`; never exceed it.
        if token.len() > self.version_tag_bytes() {
            return Err(ObjectError::Unsupported(
                "version token exceeds its bound".into(),
            ));
        }
        Ok(ObjectVersion(token))
    }

    fn decode_version_tag(&self, version: &ObjectVersion) -> Result<ObjectVersionTag, ObjectError> {
        let token: ObjectVersionTag = serde_json::from_str(&version.0)
            .map_err(|_| ObjectError::InvalidInput("invalid version token".into()))?;
        if token.scope != self.scope || token.etag.is_empty() {
            return Err(ObjectError::InvalidInput("foreign version token".into()));
        }
        Ok(token)
    }

    fn size(&self, size: usize) -> Result<u32, ObjectError> {
        if size > self.limits.max_object_bytes {
            return Err(ObjectError::ResourceExhausted);
        }
        u32::try_from(size.max(1)).map_err(|_| ObjectError::ResourceExhausted)
    }

    async fn acquire(&self, size: usize) -> Result<RequestLease, ObjectError> {
        let entered = self.enter()?;
        let size = self.size(size)?;
        let slot = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ObjectError::Closed)?;
        let bytes = self
            .bytes
            .clone()
            .acquire_many_owned(size)
            .await
            .map_err(|_| ObjectError::Closed)?;
        Ok(RequestLease {
            _entered: entered,
            _slot: slot,
            _bytes: Some(bytes),
        })
    }

    /// Read one nonempty half-open range of a pinned object, without retries.
    /// The request holds the store's request and byte permits through the
    /// response body. NotFound and PreconditionFailed retain their transport
    /// meaning; the consumer owns referenced-object error classification.
    pub async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        if start >= end || end > pin.length {
            return Err(ObjectError::InvalidInput(
                "range exceeds pinned object".into(),
            ));
        }
        let length = usize::try_from(end - start).map_err(|_| ObjectError::ResourceExhausted)?;
        if length > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        let lease = self.acquire(length).await?;
        tokio::time::timeout(self.limits.timeout, async {
            let _lease = lease;
            let token = self.decode_version_tag(&pin.version)?;
            let mut options = GetOptions {
                if_match: Some(token.etag),
                version: token.version,
                ..GetOptions::default()
            };
            if start != 0 || end != pin.length {
                options.range = Some(GetRange::Bounded(start..end));
            }
            let result = self
                .backend
                .get_opts(&self.path(&pin.key)?, options)
                .await
                .map_err(|error| classify(error, false))?;
            // The SDK has already validated a partial response's Content-Range.
            if result.meta.size != pin.length {
                return Err(ObjectError::Corruption(
                    "range object length differs from pin".into(),
                ));
            }
            if self.version_tag(result.meta.e_tag.clone(), result.meta.version.clone())?
                != pin.version
            {
                return Err(ObjectError::PreconditionFailed);
            }
            let mut body = Vec::new();
            body.try_reserve_exact(length)
                .map_err(|_| ObjectError::ResourceExhausted)?;
            let mut transfer = self.metrics.body();
            let mut stream = result
                .into_stream()
                .inspect(|chunk| transfer.observe(chunk));
            while let Some(chunk) = stream
                .try_next()
                .await
                .map_err(|error| classify(error, false))?
            {
                if chunk.len() > length.saturating_sub(body.len()) {
                    return Err(ObjectError::Corruption(
                        "short or oversized range body".into(),
                    ));
                }
                body.extend_from_slice(&chunk);
            }
            if body.len() != length {
                return Err(ObjectError::Corruption(
                    "short or oversized range body".into(),
                ));
            }
            Ok(body.into())
        })
        .await
        .map_err(|_| ObjectError::Transient("read deadline".into()))?
    }

    pub async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read_bounded(target, limit).await?.into_object()
    }

    pub(super) async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        let lease = self.acquire(limit).await?;
        tokio::time::timeout(self.limits.timeout, self.read_inner(target, limit, lease))
            .await
            .map_err(|_| ObjectError::Transient("read deadline".into()))?
    }

    #[cfg(test)]
    pub(crate) fn read_peaks(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.shared.read_peak.load(Relaxed),
            self.shared.chunk_peak.load(Relaxed),
        )
    }

    async fn read_inner(
        &self,
        target: ReadTarget,
        limit: usize,
        lease: RequestLease,
    ) -> Result<BoundedRead, ObjectError> {
        let key = target.key().clone();
        let mut options = GetOptions::default();
        if let ReadTarget::Pinned(ref pin) = target {
            if pin.length > limit as u64 {
                return Err(ObjectError::ResourceExhausted);
            }
            let token = self.decode_version_tag(&pin.version)?;
            options.if_match = Some(token.etag);
            options.version = token.version;
        }
        let result = self
            .backend
            .get_opts(&self.path(&key)?, options)
            .await
            .map_err(|e| classify(e, false))?;
        if result.meta.size > limit as u64 {
            return Ok(BoundedRead::ExceedsLimit);
        }
        let length = result.meta.size;
        let version = self.version_tag(result.meta.e_tag.clone(), result.meta.version.clone())?;
        if let ReadTarget::Pinned(pin) = &target
            && (length != pin.length || version != pin.version)
        {
            return Err(ObjectError::Corruption(
                "pinned object identity mismatch".into(),
            ));
        }
        // Grow once to the admitted length. Geometric growth can otherwise
        // exceed both the request's byte permits and the caller's reservation.
        let mut body = Vec::new();
        body.try_reserve_exact(length as usize)
            .map_err(|_| ObjectError::ResourceExhausted)?;
        let mut transfer = self.metrics.body();
        let mut stream = result
            .into_stream()
            .inspect(|chunk| transfer.observe(chunk));
        while let Some(chunk) = stream.try_next().await.map_err(|e| classify(e, false))? {
            if chunk.len() > limit.saturating_sub(body.len()) {
                return Err(ObjectError::ResourceExhausted);
            }
            if chunk.len() > (length as usize).saturating_sub(body.len()) {
                return Err(ObjectError::Corruption("response length".into()));
            }
            body.extend_from_slice(&chunk);
            #[cfg(test)]
            {
                use std::sync::atomic::Ordering::Relaxed;
                self.shared.read_peak.fetch_max(body.capacity(), Relaxed);
                self.shared.chunk_peak.fetch_max(chunk.len(), Relaxed);
            }
        }
        if body.len() as u64 != length {
            return Err(ObjectError::Corruption("response length".into()));
        }
        let body = ObjectBytes::new(body, limit)?;
        let _lease = lease;
        let sha256 = super::digest(body.as_slice());
        let identity = ObjectIdentity {
            key,
            version,
            length,
            sha256,
        };
        if let ReadTarget::Pinned(pin) = target
            && pin != identity
        {
            return Err(ObjectError::Corruption(
                "pinned object identity mismatch".into(),
            ));
        }
        Ok(BoundedRead::Object(Object {
            identity,
            bytes: body,
        }))
    }

    /// Upper bound of every version tag this store returns.
    pub fn version_tag_bytes(&self) -> usize {
        version_tag_bound(&self.scope)
    }

    pub async fn put(
        &self,
        key: ObjectKey,
        body: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let lease = self.acquire(body.len()).await?;
        self.put_inner(key, body, condition, lease, BodyDigest::Compute)
            .await
    }

    /// The storage owner supplies bytes that retain its independent upload lease.
    /// Their digest was computed from these exact immutable bytes, so this call
    /// does not hash them again.
    pub(crate) async fn put_reserved_data(
        &self,
        key: ObjectKey,
        body: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        let digest = body.sha256();
        let body = body.bytes().clone();
        if body.is_empty() || body.len() as u64 > crate::common::config::ANALYTICS_DATA_MAX_BYTES {
            return Err(ObjectError::ResourceExhausted);
        }
        let entered = self.enter()?;
        let slot = self
            .data_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ObjectError::Closed)?;
        let lease = RequestLease {
            _entered: entered,
            _slot: slot,
            _bytes: None,
        };
        self.put_inner(
            key,
            body,
            WriteCondition::IfAbsent,
            lease,
            BodyDigest::Verified(digest),
        )
        .await
    }

    /// Verify a create-only object's fixed identity without a second whole-object buffer.
    pub(crate) async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        expected: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        if length == 0 || length > crate::common::config::ANALYTICS_DATA_MAX_BYTES {
            return Err(ObjectError::ResourceExhausted);
        }
        let _lease = self.acquire(64 << 10).await?;
        let result = self
            .backend
            .get_opts(&self.path(&key)?, GetOptions::default())
            .await
            .map_err(|e| classify(e, false))?;
        if result.meta.size != length {
            return Err(ObjectError::Conflict("immutable object length".into()));
        }
        let version = self.version_tag(result.meta.e_tag.clone(), result.meta.version.clone())?;
        let mut transfer = self.metrics.body();
        let mut stream = result
            .into_stream()
            .inspect(|chunk| transfer.observe(chunk));
        let mut hash = Sha256::new();
        let mut received = 0_u64;
        while let Some(chunk) = stream.try_next().await.map_err(|e| classify(e, false))? {
            received = received.saturating_add(chunk.len() as u64);
            if received > length {
                return Err(ObjectError::Corruption("data response grew".into()));
            }
            hash.update(&chunk);
        }
        let sha256: [u8; 32] = hash.finalize().into();
        if received != length || sha256 != expected {
            return Err(ObjectError::Conflict("immutable object digest".into()));
        }
        Ok(ObjectIdentity {
            key,
            version,
            length,
            sha256,
        })
    }

    async fn put_inner(
        &self,
        key: ObjectKey,
        body: ObjectBytes,
        condition: WriteCondition,
        lease: RequestLease,
        digest: BodyDigest,
    ) -> Result<ObjectIdentity, ObjectError> {
        let mode = match condition {
            WriteCondition::IfAbsent => PutMode::Create,
            WriteCondition::IfVersion(v) => {
                let t = self.decode_version_tag(&v)?;
                PutMode::Update(UpdateVersion {
                    e_tag: Some(t.etag),
                    version: t.version,
                })
            }
        };
        let path = self.path(&key)?;
        let length = body.len() as u64;
        let (sha256, _lease) = match digest {
            BodyDigest::Verified(sha256) => (sha256, lease),
            BodyDigest::Compute => (super::digest(body.as_slice()), lease),
            BodyDigest::Expect(expected) => {
                let sha256 = super::digest(body.as_slice());
                if expected != sha256 {
                    return Err(ObjectError::Corruption(
                        "upload source identity changed".into(),
                    ));
                }
                (sha256, lease)
            }
        };
        // Bytes owns the immutable source; it stays alive through actual send completion.
        let payload = body.0.clone().into();
        let result = tokio::time::timeout(
            self.limits.timeout,
            self.backend.put_opts(&path, payload, mode.into()),
        )
        .await
        .map_err(|_| ObjectError::OutcomeUnknown("write deadline".into()))?
        .map_err(|e| classify(e, true))?;
        let version = self
            .version_tag(result.e_tag, result.version)
            .map_err(|e| ObjectError::OutcomeUnknown(e.to_string()))?;
        Ok(ObjectIdentity {
            key,
            version,
            length,
            sha256,
        })
    }

    /// Reopen a caller-owned immutable file and verify exact bytes before upload.
    /// At most max_object_bytes is buffered, under the same I/O budget. No
    /// multipart publication or unbounded read-all is used. The caller retains
    /// the artifact and must use the same length/digest for every logical retry.
    pub async fn put_file(
        &self,
        key: ObjectKey,
        path: &Path,
        length: usize,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        let lease = self.acquire(length).await?;
        let path = path.to_owned();
        let (body, lease) = tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut file =
                std::fs::File::open(path).map_err(|e| ObjectError::InvalidInput(e.to_string()))?;
            let metadata = file
                .metadata()
                .map_err(|e| ObjectError::InvalidInput(e.to_string()))?;
            if !metadata.is_file() || metadata.len() != length as u64 {
                return Err(ObjectError::Corruption(
                    "upload source length or file type".into(),
                ));
            }
            let mut body = Vec::new();
            body.try_reserve_exact(length)
                .map_err(|_| ObjectError::ResourceExhausted)?;
            let mut chunk = [0_u8; 16 * 1024];
            loop {
                let n = file
                    .read(&mut chunk)
                    .map_err(|e| ObjectError::InvalidInput(e.to_string()))?;
                if n == 0 {
                    break;
                }
                if n > length.saturating_sub(body.len()) {
                    return Err(ObjectError::Corruption("upload source grew".into()));
                }
                body.extend_from_slice(&chunk[..n]);
            }
            if body.len() != length {
                return Err(ObjectError::Corruption(
                    "upload source identity changed".into(),
                ));
            }
            Ok::<_, ObjectError>((ObjectBytes::new(body, length)?, lease))
        })
        .await
        .map_err(|e| ObjectError::InvalidInput(format!("file worker failed: {e}")))??;
        self.put_inner(
            key,
            body,
            WriteCondition::IfAbsent,
            lease,
            BodyDigest::Expect(sha256),
        )
        .await
    }

    /// Seal new entry and join all entered calls, including queued I/O budgets.
    pub async fn close(&self) {
        let mut changed = self.shared.changed.subscribe();
        {
            self.shared
                .gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .closed = true;
        }
        loop {
            if self
                .shared
                .gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active
                == 0
            {
                return;
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }
}

impl MetadataObjects for S3Store {
    fn supports_pinned_range(&self) -> bool {
        true
    }

    fn sibling(self: &Arc<Self>) -> Result<Arc<Self>, ObjectError> {
        S3Store::sibling(self).map(Arc::new)
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        S3Store::read(self, target, limit).await
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        S3Store::read_bounded(self, target, limit).await
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        S3Store::read_range(self, pin, start, end, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        S3Store::put(self, key, bytes, condition).await
    }

    async fn close(&self) {
        S3Store::close(self).await
    }
}

fn classify(error: object_store_client::Error, writing: bool) -> ObjectError {
    use std::error::Error as _;

    use object_store_client::Error as E;
    use object_store_client::client::{HttpError, HttpErrorKind};
    let message = error.to_string();
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    let mut transient = false;
    while let Some(e) = cause {
        if let Some(http) = e.downcast_ref::<HttpError>() {
            if http
                .source()
                .is_some_and(|source| source.downcast_ref::<RangeIgnored>().is_some())
            {
                return ObjectError::Unsupported("S3 endpoint ignored Range".into());
            }
            transient = matches!(
                http.kind(),
                HttpErrorKind::Connect
                    | HttpErrorKind::Request
                    | HttpErrorKind::Timeout
                    | HttpErrorKind::Interrupted
            );
            break;
        }
        cause = e.source();
    }
    match error {
        E::NotFound { source, .. } => {
            // An absent bucket is configuration failure, not an absent object.
            if source.to_string().contains("NoSuchBucket") || writing {
                ObjectError::Configuration(message)
            } else {
                ObjectError::NotFound
            }
        }
        E::Precondition { .. } | E::AlreadyExists { .. } => ObjectError::PreconditionFailed,
        E::PermissionDenied { .. } | E::Unauthenticated { .. } => {
            ObjectError::Authorization(message)
        }
        E::NotSupported { .. } | E::NotImplemented { .. } => ObjectError::Unsupported(message),
        E::InvalidPath { .. } => ObjectError::InvalidInput(message),
        _ if transient && writing => ObjectError::OutcomeUnknown(message),
        _ if transient => ObjectError::Transient(message),
        E::UnknownConfigurationKey { .. } => ObjectError::Configuration(message),
        _ => ObjectError::Unclassified {
            writing,
            reason: message,
        },
    }
}

// The upstream status-bearing retry error is private. Classify retryable HTTP
// statuses at its public connector boundary, before that type erases the status.
#[derive(Debug)]
struct ClassifiedConnector(object_store_client::client::HttpClient);
impl object_store_client::client::HttpConnector for ClassifiedConnector {
    fn connect(
        &self,
        _options: &ClientOptions,
    ) -> object_store_client::Result<object_store_client::client::HttpClient> {
        Ok(self.0.clone())
    }
}
#[derive(Debug, thiserror::Error)]
#[error("S3 endpoint ignored Range")]
struct RangeIgnored;

fn is_aws_metadata_host(host: Option<&str>) -> bool {
    matches!(
        host,
        Some("169.254.169.254" | "169.254.170.2" | "[fd00:ec2::254]" | "fd00:ec2::254")
    )
}

#[derive(Debug)]
struct ClassifiedHttp {
    metrics: Arc<TransportMetrics>,
    inner: object_store_client::client::HttpClient,
    allow_http: bool,
}
impl object_store_client::client::HttpService for ClassifiedHttp {
    fn call<'life0, 'async_trait>(
        &'life0 self,
        request: object_store_client::client::HttpRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        object_store_client::client::HttpResponse,
                        object_store_client::client::HttpError,
                    >,
                > + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            use object_store_client::client::{HttpError, HttpErrorKind};
            if !self.allow_http
                && request.uri().scheme_str() == Some("http")
                && !is_aws_metadata_host(request.uri().host())
            {
                return Err(HttpError::new(
                    HttpErrorKind::Unknown,
                    std::io::Error::other(format!(
                        "plain HTTP is not allowed for non-metadata URI {}",
                        request.uri()
                    )),
                ));
            }
            let ranged = request.headers().contains_key("range");
            let attempt = (!is_aws_metadata_host(request.uri().host()))
                .then(|| self.metrics.dispatch(&request));
            let response = self.inner.execute(request).await;
            if let Some(attempt) = attempt {
                attempt.finish(response.as_ref().ok().map(|r| r.status().as_u16()));
            }
            let response = response?;
            if ranged && response.status().is_success() && response.status().as_u16() != 206 {
                return Err(HttpError::new(HttpErrorKind::Unknown, RangeIgnored));
            }
            if response.status().is_server_error() || response.status().as_u16() == 429 {
                return Err(HttpError::new(
                    HttpErrorKind::Request,
                    std::io::Error::other(format!("S3 status {}", response.status())),
                ));
            }
            Ok(response)
        })
    }
}

#[cfg(test)]
mod classification_tests {
    use object_store_client::client::{HttpError, HttpErrorKind};

    use super::*;
    #[test]
    fn known_transport_kinds_and_unknown_effects_remain_distinct() {
        for kind in [
            HttpErrorKind::Connect,
            HttpErrorKind::Request,
            HttpErrorKind::Timeout,
            HttpErrorKind::Interrupted,
        ] {
            for writing in [false, true] {
                let e = object_store_client::Error::Generic {
                    store: "S3",
                    source: Box::new(HttpError::new(kind, std::io::Error::other("injected"))),
                };
                assert!(matches!(
                    (writing, classify(e, writing)),
                    (false, ObjectError::Transient(_)) | (true, ObjectError::OutcomeUnknown(_))
                ));
            }
        }
        for writing in [false, true] {
            let e = object_store_client::Error::Generic {
                store: "S3",
                source: Box::new(std::io::Error::other("unrecognized")),
            };
            assert!(
                matches!(classify(e, writing), ObjectError::Unclassified { writing: actual, .. } if actual == writing)
            );
        }
    }

    #[test]
    fn aws_metadata_hosts_are_recognized_for_imds_http() {
        for allowed in [
            Some("169.254.169.254"),
            Some("169.254.170.2"),
            Some("[fd00:ec2::254]"),
            Some("fd00:ec2::254"),
        ] {
            assert!(is_aws_metadata_host(allowed), "should allow {allowed:?}");
        }
        for rejected in [
            None,
            Some("s3.ap-southeast-2.amazonaws.com"),
            Some("127.0.0.1"),
            Some("example.com"),
        ] {
            assert!(
                !is_aws_metadata_host(rejected),
                "should reject {rejected:?}"
            );
        }
    }
}

#[cfg(test)]
mod version_tag_tests {
    use super::*;

    /// Directory parents are sized with this bound before child packs upload.
    #[test]
    fn version_tag_bound_covers_escaped_maximum_fields() {
        let scope = "http://127.0.0.1:18334/bucket/prefix";
        let token = serde_json::to_string(&ObjectVersionTag {
            scope: scope.into(),
            etag: "\"".repeat(ETAG_MAX_BYTES),
            version: Some("\"".repeat(VERSION_ID_MAX_BYTES)),
        })
        .unwrap();
        assert!(token.len() <= version_tag_bound(scope));
        assert!(version_tag_bound(scope) < crate::storage::analytics::OBJECT_STRING_CAP);
    }
}
