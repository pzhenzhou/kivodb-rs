use std::path::Path;
use std::sync::{Arc, Mutex};

use futures_util::TryStreamExt;
use object_store_client::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store_client::{
    ClientOptions, GetOptions, ObjectStore, ObjectStoreExt, PutMode, RetryConfig, UpdateVersion,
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
struct Token {
    scope: String,
    etag: String,
    version: Option<String>,
}
struct Gate {
    closed: bool,
    active: usize,
}
struct Shared {
    gate: Mutex<Gate>,
    changed: watch::Sender<usize>,
}
struct Entered(Arc<Shared>);
struct RequestLease {
    _entered: Entered,
    _slot: OwnedSemaphorePermit,
    _bytes: Option<OwnedSemaphorePermit>,
}

/// Raw ETag and version-ID lengths that a token may carry. S3 documents
/// version IDs of at most 1,024 bytes; ETags are quoted digests far below 128.
const ETAG_MAX_BYTES: usize = 128;
const VERSION_ID_MAX_BYTES: usize = 1024;

/// Longest version token that `token` can produce for `scope`. JSON escaping
/// at most doubles the printable ETag and version-ID characters.
pub(crate) fn version_token_bound(scope: &str) -> usize {
    serde_json::to_string(&Token {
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
// Blocking jobs retain the request and byte leases even if their observer drops.
async fn hash_bytes(
    body: ObjectBytes,
    lease: RequestLease,
) -> Result<([u8; 32], RequestLease), ObjectError> {
    tokio::task::spawn_blocking(move || (digest(body.as_slice()), lease))
        .await
        .map_err(|e| ObjectError::Corruption(format!("hash worker failed: {e}")))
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
        let client = ClientOptions::new()
            .with_timeout(limits.timeout)
            .with_connect_timeout(limits.timeout)
            .with_allow_http(config.endpoint.starts_with("http://"));
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .with_http_connector(ClassifiedConnector)
            .with_virtual_hosted_style_request(!config.force_path_style)
            .with_client_options(client)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(RetryConfig {
                max_retries: 0,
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
        let backend = builder
            .build()
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        let prefix = config.prefix.trim_end_matches('/').to_owned();
        if !prefix.is_empty() {
            ObjectKey::new(prefix.clone())?;
        }
        let scope = format!("{}/{}/{}", config.endpoint, config.bucket, prefix);
        Ok(Self {
            backend,
            prefix,
            scope,
            slots: Arc::new(Semaphore::new(limits.concurrent_requests)),
            data_slots: Arc::new(Semaphore::new(1)),
            bytes: Arc::new(Semaphore::new(limits.io_bytes as usize)),
            limits,
            shared: Arc::new(Shared {
                gate: Mutex::new(Gate {
                    closed: false,
                    active: 0,
                }),
                changed: watch::channel(0).0,
            }),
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

    fn token(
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
        let token = serde_json::to_string(&Token {
            scope: self.scope.clone(),
            etag,
            version,
        })
        .map_err(|e| ObjectError::Corruption(e.to_string()))?;
        // Directory pages are sized with `version_bytes`; never exceed it.
        if token.len() > self.version_bytes() {
            return Err(ObjectError::Unsupported(
                "version token exceeds its bound".into(),
            ));
        }
        Ok(ObjectVersion(token))
    }

    fn decode_token(&self, version: &ObjectVersion) -> Result<Token, ObjectError> {
        let token: Token = serde_json::from_str(&version.0)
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

    pub async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let lease = self.acquire(limit).await?;
        tokio::time::timeout(self.limits.timeout, self.read_inner(target, limit, lease))
            .await
            .map_err(|_| ObjectError::Transient("read deadline".into()))?
    }

    async fn read_inner(
        &self,
        target: ReadTarget,
        limit: usize,
        lease: RequestLease,
    ) -> Result<Object, ObjectError> {
        let key = target.key().clone();
        let mut options = GetOptions::default();
        if let ReadTarget::Pinned(ref pin) = target {
            if pin.length > limit as u64 {
                return Err(ObjectError::ResourceExhausted);
            }
            let token = self.decode_token(&pin.version)?;
            options.if_match = Some(token.etag);
            options.version = token.version;
        }
        let result = self
            .backend
            .get_opts(&self.path(&key)?, options)
            .await
            .map_err(|e| classify(e, false))?;
        if result.meta.size > limit as u64 {
            return Err(ObjectError::ResourceExhausted);
        }
        let length = result.meta.size;
        let version = self.token(result.meta.e_tag.clone(), result.meta.version.clone())?;
        let mut body = Vec::new();
        let mut stream = result.into_stream();
        while let Some(chunk) = stream.try_next().await.map_err(|e| classify(e, false))? {
            if chunk.len() > limit.saturating_sub(body.len()) {
                return Err(ObjectError::ResourceExhausted);
            }
            body.try_reserve(chunk.len())
                .map_err(|_| ObjectError::ResourceExhausted)?;
            body.extend_from_slice(&chunk);
        }
        if body.len() as u64 != length {
            return Err(ObjectError::Corruption("response length".into()));
        }
        let body = ObjectBytes::new(body, limit)?;
        let (sha256, _lease) = hash_bytes(body.clone(), lease).await?;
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
        Ok(Object {
            identity,
            bytes: body,
        })
    }

    /// Upper bound of every version token this store returns.
    pub fn version_bytes(&self) -> usize {
        version_token_bound(&self.scope)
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
        let mut lease = self.acquire(64 << 10).await?;
        let result = self
            .backend
            .get_opts(&self.path(&key)?, GetOptions::default())
            .await
            .map_err(|e| classify(e, false))?;
        if result.meta.size != length {
            return Err(ObjectError::Conflict("immutable object length".into()));
        }
        let version = self.token(result.meta.e_tag.clone(), result.meta.version.clone())?;
        let mut stream = result.into_stream();
        let mut hash = Sha256::new();
        let mut received = 0_u64;
        while let Some(chunk) = stream.try_next().await.map_err(|e| classify(e, false))? {
            received = received.saturating_add(chunk.len() as u64);
            if received > length {
                return Err(ObjectError::Corruption("data response grew".into()));
            }
            (hash, lease) = tokio::task::spawn_blocking(move || {
                hash.update(&chunk);
                (hash, lease)
            })
            .await
            .map_err(|e| ObjectError::Corruption(format!("data verification worker: {e}")))?;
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
                let t = self.decode_token(&v)?;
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
            BodyDigest::Compute => hash_bytes(body.clone(), lease).await?,
            BodyDigest::Expect(expected) => {
                let (sha256, lease) = hash_bytes(body.clone(), lease).await?;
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
            .token(result.e_tag, result.version)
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
fn classify(error: object_store_client::Error, writing: bool) -> ObjectError {
    use object_store_client::Error as E;
    use object_store_client::client::{HttpError, HttpErrorKind};
    let message = error.to_string();
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    let mut transient = false;
    while let Some(e) = cause {
        if let Some(http) = e.downcast_ref::<HttpError>() {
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
struct ClassifiedConnector;
impl object_store_client::client::HttpConnector for ClassifiedConnector {
    fn connect(
        &self,
        options: &ClientOptions,
    ) -> object_store_client::Result<object_store_client::client::HttpClient> {
        use object_store_client::client::{HttpClient, ReqwestConnector};
        Ok(HttpClient::new(ClassifiedHttp(
            ReqwestConnector::default().connect(options)?,
        )))
    }
}
#[derive(Debug)]
struct ClassifiedHttp(object_store_client::client::HttpClient);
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
            let response = self.0.execute(request).await?;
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
}

#[cfg(test)]
mod version_token_tests {
    use super::*;

    /// Directory parents are sized with this bound before child packs upload.
    #[test]
    fn version_token_bound_covers_escaped_maximum_fields() {
        let scope = "http://127.0.0.1:18334/bucket/prefix";
        let token = serde_json::to_string(&Token {
            scope: scope.into(),
            etag: "\"".repeat(ETAG_MAX_BYTES),
            version: Some("\"".repeat(VERSION_ID_MAX_BYTES)),
        })
        .unwrap();
        assert!(token.len() <= version_token_bound(scope));
        assert!(version_token_bound(scope) < crate::storage::analytics::OBJECT_STRING_CAP);
    }
}

impl MaintenanceObjects for S3Store {
    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> futures_util::future::BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            if limit == 0 || limit > 1000 {
                return Err(ObjectError::InvalidInput("list page limit".into()));
            }
            let boundary = format!("{}/", prefix.as_str());
            if after
                .as_ref()
                .is_some_and(|k| !k.as_str().starts_with(&boundary))
            {
                return Err(ObjectError::InvalidInput(
                    "foreign list continuation".into(),
                ));
            }
            let _lease = self.acquire(1 << 20).await?;
            let path = self.path(&prefix)?;
            let after_path = after.as_ref().map(|key| self.path(key)).transpose()?;
            let mut stream = match &after_path {
                Some(offset) => self.backend.list_with_offset(Some(&path), offset),
                None => self.backend.list(Some(&path)),
            };
            tokio::time::timeout(self.limits.timeout, async {
                let mut objects = Vec::with_capacity(limit);
                while objects.len() < limit {
                    let Some(meta) = stream.try_next().await.map_err(|e| classify(e, false))?
                    else {
                        break;
                    };
                    let full = meta.location.as_ref();
                    let relative = if self.prefix.is_empty() {
                        full
                    } else {
                        full.strip_prefix(&format!("{}/", self.prefix))
                            .ok_or_else(|| ObjectError::Corruption("list scope".into()))?
                    };
                    if !relative.starts_with(&boundary) {
                        continue;
                    }
                    let key = ObjectKey::new(relative)?;
                    if after.as_ref().is_some_and(|a| key.as_str() <= a.as_str())
                        || objects
                            .last()
                            .is_some_and(|a: &ListedObject| key.as_str() <= a.key.as_str())
                    {
                        return Err(ObjectError::Corruption("list order".into()));
                    }
                    objects.push(ListedObject {
                        key,
                        version: self.token(meta.e_tag, meta.version)?,
                        length: meta.size,
                    });
                }
                let after = (objects.len() == limit).then(|| objects.last().unwrap().key.clone());
                Ok(ObjectPage { objects, after })
            })
            .await
            .map_err(|_| ObjectError::Transient("list deadline".into()))?
        })
    }

    fn delete(
        self: Arc<Self>,
        object: ListedObject,
        deadline: tokio::time::Instant,
    ) -> futures_util::future::BoxFuture<'static, Result<(), ObjectError>> {
        Box::pin(async move {
            let entered = self.enter()?;
            let (send, receive) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let _entered = entered;
                let result = async {
                    let _slot =
                        tokio::time::timeout_at(deadline, self.slots.clone().acquire_owned())
                            .await
                            .map_err(|_| {
                                ObjectError::Transient("delete admission deadline".into())
                            })?
                            .map_err(|_| ObjectError::Closed)?;
                    let path = self.path(&object.key)?;
                    let expected = self.decode_token(&object.version)?;
                    let head = match tokio::time::timeout_at(
                        deadline.min(tokio::time::Instant::now() + self.limits.timeout),
                        self.backend.head(&path),
                    )
                    .await
                    {
                        Ok(Ok(meta)) => meta,
                        Ok(Err(object_store_client::Error::NotFound { .. })) => return Ok(()),
                        Ok(Err(error)) => return Err(classify(error, false)),
                        Err(_) => {
                            return Err(ObjectError::Transient("delete identity deadline".into()));
                        }
                    };
                    if head.e_tag.as_ref() != Some(&expected.etag)
                        || head.size != object.length
                        || expected
                            .version
                            .as_ref()
                            .is_some_and(|v| head.version.as_ref() != Some(v))
                    {
                        return Err(ObjectError::Conflict("delete immutable identity".into()));
                    }
                    // The backend has no conditional-delete API. The consumer's
                    // exclusive retirement proof and never-reused key bridge this gap.
                    match tokio::time::timeout_at(
                        deadline.min(tokio::time::Instant::now() + self.limits.timeout),
                        self.backend.delete(&path),
                    )
                    .await
                    {
                        Ok(Ok(())) | Ok(Err(object_store_client::Error::NotFound { .. })) => Ok(()),
                        Ok(Err(error)) => Err(classify(error, true)),
                        Err(_) => Err(ObjectError::OutcomeUnknown("delete deadline".into())),
                    }
                }
                .await;
                let _ = send.send(result);
            });
            receive
                .await
                .map_err(|_| ObjectError::OutcomeUnknown("delete owner lost".into()))?
        })
    }
}
