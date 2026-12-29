//! Owned local encoding and create-only upload. No manifest authority lives here.
use std::fs::File;
use std::future::Future;
use std::io::{Error, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::{fs, io, mem};

use tokio::sync::{oneshot, watch};
use tokio::task::JoinError;
use tokio::time::Instant;
use tokio::{task, time};
use vortex::io::{IoBuf, VortexWrite};

use super::{FormatError, ObjectKind, ObjectRef};
use crate::common::config::FileWriteConfig;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::{
    MaintenanceObjects, MetadataObjects, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    S3Store, VerifiedBytes,
};
use crate::protection::Output;
use crate::resources::{Claim, Lease, Ledger, WorkLimit};
use crate::storage::StorageError;

/// The storage consumer requires independent data PUT capacity and bounded verification.
pub trait DataObjects: MetadataObjects {
    /// Composition can attach physical reclamation to the database owner.
    /// A backend without this capability still supports graph maintenance.
    fn maintenance(self: Arc<Self>) -> Option<Arc<dyn MaintenanceObjects>> {
        None
    }
    /// Create `key` with `bytes` only when `key` is absent. The digest in
    /// `bytes` was computed from these exact bytes, so the backend does not
    /// hash them again.
    fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    /// Read the existing object at `key` and confirm its length and SHA-256
    /// digest. The upload owner calls this after an unknown or conflicting
    /// create to decide whether an earlier attempt stored the same bytes.
    /// Returns `NotFound` when the object is absent and `Conflict` when its
    /// length or digest differs.
    fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    /// Upper bound of the version tags that uploads return. Directory
    /// parents are sized with it before their child packs are uploaded.
    fn version_bytes(&self) -> usize {
        super::OBJECT_STRING_CAP
    }
}
impl DataObjects for S3Store {
    fn maintenance(self: Arc<Self>) -> Option<Arc<dyn MaintenanceObjects>> {
        Some(self)
    }

    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put_reserved_data(key, bytes).await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        self.verify_data(key, length, digest).await
    }

    fn version_bytes(&self) -> usize {
        self.version_tag_bytes()
    }
}

#[derive(Default)]
struct Gate {
    closed: bool,
    active: usize,
}
pub(crate) struct Registry {
    gate: Mutex<Gate>,
    changed: watch::Sender<usize>,
    debt: Mutex<Vec<CleanupDebt>>,
}
impl Default for Registry {
    fn default() -> Self {
        Self {
            gate: Mutex::new(Gate::default()),
            changed: watch::channel(0).0,
            debt: Mutex::new(Vec::new()),
        }
    }
}
/// A local file whose removal failed. Close retries the removal; the lease
/// stays charged until the removal succeeds.
struct CleanupDebt {
    path: PathBuf,
    _lease: Arc<Lease>,
    _growth: Option<Lease>,
}
#[must_use]
pub(crate) struct Active(Arc<Registry>);
impl Drop for Active {
    fn drop(&mut self) {
        let mut gate = self.0.gate.lock().unwrap_or_else(|e| e.into_inner());
        gate.active -= 1;
        self.0.changed.send_replace(gate.active);
    }
}
impl Registry {
    pub(crate) fn is_closed(&self) -> bool {
        self.gate.lock().unwrap_or_else(|e| e.into_inner()).closed
    }

    pub(crate) fn enter(self: &Arc<Self>) -> Result<Arc<Active>, EngineError> {
        let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.closed {
            return Err(EngineError::Closed);
        }
        gate.active += 1;
        Ok(Arc::new(Active(self.clone())))
    }

    fn record_debt(&self, path: PathBuf, lease: Arc<Lease>, growth: Option<Lease>) {
        self.debt
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(CleanupDebt {
                path,
                _lease: lease,
                _growth: growth,
            });
    }
}

/// Length and SHA-256 of a whole local file. Data files carry CRC32C per
/// segment inside the Vortex file; the whole digest confirms the upload.
struct FileDigest {
    length: u64,
    whole: [u8; 32],
}
/// A completed local artifact. The last source or transport owner removes the file.
#[must_use]
pub struct EncodedFile {
    pub(crate) closing: Option<ClosingReason>,
    pub(crate) dynamic_stats: Option<Vec<u8>>,
    pub(crate) dynamic_layout: Option<arrow_schema::DataType>,
    path: PathBuf,
    digest: FileDigest,
    rows: u64,
    lease: Arc<Lease>,
    registry: Arc<Registry>,
}
/// Local writer evidence. A recovered descriptor cannot prove an early flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClosingReason {
    EarlyFlush,
    RowLimit,
    MaterializeLimit,
    CanonicalByteLimit,
    EncodedByteLimit,
    SplitConstraint,
    Unknown,
}

impl EncodedFile {
    pub(crate) fn verified(&self) -> Result<Vec<u8>, EngineError> {
        use std::io::Read;
        let mut input = std::fs::File::open(self.path()).map_err(failure::io)?;
        if input.metadata().map_err(failure::io)?.len() != self.length() {
            return Err(failure::corrupt("staged file length"));
        }
        let mut bytes = vec![0; self.length() as usize];
        input.read_exact(&mut bytes).map_err(failure::io)?;
        Self::verify_digest(&bytes, self.digest())?;
        Ok(bytes)
    }

    pub(crate) fn verify_digest(bytes: &[u8], expected: [u8; 32]) -> Result<(), EngineError> {
        if crate::object_store::digest(bytes) != expected {
            return Err(failure::corrupt("staged file digest"));
        }
        Ok(())
    }

    /// Local path of the file. The file stays until the last owner drops this value.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Encoded length in bytes.
    pub fn length(&self) -> u64 {
        self.digest.length
    }

    /// Number of data rows in the file. Directory and selection artifacts report zero.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// SHA-256 digest of the whole file.
    pub fn digest(&self) -> [u8; 32] {
        self.digest.whole
    }
}
impl Drop for EncodedFile {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(&self.path)
            && error.kind() != ErrorKind::NotFound
        {
            self.registry
                .record_debt(self.path.clone(), self.lease.clone(), None);
        }
    }
}
#[must_use]
struct TempPath {
    path: PathBuf,
    lease: Arc<Lease>,
    /// Temporary bytes claimed while the file was written, beyond `lease`.
    growth: Option<Lease>,
    registry: Arc<Registry>,
    armed: bool,
}
impl Drop for TempPath {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Err(error) = fs::remove_file(&self.path)
            && error.kind() != ErrorKind::NotFound
        {
            self.registry
                .record_debt(self.path.clone(), self.lease.clone(), self.growth.take());
        }
    }
}

/// Canceling a observer cancels observation only. Close joins the owning tasks.
#[must_use]
pub struct PendingFileWrite<T> {
    result: oneshot::Receiver<Result<T, EngineError>>,
}
impl<T> PendingFileWrite<T> {
    #[cfg(test)]
    pub(crate) fn test_observer(result: oneshot::Receiver<Result<T, EngineError>>) -> Self {
        Self { result }
    }

    pub(crate) fn map<U: Send + 'static>(
        self,
        convert: impl FnOnce(T) -> Result<U, EngineError> + Send + 'static,
    ) -> PendingFileWrite<U>
    where
        T: Send + 'static,
    {
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let _ = reply.send(self.wait().await.and_then(convert));
        });
        PendingFileWrite { result }
    }

    pub(crate) async fn wait_mut(&mut self) -> Result<T, EngineError> {
        (&mut self.result)
            .await
            .map_err(|_| EngineError::ComponentFailed {
                component: "analytics file owner",
                reason: "completion owner lost".into(),
            })?
    }

    /// Wait for the owning task and return its result. Returns
    /// `ComponentFailed` when the owner ended without a result.
    pub async fn wait(self) -> Result<T, EngineError> {
        self.result
            .await
            .map_err(|_| EngineError::ComponentFailed {
                component: "analytics file owner",
                reason: "completion owner lost".into(),
            })?
    }
}
/// Output of an artifact codec: the encoded bytes and the codec's metadata.
pub(crate) struct ArtifactBytes<T> {
    pub bytes: Vec<u8>,
    pub metadata: T,
}
/// A completed artifact file and the metadata that its codec returned.
pub(crate) struct EncodedArtifact<T> {
    pub file: Arc<EncodedFile>,
    pub metadata: T,
}
/// Confirmed data. Publication remains the caller's responsibility.
pub struct UploadedFile {
    /// The confirmed data object.
    pub data: Arc<ObjectRef>,
    /// Number of rows in `data`.
    pub rows: u64,
}

struct UploadedArtifact {
    object: Arc<ObjectRef>,
    rows: u64,
}

#[derive(Clone, Default)]
pub(crate) struct UploadStats {
    pub objects: usize,
    pub bytes: u64,
    pub read_bytes: u64,
    pub attempt_bytes: u64,
    pub requests: u64,
    // Base, patch, PK delta, PK shard, other metadata.
    pub attempts_by_class: [u64; 5],
    pub admission_wait_us: u64,
    pub data_files: u64,
    pub shredded_data_files: u64,
    pub shred_workspace_skips: u64,
    pub last_key: String,
}
/// Best-effort read-cache warm-up hook called only after object storage
/// confirms an immutable upload.
pub(crate) trait ObjectCacheWarm: Send + Sync {
    fn warm(
        &self,
        object: Arc<ObjectRef>,
        kind: ObjectKind,
        bytes: crate::object_store::ObjectBytes,
        deadline: Option<tokio::time::Instant>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Encodes local analytics files for one history and uploads them create-only.
/// The writer owns the temporary files, upload quota, retries and Close of
/// every file it accepts.
pub struct FileWriter<S: DataObjects> {
    round: Option<Arc<crate::resources::encoding::EncodingRound>>,
    objects: Arc<S>,
    ledger: Arc<Ledger>,
    config: FileWriteConfig,
    artifact_bytes: u64,
    directory: PathBuf,
    identity: TableHistory,
    registry: Arc<Registry>,
    stats: Arc<Mutex<UploadStats>>,
    upload_work: Arc<Mutex<Option<Arc<WorkLimit>>>>,
    cache_warmer: Option<Arc<dyn ObjectCacheWarm>>,
}
impl UploadStats {
    /// Count remote attempts and the additional refill of Base and patch payloads.
    pub(crate) fn charged_bytes(&self) -> u64 {
        self.attempt_bytes
            .saturating_add(self.read_bytes)
            .saturating_add(self.attempts_by_class[0])
            .saturating_add(self.attempts_by_class[1])
    }
}

impl<S: DataObjects> FileWriter<S> {
    pub(crate) fn new(
        objects: Arc<S>,
        ledger: Arc<Ledger>,
        config: FileWriteConfig,
        directory: PathBuf,
        identity: TableHistory,
    ) -> Result<Arc<Self>, EngineError> {
        config.validate().map_err(invalid)?;
        Ok(Arc::new(Self {
            round: None,
            objects,
            ledger,
            artifact_bytes: config.file_bytes,
            config,
            directory,
            identity,
            registry: Arc::new(Registry::default()),
            stats: Arc::new(Mutex::new(UploadStats::default())),
            upload_work: Arc::new(Mutex::new(None)),
            cache_warmer: None,
        }))
    }

    /// Attach a best-effort read-cache warmer invoked after confirmed uploads.
    pub(crate) fn with_cache_warmer(&self, warmer: Arc<dyn ObjectCacheWarm>) -> Arc<Self> {
        Arc::new(Self {
            round: self.round.clone(),
            objects: self.objects.clone(),
            ledger: self.ledger.clone(),
            artifact_bytes: self.artifact_bytes,
            config: self.config.clone(),
            directory: self.directory.clone(),
            identity: self.identity.clone(),
            registry: self.registry.clone(),
            stats: self.stats.clone(),
            upload_work: self.upload_work.clone(),
            cache_warmer: Some(warmer),
        })
    }

    /// Use the checkpoint transport and binary artifact limit at handoff.
    /// One PK delta covers all output files. Keep the per-file Vortex cap,
    /// resource owner, upload allowance and Close registry of the rewrite.
    pub(crate) fn for_publication(&self, checkpoint: &Self) -> Arc<Self> {
        self.scoped(
            checkpoint.objects.clone(),
            self.round.clone(),
            checkpoint.artifact_bytes,
        )
    }

    pub(crate) fn enter_mandatory_encode(&self) -> Option<crate::resources::MandatoryEncode<'_>> {
        (self.config.jobs == 1 && self.round.as_ref().is_some_and(|round| !round.optional()))
            .then(|| self.ledger.enter_mandatory_encode())
    }

    async fn compute(
        &self,
        encoder: bool,
    ) -> Result<Option<crate::resources::pressure::Compute>, EngineError> {
        match &self.round {
            Some(round) => {
                round
                    .compute(encoder, || {
                        self.config.jobs == 1 && self.ledger.mandatory_encoder_waiting()
                    })
                    .await
            }
            None => Ok(None),
        }
    }

    pub(crate) fn for_round(
        &self,
        round: Arc<crate::resources::encoding::EncodingRound>,
    ) -> Arc<Self> {
        self.scoped(self.objects.clone(), Some(round), self.artifact_bytes)
    }

    fn scoped(
        &self,
        objects: Arc<S>,
        round: Option<Arc<crate::resources::encoding::EncodingRound>>,
        artifact_bytes: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            artifact_bytes,
            round,
            objects,
            ledger: self.ledger.clone(),
            config: self.config.clone(),
            directory: self.directory.clone(),
            identity: self.identity.clone(),
            registry: self.registry.clone(),
            stats: self.stats.clone(),
            upload_work: self.upload_work.clone(),
            cache_warmer: self.cache_warmer.clone(),
        })
    }

    pub(crate) fn charge_rebase_read(&self, bytes: u64) -> Result<(), EngineError> {
        let mut stats = self
            .stats
            .lock()
            .map_err(|_| failure::corrupt("file read statistics poisoned"))?;
        stats.read_bytes = stats.read_bytes.saturating_add(bytes);
        Ok(())
    }

    pub(crate) fn upload_stats(&self) -> UploadStats {
        self.stats
            .lock()
            .expect("file upload statistics poisoned")
            .clone()
    }

    pub(crate) fn limit_upload_work(&self, limit: Arc<WorkLimit>) -> Result<(), EngineError> {
        *self
            .upload_work
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "file upload budget",
                reason: "poisoned lock".into(),
            })? = Some(limit);
        Ok(())
    }

    fn charge_upload(&self, bytes: u64) -> Result<(), EngineError> {
        let limit = self
            .upload_work
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "file upload budget",
                reason: "poisoned lock".into(),
            })?
            .clone();
        if let Some(limit) = limit {
            limit.charge(bytes)?;
        }
        Ok(())
    }

    pub(crate) fn reset_upload_stats(&self) {
        *self.upload_work.lock().expect("file upload budget lock") = None;
        *self.stats.lock().expect("file upload statistics poisoned") = UploadStats::default();
    }

    fn discretionary_limit(&self, limit: u64) -> u64 {
        if self.round.as_ref().is_some_and(|round| round.optional()) {
            limit - limit / (self.config.jobs as u64).max(2)
        } else {
            limit
        }
    }

    fn reserve(&self, mut claims: Vec<Claim>, phase: &'static str) -> Result<Lease, EngineError> {
        for claim in &mut claims {
            if claim.key.history.is_none()
                && matches!(claim.key.dimension, "file temporary" | "file metadata")
            {
                claim.limit = self.discretionary_limit(claim.limit);
            }
        }
        self.ledger.reserve(&mut self.ledger.lock(), claims, phase)
    }

    pub(crate) fn reserve_artifact_metadata(&self, bytes: u64) -> Result<Arc<Lease>, EngineError> {
        self.reserve(
            vec![Claim::global(
                "file metadata",
                bytes,
                self.config.footer_bytes * self.config.jobs as u64,
            )],
            "pack dependency metadata",
        )
        .map(Arc::new)
    }

    /// Resident file metadata is charged to both its history and the shared pool.
    pub(crate) fn reserve_file_metadata(&self, bytes: u64) -> Result<Arc<Lease>, EngineError> {
        let limit = self.config.footer_bytes * self.config.jobs as u64;
        self.reserve(
            vec![
                Claim::global("file metadata", bytes, limit),
                Claim::history("file metadata", &self.identity, bytes, limit),
            ],
            "resident file metadata",
        )
        .map(Arc::new)
    }

    /// Read one pinned control object. The caller owns the decoded-byte lease.
    pub(crate) async fn read_metadata_before(
        &self,
        identity: ObjectIdentity,
        max_bytes: usize,
        deadline: Instant,
    ) -> Result<VerifiedBytes, EngineError> {
        let _active = self.registry.enter()?;
        let object = time::timeout_at(
            deadline,
            self.objects
                .read(ReadTarget::Pinned(identity.clone()), max_bytes),
        )
        .await
        .map_err(|_| EngineError::MaintenanceDeadline {
            phase: "retirement metadata read",
        })??;
        if object.identity != identity || object.bytes.as_slice().len() as u64 != identity.length {
            return Err(failure::corrupt("retirement metadata identity"));
        }
        let bytes = VerifiedBytes::hash(object.bytes);
        if bytes.sha256() != identity.sha256 {
            return Err(failure::corrupt("retirement metadata digest"));
        }
        Ok(bytes)
    }

    pub(crate) fn objects(&self) -> Arc<S> {
        self.objects.clone()
    }

    pub(crate) fn registry(&self) -> Arc<Registry> {
        self.registry.clone()
    }

    /// Seal submission and drain accepted file work.
    pub async fn close(&self) -> Result<(), EngineError> {
        self.registry.close().await
    }
}
impl Registry {
    pub(crate) fn releasable(&self) -> bool {
        self.gate.lock().unwrap_or_else(|e| e.into_inner()).active == 0
            && self
                .debt
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
    }

    pub(crate) fn seal(&self) {
        self.gate.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
    }

    /// Seal submission, drain real workers and retry deferred local cleanup.
    pub(crate) async fn close(self: &Arc<Self>) -> Result<(), EngineError> {
        let mut changed = self.changed.subscribe();
        self.gate.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        loop {
            if self.gate.lock().unwrap_or_else(|e| e.into_inner()).active == 0 {
                break;
            }
            changed.changed().await.map_err(invalid)?;
        }
        let registry = self.clone();
        task::spawn_blocking(move || {
            let debt = mem::take(&mut *registry.debt.lock().unwrap_or_else(|e| e.into_inner()));
            let mut failure = None;
            for entry in debt {
                if let Err(error) = fs::remove_file(&entry.path)
                    && error.kind() != ErrorKind::NotFound
                {
                    failure = Some(local(error));
                    registry
                        .debt
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(entry);
                }
            }
            failure.map_or(Ok(()), Err)
        })
        .await
        .map_err(join_error)?
    }
}
struct VerifiedUpload {
    bytes: VerifiedBytes,
    children: Vec<ObjectIdentity>,
}

struct UploadOwner {
    _protection: Option<Arc<Output>>,
    bytes: Vec<u8>,
    _file: Arc<EncodedFile>,
    _lease: Lease,
    _active: Arc<Active>,
}
impl AsRef<[u8]> for UploadOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct MappedUploadOwner<B> {
    _protection: Option<Arc<Output>>,
    payload: B,
    _lease: Lease,
    _active: Arc<Active>,
}
impl<B: AsRef<[u8]>> AsRef<[u8]> for MappedUploadOwner<B> {
    fn as_ref(&self) -> &[u8] {
        self.payload.as_ref()
    }
}
/// Writes one local data file. Bytes up to `reserved` use the claim taken at
/// admission; the sink claims further bytes in `growth` before it writes them.
struct FileSink<'a> {
    file: File,
    bytes: u64,
    limit: u64,
    reserved: u64,
    growth: &'a mut Lease,
    failure: Option<EngineError>,
}
impl FileSink<'_> {
    fn io_result(&mut self, result: io::Result<()>) -> io::Result<()> {
        result.map_err(|error| {
            let returned = Error::new(error.kind(), error.to_string());
            self.failure = Some(local(error));
            returned
        })
    }
}
impl VortexWrite for FileSink<'_> {
    async fn write_all<B: IoBuf>(&mut self, bytes: B) -> io::Result<B> {
        if bytes.as_slice().len() as u64 > self.limit.saturating_sub(self.bytes) {
            self.failure = Some(EngineError::ResourceExhausted {
                resource: "analytics file limit",
            });
            return Err(Error::other("analytics file limit"));
        }
        let extra = (self.bytes + bytes.as_slice().len() as u64).saturating_sub(self.reserved);
        if extra > self.growth.amount("file temporary")
            && self
                .growth
                .resize("file temporary", extra, "file temporary growth")
                .is_err()
        {
            self.failure = Some(EngineError::ResourceExhausted {
                resource: "analytics temporary files",
            });
            return Err(Error::other("analytics temporary files"));
        }
        let result = self.file.write_all(bytes.as_slice());
        self.io_result(result)?;
        self.bytes += bytes.as_slice().len() as u64;
        Ok(bytes)
    }

    async fn flush(&mut self) -> io::Result<()> {
        let result = self.file.flush();
        self.io_result(result)
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        let result = self.file.flush();
        self.io_result(result)
    }
}
fn local(error: Error) -> EngineError {
    EngineError::LocalIo(Arc::new(error))
}
fn invalid(error: impl ToString) -> EngineError {
    EngineError::InvalidInput {
        reason: error.to_string(),
    }
}
fn join_error(error: JoinError) -> EngineError {
    EngineError::ComponentFailed {
        component: "analytics file worker",
        reason: error.to_string(),
    }
}
fn format_error(error: FormatError) -> EngineError {
    match error {
        FormatError::ResourceExhausted(_) => EngineError::ResourceExhausted {
            resource: "analytics format",
        },
        FormatError::Unsupported(_) => EngineError::Unsupported {
            operation: "analytics format",
        },
        e => EngineError::Corruption {
            reason: e.to_string(),
        },
    }
}
fn storage(error: StorageError) -> EngineError {
    match error {
        StorageError::Unsupported(_) => EngineError::Unsupported {
            operation: "flat Vortex input",
        },
        StorageError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "flat Vortex encoding",
        },
        e => invalid(e),
    }
}
fn object_ref(identity: ObjectIdentity, kind: ObjectKind) -> Result<Arc<ObjectRef>, EngineError> {
    ObjectRef::new(
        identity.key.as_str().into(),
        identity.version.0,
        identity.length,
        identity.sha256,
        kind,
    )
    .map(Arc::new)
    .map_err(format_error)
}

#[cfg(test)]
mod tests;

mod encode;
pub(crate) use encode::{EncodePurpose, RewritePolicy, admits};
#[cfg(test)]
pub(crate) use encode::{FILE_METADATA_BYTES, scratch_claim};
mod upload;

#[derive(Clone, Copy)]
pub(crate) enum DataRole {
    Base,
    Patch,
}
