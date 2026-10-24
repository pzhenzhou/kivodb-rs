//! Owned local encoding and create-only upload. No manifest authority lives here.
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, UInt64Array};
use tokio::sync::{oneshot, watch};
use vortex::VortexSessionDefault;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::io::{IoBuf, VortexWrite};
use vortex::session::VortexSession;

use super::integrity::{DataDigests, IntegrityRef, hash_encoded_file};
use super::{FormatError, ObjectKind, ObjectRef, references};
use crate::api::{EngineError, LogIdentity};
use crate::catalog::MetadataObjects;
use crate::common::config::{FileWriteConfig, FlatEncodingBound, FlatWriteLimits};
use crate::gc::Output;
use crate::object_store::{
    ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, S3Store, VerifiedBytes,
    WriteCondition,
};
use crate::resources::{Claim, Lease, Ledger};
use crate::storage::flat_probe::FlatInput;

/// The storage consumer requires independent data PUT capacity and bounded verification.
pub trait DataObjects: MetadataObjects {
    /// Composition can attach physical reclamation to the database owner.
    /// A backend without this capability still supports graph maintenance.
    fn maintenance(self: Arc<Self>) -> Option<Arc<dyn crate::object_store::MaintenanceObjects>> {
        None
    }
    fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> impl Future<Output = Result<ObjectIdentity, ObjectError>> + Send;
    /// Upper bound of the version tokens that uploads return. Directory
    /// parents are sized with it before their child packs are uploaded.
    fn version_bytes(&self) -> usize {
        super::OBJECT_STRING_CAP
    }
}
impl DataObjects for S3Store {
    fn maintenance(self: Arc<Self>) -> Option<Arc<dyn crate::object_store::MaintenanceObjects>> {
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
        S3Store::version_bytes(self)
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
    debt: Mutex<Vec<(PathBuf, Arc<Lease>)>>,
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
}

/// Data files publish integrity blocks. Directory and selection artifacts are
/// authenticated by their whole digest and per-page digests, so they hash once.
enum FileDigests {
    Data(DataDigests),
    Artifact { length: u64, whole: [u8; 32] },
}
/// A completed local artifact. The last source or transport owner removes the file.
pub struct EncodedFile {
    path: PathBuf,
    digests: FileDigests,
    rows: u64,
    lease: Arc<Lease>,
    registry: Arc<Registry>,
}
impl EncodedFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn length(&self) -> u64 {
        match &self.digests {
            FileDigests::Data(d) => d.length(),
            FileDigests::Artifact { length, .. } => *length,
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn digest(&self) -> [u8; 32] {
        match &self.digests {
            FileDigests::Data(d) => *d.whole_digest(),
            FileDigests::Artifact { whole, .. } => *whole,
        }
    }
}
impl Drop for EncodedFile {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            self.registry
                .debt
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((self.path.clone(), self.lease.clone()));
        }
    }
}
struct TempPath {
    path: PathBuf,
    lease: Arc<Lease>,
    registry: Arc<Registry>,
    armed: bool,
}
impl Drop for TempPath {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Err(error) = std::fs::remove_file(&self.path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            self.registry
                .debt
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((self.path.clone(), self.lease.clone()));
        }
    }
}

/// Canceling a ticket cancels observation only. Close joins the owning tasks.
pub struct FileTicket<T> {
    result: oneshot::Receiver<Result<T, EngineError>>,
}
impl<T> FileTicket<T> {
    pub(crate) fn map<U: Send + 'static>(
        self,
        convert: impl FnOnce(T) -> Result<U, EngineError> + Send + 'static,
    ) -> FileTicket<U>
    where
        T: Send + 'static,
    {
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let _ = reply.send(self.wait().await.and_then(convert));
        });
        FileTicket { result }
    }

    pub(crate) async fn wait_mut(&mut self) -> Result<T, EngineError> {
        (&mut self.result)
            .await
            .map_err(|_| EngineError::ComponentFailed {
                component: "analytics file owner",
                reason: "completion owner lost".into(),
            })?
    }

    pub async fn wait(self) -> Result<T, EngineError> {
        self.result
            .await
            .map_err(|_| EngineError::ComponentFailed {
                component: "analytics file owner",
                reason: "completion owner lost".into(),
            })?
    }
}
/// Confirmed data and its binary integrity descriptor. Publication remains the caller's responsibility.
pub struct UploadedFile {
    pub data: Arc<ObjectRef>,
    pub integrity: IntegrityRef,
    pub rows: u64,
}

struct UploadedArtifact {
    object: Arc<ObjectRef>,
    integrity: Option<IntegrityRef>,
    rows: u64,
}

#[derive(Clone, Default)]
pub(crate) struct UploadStats {
    pub objects: usize,
    pub bytes: u64,
    pub read_bytes: u64,
    pub attempt_bytes: u64,
    pub last_key: String,
}
pub struct FileWriter<S: DataObjects> {
    objects: Arc<S>,
    ledger: Arc<Ledger>,
    config: FileWriteConfig,
    directory: PathBuf,
    identity: LogIdentity,
    registry: Arc<Registry>,
    stats: Mutex<UploadStats>,
    upload_work: Mutex<Option<Arc<crate::resources::WorkLimit>>>,
}
impl<S: DataObjects> FileWriter<S> {
    pub(crate) fn new(
        objects: Arc<S>,
        ledger: Arc<Ledger>,
        config: FileWriteConfig,
        directory: PathBuf,
        identity: LogIdentity,
    ) -> Result<Arc<Self>, EngineError> {
        config.validate().map_err(invalid)?;
        Ok(Arc::new(Self {
            objects,
            ledger,
            config,
            directory,
            identity,
            registry: Arc::new(Registry::default()),
            stats: Mutex::new(UploadStats::default()),
            upload_work: Mutex::new(None),
        }))
    }

    pub(crate) fn upload_stats(&self) -> UploadStats {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn limit_upload_work(
        &self,
        limit: Arc<crate::resources::WorkLimit>,
    ) -> Result<(), EngineError> {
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
        *self.stats.lock().unwrap_or_else(|e| e.into_inner()) = UploadStats::default();
    }

    fn reserve(&self, claims: Vec<Claim>, phase: &'static str) -> Result<Lease, EngineError> {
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

    /// Read one pinned control object. The caller owns the decoded-byte lease.
    pub(crate) async fn read_metadata_before(
        &self,
        identity: ObjectIdentity,
        max_bytes: usize,
        deadline: tokio::time::Instant,
    ) -> Result<VerifiedBytes, EngineError> {
        let _active = self.registry.enter()?;
        let object = tokio::time::timeout_at(
            deadline,
            self.objects
                .read(ReadTarget::Pinned(identity.clone()), max_bytes),
        )
        .await
        .map_err(|_| EngineError::MaintenanceDeadline {
            phase: "retirement metadata read",
        })??;
        if object.identity != identity || object.bytes.as_slice().len() as u64 != identity.length {
            return Err(crate::checkpoint::corrupt("retirement metadata identity"));
        }
        tokio::task::spawn_blocking(move || {
            let _active = _active;
            let bytes = VerifiedBytes::hash(object.bytes);
            if bytes.sha256() != identity.sha256 {
                return Err(crate::checkpoint::corrupt("retirement metadata digest"));
            }
            Ok(bytes)
        })
        .await
        .map_err(join_error)?
    }

    /// Encode one domain-bound selection page. Its confirmed ObjectRef can then
    /// be supplied to SelectionDirectory::with_page before packing its ancestors.
    pub fn encode_selection(
        self: &Arc<Self>,
        page: super::row_selection::SelectionPage,
        caps: crate::common::config::ArtifactCaps,
    ) -> Result<FileTicket<Arc<EncodedFile>>, EngineError> {
        Ok(self
            .encode_artifact(caps.encoded, caps.decoded, move || {
                let (bytes, _) = page.encode(caps).map_err(format_error)?;
                Ok((bytes, ()))
            })?
            .map(|(file, ())| Ok(file)))
    }

    /// Encode a bounded binary artifact under the same temporary and CPU owner.
    /// The codec supplies a proven encoded bound and decoded scratch bound.
    pub(crate) fn encode_artifact<T: Send + 'static>(
        self: &Arc<Self>,
        bound: u64,
        scratch: u64,
        encode: impl FnOnce() -> Result<(Vec<u8>, T), EngineError> + Send + 'static,
    ) -> Result<FileTicket<(Arc<EncodedFile>, T)>, EngineError> {
        if bound == 0
            || bound > self.config.file_bytes
            || scratch.saturating_add(bound) > self.config.scratch_bytes
        {
            return Err(EngineError::ResourceExhausted {
                resource: "binary artifact encoding",
            });
        }
        let active = self.registry.enter()?;
        let mut lease = self.reserve(
            vec![
                Claim::global("file encoding jobs", 1, self.config.jobs as u64),
                Claim::global(
                    "file scratch",
                    scratch + bound,
                    self.config.scratch_bytes * self.config.jobs as u64,
                ),
                Claim::global(
                    "file temporary",
                    bound,
                    self.config.temporary_bytes * self.config.jobs as u64,
                ),
            ],
            "binary artifact encoding",
        )?;
        let temporary = Arc::new(lease.take("file temporary"));
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let held = active.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let _active = held;
                let _scratch = lease;
                let (bytes, metadata) = encode()?;
                if bytes.is_empty() || bytes.len() as u64 > bound {
                    return Err(EngineError::Corruption {
                        reason: "binary artifact bound violated".into(),
                    });
                }
                std::fs::create_dir_all(&owner.directory).map_err(local)?;
                let path = owner
                    .directory
                    .join(format!("{}.ipc", crate::common::identity::fresh_id()));
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(local)?;
                let mut guard = TempPath {
                    path: path.clone(),
                    lease: temporary.clone(),
                    registry: owner.registry.clone(),
                    armed: true,
                };
                file.write_all(&bytes).map_err(local)?;
                file.sync_all().map_err(local)?;
                if bytes.is_empty()
                    || bytes.len() as u64 > crate::common::config::ANALYTICS_DATA_MAX_BYTES
                {
                    return Err(format_error(FormatError::ResourceExhausted(
                        "encoded artifact length",
                    )));
                }
                let digests = FileDigests::Artifact {
                    length: bytes.len() as u64,
                    whole: crate::object_store::digest(&bytes),
                };
                guard.armed = false;
                drop(guard);
                // No observer can hold this private artifact yet. Shrinking
                // succeeds without acquiring capacity; failed writes retain
                // the original bound through their armed cleanup guard.
                let mut completed = Arc::try_unwrap(temporary)
                    .map_err(|_| invalid("escaped artifact reservation"))?;
                completed.resize(
                    "file temporary",
                    bytes.len() as u64,
                    "completed artifact bytes",
                )?;
                let artifact = Arc::new(EncodedFile {
                    path,
                    digests,
                    rows: 0,
                    lease: Arc::new(completed),
                    registry: owner.registry.clone(),
                });
                Ok((artifact, metadata))
            })
            .await
            .map_err(join_error)
            .and_then(|r| r);
            let _ = reply.send(joined);
            drop(active);
        });
        Ok(FileTicket { result })
    }

    /// Admit one immutable batch before any conversion or file allocation.
    pub fn encode(
        self: &Arc<Self>,
        batch: RecordBatch,
    ) -> Result<FileTicket<Vec<Arc<EncodedFile>>>, EngineError> {
        let shape = FlatInput::inspect(&batch).map_err(storage)?;
        let bound = FlatEncodingBound::derive(
            shape.retained_input,
            shape.array_nodes,
            shape.schema_bytes,
            shape.depth,
        )
        .map_err(invalid)?;
        let scratch = bound
            .scratch_bytes
            .saturating_add(shape.retained_input)
            .saturating_add(shape.array_elements.saturating_mul(16));
        let c = &self.config;
        if scratch > c.scratch_bytes
            || bound.footer_bytes > c.footer_bytes
            || shape.retained_input > c.input_bytes
        {
            return Err(EngineError::ResourceExhausted {
                resource: "analytics encoding shape",
            });
        }
        let active = self.registry.enter()?;
        let mut lease = self.reserve(
            vec![
                Claim::global("file encoding jobs", 1, c.jobs as u64),
                Claim::global(
                    "file input",
                    shape.retained_input,
                    c.input_bytes * c.jobs as u64,
                ),
                Claim::global("file scratch", scratch, c.scratch_bytes * c.jobs as u64),
                Claim::global(
                    "file footer",
                    bound.footer_bytes,
                    c.footer_bytes * c.jobs as u64,
                ),
                Claim::global(
                    "file temporary",
                    bound
                        .file_bytes
                        .saturating_mul(c.max_files as u64)
                        .min(c.temporary_bytes),
                    c.temporary_bytes * c.jobs as u64,
                ),
                Claim::global(
                    "file metadata",
                    c.max_files as u64 * (64 << 10),
                    c.footer_bytes * c.jobs as u64,
                ),
            ],
            "file encode",
        )?;
        let temporary = Arc::new(lease.take_many(&["file temporary", "file metadata"]));
        let owner = self.clone();
        let runtime = tokio::runtime::Handle::current();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let work_active = active.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let _active = work_active;
                let _lease = lease;
                owner.encode_blocking(batch, temporary, &runtime)
            })
            .await;
            let _ = reply.send(joined.map_err(join_error).and_then(|r| r));
            drop(active);
        });
        Ok(FileTicket { result })
    }

    fn encode_blocking(
        &self,
        batch: RecordBatch,
        temporary: Arc<Lease>,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Vec<Arc<EncodedFile>>, EngineError> {
        std::fs::create_dir_all(&self.directory).map_err(local)?;
        let session = runtime
            .block_on(async { VortexSession::default().with_handle(TokioRuntime::current()) });
        let mut output = Vec::new();
        let mut offset = 0;
        let mut remaining = temporary.amount("file temporary");
        while offset < batch.num_rows() {
            if output.len() == self.config.max_files {
                return Err(EngineError::ResourceExhausted {
                    resource: "analytics file count",
                });
            }
            let mut rows = batch.num_rows() - offset;
            loop {
                // take materializes only this row range; Arrow slices can retain the whole input.
                let indices =
                    UInt64Array::from_iter_values((offset..offset + rows).map(|n| n as u64));
                let compact =
                    arrow_select::take::take_record_batch(&batch, &indices).map_err(invalid)?;
                let shape = FlatInput::inspect(&compact).map_err(storage)?;
                let bound = FlatEncodingBound::derive(
                    shape.retained_input,
                    shape.array_nodes,
                    shape.schema_bytes,
                    shape.depth,
                )
                .map_err(invalid)?;
                let target = if rows == 1 {
                    self.config.file_bytes
                } else {
                    self.config.target_bytes
                };
                if bound.file_bytes > target {
                    if rows == 1 {
                        return Err(EngineError::ResourceExhausted {
                            resource: "single analytics row",
                        });
                    }
                    rows = rows.div_ceil(2);
                    continue;
                }
                if bound.file_bytes > remaining {
                    return Err(EngineError::ResourceExhausted {
                        resource: "analytics temporary files",
                    });
                }
                let path = self
                    .directory
                    .join(format!("{}.vortex", crate::common::identity::fresh_id()));
                let file = OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(local)?;
                let mut guard = TempPath {
                    path: path.clone(),
                    lease: temporary.clone(),
                    registry: self.registry.clone(),
                    armed: true,
                };
                let mut sink = FileSink {
                    file,
                    bytes: 0,
                    limit: bound.file_bytes.min(self.config.file_bytes),
                    failure: None,
                };
                runtime
                    .block_on(crate::storage::flat_probe::encode_bounded(
                        &session,
                        compact,
                        &mut sink,
                        FlatWriteLimits {
                            file_bytes: self.config.file_bytes,
                            scratch_bytes: self.config.scratch_bytes,
                            footer_bytes: self.config.footer_bytes,
                        },
                    ))
                    .map_err(|error| sink.failure.take().unwrap_or_else(|| storage(error)))?;
                sink.file.sync_all().map_err(local)?;
                let length = sink.bytes;
                sink.file.seek(SeekFrom::Start(0)).map_err(local)?;
                let digests = FileDigests::Data(
                    hash_encoded_file(&mut sink.file, length).map_err(integrity_error)?,
                );
                drop(sink);
                // The completed owner now has the same path and lease; disarm the temporary guard.
                let artifact = Arc::new(EncodedFile {
                    path: guard.path.clone(),
                    digests,
                    rows: rows as u64,
                    lease: temporary.clone(),
                    registry: self.registry.clone(),
                });
                guard.armed = false;
                remaining -= length;
                output.push(artifact);
                offset += rows;
                break;
            }
        }
        // The result is still private. Transfer every file to the completed
        // group's actual charge without a release/reacquire gap. Failed paths
        // retain the original upper bound through their TempPath cleanup debt.
        let empty = Arc::new(self.reserve(Vec::new(), "completed file handoff")?);
        for file in &mut output {
            Arc::get_mut(file)
                .ok_or_else(|| invalid("escaped private file"))?
                .lease = empty.clone();
        }
        let mut completed =
            Arc::try_unwrap(temporary).map_err(|_| invalid("escaped temporary reservation"))?;
        completed.resize(
            "file temporary",
            output.iter().map(|f| f.length()).sum(),
            "completed file bytes",
        )?;
        completed.resize(
            "file metadata",
            output.len() as u64 * (64 << 10),
            "completed file metadata",
        )?;
        let completed = Arc::new(completed);
        for file in &mut output {
            Arc::get_mut(file)
                .ok_or_else(|| invalid("escaped private file"))?
                .lease = completed.clone();
        }
        Ok(output)
    }

    /// Transfer a completed encoded file into this owner. The caller must stop mutating it.
    /// The worker verifies its declared length and digest before taking ownership by rename.
    pub fn take_encoded_file(
        self: &Arc<Self>,
        source: PathBuf,
        length: u64,
        digest: [u8; 32],
        rows: u64,
    ) -> Result<FileTicket<Arc<EncodedFile>>, EngineError> {
        if length == 0 || length > self.config.file_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "encoded file length",
            });
        }
        let active = self.registry.enter()?;
        let mut work = self.reserve(
            vec![
                Claim::global("file encoding jobs", 1, self.config.jobs as u64),
                Claim::global(
                    "file scratch",
                    256 << 10,
                    self.config.scratch_bytes * self.config.jobs as u64,
                ),
                Claim::global(
                    "file metadata",
                    64 << 10,
                    self.config.footer_bytes * self.config.jobs as u64,
                ),
                Claim::global(
                    "file temporary",
                    length,
                    self.config.temporary_bytes * self.config.jobs as u64,
                ),
            ],
            "take encoded file",
        )?;
        let lease = Arc::new(work.take_many(&["file temporary", "file metadata"]));
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let work_active = active.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let _active = work_active;
                let _work = work;
                let mut file = File::open(&source).map_err(local)?;
                let digests = hash_encoded_file(&mut file, length).map_err(integrity_error)?;
                if digests.whole_digest() != &digest {
                    return Err(EngineError::Corruption {
                        reason: "encoded source digest changed".into(),
                    });
                }
                drop(file);
                std::fs::create_dir_all(&owner.directory).map_err(local)?;
                let path = owner
                    .directory
                    .join(format!("{}.encoded", crate::common::identity::fresh_id()));
                std::fs::rename(source, &path).map_err(local)?;
                Ok(Arc::new(EncodedFile {
                    path,
                    digests: FileDigests::Data(digests),
                    rows,
                    lease,
                    registry: owner.registry.clone(),
                }))
            })
            .await;
            let _ = reply.send(joined.map_err(join_error).and_then(|r| r));
            drop(active);
        });
        Ok(FileTicket { result })
    }

    pub fn upload(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
    ) -> Result<FileTicket<UploadedFile>, EngineError> {
        Ok(self
            .upload_as(file, key, ObjectKind::Data, None, None)?
            .map(|artifact| {
                Ok(UploadedFile {
                    data: artifact.object,
                    rows: artifact.rows,
                    integrity: artifact
                        .integrity
                        .ok_or_else(|| invalid("missing data integrity"))?,
                })
            }))
    }

    /// Upload a binary directory or selection artifact with the same source,
    /// quota, retry, cancellation and Close owner used for data files.
    pub fn upload_object(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        kind: ObjectKind,
    ) -> Result<FileTicket<Arc<ObjectRef>>, EngineError> {
        if !matches!(
            kind,
            ObjectKind::DirectoryPack
                | ObjectKind::Selection
                | ObjectKind::Results
                | ObjectKind::Schema
                | ObjectKind::FileMetadata
                | ObjectKind::Bloom
                | ObjectKind::Sparse
        ) {
            return Err(invalid("unsupported directory artifact kind"));
        }
        Ok(self
            .upload_as(file, key, kind, None, None)?
            .map(|artifact| Ok(artifact.object)))
    }

    /// Keep the publication owner's absolute deadline across child artifacts.
    pub(crate) fn upload_before(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        deadline: tokio::time::Instant,
        protection: Option<Arc<Output>>,
    ) -> Result<FileTicket<UploadedFile>, EngineError> {
        Ok(self
            .upload_as(file, key, ObjectKind::Data, Some(deadline), protection)?
            .map(|a| {
                Ok(UploadedFile {
                    data: a.object,
                    rows: a.rows,
                    integrity: a
                        .integrity
                        .ok_or_else(|| invalid("missing data integrity"))?,
                })
            }))
    }

    pub(crate) fn upload_object_owned(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        kind: ObjectKind,
        deadline: Option<tokio::time::Instant>,
        protection: Option<Arc<Output>>,
    ) -> Result<FileTicket<Arc<ObjectRef>>, EngineError> {
        if matches!(
            kind,
            ObjectKind::Data | ObjectKind::Integrity | ObjectKind::Manifest
        ) {
            return Err(invalid("unsupported binary artifact kind"));
        }
        Ok(self
            .upload_as(file, key, kind, deadline, protection)?
            .map(|a| Ok(a.object)))
    }

    /// Upload a frozen immutable GC snapshot under the existing I/O owner.
    /// This operation is create-only and cannot replace a control root.
    pub(crate) fn upload_gc_snapshot_before(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        deadline: tokio::time::Instant,
    ) -> Result<FileTicket<Arc<ObjectRef>>, EngineError> {
        if !key.as_str().starts_with("rust-analytics-1/gc/snapshot/") {
            return Err(invalid("GC snapshot prefix"));
        }
        Ok(self
            .upload_as(file, key, ObjectKind::Manifest, Some(deadline), None)?
            .map(|artifact| Ok(artifact.object)))
    }

    fn upload_as(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        kind: ObjectKind,
        deadline: Option<tokio::time::Instant>,
        protection: Option<Arc<Output>>,
    ) -> Result<FileTicket<UploadedArtifact>, EngineError> {
        if let Some(protection) = &protection {
            protection.check_key(&key)?;
        }
        {
            let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.objects += 1;
            stats.bytes = stats.bytes.saturating_add(file.length());
            stats.read_bytes = stats.read_bytes.saturating_add(file.length());
            stats.last_key = key.as_str().into();
        }
        if !key.as_str().starts_with(super::ANALYTICS_PREFIX) {
            return Err(invalid("analytics object prefix"));
        }
        let active = self.registry.enter()?;
        let lease = self.reserve(
            vec![
                Claim::global("file upload", file.length(), self.config.upload_bytes),
                Claim::global(
                    "file upload metadata",
                    1 << 20,
                    (crate::common::config::COMPACTION_UPLOADS as u64) << 20,
                ),
            ],
            "data upload",
        )?;
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let recording = protection.clone();
            let held = active.clone();
            let source = file.clone();
            let attachments = recording.is_some()
                && kind == ObjectKind::FileMetadata
                && key
                    .as_str()
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| name.starts_with("metadata-"));
            let read = tokio::task::spawn_blocking(move || {
                let mut input = File::open(&source.path).map_err(local)?;
                let mut bytes = vec![0; source.length() as usize];
                input.read_exact(&mut bytes).map_err(local)?;
                let mut extra = [0];
                let changed = || EngineError::Corruption {
                    reason: "frozen upload source changed".into(),
                };
                if input.read(&mut extra).map_err(local)? != 0 {
                    return Err(changed());
                }
                let expected = source.digest();
                let body = bytes::Bytes::from_owner(UploadOwner {
                    bytes,
                    _file: source,
                    _lease: lease,
                    _active: held,
                    _protection: protection,
                });
                // The one hash of the reread bytes both detects a changed source
                // file and supplies the digest that the adapter does not repeat.
                let verified = VerifiedBytes::hash(ObjectBytes::from_bytes(
                    body,
                    crate::common::config::ANALYTICS_DATA_MAX_BYTES as usize,
                )?);
                if verified.sha256() != expected {
                    return Err(changed());
                }
                let children = if attachments {
                    references::attachments(verified.bytes().as_slice())?
                } else {
                    Vec::new()
                };
                Ok(VerifiedUpload {
                    bytes: verified,
                    children,
                })
            })
            .await
            .map_err(join_error)
            .and_then(|r| r);
            let result = match read {
                Ok(VerifiedUpload { bytes, children }) => {
                    match owner.upload_inner(file, key, bytes, kind, deadline).await {
                        Ok(artifact) => {
                            let recorded = if let Some(output) = recording
                                && !matches!(kind, ObjectKind::DirectoryPack | ObjectKind::Results)
                            {
                                references::identity(&artifact.object)
                                    .and_then(|identity| output.confirmed(identity, children))
                                    .and_then(|()| {
                                        if let Some(integrity) = &artifact.integrity {
                                            output.confirmed(
                                                references::identity(integrity.descriptor())?,
                                                Vec::new(),
                                            )?;
                                        }
                                        Ok(())
                                    })
                            } else {
                                Ok(())
                            };
                            recorded.map(|()| artifact)
                        }
                        Err(error) => Err(error),
                    }
                }
                Err(error) => Err(error),
            };
            let _ = reply.send(result);
            drop(active);
        });
        Ok(FileTicket { result })
    }

    async fn upload_inner(
        &self,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        bytes: VerifiedBytes,
        kind: ObjectKind,
        absolute: Option<tokio::time::Instant>,
    ) -> Result<UploadedArtifact, EngineError> {
        let local = tokio::time::Instant::now() + self.config.retry_timeout;
        let deadline = absolute.map_or(local, |d| d.min(local));
        let mut last = ObjectError::OutcomeUnknown("data upload deadline".into());
        let mut confirmed = None;
        for _ in 0..self.config.retry_attempts {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            self.charge_upload(bytes.bytes().len() as u64)?;
            self.stats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .attempt_bytes += bytes.bytes().len() as u64;
            match self.objects.put_data(key.clone(), bytes.clone()).await {
                Ok(identity) => {
                    confirmed = Some(identity);
                    break;
                }
                Err(
                    error @ (ObjectError::OutcomeUnknown(_)
                    | ObjectError::PreconditionFailed
                    | ObjectError::Transient(_)),
                ) => {
                    last = error;
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    match self
                        .objects
                        .verify_data(key.clone(), file.length(), file.digest())
                        .await
                    {
                        Ok(identity) => {
                            confirmed = Some(identity);
                            break;
                        }
                        Err(ObjectError::NotFound | ObjectError::Transient(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        let identity = confirmed.ok_or_else(|| EngineError::Object(last.clone()))?;
        if identity.key != key
            || identity.length != file.length()
            || identity.sha256 != file.digest()
        {
            return Err(invalid("data upload receipt mismatch"));
        }
        let data = object_ref(identity, kind)?;
        if kind != ObjectKind::Data {
            return Ok(UploadedArtifact {
                object: data,
                integrity: None,
                rows: file.rows,
            });
        }
        let FileDigests::Data(digests) = &file.digests else {
            return Err(invalid("artifact uploaded as a data file"));
        };
        let digests = digests.clone();
        let table = self.identity.table_id.clone();
        let history = self.identity.history_epoch.clone();
        let reference = data.clone();
        let descriptor =
            tokio::task::spawn_blocking(move || digests.freeze(&table, &history, reference))
                .await
                .map_err(join_error)?
                .map_err(format_error)?;
        let descriptor_key = ObjectKey::new(format!("{}.integrity", key.as_str()))?;
        let body = ObjectBytes::from_bytes(
            bytes::Bytes::from_owner(DescriptorOwner {
                bytes: descriptor.bytes().clone(),
                _upload: bytes,
            }),
            1 << 20,
        )?;
        {
            let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.objects += 1;
            stats.bytes += body.len() as u64;
            stats.last_key = descriptor_key.as_str().into();
        }
        let mut receipt = None;
        for _ in 0..self.config.retry_attempts {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            self.charge_upload(body.len() as u64)?;
            self.stats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .attempt_bytes += body.len() as u64;
            match self
                .objects
                .put(
                    descriptor_key.clone(),
                    body.clone(),
                    WriteCondition::IfAbsent,
                )
                .await
            {
                Ok(identity) => {
                    receipt = Some(identity);
                    break;
                }
                Err(
                    error @ (ObjectError::OutcomeUnknown(_)
                    | ObjectError::PreconditionFailed
                    | ObjectError::Transient(_)),
                ) => {
                    last = error;
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    match self
                        .objects
                        .read(ReadTarget::Latest(descriptor_key.clone()), 1 << 20)
                        .await
                    {
                        Ok(object) if object.bytes.as_slice() == body.as_slice() => {
                            receipt = Some(object.identity);
                            break;
                        }
                        Ok(_) => {
                            return Err(
                                ObjectError::Conflict("integrity descriptor bytes".into()).into()
                            );
                        }
                        Err(ObjectError::NotFound | ObjectError::Transient(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        let receipt = object_ref(
            receipt.ok_or(EngineError::Object(last))?,
            ObjectKind::Integrity,
        )?;
        let integrity = descriptor.confirm(receipt).map_err(format_error)?;
        Ok(UploadedArtifact {
            object: data,
            integrity: Some(integrity),
            rows: file.rows,
        })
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
        tokio::task::spawn_blocking(move || {
            let debt =
                std::mem::take(&mut *registry.debt.lock().unwrap_or_else(|e| e.into_inner()));
            let mut failure = None;
            for (path, lease) in debt {
                if let Err(error) = std::fs::remove_file(&path)
                    && error.kind() != std::io::ErrorKind::NotFound
                {
                    failure = Some(local(error));
                    registry
                        .debt
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((path, lease));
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
    children: Vec<crate::object_store::ObjectIdentity>,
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
struct FileSink {
    file: File,
    bytes: u64,
    limit: u64,
    failure: Option<EngineError>,
}
impl FileSink {
    fn io_result(&mut self, result: std::io::Result<()>) -> std::io::Result<()> {
        result.map_err(|error| {
            let returned = std::io::Error::new(error.kind(), error.to_string());
            self.failure = Some(local(error));
            returned
        })
    }
}
impl VortexWrite for FileSink {
    async fn write_all<B: IoBuf>(&mut self, bytes: B) -> std::io::Result<B> {
        if bytes.as_slice().len() as u64 > self.limit.saturating_sub(self.bytes) {
            self.failure = Some(EngineError::ResourceExhausted {
                resource: "analytics file limit",
            });
            return Err(std::io::Error::other("analytics file limit"));
        }
        let result = self.file.write_all(bytes.as_slice());
        self.io_result(result)?;
        self.bytes += bytes.as_slice().len() as u64;
        Ok(bytes)
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        let result = self.file.flush();
        self.io_result(result)
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        let result = self.file.flush();
        self.io_result(result)
    }
}
fn local(error: std::io::Error) -> EngineError {
    EngineError::LocalIo(Arc::new(error))
}
fn invalid(error: impl ToString) -> EngineError {
    EngineError::InvalidInput {
        reason: error.to_string(),
    }
}
fn join_error(error: tokio::task::JoinError) -> EngineError {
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
fn storage(error: crate::storage::StorageError) -> EngineError {
    match error {
        crate::storage::StorageError::Unsupported(_) => EngineError::Unsupported {
            operation: "flat Vortex input",
        },
        crate::storage::StorageError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "flat Vortex encoding",
        },
        e => invalid(e),
    }
}
fn integrity_error(error: super::integrity::IntegrityFileError) -> EngineError {
    match error {
        super::integrity::IntegrityFileError::Io(e) => local(e),
        super::integrity::IntegrityFileError::Format(e) => format_error(e),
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

struct DescriptorOwner {
    bytes: bytes::Bytes,
    _upload: VerifiedBytes,
}
impl AsRef<[u8]> for DescriptorOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Unavailable;
    impl MetadataObjects for Unavailable {
        async fn read(
            &self,
            _: ReadTarget,
            _: usize,
        ) -> Result<crate::object_store::Object, ObjectError> {
            Err(ObjectError::Unsupported("test adapter".into()))
        }

        async fn put(
            &self,
            _: ObjectKey,
            _: ObjectBytes,
            _: WriteCondition,
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::Unsupported("test adapter".into()))
        }

        async fn close(&self) {}
    }
    impl DataObjects for Unavailable {
        async fn put_data(
            &self,
            _: ObjectKey,
            _: VerifiedBytes,
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::Unsupported("test adapter".into()))
        }

        async fn verify_data(
            &self,
            _: ObjectKey,
            _: u64,
            _: [u8; 32],
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::Unsupported("test adapter".into()))
        }
    }
    fn batch(rows: usize, size: usize) -> RecordBatch {
        let values = vec![vec![7_u8; size]; rows];
        let array = arrow_array::BinaryArray::from_iter_values(values.iter().map(Vec::as_slice));
        RecordBatch::try_from_iter([("value", Arc::new(array) as arrow_array::ArrayRef)]).unwrap()
    }
    fn writer(
        directory: PathBuf,
        config: FileWriteConfig,
        ledger: Arc<Ledger>,
    ) -> Arc<FileWriter<Unavailable>> {
        FileWriter::new(
            Arc::new(Unavailable),
            ledger,
            config,
            directory,
            LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
        )
        .unwrap()
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retained_outputs_charge_actual_bytes_and_allow_next_encoding() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let writer = writer(
            dir.path().join("files"),
            FileWriteConfig::default(),
            ledger.clone(),
        );
        let first = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
        let first_bytes = first.iter().map(|f| f.length()).sum::<u64>();
        assert_eq!(ledger.used("file temporary"), first_bytes);
        let second = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
        let second_bytes = second.iter().map(|f| f.length()).sum::<u64>();
        let (metadata, ()) = writer
            .encode_artifact(4096, 4096, || Ok((vec![1; 128], ())))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            ledger.used("file temporary"),
            first_bytes + second_bytes + 128
        );
        let retained = first[0].clone();
        drop(first);
        assert_eq!(
            ledger.used("file temporary"),
            first_bytes + second_bytes + 128
        );
        drop((retained, second, metadata));
        assert_eq!(ledger.used("file temporary"), 0);
        writer.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_local_cleanup_retains_quota_until_retry_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let owner = writer(
            dir.path().join("files"),
            FileWriteConfig::default(),
            ledger.clone(),
        );
        let mut files = owner.encode(batch(1, 64)).unwrap().wait().await.unwrap();
        let file = files.pop().unwrap();
        let path = file.path().to_owned();
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        drop(file);
        assert!(!owner.registry.releasable());
        assert!(matches!(owner.close().await, Err(EngineError::LocalIo(_))));
        assert!(ledger.used("file temporary") > 0);
        std::fs::remove_dir(path).unwrap();
        owner.close().await.unwrap();
        assert!(owner.registry.releasable());
        assert_eq!(ledger.used("file temporary"), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_split_releases_scratch_but_retains_files_and_rejects_single_row() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let c = FileWriteConfig {
            target_bytes: 200 << 10,
            file_bytes: 256 << 10,
            temporary_bytes: 4 << 20,
            ..Default::default()
        };
        let writer = writer(dir.path().join("files"), c, ledger.clone());
        let files = writer
            .encode(batch(16, 64 << 10))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(files.len() > 1);
        assert_eq!(files.iter().map(|f| f.rows()).sum::<u64>(), 16);
        assert!(
            files
                .iter()
                .all(|f| f.length() <= 256 << 10 && f.path().exists())
        );
        assert_eq!(ledger.used("file scratch"), 0);
        assert!(ledger.used("file temporary") > 0);
        let paths = files
            .iter()
            .map(|f| f.path().to_owned())
            .collect::<Vec<_>>();
        drop(files);
        assert!(paths.iter().all(|p| !p.exists()));
        assert_eq!(ledger.used("file temporary"), 0);
        assert!(matches!(
            writer.encode(batch(1, 512 << 10)).unwrap().wait().await,
            Err(EngineError::ResourceExhausted {
                resource: "single analytics row"
            })
        ));
        writer.close().await.unwrap();
        assert_eq!(ledger.used("file temporary"), 0);
        assert!(matches!(
            writer.encode(batch(1, 8)),
            Err(EngineError::Closed)
        ));
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancellation_drains_encoding_and_source_mutation_is_detected_before_network() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let writer = writer(
            dir.path().join("files"),
            FileWriteConfig::default(),
            ledger.clone(),
        );
        let ticket = writer.encode(batch(64, 64 << 10)).unwrap();
        drop(ticket);
        writer.close().await.unwrap();
        assert_eq!(ledger.used("file encoding jobs"), 0);
        assert_eq!(ledger.used("file temporary"), 0);
        assert_eq!(
            std::fs::read_dir(dir.path().join("files")).unwrap().count(),
            0
        );
        let writer = super::tests::writer(
            dir.path().join("more"),
            FileWriteConfig::default(),
            ledger.clone(),
        );
        let mut files = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
        let file = files.pop().unwrap();
        let mut source = OpenOptions::new().write(true).open(file.path()).unwrap();
        source.write_all(b"mutated").unwrap();
        drop(source);
        assert!(matches!(
            writer
                .upload(
                    file.clone(),
                    ObjectKey::new("rust-analytics-1/data").unwrap()
                )
                .unwrap()
                .wait()
                .await,
            Err(EngineError::Corruption { .. })
        ));
        assert!(file.path().exists());
        assert_eq!(ledger.used("file upload"), 0);
        drop(file);
        writer.close().await.unwrap();
        assert_eq!(ledger.used("file temporary"), 0);
    }
}
