//! Create-only uploads and pinned object verification.
use std::fs::File;
use std::io::Read;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::task;
use tokio::time::Instant;

use super::super::ANALYTICS_PREFIX;
use super::{
    DataObjects, DataRole, EncodedFile, FileWriter, MappedUploadOwner, PendingFileWrite,
    UploadOwner, UploadedArtifact, UploadedFile, VerifiedUpload, invalid, join_error, local,
    object_ref,
};
use crate::common::config::ANALYTICS_DATA_MAX_BYTES;
use crate::domain::error::EngineError;
use crate::object_store::{ObjectBytes, ObjectError, ObjectKey, VerifiedBytes};
use crate::protection::Output;
use crate::resources::upload as upload_admission;
use crate::storage::analytics::{ObjectKind, ObjectRef, references};

impl<S: DataObjects> FileWriter<S> {
    /// Upload a data file to `key` create-only. The observer returns the confirmed
    /// object. An unknown create outcome is
    /// resolved by reading the object back within the configured retry limits.
    pub fn upload(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
    ) -> Result<PendingFileWrite<UploadedFile>, EngineError> {
        Ok(self
            .upload_as(file, key, DataRole::Base, ObjectKind::Data, None, None)?
            .map(|artifact| {
                Ok(UploadedFile {
                    data: artifact.object,
                    rows: artifact.rows,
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
    ) -> Result<PendingFileWrite<Arc<ObjectRef>>, EngineError> {
        if !matches!(
            kind,
            ObjectKind::DirectoryPack
                | ObjectKind::Selection
                | ObjectKind::Results
                | ObjectKind::Schema
                | ObjectKind::FileMetadata
                | ObjectKind::Bloom
                | ObjectKind::Sparse
                | ObjectKind::PkDelta
                | ObjectKind::PkShard
                | ObjectKind::PkIndex
        ) {
            return Err(invalid("unsupported directory artifact kind"));
        }
        Ok(self
            .upload_as(file, key, DataRole::Base, kind, None, None)?
            .map(|artifact| Ok(artifact.object)))
    }

    /// Keep the publication owner's absolute deadline across child artifacts.
    pub(crate) fn upload_before(
        self: &Arc<Self>,
        role: DataRole,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        deadline: Instant,
        protection: Option<Arc<Output>>,
    ) -> Result<PendingFileWrite<UploadedFile>, EngineError> {
        Ok(self
            .upload_as(
                file,
                key,
                role,
                ObjectKind::Data,
                Some(deadline),
                protection,
            )?
            .map(|a| {
                Ok(UploadedFile {
                    data: a.object,
                    rows: a.rows,
                })
            }))
    }

    pub(crate) fn upload_object_owned(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        kind: ObjectKind,
        deadline: Option<Instant>,
        protection: Option<Arc<Output>>,
    ) -> Result<PendingFileWrite<Arc<ObjectRef>>, EngineError> {
        if matches!(kind, ObjectKind::Data | ObjectKind::Manifest) {
            return Err(invalid("unsupported binary artifact kind"));
        }
        Ok(self
            .upload_as(file, key, DataRole::Base, kind, deadline, protection)?
            .map(|a| Ok(a.object)))
    }

    /// Upload an immutable, already-persisted mapped payload (such as a synced
    /// `BbtreeDirectory` PK shard) directly without copying into a second local
    /// temporary file or hashing twice.
    pub(crate) fn upload_mapped_object<B: AsRef<[u8]> + Send + Sync + 'static>(
        self: &Arc<Self>,
        payload: B,
        key: ObjectKey,
        kind: ObjectKind,
        deadline: Option<Instant>,
        protection: Option<Arc<Output>>,
    ) -> Result<PendingFileWrite<Arc<ObjectRef>>, EngineError> {
        if kind != ObjectKind::PkShard {
            return Err(invalid("unsupported mapped artifact kind"));
        }
        if let Some(protection) = &protection {
            protection.check_key(&key)?;
        }
        let length = payload.as_ref().len() as u64;
        self.charge_upload(length)?;
        {
            let mut stats = self
                .stats
                .lock()
                .map_err(|_| invalid("upload stats lock"))?;
            stats.objects += 1;
            stats.bytes = stats.bytes.saturating_add(length);
            stats.read_bytes = stats.read_bytes.saturating_add(length);
            stats.last_key = key.as_str().into();
        }
        if !key.as_str().starts_with(ANALYTICS_PREFIX) {
            return Err(invalid("analytics object prefix"));
        }
        let active = self.registry.enter()?;
        let admission = upload_admission::file(
            &self.ledger,
            deadline,
            length,
            self.config.upload_bytes,
            self.round.as_ref().is_some_and(|round| round.optional()),
        )?;
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let wait_started = std::time::Instant::now();
            let lease = match admission.acquire().await {
                Ok(lease) => {
                    let wait_us =
                        u64::try_from(wait_started.elapsed().as_micros()).unwrap_or(u64::MAX);
                    if wait_us > 0 {
                        let mut stats =
                            owner.stats.lock().expect("file upload statistics poisoned");
                        stats.admission_wait_us = stats.admission_wait_us.saturating_add(wait_us);
                    }
                    lease
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                    drop(active);
                    return;
                }
            };
            let recording = protection.clone();
            let held = active.clone();
            let compute = match owner.compute(false).await {
                Ok(permit) => permit,
                Err(e) => {
                    let _ = reply.send(Err(e));
                    return;
                }
            };
            let hashed = task::spawn_blocking(move || {
                let _compute = compute;
                let body = Bytes::from_owner(MappedUploadOwner {
                    _protection: protection,
                    payload,
                    _lease: lease,
                    _active: held,
                });
                let body = ObjectBytes::from_bytes(body, ANALYTICS_DATA_MAX_BYTES as usize)
                    .map_err(EngineError::from)?;
                Ok::<_, EngineError>(VerifiedBytes::hash(body))
            })
            .await
            .map_err(join_error)
            .and_then(|res| res);
            let result = match hashed {
                Ok(verified) => {
                    let digest = verified.sha256();
                    match owner
                        .upload_verified_inner(
                            length,
                            digest,
                            0,
                            key,
                            verified,
                            DataRole::Base,
                            kind,
                            deadline,
                        )
                        .await
                    {
                        Ok(artifact) => {
                            let recorded = if let Some(output) = recording {
                                references::identity(&artifact.object)
                                    .and_then(|identity| output.confirmed(identity, Vec::new()))
                            } else {
                                Ok(())
                            };
                            recorded.map(|()| artifact.object)
                        }
                        Err(error) => Err(error),
                    }
                }
                Err(error) => Err(error),
            };
            let _ = reply.send(result);
            drop(active);
        });
        Ok(PendingFileWrite { result })
    }

    /// Upload a frozen immutable GC snapshot under the existing I/O owner.
    /// This operation is create-only and cannot replace a control root.
    pub(crate) fn upload_gc_snapshot_before(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        deadline: Instant,
    ) -> Result<PendingFileWrite<Arc<ObjectRef>>, EngineError> {
        if !key.as_str().starts_with("rust-analytics-1/gc/snapshot/") {
            return Err(invalid("GC snapshot prefix"));
        }
        Ok(self
            .upload_as(
                file,
                key,
                DataRole::Base,
                ObjectKind::Manifest,
                Some(deadline),
                None,
            )?
            .map(|artifact| Ok(artifact.object)))
    }

    fn upload_as(
        self: &Arc<Self>,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        role: DataRole,
        kind: ObjectKind,
        deadline: Option<Instant>,
        protection: Option<Arc<Output>>,
    ) -> Result<PendingFileWrite<UploadedArtifact>, EngineError> {
        if let Some(protection) = &protection {
            protection.check_key(&key)?;
        }
        {
            let mut stats = self
                .stats
                .lock()
                .map_err(|_| invalid("upload stats lock"))?;
            stats.objects += 1;
            stats.bytes = stats.bytes.saturating_add(file.length());
            stats.read_bytes = stats.read_bytes.saturating_add(file.length());
            stats.last_key = key.as_str().into();
        }
        if !key.as_str().starts_with(ANALYTICS_PREFIX) {
            return Err(invalid("analytics object prefix"));
        }
        self.charge_upload(file.length())?;
        let active = self.registry.enter()?;
        let admission = upload_admission::file(
            &self.ledger,
            deadline,
            file.length(),
            self.config.upload_bytes,
            self.round.as_ref().is_some_and(|round| round.optional()),
        )?;
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let wait_started = std::time::Instant::now();
            let lease = match admission.acquire().await {
                Ok(lease) => {
                    let wait_us =
                        u64::try_from(wait_started.elapsed().as_micros()).unwrap_or(u64::MAX);
                    if wait_us > 0 {
                        let mut stats =
                            owner.stats.lock().expect("file upload statistics poisoned");
                        stats.admission_wait_us = stats.admission_wait_us.saturating_add(wait_us);
                    }
                    lease
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                    drop(active);
                    return;
                }
            };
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
            // These producers bind children after the receipt, as pack and
            // result producers do. Do not first record an empty edge set.
            let zonemap = kind == ObjectKind::FileMetadata
                && key
                    .as_str()
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| name.starts_with("zonemap-") || name == "deletions");
            let expected = source.digest();
            let compute = match owner.compute(false).await {
                Ok(permit) => permit,
                Err(e) => {
                    let _ = reply.send(Err(e));
                    return;
                }
            };
            let read = task::spawn_blocking(move || {
                let _compute = compute;
                let mut input = File::open(&source.path).map_err(local)?;
                let mut bytes = vec![0; source.length() as usize];
                input.read_exact(&mut bytes).map_err(local)?;
                let mut extra = [0];
                if input.read(&mut extra).map_err(local)? != 0 {
                    return Err(changed_source());
                }
                let body = Bytes::from_owner(UploadOwner {
                    bytes,
                    _file: source,
                    _lease: lease,
                    _active: held,
                    _protection: protection,
                });
                let body = ObjectBytes::from_bytes(body, ANALYTICS_DATA_MAX_BYTES as usize)
                    .map_err(EngineError::from)?;
                // The reread source is hashed once off async workers; the adapter carries this proof.
                let verified = VerifiedBytes::hash(body);
                if verified.sha256() != expected {
                    return Err(changed_source());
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
            .and_then(|result| result);
            let result = match read {
                Ok(VerifiedUpload { bytes, children }) => {
                    let warm_bytes = owner
                        .cache_warmer
                        .as_ref()
                        .filter(|_| {
                            matches!(
                                kind,
                                ObjectKind::Data | ObjectKind::Bloom | ObjectKind::Selection
                            )
                        })
                        .map(|_| bytes.bytes().clone());
                    match owner
                        .upload_inner(file, key, bytes, role, kind, deadline)
                        .await
                    {
                        Ok(artifact) => {
                            let recorded = if let Some(output) = recording
                                && !matches!(kind, ObjectKind::DirectoryPack | ObjectKind::Results)
                                && !zonemap
                                && kind != ObjectKind::PkIndex
                            {
                                references::identity(&artifact.object)
                                    .and_then(|identity| output.confirmed(identity, children))
                            } else {
                                Ok(())
                            };
                            if recorded.is_ok()
                                && let (Some(warmer), Some(warm_bytes)) =
                                    (&owner.cache_warmer, warm_bytes)
                            {
                                warmer
                                    .warm(artifact.object.clone(), kind, warm_bytes, deadline)
                                    .await;
                            }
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
        Ok(PendingFileWrite { result })
    }

    async fn upload_inner(
        &self,
        file: Arc<EncodedFile>,
        key: ObjectKey,
        bytes: VerifiedBytes,
        role: DataRole,
        kind: ObjectKind,
        absolute: Option<Instant>,
    ) -> Result<UploadedArtifact, EngineError> {
        self.upload_verified_inner(
            file.length(),
            file.digest(),
            file.rows,
            key,
            bytes,
            role,
            kind,
            absolute,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_verified_inner(
        &self,
        expected_length: u64,
        expected_digest: [u8; 32],
        rows: u64,
        key: ObjectKey,
        bytes: VerifiedBytes,
        role: DataRole,
        kind: ObjectKind,
        absolute: Option<Instant>,
    ) -> Result<UploadedArtifact, EngineError> {
        let local = Instant::now() + self.config.retry_timeout;
        let deadline = absolute.map_or(local, |d| d.min(local));
        let mut last = ObjectError::OutcomeUnknown("data upload deadline".into());
        let mut confirmed = None;
        for _ in 0..self.config.retry_attempts {
            if Instant::now() >= deadline {
                break;
            }
            let attempted = bytes.bytes().len() as u64;
            self.charge_upload(if kind == ObjectKind::Data {
                attempted.saturating_mul(2)
            } else {
                attempted
            })?;
            {
                let mut stats = self
                    .stats
                    .lock()
                    .map_err(|_| invalid("upload stats lock"))?;
                let class = match (kind, role) {
                    (ObjectKind::Data, DataRole::Base) => 0,
                    (ObjectKind::Data, DataRole::Patch) => 1,
                    (ObjectKind::PkDelta, _) => 2,
                    (ObjectKind::PkShard, _) => 3,
                    _ => 4,
                };
                let attempted = bytes.bytes().len() as u64;
                stats.requests += 1;
                stats.attempt_bytes += attempted;
                stats.attempts_by_class[class] += attempted;
            }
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
                    if Instant::now() >= deadline {
                        break;
                    }
                    match self
                        .objects
                        .verify_data(key.clone(), expected_length, expected_digest)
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
            || identity.length != expected_length
            || identity.sha256 != expected_digest
        {
            return Err(invalid("data upload receipt mismatch"));
        }
        let object = object_ref(identity, kind)?;
        // Directory and selection artifacts report zero rows.
        if kind == ObjectKind::Data && rows == 0 {
            return Err(invalid("artifact uploaded as a data file"));
        }
        Ok(UploadedArtifact { object, rows })
    }
}

fn changed_source() -> EngineError {
    EngineError::Corruption {
        reason: "frozen upload source changed".into(),
    }
}
