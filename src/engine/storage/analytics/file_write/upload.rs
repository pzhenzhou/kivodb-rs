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
    DataObjects, DescriptorOwner, EncodedFile, FileDigests, FileTicket, FileWriter, UploadOwner,
    UploadedArtifact, UploadedFile, VerifiedUpload, format_error, invalid, join_error, local,
    object_ref,
};
use crate::common::config::{ANALYTICS_DATA_MAX_BYTES, COMPACTION_UPLOADS};
use crate::domain::error::EngineError;
use crate::object_store::{
    ObjectBytes, ObjectError, ObjectKey, ReadTarget, VerifiedBytes, WriteCondition,
};
use crate::protection::Output;
use crate::resources::Claim;
use crate::storage::analytics::{ObjectKind, ObjectRef, references};

impl<S: DataObjects> FileWriter<S> {
    /// Upload a data file to `key` create-only. The ticket returns the confirmed
    /// object and its integrity descriptor. An unknown create outcome is
    /// resolved by reading the object back within the configured retry limits.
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
                | ObjectKind::PkDelta
                | ObjectKind::PkShard
                | ObjectKind::PkIndex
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
        deadline: Instant,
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
        deadline: Option<Instant>,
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
        deadline: Instant,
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
        deadline: Option<Instant>,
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
        if !key.as_str().starts_with(ANALYTICS_PREFIX) {
            return Err(invalid("analytics object prefix"));
        }
        let active = self.registry.enter()?;
        let lease = self.reserve(
            vec![
                Claim::global("file upload", file.length(), self.config.upload_bytes),
                Claim::global(
                    "file upload metadata",
                    1 << 20,
                    (COMPACTION_UPLOADS as u64) << 20,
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
            // These producers bind children after the receipt, as pack and
            // result producers do. Do not first record an empty edge set.
            let zonemap = kind == ObjectKind::FileMetadata
                && key
                    .as_str()
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| name.starts_with("zonemap-") || name == "deletions");
            let read = task::spawn_blocking(move || {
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
                let body = Bytes::from_owner(UploadOwner {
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
                    ANALYTICS_DATA_MAX_BYTES as usize,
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
                                && !zonemap
                                && kind != ObjectKind::PkIndex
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
                    if Instant::now() >= deadline {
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
        let descriptor = task::spawn_blocking(move || digests.freeze(&table, &history, reference))
            .await
            .map_err(join_error)?
            .map_err(format_error)?;
        let descriptor_key = ObjectKey::new(format!("{}.integrity", key.as_str()))?;
        let body = ObjectBytes::from_bytes(
            Bytes::from_owner(DescriptorOwner {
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
            if Instant::now() >= deadline {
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
                    if Instant::now() >= deadline {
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
}
