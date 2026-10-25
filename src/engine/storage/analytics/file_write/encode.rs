//! Owned encoding, file bounds, and scratch-resource lifetimes.
use std::fs;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task;
use vortex::VortexSessionDefault;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;

use super::super::row_selection::SelectionPage;
use super::{
    ArtifactBytes, DataObjects, EncodedArtifact, EncodedFile, FileDigests, FileSink, FileTicket,
    FileWriter, TempPath, format_error, integrity_error, invalid, join_error, local, storage,
};
use crate::api::EngineError;
use crate::common::config::{
    ANALYTICS_DATA_MAX_BYTES, ArtifactCaps, FlatEncodingBound, FlatWriteLimits,
};
use crate::common::identity;
use crate::object_store;
use crate::resources::{Claim, Lease};
use crate::storage::analytics::FormatError;
use crate::storage::analytics::integrity::hash_encoded_file;
use crate::storage::flat_probe;
use crate::storage::flat_probe::FlatInput;

impl<S: DataObjects> FileWriter<S> {
    /// Encode one domain-bound selection page. Its confirmed ObjectRef can then
    /// be supplied to SelectionDirectory::with_page before packing its ancestors.
    pub fn encode_selection(
        self: &Arc<Self>,
        page: SelectionPage,
        caps: ArtifactCaps,
    ) -> Result<FileTicket<Arc<EncodedFile>>, EngineError> {
        Ok(self
            .encode_artifact(caps.encoded, caps.decoded, move || {
                let (bytes, _) = page.encode(caps).map_err(format_error)?;
                Ok(ArtifactBytes {
                    bytes,
                    metadata: (),
                })
            })?
            .map(|artifact| Ok(artifact.file)))
    }

    /// Encode a bounded binary artifact under the same temporary and CPU owner.
    /// The codec supplies a proven encoded bound and decoded scratch bound.
    pub(crate) fn encode_artifact<T: Send + 'static>(
        self: &Arc<Self>,
        bound: u64,
        scratch: u64,
        encode: impl FnOnce() -> Result<ArtifactBytes<T>, EngineError> + Send + 'static,
    ) -> Result<FileTicket<EncodedArtifact<T>>, EngineError> {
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
            let joined = task::spawn_blocking(move || {
                let _active = held;
                let _scratch = lease;
                let ArtifactBytes { bytes, metadata } = encode()?;
                if bytes.is_empty() || bytes.len() as u64 > bound {
                    return Err(EngineError::Corruption {
                        reason: "binary artifact bound violated".into(),
                    });
                }
                fs::create_dir_all(&owner.directory).map_err(local)?;
                let path = owner
                    .directory
                    .join(format!("{}.ipc", identity::fresh_id()));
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
                if bytes.is_empty() || bytes.len() as u64 > ANALYTICS_DATA_MAX_BYTES {
                    return Err(format_error(FormatError::ResourceExhausted(
                        "encoded artifact length",
                    )));
                }
                let digests = FileDigests::Artifact {
                    length: bytes.len() as u64,
                    whole: object_store::digest(&bytes),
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
                Ok(EncodedArtifact {
                    file: artifact,
                    metadata,
                })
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
        let config = &self.config;
        if scratch > config.scratch_bytes
            || bound.footer_bytes > config.footer_bytes
            || shape.retained_input > config.input_bytes
        {
            return Err(EngineError::ResourceExhausted {
                resource: "analytics encoding shape",
            });
        }
        let active = self.registry.enter()?;
        let mut lease = self.reserve(
            vec![
                Claim::global("file encoding jobs", 1, config.jobs as u64),
                Claim::global(
                    "file input",
                    shape.retained_input,
                    config.input_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file scratch",
                    scratch,
                    config.scratch_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file footer",
                    bound.footer_bytes,
                    config.footer_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file temporary",
                    bound
                        .file_bytes
                        .saturating_mul(config.max_files as u64)
                        .min(config.temporary_bytes),
                    config.temporary_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file metadata",
                    config.max_files as u64 * (64 << 10),
                    config.footer_bytes * config.jobs as u64,
                ),
            ],
            "file encode",
        )?;
        let temporary = Arc::new(lease.take_many(&["file temporary", "file metadata"]));
        let owner = self.clone();
        let runtime = Handle::current();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let work_active = active.clone();
            let joined = task::spawn_blocking(move || {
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
        runtime: &Handle,
    ) -> Result<Vec<Arc<EncodedFile>>, EngineError> {
        fs::create_dir_all(&self.directory).map_err(local)?;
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
                    .join(format!("{}.vortex", identity::fresh_id()));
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
                    .block_on(flat_probe::encode_bounded(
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
            let joined = task::spawn_blocking(move || {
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
                fs::create_dir_all(&owner.directory).map_err(local)?;
                let path = owner
                    .directory
                    .join(format!("{}.encoded", identity::fresh_id()));
                fs::rename(source, &path).map_err(local)?;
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
}
