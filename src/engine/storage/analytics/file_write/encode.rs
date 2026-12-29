//! Owned encoding, file bounds, and scratch-resource lifetimes.
use std::fs;
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task;
use vortex::io::runtime::tokio::TokioRuntime;

use super::super::row_selection::SelectionPage;
use super::{
    ArtifactBytes, DataObjects, EncodedArtifact, EncodedFile, FileDigest, FileSink, FileWriter,
    PendingFileWrite, TempPath, format_error, invalid, join_error, local, storage,
};
use crate::common::config::{ANALYTICS_DATA_MAX_BYTES, ArtifactCaps, FileWriteConfig};
use crate::common::identity;
use crate::domain::error::EngineError;
use crate::object_store;
use crate::resources::encoding::JOBS;
use crate::resources::{Claim, Lease};
pub(crate) use crate::storage::FILE_METADATA_BYTES;
use crate::storage::analytics::FormatError;
use crate::storage::data_write::DataInput;
use crate::storage::shredding::statistics;
use crate::storage::{data_write, segment_checksum};

/// Temporary disk claimed for one batch at admission. Encoded arrays are never
/// larger than their canonical form. Per-segment structure is not bounded by
/// the input, so the file sink claims bytes beyond this amount as it writes.
fn temporary_claim(shape: &DataInput, config: &FileWriteConfig) -> u64 {
    shape
        .canonical_bytes()
        .saturating_add(config.max_files as u64 * FILE_METADATA_BYTES)
}

/// Scratch bytes reserved for one batch, derived from the encoder's own
/// workspace estimate for Variant columns.
pub(crate) fn scratch_claim(
    shape: &DataInput,
    batch: &RecordBatch,
    config: &FileWriteConfig,
) -> u64 {
    let workspace = crate::storage::shredding::workspace_bytes(batch, config);
    if workspace > 0 {
        shape
            .canonical_bytes()
            .saturating_mul(2)
            .saturating_add(workspace)
            .min(config.scratch_bytes)
    } else {
        shape
            .canonical_bytes()
            .saturating_mul(2)
            .saturating_add(4 << 20)
            .min(config.scratch_bytes)
    }
}

/// Return whether one encoding job can hold the input, one canonical copy with
/// the encoded output (which is never larger), and the admission claim.
pub(crate) fn admits(shape: &DataInput, config: &FileWriteConfig) -> bool {
    shape.retained_input <= config.input_bytes
        && shape.canonical_bytes().saturating_mul(2) <= config.scratch_bytes
        && temporary_claim(shape, config) <= config.temporary_bytes
}

/// Retry the same compact prefix. After two estimates, cut at least in
/// half even if almost all bytes are concentrated in the first few rows.
fn packed_rows(rows: usize, target: u64, actual: u64, retries: u32) -> usize {
    let scaled = ((rows as u128 * u128::from(target) * 19) / (u128::from(actual) * 20)) as usize;
    let upper = if retries < 2 {
        rows - 1
    } else {
        rows.div_ceil(2)
    };
    scaled.clamp(1, upper)
}

/// Only compaction separates the canonical packing target from the
/// encoded file limit and charges each split to a remaining output slot.
#[derive(Clone, Copy)]
pub(crate) struct RewritePolicy {
    remaining_files: usize,
    canonical_target_bytes: u64,
}

impl RewritePolicy {
    pub(crate) fn new(remaining_files: usize, canonical_target_bytes: u64) -> Self {
        Self {
            remaining_files,
            canonical_target_bytes,
        }
    }

    fn target(self, rows: usize, config: &FileWriteConfig) -> u64 {
        if rows == 1 {
            self.canonical_target_bytes
                .max(config.file_bytes)
                .min(config.input_bytes)
        } else {
            self.canonical_target_bytes
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum EncodePurpose {
    Standard,
    SparseDynamic(usize),
}
impl EncodePurpose {
    fn light(self, rows: usize, shape: &DataInput) -> bool {
        matches!(self, Self::SparseDynamic(1..=4))
            && (2..=256).contains(&rows)
            && shape.canonical_bytes() <= 128 << 10
            && shape.array_nodes <= 64
            && shape.depth <= 8
    }
}
struct EncodeLimits {
    purpose: EncodePurpose,
    scratch: u64,
    footer: u64,
    statistics: usize,
    rewrite: Option<RewritePolicy>,
}

impl<S: DataObjects> FileWriter<S> {
    /// Encode one domain-bound selection page for an immutable selection object.
    pub fn encode_selection(
        self: &Arc<Self>,
        page: SelectionPage,
        caps: ArtifactCaps,
    ) -> Result<PendingFileWrite<Arc<EncodedFile>>, EngineError> {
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
    ) -> Result<PendingFileWrite<EncodedArtifact<T>>, EngineError> {
        let admission = self.artifact_admission(bound, scratch)?;
        self.encode_admitted(bound, admission, encode)
    }

    pub(crate) fn artifact_admission(
        &self,
        bound: u64,
        scratch: u64,
    ) -> Result<crate::resources::encoding::Admission, EngineError> {
        if bound == 0
            || bound > self.artifact_bytes
            || scratch.saturating_add(bound) > self.config.scratch_bytes
        {
            return Err(EngineError::ResourceExhausted {
                resource: "binary artifact encoding",
            });
        }

        crate::resources::encoding::admit(
            &self.ledger,
            self.round.as_ref(),
            vec![
                Claim::global(JOBS, 1, self.config.jobs as u64),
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
        )
    }

    pub(crate) fn encode_admitted<T: Send + 'static>(
        self: &Arc<Self>,
        bound: u64,
        admission: crate::resources::encoding::Admission,
        encode: impl FnOnce() -> Result<ArtifactBytes<T>, EngineError> + Send + 'static,
    ) -> Result<PendingFileWrite<EncodedArtifact<T>>, EngineError> {
        let active = self.registry.enter()?;
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let held = active.clone();
            let joined = async move {
                let mut lease = admission.acquire().await?;
                let temporary = Arc::new(lease.take("file temporary"));
                let compute = owner.compute(true).await?;
                task::spawn_blocking(move || {
                    let _compute = compute;
                    let _active = held;
                    let _scratch = lease;
                    let ArtifactBytes { bytes, metadata } = encode()?;
                    if bytes.is_empty() || bytes.len() as u64 > bound {
                        return Err(EngineError::Corruption {
                            reason: "binary artifact bound violated".into(),
                        });
                    }
                    if bytes.len() as u64 > ANALYTICS_DATA_MAX_BYTES {
                        return Err(format_error(FormatError::ResourceExhausted(
                            "encoded artifact length",
                        )));
                    }
                    let digest = FileDigest {
                        length: bytes.len() as u64,
                        whole: object_store::digest(&bytes),
                    };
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
                        growth: None,
                        registry: owner.registry.clone(),
                        armed: true,
                    };
                    file.write_all(&bytes).map_err(local)?;
                    file.sync_all().map_err(local)?;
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
                        closing: None,
                        path,
                        digest,
                        rows: 0,
                        dynamic_layout: None,
                        dynamic_stats: None,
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
                .and_then(|r| r)
            }
            .await;
            let _ = reply.send(joined);
            drop(active);
        });
        Ok(PendingFileWrite { result })
    }

    /// Admit one immutable batch before any conversion or file allocation.
    pub fn encode(
        self: &Arc<Self>,
        batch: RecordBatch,
    ) -> Result<PendingFileWrite<Vec<Arc<EncodedFile>>>, EngineError> {
        self.encode_with_stats(batch, statistics::LIMIT, None)
    }

    pub(crate) fn encode_with_stats(
        self: &Arc<Self>,
        batch: RecordBatch,
        stats_cap: usize,
        rewrite: Option<RewritePolicy>,
    ) -> Result<PendingFileWrite<Vec<Arc<EncodedFile>>>, EngineError> {
        self.encode_for(batch, stats_cap, rewrite, EncodePurpose::Standard)
    }

    pub(crate) fn encode_patch(
        self: &Arc<Self>,
        batch: RecordBatch,
        purpose: EncodePurpose,
    ) -> Result<PendingFileWrite<Vec<Arc<EncodedFile>>>, EngineError> {
        self.encode_for(batch, statistics::LIMIT, None, purpose)
    }

    fn encode_for(
        self: &Arc<Self>,
        batch: RecordBatch,
        stats_cap: usize,
        rewrite: Option<RewritePolicy>,
        purpose: EncodePurpose,
    ) -> Result<PendingFileWrite<Vec<Arc<EncodedFile>>>, EngineError> {
        let shape = DataInput::inspect(&batch).map_err(storage)?;
        let config = &self.config;
        if !admits(&shape, config) {
            return Err(EngineError::ResourceExhausted {
                resource: "analytics encoding shape",
            });
        }
        let scratch_claim = scratch_claim(&shape, &batch, config);
        let footer_claim = (shape.canonical_bytes() / 4)
            .max(shape.array_nodes.saturating_mul(2048))
            .max(4 << 20)
            .min(config.footer_bytes);
        let active = self.registry.enter()?;
        let admission = crate::resources::encoding::admit(
            &self.ledger,
            self.round.as_ref(),
            vec![
                Claim::global(JOBS, 1, config.jobs as u64),
                Claim::global(
                    "file input",
                    shape.retained_input,
                    config.input_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file scratch",
                    scratch_claim,
                    config.scratch_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file footer",
                    footer_claim,
                    config.footer_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file temporary",
                    temporary_claim(&shape, config),
                    config.temporary_bytes * config.jobs as u64,
                ),
                Claim::global(
                    "file metadata",
                    config.max_files as u64 * FILE_METADATA_BYTES,
                    config.footer_bytes * config.jobs as u64,
                ),
            ],
            "file encode",
        )?;
        let owner = self.clone();
        let runtime = Handle::current();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let lease = match admission.acquire().await {
                Ok(lease) => lease,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            };
            let temporary = Arc::new(lease.take_many(&["file temporary", "file metadata"]));
            let work_active = active.clone();
            let joined = task::spawn_blocking(move || {
                let _active = work_active;
                let _lease = lease;
                owner.encode_blocking(
                    batch,
                    temporary,
                    EncodeLimits {
                        purpose,
                        scratch: scratch_claim,
                        footer: footer_claim,
                        statistics: stats_cap,
                        rewrite,
                    },
                    &runtime,
                )
            })
            .await;
            let _ = reply.send(joined.map_err(join_error).and_then(|r| r));
            drop(active);
        });
        Ok(PendingFileWrite { result })
    }

    // Only physical writers need the per-job stream. Keep ordinary digest
    // chunks on the blocking worker without entering the async runtime.
    fn encoder_step(
        &self,
        runtime: &Handle,
    ) -> Result<Option<crate::resources::pressure::Compute>, EngineError> {
        if self.round.as_ref().is_some_and(|round| round.optional()) {
            runtime.block_on(self.compute(true))
        } else {
            Ok(None)
        }
    }

    fn encode_blocking(
        &self,
        batch: RecordBatch,
        temporary: Arc<Lease>,
        limits: EncodeLimits,
        runtime: &Handle,
    ) -> Result<Vec<Arc<EncodedFile>>, EngineError> {
        fs::create_dir_all(&self.directory).map_err(local)?;
        let session =
            runtime.block_on(async { segment_checksum::vortex_session(TokioRuntime::current()) });
        // Growth leases drop after the files in `output`, so a removed file
        // releases its bytes only after the removal.
        let mut grown = Vec::new();
        let mut output = Vec::new();
        let mut shredded_files = 0_u64;
        let mut workspace_skips = 0_u64;
        let mut offset = 0;
        let mut remaining = temporary.amount("file temporary");
        while offset < batch.num_rows() {
            if output.len() == self.config.max_files {
                return Err(EngineError::ResourceExhausted {
                    resource: "analytics file count",
                });
            }
            let mut rows = batch.num_rows() - offset;
            let mut canonical_retries = 0;
            let mut closing = (offset != 0).then_some(super::ClosingReason::SplitConstraint);
            let mut retry_full = false;
            let mut allow_shredding = self.config.shred_max_fields > 0;
            loop {
                let compute = self.encoder_step(runtime)?;
                // A split leaves at least one more nonempty output. Abort
                // before another take or write, retaining normal cleanup.
                if limits.rewrite.is_some_and(|policy| {
                    output.len() + 1 + usize::from(offset + rows < batch.num_rows())
                        > policy.remaining_files
                }) {
                    return Err(EngineError::CompactionNoBenefit);
                }
                // take materializes only this row range; Arrow slices can retain the whole input.
                let indices =
                    UInt64Array::from_iter_values((offset..offset + rows).map(|n| n as u64));
                let compact =
                    arrow_select::take::take_record_batch(&batch, &indices).map_err(invalid)?;
                let shape = DataInput::inspect(&compact).map_err(storage)?;
                let target = if let Some(policy) = limits.rewrite {
                    policy.target(rows, &self.config)
                } else if rows == 1 {
                    self.config.file_bytes
                } else {
                    self.config.target_bytes
                };
                if shape.canonical_bytes() >= target {
                    closing = Some(super::ClosingReason::CanonicalByteLimit);
                }
                if shape.canonical_bytes() > target {
                    if rows == 1 {
                        return Err(EngineError::ResourceExhausted {
                            resource: "single analytics row",
                        });
                    }
                    rows = if limits.rewrite.is_some() {
                        let next =
                            packed_rows(rows, target, shape.canonical_bytes(), canonical_retries);
                        canonical_retries += 1;
                        next
                    } else {
                        rows.div_ceil(2)
                    };
                    continue;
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
                let growth = self.reserve(
                    vec![Claim::global(
                        "file temporary",
                        0,
                        self.config.temporary_bytes * self.config.jobs as u64,
                    )],
                    "file temporary growth",
                )?;
                let mut guard = TempPath {
                    path: path.clone(),
                    lease: temporary.clone(),
                    growth: Some(growth),
                    registry: self.registry.clone(),
                    armed: true,
                };
                let mut sink = FileSink {
                    file,
                    bytes: 0,
                    limit: self.config.file_bytes,
                    reserved: remaining,
                    growth: guard
                        .growth
                        .as_mut()
                        .expect("a new temporary path owns its growth lease"),
                    failure: None,
                };
                let logical = compact.schema();
                let workspace = limits
                    .scratch
                    .saturating_sub(shape.canonical_bytes().saturating_mul(2));
                let mut dynamic_layout = None;
                let mut dynamic_stats = None;
                let mut workspace_skipped = false;
                // The lightweight pilot has no production size/read parity evidence yet.
                const LIGHT_PATCH_PILOT: bool = false;
                let small_binary = LIGHT_PATCH_PILOT
                    && !retry_full
                    && rows == batch.num_rows()
                    && rows <= 64
                    && shape.canonical_bytes() <= 32 << 10
                    && limits.purpose.light(rows, &shape);
                let compact = if !small_binary
                    && allow_shredding
                    && logical
                        .fields()
                        .iter()
                        .any(|f| f.metadata().contains_key("kivodb.variant_encoding"))
                {
                    let (shredded, outcome) =
                        crate::storage::shredding::encode(&compact, &self.config, workspace)
                            .map_err(storage)?;
                    match outcome {
                        crate::storage::shredding::ShredOutcome::Shredded => {
                            let fits_layout = shredded
                                .schema_ref()
                                .fields()
                                .iter()
                                .zip(logical.fields())
                                .all(|(after, before)| {
                                    after.data_type() == before.data_type()
                                        || after.data_type().size() as u64
                                            <= FILE_METADATA_BYTES / 2
                                });
                            let fits_scratch = DataInput::inspect(&shredded).is_ok_and(|s| {
                                s.canonical_bytes().saturating_mul(2) <= limits.scratch
                            });
                            if fits_layout && fits_scratch {
                                if let Some((index, (_, field))) = logical
                                    .fields()
                                    .iter()
                                    .zip(shredded.schema_ref().fields())
                                    .enumerate()
                                    .find(|(_, (before, after))| {
                                        before.metadata().contains_key("kivodb.variant_encoding")
                                            && before.data_type() != after.data_type()
                                    })
                                {
                                    // The file lease covers the layout (half the allowance)
                                    // and at most 16 KiB of path statistics for this attempt.
                                    dynamic_layout = Some(field.data_type().clone());
                                    dynamic_stats = Some(
                                        statistics::packed(
                                            shredded.column(index),
                                            limits.statistics,
                                        )
                                        .map_err(storage)?,
                                    );
                                }
                                shredded
                            } else {
                                workspace_skipped = !fits_scratch;
                                compact
                            }
                        }
                        crate::storage::shredding::ShredOutcome::WorkspaceExceeded => {
                            workspace_skipped = true;
                            compact
                        }
                        crate::storage::shredding::ShredOutcome::NoCandidatePaths => compact,
                    }
                } else {
                    compact
                };
                let light = LIGHT_PATCH_PILOT
                    && !retry_full
                    && rows == batch.num_rows()
                    && limits
                        .purpose
                        .light(rows, &DataInput::inspect(&compact).map_err(storage)?);
                let written = runtime.block_on(data_write::encode_layout(
                    &session,
                    compact,
                    logical,
                    &mut sink,
                    limits.footer,
                    light,
                ));
                if let Err(error) = written {
                    let failure = sink.failure.take();
                    let over_limit = matches!(
                        failure,
                        Some(EngineError::ResourceExhausted {
                            resource: "analytics file limit"
                        })
                    );
                    let footer_limit = matches!(
                        error,
                        crate::storage::StorageError::ResourceExhausted {
                            resource: "data file footer",
                            ..
                        }
                    );
                    if light
                        && (over_limit
                            || (failure.is_none()
                                && (footer_limit
                                    || matches!(
                                        error,
                                        crate::storage::StorageError::Unsupported(_)
                                    ))))
                    {
                        // The armed guard removes the rejected local file before the full writer runs.
                        retry_full = true;
                        continue;
                    }
                    if dynamic_layout.is_some() && (footer_limit || (rows == 1 && over_limit)) {
                        allow_shredding = false;
                        continue;
                    }
                    if !over_limit {
                        return Err(failure.unwrap_or_else(|| storage(error)));
                    }
                    if rows == 1 {
                        return Err(EngineError::ResourceExhausted {
                            resource: "single analytics row",
                        });
                    }
                    // The encoded file exceeded the cap. Drop the partial
                    // file through its armed guard and retry with half the rows.
                    closing = Some(super::ClosingReason::EncodedByteLimit);
                    rows = rows.div_ceil(2);
                    continue;
                }
                drop(compute);
                sink.file.sync_all().map_err(local)?;
                #[cfg(test)]
                crate::write::encoding_contention_tests::after_sync(
                    &self.directory,
                    &self.identity,
                );
                let length = sink.bytes;
                sink.file.seek(SeekFrom::Start(0)).map_err(local)?;
                let digest = digest_file(&mut sink.file, length, || self.encoder_step(runtime))?;
                drop(sink);
                // The completed owner now has the same path and lease; disarm the temporary guard.
                let is_shredded = dynamic_layout.is_some();
                let artifact = Arc::new(EncodedFile {
                    closing: if length >= self.config.file_bytes {
                        Some(super::ClosingReason::EncodedByteLimit)
                    } else {
                        closing
                    },
                    path: guard.path.clone(),
                    digest,
                    rows: rows as u64,
                    dynamic_layout,
                    dynamic_stats,
                    lease: temporary.clone(),
                    registry: self.registry.clone(),
                });
                guard.armed = false;
                grown.push(
                    guard
                        .growth
                        .take()
                        .expect("a temporary path keeps its growth lease until completion"),
                );
                remaining = remaining.saturating_sub(length);
                if is_shredded {
                    shredded_files += 1;
                } else if workspace_skipped {
                    workspace_skips += 1;
                }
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
        for growth in grown {
            completed.merge(growth);
        }
        completed.resize(
            "file temporary",
            output.iter().map(|f| f.length()).sum(),
            "completed file bytes",
        )?;
        completed.resize(
            "file metadata",
            output.len() as u64 * FILE_METADATA_BYTES,
            "completed file metadata",
        )?;
        let completed = Arc::new(completed);
        for file in &mut output {
            Arc::get_mut(file)
                .ok_or_else(|| invalid("escaped private file"))?
                .lease = completed.clone();
        }
        {
            let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.data_files = stats.data_files.saturating_add(output.len() as u64);
            stats.shredded_data_files = stats.shredded_data_files.saturating_add(shredded_files);
            stats.shred_workspace_skips =
                stats.shred_workspace_skips.saturating_add(workspace_skips);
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
    ) -> Result<PendingFileWrite<Arc<EncodedFile>>, EngineError> {
        if length == 0 || length > self.config.file_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "encoded file length",
            });
        }
        let active = self.registry.enter()?;
        let admission = crate::resources::encoding::admit(
            &self.ledger,
            self.round.as_ref(),
            vec![
                Claim::global(JOBS, 1, self.config.jobs as u64),
                Claim::global(
                    "file scratch",
                    256 << 10,
                    self.config.scratch_bytes * self.config.jobs as u64,
                ),
                Claim::global(
                    "file metadata",
                    FILE_METADATA_BYTES,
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
        let owner = self.clone();
        let (reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let work = match admission.acquire().await {
                Ok(lease) => lease,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            };
            let lease = Arc::new(work.take_many(&["file temporary", "file metadata"]));
            let work_active = active.clone();
            let joined = task::spawn_blocking(move || {
                let _active = work_active;
                let _work = work;
                let mut file = File::open(&source).map_err(local)?;
                let runtime = Handle::current();
                let encoded = digest_file(&mut file, length, || owner.encoder_step(&runtime))?;
                if encoded.whole != digest {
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
                    closing: None,
                    path,
                    digest: encoded,
                    dynamic_layout: None,
                    dynamic_stats: None,
                    rows,
                    lease,
                    registry: owner.registry.clone(),
                }))
            })
            .await;
            let _ = reply.send(joined.map_err(join_error).and_then(|r| r));
            drop(active);
        });
        Ok(PendingFileWrite { result })
    }
}

/// Hash a completed local encoding without buffering the whole file. The owner
/// runs this blocking operation off async workers and retains its file lease.
fn digest_file(
    source: &mut impl Read,
    expected_length: u64,
    mut compute: impl FnMut() -> Result<Option<crate::resources::pressure::Compute>, EngineError>,
) -> Result<FileDigest, EngineError> {
    if expected_length == 0 || expected_length > ANALYTICS_DATA_MAX_BYTES {
        return Err(format_error(FormatError::ResourceExhausted(
            "encoded data file length",
        )));
    }
    let mut whole = Sha256::new();
    let mut buffer = [0; 64 << 10];
    let mut remaining = expected_length;
    while remaining != 0 {
        let _compute = compute()?;
        let length = remaining.min(buffer.len() as u64) as usize;
        let n = read_retrying(source, &mut buffer[..length])?;
        if n == 0 {
            return Err(format_error(FormatError::Corruption(
                "encoded data file shrank",
            )));
        }
        #[cfg(test)]
        let _span = crate::object_store::hash_probe::measure(n as u64);
        whole.update(&buffer[..n]);
        remaining -= n as u64;
    }
    if read_retrying(source, &mut buffer[..1])? != 0 {
        return Err(format_error(FormatError::Corruption(
            "encoded data file grew",
        )));
    }
    Ok(FileDigest {
        length: expected_length,
        whole: whole.finalize().into(),
    })
}

fn read_retrying(source: &mut impl Read, buffer: &mut [u8]) -> Result<usize, EngineError> {
    loop {
        match source.read(buffer) {
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            result => return result.map_err(local),
        }
    }
}

#[test]
fn compaction_canonical_retry_is_bounded_even_for_constant_overshoot() {
    for start in [2usize, 3, 100, 131072] {
        let mut rows = start;
        let mut retries = 0;
        while rows > 1 {
            let next = packed_rows(rows, 1000000, 1000001, retries);
            assert!(next < rows);
            if retries >= 2 {
                assert!(next <= rows.div_ceil(2));
            }
            rows = next;
            retries += 1;
        }
        assert!(retries <= 3 + start.ilog2());
    }
    assert_eq!(packed_rows(73728, 16 << 20, 34600000, 0), 33962);
}

#[test]
fn m9_patch_codec_boundary() {
    let shape = DataInput {
        retained_input: 128 << 10,
        array_nodes: 64,
        array_elements: 0,
        depth: 8,
    };
    let purpose = EncodePurpose::SparseDynamic(4);
    for (rows, ok) in [(1, false), (2, true), (256, true), (257, false)] {
        assert_eq!(purpose.light(rows, &shape), ok);
    }
    for bigger in [
        DataInput {
            retained_input: shape.retained_input + 1,
            ..shape
        },
        DataInput {
            array_nodes: 65,
            ..shape
        },
        DataInput { depth: 9, ..shape },
    ] {
        assert!(!purpose.light(2, &bigger));
    }
    assert!(!EncodePurpose::Standard.light(2, &shape));
    assert!(!EncodePurpose::SparseDynamic(5).light(2, &shape));
}
