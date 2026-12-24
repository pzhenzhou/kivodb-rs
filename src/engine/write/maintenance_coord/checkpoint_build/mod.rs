//! Local proposal ownership and dependency-ordered analytics object construction.
use std::collections::BTreeMap;
use std::io::{Error, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::{io, mem};

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::checkpoint::analytics::data::LocalData;
use crate::checkpoint::compaction::mapping::Mapping;
use crate::checkpoint::compaction::plan::Evidence;
use crate::checkpoint::{bound, corrupt};
use crate::common::config::{ArtifactCaps, COMPACTION_UPLOADS, CheckpointConfig};
use crate::directory::bbtree::ExactResources;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::base::DeletionSource;
use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};
use crate::protection::Output;
use crate::resources::encoding::EncodingRound;
use crate::resources::{Lease, WorkLimit};
use crate::storage::analytics::file_write::{
    self, ArtifactBytes, DataObjects, EncodedFile, FileWriter,
};
use crate::storage::analytics::tree::scheduler::Scheduler;
use crate::storage::analytics::{ObjectKind, ObjectRef, PageRef, pack};
use crate::visibility::ReadView;
pub(crate) use crate::write::proposal::{
    Backend, Bundle, Frozen, Proposal, ProposalMode, Relocation,
};
use crate::write::table_core::{Table, check_compaction_enabled, compaction_commit_limits};

/// Per-generation hints only. Published reachability remains the GC authority.
struct RetirementCandidates {
    objects: Vec<ObjectIdentity>,
    leases: Vec<Arc<Lease>>,
    encoded: usize,
    limit: usize,
}
impl RetirementCandidates {
    fn new(limit: usize) -> Self {
        Self {
            objects: Vec::new(),
            leases: Vec::new(),
            encoded: 2,
            limit,
        }
    }

    fn push<S: DataObjects>(
        &mut self,
        writer: &FileWriter<S>,
        reference: &ObjectRef,
    ) -> Result<(), EngineError> {
        let lease = writer.reserve_artifact_metadata(
            (reference.key().len()
                + reference.version().len()
                + 2 * mem::size_of::<ObjectIdentity>()
                + 128) as u64,
        )?;
        let identity = object_identity(reference)?;
        let mut length = SerializedLength(0);
        serde_json::to_writer(&mut length, &identity).map_err(corrupt)?;
        let next = self
            .encoded
            .saturating_add(length.0 + usize::from(!self.objects.is_empty()));
        bound(
            "analytics manifest retirement candidates",
            next as u64,
            self.limit as u64,
        )?;
        self.encoded = next;
        self.objects.push(identity);
        self.leases.push(lease);
        Ok(())
    }
}

impl serde::Serialize for RetirementCandidates {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.objects.serialize(serializer)
    }
}

struct SerializedLength(usize);
impl Write for SerializedLength {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| Error::other("metadata length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn object_identity(reference: &ObjectRef) -> Result<ObjectIdentity, EngineError> {
    Ok(ObjectIdentity {
        key: ObjectKey::new(reference.key())?,
        version: ObjectVersion(reference.version().into()),
        length: reference.length(),
        sha256: *reference.digest(),
    })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachmentReference {
    key: String,
    version: String,
    length: u64,
    sha256: [u8; 32],
    kind: String,
}

pub(crate) struct Builder<S: DataObjects> {
    pub exact_resources: Arc<ExactResources>,
    pub exact_work: Arc<Semaphore>,
    pub exact_directory: PathBuf,
    pub table: Weak<Table>,
    pub writer: Arc<FileWriter<S>>,
    pub compaction_writer: Arc<FileWriter<S>>,
    pub compaction_publication_writer: Arc<FileWriter<S>>,
    pub scheduler: Arc<Scheduler>,
    pub deletions: Arc<dyn DeletionSource>,
}
struct FreezeState {
    physical: rebase::Physical,
    commit_lease: Option<crate::checkpoint::compaction::catalog::CommitLease>,
    exact: Option<Arc<crate::directory::checkpoint::PendingVersion>>,
    data: LocalData,
    columns: BTreeMap<String, Arc<EncodedFile>>,
    artifacts: BTreeMap<String, Arc<EncodedFile>>,
    objects: BTreeMap<String, Arc<ObjectRef>>,
    packs: BTreeMap<String, pack::PackProposal>,
    roots: BTreeMap<String, Option<Arc<PageRef>>>,
    frozen: Option<Frozen>,
    deadline: Option<Instant>,
    page_work: Option<Arc<WorkLimit>>,
    upload_work: Option<Arc<WorkLimit>>,
}
struct Ready<S: DataObjects> {
    cut: Option<cut::Cut>,
    ordinal: Option<columns::Changes>,
    exact_resources: Arc<ExactResources>,
    exact_work: Arc<Semaphore>,
    exact_directory: PathBuf,
    view: Arc<ReadView>,
    removed: Vec<FileKey>,
    mapping: Option<Arc<Mapping>>,
    evidence: Option<Evidence>,
    output: Arc<Output>,
    config: CheckpointConfig,
    writer: Arc<FileWriter<S>>,
    scheduler: Arc<Scheduler>,
    table: Weak<Table>,
    deletions: Arc<dyn DeletionSource>,
    round: Arc<EncodingRound>,
    state: Mutex<Option<FreezeState>>,
}
struct CheckedOut<'a> {
    slot: &'a Mutex<Option<FreezeState>>,
    state: Option<FreezeState>,
}

impl Drop for CheckedOut<'_> {
    fn drop(&mut self) {
        *self.slot.lock().expect("exclusive freeze state") = self.state.take();
    }
}

impl<S: DataObjects + 'static> Ready<S> {
    fn checkout(&self) -> Result<CheckedOut<'_>, EngineError> {
        let state = self
            .state
            .lock()
            .map_err(|_| corrupt("freeze state poisoned"))?
            .take()
            .ok_or_else(|| corrupt("proposal already in use"))?;
        Ok(CheckedOut {
            slot: &self.state,
            state: Some(state),
        })
    }

    pub(super) async fn upload_files(
        &self,
        state: &mut FreezeState,
        writer: &Arc<FileWriter<S>>,
        deadline: Instant,
        concurrency: usize,
        check_compaction: bool,
    ) -> Result<(), EngineError> {
        #[derive(Clone, Copy)]
        enum Target {
            Override,
            Data(usize),
            Sparse(usize),
            Bloom(usize, usize),
        }
        let mut jobs = Vec::new();
        for (name, file) in &state.columns {
            jobs.push((
                Target::Override,
                name.clone(),
                ObjectKind::Data,
                file.clone(),
            ));
        }
        for (file_idx, file) in state.data.files.iter().enumerate() {
            let data_name = format!("data-{}", file.id);
            if !state.objects.contains_key(&data_name)
                && let Some(encoded) = file.data.clone()
            {
                jobs.push((Target::Data(file_idx), data_name, ObjectKind::Data, encoded));
            }
            let sparse_name = format!("sparse-{}", file.id);
            if !state.objects.contains_key(&sparse_name)
                && let Some(encoded) = file.sparse.clone()
            {
                jobs.push((
                    Target::Sparse(file_idx),
                    sparse_name,
                    ObjectKind::Sparse,
                    encoded,
                ));
            }
            for (bloom_idx, (key, artifact)) in file.blooms.iter().enumerate() {
                let bloom_name = format!("bloom-{}-{key}", file.id);
                if !state.objects.contains_key(&bloom_name)
                    && let Some(encoded) = artifact.clone()
                {
                    jobs.push((
                        Target::Bloom(file_idx, bloom_idx),
                        bloom_name,
                        ObjectKind::Bloom,
                        encoded,
                    ));
                }
            }
        }
        let table_ref = self.table.upgrade();
        let _upload_timer = table_ref.as_ref().map(|table| {
            crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.upload_files_us)
        });
        let mut jobs = jobs.into_iter();
        let limit = concurrency.max(1);
        loop {
            if check_compaction {
                tokio::task::yield_now().await;
                if let Some(job) = self.round.job() {
                    job.step().await?;
                }
                check_compaction_enabled(self.table()?.as_ref())?;
            }
            let mut uploads = FuturesUnordered::new();
            for (target, name, kind, file) in jobs.by_ref().take(limit) {
                // Each future waits for the service-owned upload ticket. Errors
                // are collected only after every accepted upload in this group ends.
                uploads.push(async move {
                    let object = if kind == ObjectKind::Data {
                        writer
                            .upload_before(
                                if matches!(target, Target::Override) {
                                    file_write::DataRole::Patch
                                } else {
                                    file_write::DataRole::Base
                                },
                                file,
                                self.key(&name)?,
                                deadline,
                                Some(self.output.clone()),
                            )?
                            .wait()
                            .await?
                            .data
                    } else {
                        writer
                            .upload_object_owned(
                                file,
                                self.key(&name)?,
                                kind,
                                Some(deadline),
                                Some(self.output.clone()),
                            )?
                            .wait()
                            .await?
                    };
                    Ok::<_, EngineError>((target, name, object))
                });
            }
            if uploads.is_empty() {
                break;
            }
            let mut failure = None;
            while let Some(result) = uploads.next().await {
                match result {
                    Ok((target, name, object)) => {
                        state.objects.insert(name.clone(), object);
                        // Physical outputs remain available for local rebase.
                        match target {
                            Target::Override => {
                                state.columns.remove(&name);
                            }
                            Target::Data(i) => {
                                if self.mapping.is_none() {
                                    state.data.files[i].data.take();
                                }
                            }
                            Target::Sparse(i) => {
                                state.data.files[i].sparse.take();
                            }
                            Target::Bloom(i, j) => {
                                state.data.files[i].blooms[j].1.take();
                            }
                        }
                    }
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
        }
        Ok(())
    }

    /// Full decoded pages can exceed the discretionary part of the shared
    /// metadata pool. Keep compaction scratch in its maintenance allowance.
    fn decode_lease(&self, bytes: u64) -> Result<Arc<Lease>, EngineError> {
        if self.compacting() {
            crate::write::table_core::compaction_accounting(self.table()?.as_ref())?.reserve(bytes)
        } else {
            self.writer.reserve_artifact_metadata(bytes)
        }
    }

    async fn upload_build(&self, writer: &Arc<FileWriter<S>>) -> Result<(), EngineError> {
        let deadline = self.round.job().map_or_else(
            || Instant::now() + self.config.retry_round_timeout,
            |job| job.deadline(),
        );
        let mut checkout = self.checkout()?;
        let state = checkout.state.as_mut().expect("checked out freeze state");
        let limits = compaction_commit_limits(self.table()?.as_ref())?;
        let work = Arc::new(WorkLimit::new("compaction rolling IO budget", limits.bytes));
        writer.limit_upload_work(work.clone())?;
        state.upload_work = Some(work);
        self.upload_files(state, writer, deadline, COMPACTION_UPLOADS, true)
            .await?;
        if self.mapping.is_some() {
            self.sort_relocations(state).await?;
        }
        Ok(())
    }

    fn table(&self) -> Result<Arc<Table>, EngineError> {
        self.table.upgrade().ok_or(EngineError::Closed)
    }

    fn key(&self, name: &str) -> Result<ObjectKey, EngineError> {
        ObjectKey::new(format!(
            "rust-analytics-1/checkpoint/{}/{name}",
            self.output.publication()
        ))
        .map_err(corrupt)
    }

    async fn object(
        &self,
        state: &mut FreezeState,
        name: &str,
        kind: ObjectKind,
        bytes: Vec<u8>,
        caps: ArtifactCaps,
    ) -> Result<Arc<ObjectRef>, EngineError> {
        if let Some(object) = state.objects.get(name) {
            return Ok(object.clone());
        }
        let encoded = if let Some(encoded) = state.artifacts.get(name) {
            encoded.clone()
        } else {
            bound(
                "checkpoint artifact bytes",
                bytes.len() as u64,
                caps.encoded,
            )?;
            if matches!(kind, ObjectKind::Schema | ObjectKind::FileMetadata) {
                bound(
                    "checkpoint control metadata decoded bytes",
                    (bytes.len() as u64).saturating_mul(32).saturating_add(4096),
                    caps.decoded,
                )?;
            }
            let encoded = self
                .writer
                .encode_artifact(caps.encoded, caps.decoded, move || {
                    Ok(ArtifactBytes {
                        bytes,
                        metadata: (),
                    })
                })?
                .wait()
                .await?
                .file;
            state.artifacts.insert(name.into(), encoded.clone());
            encoded
        };
        let object = self
            .writer
            .upload_object_owned(
                encoded,
                self.key(name)?,
                kind,
                Some(
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing publication deadline"))?,
                ),
                Some(self.output.clone()),
            )?
            .wait()
            .await?;
        state.objects.insert(name.into(), object.clone());
        state.artifacts.remove(name);
        Ok(object)
    }
}
impl<S: DataObjects + 'static> Proposal for Ready<S> {
    fn mode(&self) -> ProposalMode {
        if self.ordinal.is_some() {
            ProposalMode::OrdinalMaintenance
        } else if self.mapping.is_some() {
            ProposalMode::PhysicalRewrite
        } else if !self.removed.is_empty() {
            ProposalMode::DirectRetirement
        } else {
            ProposalMode::Checkpoint
        }
    }

    #[cfg(test)]
    fn stage_ordinal_fixture(&mut self) {
        self.ordinal = Some(columns::ordinal_fixture(&self.view));
    }

    fn view(&self) -> &Arc<ReadView> {
        &self.view
    }

    fn stats(&self) -> file_write::UploadStats {
        self.writer.upload_stats()
    }

    fn catch_up(&self, head: Option<Arc<ReadView>>) -> BoxFuture<'_, Result<(), EngineError>> {
        Box::pin(async move {
            let mut checkout = self.checkout()?;
            let state = checkout
                .state
                .as_mut()
                .expect("exclusive physical preparation");
            let deadline = self.round.job().expect("physical job").deadline();
            self.round.publishing(deadline)?;
            state.deadline = Some(deadline);
            state.frozen = None;
            state.exact = None;
            state.artifacts.clear();
            state.packs.clear();
            state.roots.clear();
            state.objects.retain(|name, _| {
                state.data.files.iter().any(|file| {
                    name == &format!("data-{}", file.id)
                        || name == &format!("sparse-{}", file.id)
                        || name.starts_with(&format!("bloom-{}-", file.id))
                })
            });
            // Rollover requeues only after invalidating the old proofs.
            // Exact maintenance owns the next generation.
            let Some(head) = head else {
                return Ok(());
            };
            #[cfg(test)]
            self.table()?
                .publication_hooks
                .physical_preparations
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let prepared = self.prepare_physical(state, head.clone(), true).await?;
            self.check_exact_origins(
                state,
                head.directories().expect("prepared parent"),
                &prepared,
            )?;
            state.physical.prepared(head, prepared)
        })
    }

    fn freeze(
        &self,
        head: Arc<ReadView>,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Frozen, EngineError>> {
        Box::pin(async move {
            let mut checkout = self.checkout()?;
            let state = checkout.state.as_mut().expect("checked out freeze state");
            if let Some(frozen) = &state.frozen {
                return Ok(frozen.clone());
            }
            let deadline = state.deadline.map_or(deadline, |old| old.min(deadline));
            self.round.publishing(deadline)?;
            state.deadline = Some(deadline);
            if self.compacting() && state.page_work.is_none() {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                let limits = compaction_commit_limits(&table)?;
                if let Some(mapping) = &self.mapping {
                    bound(
                        "compaction commit rows",
                        mapping.counts.iter().sum(),
                        limits.rows,
                    )?;
                }
                state.page_work = Some(Arc::new(WorkLimit::new(
                    "compaction directory page work",
                    limits.pages,
                )));
                let previous = self.writer.upload_stats();
                let remaining = limits.bytes.checked_sub(previous.charged_bytes()).ok_or(
                    EngineError::ResourceExhausted {
                        resource: "compaction directory upload bytes",
                    },
                )?;
                let uploads = state.upload_work.get_or_insert_with(|| {
                    Arc::new(WorkLimit::new(
                        "compaction directory upload bytes",
                        remaining,
                    ))
                });
                uploads.tighten(remaining);
                self.writer.limit_upload_work(uploads.clone())?;
            }
            let table_ref = self.table.upgrade();
            let _freeze_timer = table_ref.as_ref().map(|table| {
                crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.freeze_us)
            });
            let work = self.freeze_inner(state, head);
            let frozen = match self.round.job() {
                Some(job) => job.run(work).await?,
                None => work.await?,
            };
            state.frozen = Some(frozen.clone());
            Ok(frozen)
        })
    }
}

fn charge(used: &mut u64, bytes: u64, cap: u64) -> Result<(), EngineError> {
    let next = used.saturating_add(bytes);
    bound("checkpoint directory mutations", next, cap)?;
    *used = next;
    Ok(())
}

#[cfg(test)]
pub(in crate::write) use freeze::{UncoveredFixture, register_uncovered_fixture};

mod attachments;
mod build;
mod columns;
mod consolidate;
mod cut;
mod directory;
mod freeze;

mod zonemap;

mod exact;
mod rebase;
