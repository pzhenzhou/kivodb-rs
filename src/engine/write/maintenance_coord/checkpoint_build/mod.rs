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
use crate::checkpoint::build::{Directory, Failure, Input};
use crate::checkpoint::compaction::Readers;
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::compaction::mapping::Mapping;
use crate::checkpoint::compaction::plan::Evidence;
use crate::checkpoint::{LocalReady, bound, corrupt};
use crate::common::config::{ArtifactCaps, COMPACTION_UPLOADS, CheckpointConfig};
use crate::directory::bbtree::ExactResources;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::base::{DeletionSource, DirectorySnapshot};
use crate::object_store::{ObjectBytes, ObjectIdentity, ObjectKey, ObjectVersion};
use crate::protection::Output;
use crate::protection::provenance::Construction;
use crate::resources::encoding::EncodingRound;
use crate::resources::{Lease, WorkLimit};
use crate::storage::analytics::file_write::{
    self, ArtifactBytes, DataObjects, EncodedFile, FileWriter,
};
use crate::storage::analytics::tree::scheduler::Scheduler;
use crate::storage::analytics::{FileState, ObjectKind, ObjectRef, PageRef, pack};
use crate::write::{ReadView, Table, WriteTable};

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

pub(crate) trait Backend: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn compact(
        &self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        readers: Option<Readers>,
    ) -> BoxFuture<'_, Result<Bundle, Failure>>;
    fn build(
        &self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Bundle, Failure>>;
}
/// Missing composition dependencies fail explicitly; there is no legacy fallback.
pub(crate) struct UnavailableBackend;
impl Backend for UnavailableBackend {
    fn available(&self) -> bool {
        false
    }

    fn compact(
        &self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        _: Option<Readers>,
    ) -> BoxFuture<'_, Result<Bundle, Failure>> {
        self.build(input, directory, config, Instant::now())
    }

    fn build(
        &self,
        _: Input,
        _: Directory,
        _: CheckpointConfig,
        _: Instant,
    ) -> BoxFuture<'_, Result<Bundle, Failure>> {
        Box::pin(async {
            Err(Failure {
                error: EngineError::Unsupported {
                    operation: "analytics checkpoint dependencies",
                },
                debt: None,
                cleanup_failure: None,
                utilization: Default::default(),
            })
        })
    }
}

pub(crate) trait Proposal: Send + Sync {
    fn physical_rewrite(&self) -> bool;
    fn view(&self) -> &Arc<ReadView>;
    fn stats(&self) -> file_write::UploadStats;
    fn freeze(
        &self,
        head: Arc<ReadView>,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Frozen, EngineError>>;
}
#[derive(Clone)]
pub(crate) struct Frozen {
    pub construction: Arc<Construction>,
    pub upload_work: Option<Arc<WorkLimit>>,
    pub relocation: Option<Relocation>,
    pub snapshot: DirectorySnapshot,
    pub catalog: Option<Result<Arc<Catalog>, EngineError>>,
    pub bytes: ObjectBytes,
}
#[derive(Clone)]
pub(crate) struct Relocation {
    pub page_work: Arc<WorkLimit>,
    pub mapping: Arc<Mapping>,
    pub outputs: Vec<FileState>,
    pub deleted: Vec<Vec<u64>>,
}
pub(crate) struct Bundle {
    pub proposal: Arc<dyn Proposal>,
    pub directory: Directory,
    pub report: LocalReady,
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
    exact: Option<Arc<crate::directory::checkpoint::PendingVersion>>,
    data: LocalData,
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
    exact_resources: Arc<ExactResources>,
    exact_work: Arc<Semaphore>,
    exact_directory: PathBuf,
    commit_lease: Option<Arc<Lease>>,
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

    async fn upload_build(&self, writer: &Arc<FileWriter<S>>) -> Result<(), EngineError> {
        let deadline = Instant::now() + self.config.retry_round_timeout;
        let mut checkout = self.checkout()?;
        let state = checkout.state.as_mut().expect("checked out freeze state");
        let mut jobs = Vec::new();
        for file in &state.data.files {
            jobs.push((
                format!("data-{}", file.id),
                ObjectKind::Data,
                file.data.clone(),
            ));
            jobs.push((
                format!("sparse-{}", file.id),
                ObjectKind::Sparse,
                file.sparse.clone(),
            ));
            for (key, artifact) in &file.blooms {
                jobs.push((
                    format!("bloom-{}-{key}", file.id),
                    ObjectKind::Bloom,
                    artifact.clone(),
                ));
            }
        }
        let mut jobs = jobs.into_iter();
        loop {
            self.table()?.check_compaction_enabled()?;
            let mut uploads = FuturesUnordered::new();
            for (name, kind, file) in jobs.by_ref().take(COMPACTION_UPLOADS) {
                // Each future waits for the service-owned upload ticket. Errors
                // are collected only after every accepted upload in this group ends.
                uploads.push(async move {
                    async {
                        if kind == ObjectKind::Data {
                            let uploaded = writer
                                .upload_before(
                                    file,
                                    self.key(&name)?,
                                    deadline,
                                    Some(self.output.clone()),
                                )?
                                .wait()
                                .await?;
                            Ok(vec![(name, uploaded.data)])
                        } else {
                            let object = writer
                                .upload_object_owned(
                                    file,
                                    self.key(&name)?,
                                    kind,
                                    Some(deadline),
                                    Some(self.output.clone()),
                                )?
                                .wait()
                                .await?;
                            Ok::<_, EngineError>(vec![(name, object)])
                        }
                    }
                    .await
                });
            }
            if uploads.is_empty() {
                break;
            }
            let mut failure = None;
            while let Some(result) = uploads.next().await {
                match result {
                    Ok(objects) => state.objects.extend(objects),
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

    fn table(&self) -> Result<WriteTable, EngineError> {
        Ok(WriteTable {
            inner: self.table.upgrade().ok_or(EngineError::Closed)?,
        })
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
        Ok(object)
    }
}
impl<S: DataObjects + 'static> Proposal for Ready<S> {
    fn physical_rewrite(&self) -> bool {
        !self.removed.is_empty()
    }

    fn view(&self) -> &Arc<ReadView> {
        &self.view
    }

    fn stats(&self) -> file_write::UploadStats {
        self.writer.upload_stats()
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
            if let Some(mapping) = &self.mapping
                && state.page_work.is_none()
            {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                let limits = crate::write::compaction::commit_limits(&table)?;
                let rows = mapping.counts.iter().sum();
                bound("compaction commit rows", rows, limits.rows)?;
                state.page_work = Some(Arc::new(WorkLimit::new(
                    "compaction directory page work",
                    limits.pages,
                )));
                let uploads = Arc::new(WorkLimit::new(
                    "compaction directory upload bytes",
                    limits.bytes,
                ));
                self.writer.limit_upload_work(uploads.clone())?;
                state.upload_work = Some(uploads);
            }
            let frozen = self.freeze_inner(state, head).await?;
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

mod attachments;
mod build;
mod directory;
mod freeze;

mod zonemap;

mod exact;
