//! Local proposal ownership and dependency-ordered analytics object construction.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::time::Instant;

use super::super::{LocalReady, Utilization, bound, corrupt};
use super::{format_error, schedule_error};
use crate::api::{EngineError, RevisionToken};
use crate::common::config::CheckpointConfig;
use crate::gc::Output;
use crate::gc::provenance::Construction;
use crate::index::base::{DeletionSource, DirectorySnapshot};
use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};
use crate::resources::Lease;
use crate::storage::analytics::file_write::{DataObjects, EncodedFile, FileWriter};
use crate::storage::analytics::page::{FileKey, LeafValue, PrimaryValue};
use crate::storage::analytics::tree::scheduler::Scheduler;
use crate::storage::analytics::tree::{Expectation, Mutation, Tree};
use crate::storage::analytics::*;
use crate::write::{ReadView, WriteTable};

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
                + 2 * std::mem::size_of::<ObjectIdentity>()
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

struct SerializedLength(usize);
impl std::io::Write for SerializedLength {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("metadata length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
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
    fn compact(
        &self,
        input: super::super::build::Input,
        directory: super::super::build::Directory,
        config: CheckpointConfig,
        readers: Option<crate::checkpoint::compaction::Readers>,
    ) -> BoxFuture<'_, Result<Bundle, super::super::build::Failure>>;
    fn build(
        &self,
        input: super::super::build::Input,
        directory: super::super::build::Directory,
        config: CheckpointConfig,
    ) -> BoxFuture<'_, Result<Bundle, super::super::build::Failure>>;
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
    pub upload_work: Option<Arc<crate::resources::WorkLimit>>,
    pub relocation: Option<Relocation>,
    pub snapshot: DirectorySnapshot,
    pub catalog: Option<Result<Arc<crate::checkpoint::compaction::catalog::Catalog>, EngineError>>,
    pub bytes: crate::object_store::ObjectBytes,
}
#[derive(Clone)]
pub(crate) struct Relocation {
    pub page_work: Arc<crate::resources::WorkLimit>,
    pub mapping: Arc<crate::checkpoint::compaction::mapping::Mapping>,
    pub outputs: Vec<FileState>,
    pub deleted: Vec<roaring::RoaringTreemap>,
}
pub(crate) struct Bundle {
    pub proposal: Arc<dyn Proposal>,
    pub directory: super::super::build::Directory,
    pub report: LocalReady,
}
pub(crate) struct Builder<S: DataObjects> {
    pub table: std::sync::Weak<crate::write::Table>,
    pub writer: Arc<FileWriter<S>>,
    pub compaction_writer: Arc<FileWriter<S>>,
    pub scheduler: Arc<Scheduler>,
    pub deletions: Arc<dyn DeletionSource>,
}
impl<S: DataObjects + 'static> Backend for Builder<S> {
    fn compact(
        &self,
        input: super::super::build::Input,
        mut directory: super::super::build::Directory,
        config: CheckpointConfig,
        readers: Option<crate::checkpoint::compaction::Readers>,
    ) -> BoxFuture<'_, Result<Bundle, super::super::build::Failure>> {
        Box::pin(async move {
            self.compaction_writer.reset_upload_stats();
            let started = std::time::Instant::now();
            let view = input.view;
            let result = async {
                let readers = readers.ok_or(EngineError::Unsupported {
                    operation: "analytics compaction readers",
                })?;
                let table = WriteTable {
                    inner: self.table.upgrade().ok_or(EngineError::Closed)?,
                };
                crate::checkpoint::compaction::build(
                    &table,
                    view.clone(),
                    &mut directory,
                    &config,
                    self.compaction_writer.clone(),
                    readers,
                )
                .await
            }
            .await
            .and_then(|built| {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                Ok((built, WriteTable { inner: table }.new_output()?))
            });
            match result {
                Ok((built, output)) => {
                    let data = built.data;
                    let removed = built.removed;
                    let evidence = built.evidence;
                    let id = output.publication().to_owned();
                    let report = LocalReady {
                        compaction: Some(evidence.clone()),
                        target: RevisionToken {
                            identity: view.identity().clone(),
                            revision: view.queryable(),
                        },
                        publication: Some(id.clone()),
                        utilization: Utilization {
                            winners: data.files.iter().map(|f| f.data.rows()).sum(),
                            result_records: view.queryable() - view.checkpoint(),
                            artifact_bytes: data.files.iter().map(|f| f.data.length()).sum(),
                            artifact_count: data.files.len(),
                            workspace_bytes: config.memory_bytes,
                            build_time: started.elapsed(),
                            ..Default::default()
                        },
                    };
                    let proposal = Arc::new(Ready {
                        commit_lease: Some(built.commit_lease),
                        view,
                        removed,
                        mapping: Some(built.mapping),
                        evidence: Some(evidence),
                        output,
                        config,
                        writer: self.compaction_writer.clone(),
                        scheduler: self.scheduler.clone(),
                        table: self.table.clone(),
                        deletions: self.deletions.clone(),
                        state: tokio::sync::Mutex::new(FreezeState {
                            data,
                            artifacts: BTreeMap::new(),
                            objects: BTreeMap::new(),
                            packs: BTreeMap::new(),
                            roots: BTreeMap::new(),
                            mismatches: Vec::new(),
                            frozen: None,
                            page_work: None,
                            upload_work: None,
                            deadline: None,
                        }),
                    });
                    if let Err(error) = proposal.upload_build().await {
                        drop(proposal);
                        let cleanup_failure = directory
                            .blocking(|directory| directory.cleanup())
                            .await
                            .err();
                        return Err(super::super::build::Failure {
                            error,
                            debt: cleanup_failure.as_ref().map(|_| directory),
                            cleanup_failure,
                            utilization: Utilization::default(),
                        });
                    }
                    Ok(Bundle {
                        report,
                        directory,
                        proposal,
                    })
                }
                Err(error) => {
                    let cleanup_failure = directory.blocking(|d| d.cleanup()).await.err();
                    Err(super::super::build::Failure {
                        error,
                        debt: cleanup_failure.as_ref().map(|_| directory),
                        cleanup_failure,
                        utilization: Utilization::default(),
                    })
                }
            }
        })
    }

    fn build(
        &self,
        input: super::super::build::Input,
        directory: super::super::build::Directory,
        config: CheckpointConfig,
    ) -> BoxFuture<'_, Result<Bundle, super::super::build::Failure>> {
        Box::pin(async move {
            self.writer.reset_upload_stats();
            let started = std::time::Instant::now();
            let view = input.view;
            let work_view = view.clone();
            let work_config = config.clone();
            let result = tokio::task::spawn_blocking(move || {
                let mut directory = directory;
                let sorted = super::sort::winners(&work_view, &mut directory, &work_config);
                (directory, sorted)
            })
            .await;
            let (mut directory, sorted) = match result {
                Ok(value) => value,
                Err(e) => {
                    return Err(super::super::build::Failure {
                        error: super::super::worker_error(e),
                        debt: None,
                        cleanup_failure: None,
                        utilization: Utilization::default(),
                    });
                }
            };
            let encoded = match sorted {
                Ok(sorted) => {
                    super::data::encode(view.clone(), sorted, self.writer.clone(), config.clone())
                        .await
                }
                Err(error) => Err(error),
            };
            let encoded = encoded.and_then(|data| {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                Ok((data, WriteTable { inner: table }.new_output()?))
            });
            match encoded {
                Ok((data, output)) => {
                    let id = output.publication().to_owned();
                    let report = LocalReady {
                        compaction: None,
                        target: RevisionToken {
                            identity: view.identity().clone(),
                            revision: view.queryable(),
                        },
                        publication: Some(id.clone()),
                        utilization: Utilization {
                            winners: data.files.iter().map(|f| f.data.rows()).sum(),
                            result_records: view.queryable() - view.checkpoint(),
                            artifact_bytes: data.files.iter().map(|f| f.data.length()).sum(),
                            artifact_count: data.files.len(),
                            workspace_bytes: config.memory_bytes,
                            build_time: started.elapsed(),
                            ..Default::default()
                        },
                    };
                    Ok(Bundle {
                        report,
                        directory,
                        proposal: Arc::new(Ready {
                            commit_lease: None,
                            view,
                            removed: Vec::new(),
                            mapping: None,
                            evidence: None,
                            output,
                            config,
                            writer: self.writer.clone(),
                            scheduler: self.scheduler.clone(),
                            table: self.table.clone(),
                            deletions: self.deletions.clone(),
                            state: tokio::sync::Mutex::new(FreezeState {
                                data,
                                artifacts: BTreeMap::new(),
                                objects: BTreeMap::new(),
                                packs: BTreeMap::new(),
                                roots: BTreeMap::new(),
                                mismatches: Vec::new(),
                                frozen: None,
                                page_work: None,
                                upload_work: None,
                                deadline: None,
                            }),
                        }),
                    })
                }
                Err(error) => {
                    let cleanup_failure = directory.blocking(|d| d.cleanup()).await.err();
                    Err(super::super::build::Failure {
                        error,
                        debt: cleanup_failure.as_ref().map(|_| directory),
                        cleanup_failure,
                        utilization: Utilization::default(),
                    })
                }
            }
        })
    }
}
struct FreezeState {
    data: super::data::LocalData,
    artifacts: BTreeMap<String, Arc<EncodedFile>>,
    objects: BTreeMap<String, Arc<ObjectRef>>,
    packs: BTreeMap<String, pack::PackProposal>,
    roots: BTreeMap<String, Option<Arc<PageRef>>>,
    mismatches: Vec<crate::storage::analytics::tree::Mismatch>,
    frozen: Option<Frozen>,
    deadline: Option<Instant>,
    page_work: Option<Arc<crate::resources::WorkLimit>>,
    upload_work: Option<Arc<crate::resources::WorkLimit>>,
}
struct Ready<S: DataObjects> {
    commit_lease: Option<Arc<crate::resources::Lease>>,
    view: Arc<ReadView>,
    removed: Vec<FileKey>,
    mapping: Option<Arc<crate::checkpoint::compaction::mapping::Mapping>>,
    evidence: Option<crate::checkpoint::compaction::plan::Evidence>,
    output: Arc<Output>,
    config: CheckpointConfig,
    writer: Arc<FileWriter<S>>,
    scheduler: Arc<Scheduler>,
    table: std::sync::Weak<crate::write::Table>,
    deletions: Arc<dyn DeletionSource>,
    state: tokio::sync::Mutex<FreezeState>,
}
impl<S: DataObjects + 'static> Ready<S> {
    async fn upload_build(&self) -> Result<(), EngineError> {
        let deadline = Instant::now() + self.config.retry_round_timeout;
        let mut state = self.state.lock().await;
        let mut jobs = Vec::new();
        for file in &state.data.files {
            jobs.push((
                format!("data-{}", file.id),
                ObjectKind::Data,
                file.data.clone(),
            ));
            jobs.push((
                format!("stats-{}", file.id),
                ObjectKind::FileMetadata,
                file.statistics.clone(),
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
            for (name, kind, file) in jobs
                .by_ref()
                .take(crate::common::config::COMPACTION_UPLOADS)
            {
                // Each future waits for the service-owned upload ticket. Errors
                // are collected only after every accepted upload in this group ends.
                uploads.push(async move {
                    async {
                        if kind == ObjectKind::Data {
                            let uploaded = self
                                .writer
                                .upload_before(
                                    file,
                                    self.key(&name)?,
                                    deadline,
                                    Some(self.output.clone()),
                                )?
                                .wait()
                                .await?;
                            Ok(vec![
                                (
                                    name.replacen("data-", "integrity-", 1),
                                    uploaded.integrity.descriptor().clone(),
                                ),
                                (name, uploaded.data),
                            ])
                        } else {
                            let object = self
                                .writer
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
        caps: crate::common::config::ArtifactCaps,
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
                .encode_artifact(caps.encoded, caps.decoded, move || Ok((bytes, ())))?
                .wait()
                .await?
                .0;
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

    fn binding(&self, kind: DirectoryKind) -> Result<PageSchema, EngineError> {
        let layout = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("checkpoint history format"))?
            .layout();
        let comparator = match kind {
            DirectoryKind::GcWork
            | DirectoryKind::GcSource
            | DirectoryKind::GcGraph
            | DirectoryKind::GcGraphJob
            | DirectoryKind::GcSweep => {
                return Err(corrupt("GC directory in table checkpoint"));
            }
            DirectoryKind::Primary => layout
                .primary_comparator(self.view.schema())
                .and_then(|c| c.identity())
                .map_err(corrupt)?,
            DirectoryKind::File => layout
                .cluster_comparator(self.view.schema())
                .and_then(|c| c.identity())
                .map_err(corrupt)?,
            DirectoryKind::Operation => crate::object_store::digest(b"kivodb.operation-utf8/1"),
            DirectoryKind::Revision => crate::object_store::digest(b"kivodb.revision-u64/1"),
            DirectoryKind::Selection => crate::object_store::digest(b"kivodb.selection-u64/1"),
        };
        Ok(PageSchema {
            directory: kind,
            level: 0,
            table: self.view.identity().table_id.clone(),
            history: self.view.identity().history_epoch.clone(),
            comparator,
        })
    }

    fn tree(&self, kind: DirectoryKind, root: Option<Arc<PageRef>>) -> Result<Tree, EngineError> {
        let mut binding = self.binding(kind)?;
        let limits = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("checkpoint history format"))?
            .limits()
            .clone();
        if let Some(root) = root {
            for level in 0..32 {
                binding.level = level;
                if schema_identity(page_schema(&binding).map_err(format_error)?.as_ref())
                    .map_err(format_error)?
                    == *root.schema()
                {
                    return Tree::reopen(binding, root, limits).map_err(format_error);
                }
            }
            Err(corrupt("directory root binding"))
        } else {
            Tree::empty(binding, limits).map_err(format_error)
        }
    }

    async fn directory(
        &self,
        state: &mut FreezeState,
        name: &str,
        mut tree: Tree,
        mut changes: Vec<Mutation>,
    ) -> Result<Option<Arc<PageRef>>, EngineError> {
        if let Some(root) = state.roots.get(name) {
            return Ok(root.clone());
        }
        if !state.packs.contains_key(name) {
            changes.sort_by(|a, b| a.key.cmp(&b.key));
            if changes.windows(2).any(|w| w[0].key == w[1].key) {
                return Err(corrupt("duplicate directory mutation"));
            }
            let table = self.table()?;
            let nodes = (self.config.memory_bytes
                / crate::common::config::index_node_charge(tree.limits().directory_page.decoded)
                    .map_err(corrupt)?)
            .max(1);
            let reserved = table.reserve_index_nodes(tree.limits(), nodes)?;
            tree.work_limit = state.page_work.clone();
            tree.protection = Some(self.output.clone());
            let candidate = self
                .scheduler
                .build(
                    tree,
                    changes,
                    reserved,
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing publication deadline"))?,
                    read::ReadCancellation::default(),
                )
                .map_err(schedule_error)?
                .wait()
                .await
                .map_err(schedule_error)?;
            if name == "primary" {
                state.mismatches = candidate.mismatches.clone();
            } else if !candidate.mismatches.is_empty() {
                return Err(corrupt("unexpected directory mismatch"));
            }
            state.packs.insert(
                name.into(),
                pack::PackProposal::new(candidate).map_err(format_error)?,
            );
        }
        let packed = state
            .packs
            .get_mut(name)
            .ok_or_else(|| corrupt("pack proposal"))?
            .finish_protected(&self.writer, state.deadline, Some(&self.output))
            .await?;
        let root = packed.root.clone();
        state.roots.insert(name.into(), root.clone());
        Ok(root)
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
            let mut state = self.state.lock().await;
            if let Some(frozen) = &state.frozen {
                return Ok(frozen.clone());
            }
            state.deadline = Some(state.deadline.map_or(deadline, |old| old.min(deadline)));
            if let Some(mapping) = &self.mapping
                && state.page_work.is_none()
            {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                let limits = crate::write::compaction::commit_limits(&table)?;
                let rows = mapping.counts.iter().sum();
                bound("compaction commit rows", rows, limits.rows)?;
                state.page_work = Some(Arc::new(crate::resources::WorkLimit::new(
                    "compaction directory page work",
                    limits.pages,
                )));
                let uploads = Arc::new(crate::resources::WorkLimit::new(
                    "compaction directory upload bytes",
                    limits.bytes,
                ));
                self.writer.limit_upload_work(uploads.clone())?;
                state.upload_work = Some(uploads);
            }
            let frozen = self.freeze_inner(&mut state, head).await?;
            state.frozen = Some(frozen.clone());
            Ok(frozen)
        })
    }
}

impl<S: DataObjects + 'static> Ready<S> {
    async fn freeze_inner(
        &self,
        state: &mut FreezeState,
        head: Arc<ReadView>,
    ) -> Result<Frozen, EngineError> {
        let deadline = state
            .deadline
            .ok_or_else(|| corrupt("missing publication deadline"))?;
        let previous = head
            .directories()
            .ok_or_else(|| corrupt("missing captured directories"))?
            .clone();
        previous.validate(self.view.schema())?;
        let target = if self.physical_rewrite() {
            previous.checkpoint
        } else {
            self.view.queryable()
        };
        let commit_lease = self.commit_lease.clone();
        let commit = if let Some(mapping) = &self.mapping {
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            let policy = crate::write::compaction::lock(&table)?;
            let candidate = policy
                .candidate
                .as_ref()
                .ok_or_else(|| corrupt("compaction candidate absent at commit"))?;
            let catalog = policy
                .catalog
                .as_ref()
                .ok_or_else(|| corrupt("compaction catalog absent at commit"))?;
            let outputs = state
                .data
                .files
                .iter()
                .map(|file| {
                    (
                        crate::checkpoint::compaction::fanout::Bounds {
                            min: file.cluster_min.clone(),
                            max: file.cluster_max.clone(),
                        },
                        file.data.rows(),
                    )
                })
                .collect();
            Some(
                crate::checkpoint::compaction::commit::prepare(
                    mapping.clone(),
                    candidate,
                    self.view
                        .directories()
                        .expect("captured directories")
                        .clone(),
                    previous.clone(),
                    catalog,
                    outputs,
                    self.deletions.as_ref(),
                    &self.table()?.compaction_config(),
                    deadline,
                    commit_lease.clone().expect("commit lease"),
                    state.page_work.clone().expect("compaction page allowance"),
                )
                .await?,
            )
        } else {
            None
        };
        let mut expectations = BTreeMap::new();
        let mut expected_skips = std::collections::BTreeSet::new();
        let mut output_states = Vec::new();
        let format = previous.format.clone();
        let generation = previous
            .generation
            .checked_add(1)
            .ok_or_else(|| corrupt("checkpoint generation exhausted"))?;
        let manifest_limit = (format
            .limits()
            .manifest
            .encoded
            .min(format.limits().manifest.decoded.saturating_sub(4096) / 32)
            as usize)
            .min(self.config.max_manifest_bytes);
        let mut retired = RetirementCandidates::new(manifest_limit);
        let caps = format.limits().file_descriptor;
        let schema_bytes = serde_json::to_vec(&crate::wal::SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(self.view.schema().as_ref()).map_err(corrupt)?,
        })
        .map_err(corrupt)?;
        let schema = self
            .object(
                state,
                "schema",
                ObjectKind::Schema,
                schema_bytes,
                format.limits().schema,
            )
            .await?;
        if !self.removed.is_empty() {
            let table = WriteTable {
                inner: self.table.upgrade().ok_or(EngineError::Closed)?,
            };
            table.check_compaction_enabled()?;
            let evidence = self
                .evidence
                .as_ref()
                .ok_or_else(|| corrupt("compaction output proof missing"))?;
            if evidence.input_files != self.removed.len()
                || evidence.output_files != state.data.files.len()
                || evidence.output_files > evidence.input_files
            {
                return Err(corrupt("compaction output proof shape"));
            }
        }
        let mut mutation_bytes = 0;
        let mut file_changes = Vec::new();
        let mut primary_changes = BTreeMap::new();
        let sorted = state
            .data
            .sorted
            .open(self.config.analytics_sort_chunk_bytes())?;
        let mut sorted = sorted;
        for i in 0..state.data.files.len() {
            let file = state.data.files[i].clone();
            let data_name = format!("data-{}", file.id);
            let (data, integrity) = if let (Some(data), Some(integrity)) = (
                state.objects.get(&data_name),
                state.objects.get(&format!("integrity-{}", file.id)),
            ) {
                (data.clone(), integrity.clone())
            } else {
                let uploaded = self
                    .writer
                    .upload_before(
                        file.data.clone(),
                        self.key(&data_name)?,
                        deadline,
                        Some(self.output.clone()),
                    )?
                    .wait()
                    .await?;
                let integrity = uploaded.integrity.descriptor().clone();
                state
                    .objects
                    .insert(data_name.clone(), uploaded.data.clone());
                state
                    .objects
                    .insert(format!("integrity-{}", file.id), integrity.clone());
                (uploaded.data, integrity)
            };
            let mut refs = Vec::new();
            let mut artifacts = vec![
                (
                    format!("stats-{}", file.id),
                    ObjectKind::FileMetadata,
                    file.statistics.clone(),
                    None,
                ),
                (
                    format!("sparse-{}", file.id),
                    ObjectKind::Sparse,
                    file.sparse.clone(),
                    None,
                ),
            ];
            artifacts.extend(file.blooms.iter().map(|(key, bytes)| {
                (
                    format!("bloom-{}-{key}", file.id),
                    ObjectKind::Bloom,
                    bytes.clone(),
                    Some(*key),
                )
            }));
            for (name, kind, bytes, key) in artifacts {
                let reference = if let Some(object) = state.objects.get(&name) {
                    object.clone()
                } else {
                    let object = self
                        .writer
                        .upload_object_owned(
                            bytes,
                            self.key(&name)?,
                            kind,
                            Some(deadline),
                            Some(self.output.clone()),
                        )?
                        .wait()
                        .await?;
                    state.objects.insert(name, object.clone());
                    object
                };
                refs.push((key, reference));
            }
            // This descriptor contains only object identities. Statistics and
            // Bloom payloads stay in their binary artifacts.
            let metadata = self
                .object(
                    state,
                    &format!("metadata-{}", file.id),
                    ObjectKind::FileMetadata,
                    serde_json::to_vec(&refs).map_err(corrupt)?,
                    caps,
                )
                .await?;
            let descriptor = Arc::new(
                DataFileRef::new(
                    file.id.clone(),
                    data,
                    file.data.rows(),
                    *self.view.schema().fingerprint(),
                    1,
                    format
                        .layout()
                        .cluster_comparator(self.view.schema())
                        .and_then(|c| c.identity())
                        .map_err(corrupt)?,
                    file.cluster_min.clone(),
                    file.cluster_max.clone(),
                    integrity,
                    metadata,
                    self.view.schema().limits().max_key_bytes,
                )
                .map_err(format_error)?,
            );
            let file_key = FileKey::from_file(&descriptor);
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    file.id,
                    file.data.rows(),
                    0,
                    SelectionMode::None,
                )
                .map_err(format_error)?,
            );
            let file_state = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                descriptor,
                deleted,
            )
            .map_err(format_error)?;
            let file_state = if let Some(commit) = &commit {
                self.output_selection(state, &previous, file_state, &commit.deleted[i])
                    .await?
            } else {
                file_state
            };
            output_states.push(file_state.clone());
            charge(
                &mut mutation_bytes,
                4096 + file_key.encoded().len() as u64,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: file_key.encoded(),
                value: Some(LeafValue::File(file_state)),
            });
            for ordinal in 0..file.data.rows() {
                let row = sorted
                    .next()?
                    .ok_or_else(|| corrupt("missing final file row"))?;
                if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                    return Err(corrupt("final cluster extent"));
                }
                charge(
                    &mut mutation_bytes,
                    (row.primary.len() + file_key.encoded().len() + 256) as u64,
                    self.config.memory_bytes,
                )?;
                if let (Some(commit), Some(mapping)) = (&commit, &self.mapping) {
                    let origin = commit
                        .origins
                        .get(&(i, ordinal))
                        .ok_or_else(|| corrupt("missing output origin"))?;
                    expectations.insert(
                        row.primary.clone(),
                        Expectation::Value(LeafValue::Primary(PrimaryValue {
                            revision: row.revision,
                            mutation_ordinal: row.mutation,
                            location: (
                                FileKey::from_file(mapping.inputs[origin.input].data()),
                                origin.ordinal,
                            ),
                        })),
                    );
                    if origin.deleted {
                        expected_skips.insert(row.primary.clone());
                    }
                }
                if primary_changes
                    .insert(
                        row.primary,
                        Some(LeafValue::Primary(PrimaryValue {
                            revision: row.revision,
                            mutation_ordinal: row.mutation,
                            location: (file_key.clone(), ordinal),
                        })),
                    )
                    .is_some()
                {
                    return Err(corrupt("duplicate PK winner"));
                }
            }
        }
        if sorted.next()?.is_some() {
            return Err(corrupt("unassigned final row"));
        }
        let codec = crate::index::KeyCodec::new(self.view.schema().limits());
        for (key, winner) in self.view.roots().primary() {
            if winner.location.is_none() {
                let physical = codec
                    .physical_primary(self.view.schema(), format.layout(), key)
                    .map_err(super::super::key_error)?;
                charge(
                    &mut mutation_bytes,
                    physical.as_bytes().len() as u64 + 256,
                    self.config.memory_bytes,
                )?;
                primary_changes.insert(physical.as_bytes().to_vec(), None);
            }
        }
        for key in &self.removed {
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 256,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: key.encoded(),
                value: None,
            });
        }
        let file_tree = self.tree(DirectoryKind::File, previous.files.clone())?;
        // Resolve removed files against head, including concurrent flush selections.
        let mut removed_keys: Vec<_> = self.removed.iter().map(FileKey::encoded).collect();
        removed_keys.sort();
        let mut retirement_tree = file_tree.clone();
        retirement_tree.work_limit = state.page_work.clone();
        for keys in removed_keys.chunks(64) {
            let files = self
                .scheduler
                .lookup(
                    &retirement_tree,
                    keys,
                    deadline,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            for file in files {
                let Some(LeafValue::File(file)) = file else {
                    return Err(corrupt("retired input absent from head"));
                };
                self.retire_file(state, &file, &mut retired).await?;
            }
        }
        for (key, overlay) in self.view.roots().base_overlay() {
            let old = self
                .scheduler
                .lookup(
                    &file_tree,
                    &[key.encoded()],
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing publication deadline"))?,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            let Some(Some(LeafValue::File(file))) = old.into_iter().next() else {
                return Err(corrupt("overlay file absent from captured directory"));
            };
            if FileKey::from_file(file.data()) != *key {
                return Err(corrupt("overlay FileID"));
            }
            let old_root = match file.deleted().mode() {
                SelectionMode::Paged(root) => Some(root.clone()),
                SelectionMode::None => None,
                SelectionMode::All => return Err(corrupt("live PK in fully deleted file")),
            };
            let selection_tree = self.tree(DirectoryKind::Selection, old_root)?;
            bound(
                "selection directory mutations",
                overlay.pages.len() as u64 * 512 + mutation_bytes,
                self.config.memory_bytes,
            )?;
            let mut changes = Vec::new();
            for (number, overlay_page) in &overlay.pages {
                let (start, end) =
                    selection_span(file.data().row_count(), *number).map_err(format_error)?;
                let prior = if matches!(file.deleted().mode(), SelectionMode::None) {
                    row_selection::RowSelection::new(
                        overlay.domain.clone(),
                        row_selection::Membership::None,
                    )
                    .map_err(format_error)?
                } else {
                    self.deletions
                        .page(crate::index::base::DeletionRequest {
                            snapshot: previous.clone(),
                            file: file.clone(),
                            number: *number,
                            output_bytes: format.limits().selection_page.decoded,
                            deadline: state
                                .deadline
                                .ok_or_else(|| corrupt("missing publication deadline"))?,
                            lease: self.writer.reserve_artifact_metadata(
                                format.limits().selection_page.decoded,
                            )?,
                        })
                        .await?
                };
                if prior.domain() != &overlay.domain || prior.cardinality() > end - start {
                    return Err(corrupt("deletion source domain"));
                }
                let mut positions = Vec::new();
                let mut prior_count = 0;
                for ordinal in start..end {
                    let deleted = prior.contains(ordinal).map_err(format_error)?;
                    prior_count += u64::from(deleted);
                    if deleted
                        || overlay_page
                            .contains(ordinal - start)
                            .map_err(format_error)?
                    {
                        positions.push(ordinal);
                    }
                }
                if prior_count != prior.cardinality() {
                    return Err(corrupt("deletion source page extent"));
                }
                let merged = row_selection::RowSelection::new(
                    overlay.domain.clone(),
                    row_selection::Membership::Positions(Arc::new(positions)),
                )
                .map_err(format_error)?;
                let page = row_selection::SelectionPage::from_selection(
                    &merged,
                    *number,
                    format.limits().selection_page,
                )
                .map_err(format_error)?
                .ok_or_else(|| corrupt("empty changed deletion page"))?;
                let (bytes, _) = page
                    .encode(format.limits().selection_page)
                    .map_err(format_error)?;
                let object = self
                    .object(
                        state,
                        &format!("deleted-{}-{number}", key.file_id()),
                        ObjectKind::Selection,
                        bytes,
                        format.limits().selection_page,
                    )
                    .await?;
                changes.push(Mutation {
                    expected: Default::default(),
                    key: number.to_be_bytes().to_vec(),
                    value: Some(LeafValue::Selection {
                        page: object,
                        span_start: start,
                        span_end: end,
                        cardinality: page.cardinality(),
                    }),
                });
            }
            let root = self
                .directory(
                    state,
                    &format!("selection-{}", key.file_id()),
                    selection_tree,
                    changes,
                )
                .await?
                .ok_or_else(|| corrupt("missing deletion directory"))?;
            let SubtreeSummary::Count(cardinality) = root.summary() else {
                return Err(corrupt("deletion summary"));
            };
            if *cardinality == file.data().row_count() {
                self.retire_selection(state, &file, None, &mut retired)
                    .await?;
            } else {
                let numbers: Vec<_> = overlay.pages.keys().copied().collect();
                self.retire_selection(state, &file, Some(&numbers), &mut retired)
                    .await?;
            }
            let mode = if *cardinality == file.data().row_count() {
                SelectionMode::All
            } else {
                SelectionMode::Paged(root.clone())
            };
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    key.file_id().into(),
                    file.data().row_count(),
                    *cardinality,
                    mode,
                )
                .map_err(format_error)?,
            );
            let file = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                file.data().clone(),
                deleted,
            )
            .map_err(format_error)?;
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 4096,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: key.encoded(),
                value: Some(LeafValue::File(file)),
            });
        }
        let mut revision_changes = Vec::new();
        let mut operation_changes = Vec::new();
        let mut expected = self.view.checkpoint() + 1;
        let mut records = Vec::new();
        for raw in self.view.tail().records() {
            if raw.record.revision != expected {
                return Err(corrupt("checkpoint result gap"));
            }
            expected += 1;
            let body = match &raw.record.body {
                crate::wal::RecordBody::Schema { definition } => {
                    let reference = self
                        .object(
                            state,
                            &format!("schema-revision-{}", raw.record.revision),
                            ObjectKind::Schema,
                            serde_json::to_vec(definition).map_err(corrupt)?,
                            format.limits().schema,
                        )
                        .await?;
                    OriginalResult::Schema {
                        definition: reference,
                    }
                }
                crate::wal::RecordBody::Data {
                    operation_id,
                    request_digest,
                    result,
                    ..
                } => OriginalResult::Data {
                    operation_id: operation_id.clone(),
                    request_digest: *request_digest,
                    outcome: result.clone(),
                },
            };
            records.push(
                RevisionRecord::new(
                    raw.record.revision,
                    *self.view.schema().fingerprint(),
                    body,
                    format.limits().result_segment,
                )
                .map_err(format_error)?,
            );
            if records.len() == 128 {
                self.segment(
                    state,
                    &mut records,
                    &mut revision_changes,
                    &mut operation_changes,
                    &mut mutation_bytes,
                )
                .await?;
            }
        }
        if expected != self.view.queryable() + 1 {
            return Err(corrupt("incomplete result coverage"));
        }
        if !records.is_empty() {
            self.segment(
                state,
                &mut records,
                &mut revision_changes,
                &mut operation_changes,
                &mut mutation_bytes,
            )
            .await?;
        }
        operation_changes.sort_by(|a, b| a.key.cmp(&b.key));
        if operation_changes.windows(2).any(|w| w[0].key == w[1].key) {
            return Err(corrupt("operation result duplicate"));
        }
        let operation_tree = self.tree(DirectoryKind::Operation, previous.operations.clone())?;
        let keys: Vec<_> = operation_changes.iter().map(|m| m.key.clone()).collect();
        if self
            .scheduler
            .lookup(
                &operation_tree,
                &keys,
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing publication deadline"))?,
                &read::ReadCancellation::default(),
            )
            .await
            .map_err(schedule_error)?
            .iter()
            .any(Option::is_some)
        {
            return Err(corrupt("operation already in base"));
        }
        let primary = self
            .directory(
                state,
                "primary",
                self.tree(DirectoryKind::Primary, previous.primary.clone())?,
                primary_changes
                    .into_iter()
                    .map(|(key, value)| Mutation {
                        expected: expectations.remove(&key).unwrap_or_default(),
                        key,
                        value,
                    })
                    .collect(),
            )
            .await?;
        let skipped: std::collections::BTreeSet<_> = state
            .mismatches
            .iter()
            .map(|mismatch| mismatch.key.clone())
            .collect();
        if skipped != expected_skips || skipped.len() != state.mismatches.len() {
            return Err(corrupt("compaction conditional PK mismatch outside D_new"));
        }
        if let (Some(commit), Some(mapping), Some(evidence)) =
            (&commit, &self.mapping, &self.evidence)
        {
            let survives = evidence.live_overlap.as_ref().is_some_and(|witness| {
                crate::checkpoint::compaction::commit::live_overlap(
                    &commit.live_inputs,
                    &witness.cluster,
                ) && mapping
                    .inputs
                    .iter()
                    .position(|file| FileKey::from_file(file.data()) == witness.file)
                    .is_some_and(|input| {
                        commit.origins.values().any(|origin| {
                            origin.input == input
                                && origin.ordinal == witness.ordinal
                                && !origin.deleted
                        })
                    })
            });
            if evidence.removed_dead_rows == 0
                && state.data.files.len() == mapping.inputs.len()
                && !survives
            {
                let policy = crate::write::compaction::lock(
                    self.table.upgrade().ok_or(EngineError::Closed)?.as_ref(),
                )?;
                return Err(EngineError::CompactionNoBenefit {
                    plan: policy
                        .candidate
                        .as_ref()
                        .ok_or_else(|| corrupt("missing compaction plan"))?
                        .identity
                        .clone(),
                });
            }
        }
        let catalog = self.table.upgrade().and_then(|table| {
            crate::write::compaction::prepare_catalog(
                &table,
                previous.generation,
                generation,
                &file_changes,
            )
        });
        let files = self
            .directory(state, "files", file_tree, file_changes)
            .await?;
        let operations = self
            .directory(state, "operations", operation_tree, operation_changes)
            .await?;
        let revisions = self
            .directory(
                state,
                "revisions",
                self.tree(DirectoryKind::Revision, previous.revisions.clone())?,
                revision_changes,
            )
            .await?;
        let coverage = match revisions.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Revisions(c)) => *c,
            _ => return Err(corrupt("missing revision coverage")),
        };
        let operations_count = match operations.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Count(n)) => *n,
            None => 0,
            _ => return Err(corrupt("operation count")),
        };
        coverage
            .check_root(target, operations_count)
            .map_err(format_error)?;
        #[derive(serde::Serialize)]
        struct Manifest<'a> {
            format: &'static str,
            table: &'a str,
            history: &'a str,
            generation: u64,
            checkpoint: u64,
            publication: &'a str,
            parent: Option<&'a ObjectIdentity>,
            retired: &'a [ObjectIdentity],
            schema: &'a ObjectRef,
            primary: &'a Option<Arc<PageRef>>,
            files: &'a Option<Arc<PageRef>>,
            operations: &'a Option<Arc<PageRef>>,
            revisions: &'a Option<Arc<PageRef>>,
            coverage: Coverage,
            operation_count: u64,
            limits: &'a crate::common::config::AnalyticsFormatLimits,
        }
        let manifest = Manifest {
            format: "kivodb.manifest/analytics-1",
            table: &previous.identity.table_id,
            history: &previous.identity.history_epoch,
            generation,
            checkpoint: target,
            publication: self.output.publication(),
            parent: head.base_manifest(),
            retired: &retired.objects,
            schema: &schema,
            primary: &primary,
            files: &files,
            operations: &operations,
            revisions: &revisions,
            coverage,
            operation_count: operations_count,
            limits: format.limits(),
        };
        let bytes = crate::catalog::persistence::encode(&manifest, manifest_limit).map_err(
            |e| match e {
                crate::catalog::CatalogError::ResourceExhausted => super::super::capacity(
                    "analytics manifest",
                    manifest_limit as u64 + 1,
                    manifest_limit as u64,
                ),
                e => corrupt(e),
            },
        )?;
        let root_bytes = [&primary, &files, &operations, &revisions]
            .into_iter()
            .flatten()
            .map(|p| {
                let summary = match p.summary() {
                    SubtreeSummary::Files {
                        cluster_min,
                        cluster_max,
                        ..
                    } => cluster_min.len() + cluster_max.len(),
                    _ => 0,
                };
                (p.pack().object().key().len() + p.pack().object().version().len() + summary + 512)
                    as u64
            })
            .sum::<u64>()
            + (64 << 10);
        let mut inputs = Vec::new();
        for view in [&self.view, &head] {
            let root = view
                .protection
                .clone()
                .ok_or_else(|| corrupt("missing input root capability"))?;
            if !inputs.iter().any(|old| Arc::ptr_eq(old, &root)) {
                inputs.push(root);
            }
        }
        let output = self.output.clone();
        let manifest_bytes = bytes.clone();
        let construction =
            tokio::task::spawn_blocking(move || output.seal(&manifest_bytes, inputs))
                .await
                .map_err(super::super::worker_error)??;
        Ok(Frozen {
            construction,
            upload_work: state.upload_work.clone(),
            relocation: self.mapping.clone().map(|mapping| Relocation {
                page_work: state.page_work.clone().expect("compaction page allowance"),
                mapping,
                outputs: output_states,
                deleted: commit.as_ref().expect("relocation commit").deleted.clone(),
            }),
            catalog,
            snapshot: DirectorySnapshot {
                identity: previous.identity.clone(),
                manifest: None,
                generation,
                checkpoint: target,
                primary,
                files,
                operations,
                revisions,
                format,
                lease: Some(self.writer.reserve_artifact_metadata(root_bytes)?),
            },
            bytes: self.output.hold_bytes(bytes)?,
        })
    }

    async fn retire_file(
        &self,
        state: &FreezeState,
        file: &FileState,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        for reference in [
            file.data().data(),
            file.data().integrity(),
            file.data().metadata(),
        ] {
            retired.push(self.writer.as_ref(), reference)?;
        }
        let metadata = file.data().metadata();
        let caps = self
            .view
            .directories()
            .expect("captured directories")
            .format
            .limits()
            .file_descriptor;
        bound(
            "retirement metadata encoded",
            metadata.length(),
            caps.encoded,
        )?;
        let allocation = metadata.length().saturating_mul(32).saturating_add(4096);
        bound("retirement metadata decoded", allocation, caps.decoded)?;
        let _lease = self.writer.reserve_artifact_metadata(allocation)?;
        let bytes = self
            .writer
            .read_metadata_before(
                object_identity(metadata)?,
                caps.encoded as usize,
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing retirement deadline"))?,
            )
            .await?;
        let attachments: Vec<(Option<u64>, AttachmentReference)> =
            crate::catalog::persistence::decode(bytes.bytes().as_slice(), caps.encoded as usize)
                .map_err(corrupt)?;
        let mut statistics = false;
        let mut sparse = false;
        let mut blooms = BTreeSet::new();
        let expected_blooms = self
            .view
            .directories()
            .expect("captured directories")
            .format
            .layout()
            .bloom_keys();
        for (key, reference) in attachments {
            let kind = match (key, reference.kind.as_str()) {
                (None, "FileMetadata") if !statistics => {
                    statistics = true;
                    ObjectKind::FileMetadata
                }
                (None, "Sparse") if !sparse => {
                    sparse = true;
                    ObjectKind::Sparse
                }
                (Some(key), "Bloom") if expected_blooms.contains(&key) && blooms.insert(key) => {
                    ObjectKind::Bloom
                }
                _ => return Err(corrupt("retired file attachment kind or duplicate")),
            };
            let reference = ObjectRef::new(
                reference.key,
                reference.version,
                reference.length,
                reference.sha256,
                kind,
            )
            .map_err(format_error)?;
            retired.push(self.writer.as_ref(), &reference)?;
        }
        if !statistics || !sparse || blooms.len() != expected_blooms.len() {
            return Err(corrupt("incomplete retired file attachments"));
        }
        self.retire_selection(state, file, None, retired).await
    }

    /// A flush visits changed spans. Removing a file or collapsing to All visits
    /// all old spans in bounded chunks. Directory packs are never candidates.
    async fn retire_selection(
        &self,
        state: &FreezeState,
        file: &FileState,
        numbers: Option<&[u64]>,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        let SelectionMode::Paged(root) = file.deleted().mode() else {
            return Ok(());
        };
        let mut tree = self.tree(DirectoryKind::Selection, Some(root.clone()))?;
        tree.work_limit = state.page_work.clone();
        let count = numbers.map_or(file.data().row_count().div_ceil(65536), |n| n.len() as u64);
        for start in (0..count).step_by(64) {
            let keys: Vec<_> = (start..(start + 64).min(count))
                .map(|index| {
                    numbers
                        .map_or(index, |n| n[index as usize])
                        .to_be_bytes()
                        .to_vec()
                })
                .collect();
            let values = self
                .scheduler
                .lookup(
                    &tree,
                    &keys,
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing retirement deadline"))?,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            for value in values {
                match value {
                    Some(LeafValue::Selection { page, .. }) => {
                        retired.push(self.writer.as_ref(), &page)?
                    }
                    None => {}
                    _ => return Err(corrupt("retired selection value")),
                }
            }
        }
        Ok(())
    }

    async fn output_selection(
        &self,
        state: &mut FreezeState,
        snapshot: &DirectorySnapshot,
        file: FileState,
        positions: &roaring::RoaringTreemap,
    ) -> Result<FileState, EngineError> {
        if positions.is_empty() {
            return Ok(file);
        }
        let rows = file.data().row_count();
        let domain = row_selection::Domain::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            row_selection::DomainKind::File(file.data().file_id().into()),
            rows,
        )
        .map_err(format_error)?;
        let selection = row_selection::RowSelection::new(
            domain,
            row_selection::Membership::Bitmap(Arc::new(positions.clone())),
        )
        .map_err(format_error)?;
        let mode = if positions.len() == rows {
            SelectionMode::All
        } else {
            let mut changes = Vec::new();
            for number in 0..rows.div_ceil(65536) {
                let Some(page) = row_selection::SelectionPage::from_selection(
                    &selection,
                    number,
                    snapshot.format.limits().selection_page,
                )
                .map_err(format_error)?
                else {
                    continue;
                };
                let (bytes, _) = page
                    .encode(snapshot.format.limits().selection_page)
                    .map_err(format_error)?;
                let object = self
                    .object(
                        state,
                        &format!("relocated-delete-{}-{number}", file.data().file_id()),
                        ObjectKind::Selection,
                        bytes,
                        snapshot.format.limits().selection_page,
                    )
                    .await?;
                let (start, end) = selection_span(rows, number).map_err(format_error)?;
                changes.push(Mutation {
                    expected: Expectation::Absent,
                    key: number.to_be_bytes().to_vec(),
                    value: Some(LeafValue::Selection {
                        page: object,
                        span_start: start,
                        span_end: end,
                        cardinality: page.cardinality(),
                    }),
                });
            }
            let tree = self.tree(DirectoryKind::Selection, None)?;
            SelectionMode::Paged(
                self.directory(
                    state,
                    &format!("relocated-selection-{}", file.data().file_id()),
                    tree,
                    changes,
                )
                .await?
                .ok_or_else(|| corrupt("missing output selection"))?,
            )
        };
        let root = SelectionRoot::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            file.data().file_id().into(),
            rows,
            positions.len(),
            mode,
        )
        .map_err(format_error)?;
        FileState::new(
            &snapshot.identity.table_id,
            &snapshot.identity.history_epoch,
            file.data().clone(),
            Arc::new(root),
        )
        .map_err(format_error)
    }

    async fn segment(
        &self,
        state: &mut FreezeState,
        records: &mut Vec<RevisionRecord>,
        revisions: &mut Vec<Mutation>,
        operations: &mut Vec<Mutation>,
        mutation_bytes: &mut u64,
    ) -> Result<(), EngineError> {
        let caps = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("format"))?
            .limits()
            .result_segment;
        while !records.is_empty() {
            let mut count = records.len();
            let bytes = loop {
                let encoded = crate::storage::analytics::records::batch(&records[..count], caps)
                    .map_err(format_error)
                    .and_then(|batch| super::metadata::ipc(&batch, caps));
                match encoded {
                    Ok(bytes) => break bytes,
                    Err(EngineError::ResourceExhausted { .. }) if count > 1 => {
                        count = count.div_ceil(2);
                    }
                    Err(error) => return Err(error),
                }
            };
            let extra_bytes = records[..count]
                .iter()
                .map(|r| {
                    512 + match r.body() {
                        OriginalResult::Data { operation_id, .. } => {
                            512 + operation_id.len() as u64
                        }
                        _ => 0,
                    }
                })
                .sum::<u64>();
            charge(mutation_bytes, extra_bytes, self.config.memory_bytes)?;
            let reference = self
                .object(
                    state,
                    &format!("results-{}", records[0].revision()),
                    ObjectKind::Results,
                    bytes,
                    caps,
                )
                .await?;
            let children = records[..count]
                .iter()
                .filter_map(|record| match record.body() {
                    OriginalResult::Schema { definition } => Some(references::identity(definition)),
                    OriginalResult::Data { .. } => None,
                })
                .collect::<Result<Vec<_>, _>>()?;
            self.output
                .confirmed(references::identity(&reference)?, children)?;
            for (index, record) in records.drain(..count).enumerate() {
                if let OriginalResult::Data { operation_id, .. } = record.body() {
                    operations.push(Mutation {
                        expected: Default::default(),
                        key: operation_id.as_bytes().to_vec(),
                        value: Some(LeafValue::Operation {
                            segment: reference.clone(),
                            record_index: index as u64,
                            revision: record.revision(),
                        }),
                    });
                }
                revisions.push(Mutation {
                    expected: Default::default(),
                    key: record.revision().to_be_bytes().to_vec(),
                    value: Some(LeafValue::Revision {
                        segment: reference.clone(),
                        record_index: index as u64,
                        kind: record.kind(),
                        schema: *record.schema(),
                    }),
                });
            }
        }
        Ok(())
    }
}

fn charge(used: &mut u64, bytes: u64, cap: u64) -> Result<(), EngineError> {
    let next = used.saturating_add(bytes);
    bound("checkpoint directory mutations", next, cap)?;
    *used = next;
    Ok(())
}
