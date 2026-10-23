//! Durable GC work-tree snapshots. This owner does not authorize deletion.
//! Pack and snapshot uploads precede CURRENT; retries keep the original owners.
mod format;
pub mod reader;

use std::sync::Arc;

use tokio::time::Instant;

use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
use crate::common::identity;
use crate::gc::control::{self, ConfirmedRoot, GcRevision, Publication};
use crate::object_store::ObjectKey;
use crate::storage::analytics::file_write::{DataObjects, EncodedFile, FileTicket, FileWriter};
use crate::storage::analytics::pack::{PackProposal, PackedCandidate};
use crate::storage::analytics::tree::{Candidate, Tree};
use crate::storage::analytics::{DirectoryKind, ObjectRef};

/// An immutable root and the metadata allocation retained by its owner.
/// Keep this owner while using its tree or any candidate derived from the tree.
#[derive(Clone)]
pub struct Recovered {
    current: ConfirmedRoot,
    snapshot: format::Snapshot,
    tree: Tree,
    source: Tree,
    _lease: Arc<dyn Send + Sync>,
}
impl Recovered {
    pub fn current(&self) -> &ConfirmedRoot {
        &self.current
    }

    pub fn work(&self) -> &Tree {
        &self.tree
    }

    /// Durable retirement-import progress from the same CURRENT as work().
    pub fn source(&self) -> &Tree {
        &self.source
    }

    pub fn reader<S: DataObjects>(
        &self,
        writer: Arc<FileWriter<S>>,
        config: GcPersistenceConfig,
    ) -> Result<reader::PageReader<S>, EngineError> {
        reader::PageReader::new(
            writer,
            self.snapshot.database.clone(),
            self.snapshot.limits.clone(),
            config,
        )
    }
}

/// Construct the canonical empty work index before explicit initialization.
pub fn empty_work(database: &str, limits: AnalyticsFormatLimits) -> Result<Tree, EngineError> {
    Tree::empty(format::binding(database, 0), limits).map_err(checkpoint::corrupt)
}

/// Construct the source index for explicit initialization.
pub fn empty_source(database: &str, limits: AnalyticsFormatLimits) -> Result<Tree, EngineError> {
    Tree::empty(
        format::index_binding(database, DirectoryKind::GcSource, 0)?,
        limits,
    )
    .map_err(checkpoint::corrupt)
}

/// Both indexes are required. The caller builds source progress and work
/// insertion from one recovered snapshot; no index is implicitly reset.
pub struct Candidates {
    pub work: Candidate,
    pub source: Candidate,
}

struct IndexCommit {
    level: u8,
    packs: PackProposal,
    packed: Option<PackedCandidate>,
}
impl IndexCommit {
    fn new(candidate: Candidate) -> Result<Self, EngineError> {
        Ok(Self {
            level: candidate.tree.binding().level,
            packs: PackProposal::new(candidate).map_err(checkpoint::corrupt)?,
            packed: None,
        })
    }

    async fn finish<S: DataObjects>(
        &mut self,
        writer: &Arc<FileWriter<S>>,
        deadline: Instant,
    ) -> Result<Option<format::Root>, EngineError> {
        if self.packed.is_none() {
            self.packed = Some(self.packs.finish_before(writer, Some(deadline)).await?);
        }
        self.packed
            .as_ref()
            .expect("confirmed GC packs")
            .root
            .as_ref()
            .map(|root| format::Root::new(self.level, root))
            .transpose()
    }
}

/// A fixed candidate, its dependency uploads, and its original CURRENT attempt.
/// The caller retains this owner across cancellation and closes the FileWriter
/// only after admitted snapshot work has joined.
#[must_use]
pub struct Commit<S: DataObjects> {
    objects: Arc<S>,
    writer: Arc<FileWriter<S>>,
    config: GcPersistenceConfig,
    parent: Option<ConfirmedRoot>,
    snapshot: format::Snapshot,
    work: IndexCommit,
    source: IndexCommit,
    key: ObjectKey,
    encoding: Option<FileTicket<(Arc<EncodedFile>, ())>>,
    encoded: Option<Arc<EncodedFile>>,
    upload: Option<FileTicket<Arc<ObjectRef>>>,
    uploaded: Option<Arc<ObjectRef>>,
    publication: Option<Publication<S>>,
    confirmed: Option<Recovered>,
    lease: Arc<dyn Send + Sync>,
}
impl<S: DataObjects> Commit<S> {
    pub fn prepare(
        objects: Arc<S>,
        writer: Arc<FileWriter<S>>,
        parent: Option<&ConfirmedRoot>,
        fence: String,
        candidates: Candidates,
        config: GcPersistenceConfig,
        lease: Arc<dyn Send + Sync>,
    ) -> Result<Self, EngineError> {
        config
            .validate()
            .map_err(|error| EngineError::InvalidInput {
                reason: error.to_string(),
            })?;
        let binding = candidates.work.tree.binding();
        let source_binding = candidates.source.tree.binding();
        if *source_binding
            != format::index_binding(
                &binding.table,
                DirectoryKind::GcSource,
                source_binding.level,
            )?
            || candidates.source.tree.limits() != candidates.work.tree.limits()
            || !candidates.source.mismatches.is_empty()
        {
            return Err(checkpoint::corrupt(
                "GC source candidate binding or expectations",
            ));
        }
        if *binding != format::binding(&binding.table, binding.level)
            || !candidates.work.mismatches.is_empty()
        {
            return Err(checkpoint::corrupt(
                "GC work candidate binding or expectations",
            ));
        }
        if parent.is_some_and(|parent| parent.database() != binding.table) {
            return Err(checkpoint::corrupt("GC candidate database"));
        }
        let snapshot = format::Snapshot::new(
            binding.table.clone(),
            fence,
            GcRevision::next(parent)?,
            candidates.work.tree.limits().clone(),
            None,
        );
        snapshot.tree()?;
        let work = IndexCommit::new(candidates.work)?;
        let source = IndexCommit::new(candidates.source)?;
        let metadata = writer.reserve_artifact_metadata(config.snapshot_decoded_bytes)?;
        Ok(Self {
            objects,
            writer,
            config,
            parent: parent.cloned(),
            snapshot,
            work,
            source,
            key: ObjectKey::new(format!(
                "rust-analytics-1/gc/snapshot/{}.json",
                identity::fresh_id()
            ))?,
            encoding: None,
            encoded: None,
            upload: None,
            uploaded: None,
            publication: None,
            confirmed: None,
            lease: Arc::new((lease, metadata)),
        })
    }

    /// Upload changed packs, freeze the snapshot, then publish its exact identity.
    /// An error leaves all confirmed dependencies and active tickets reusable.
    pub async fn finish(&mut self, deadline: Instant) -> Result<Recovered, EngineError> {
        if let Some(confirmed) = &self.confirmed {
            return Ok(confirmed.clone());
        }
        self.snapshot.work = self.work.finish(&self.writer, deadline).await?;
        self.snapshot.source = self.source.finish(&self.writer, deadline).await?;
        if self.encoded.is_none() {
            if self.encoding.is_none() {
                let snapshot = self.snapshot.clone();
                let config = self.config.clone();
                self.encoding = Some(self.writer.encode_artifact(
                    config.snapshot_bytes as u64,
                    config.snapshot_decoded_bytes,
                    move || snapshot.encode(&config).map(|bytes| (bytes, ())),
                )?);
            }
            let result = self
                .encoding
                .as_mut()
                .expect("snapshot encoding ticket")
                .wait_mut()
                .await;
            self.encoding = None;
            self.encoded = Some(result?.0);
        }
        if self.uploaded.is_none() {
            if self.upload.is_none() {
                self.upload = Some(self.writer.upload_gc_snapshot_before(
                    self.encoded.as_ref().expect("encoded snapshot").clone(),
                    self.key.clone(),
                    deadline,
                )?);
            }
            let result = self
                .upload
                .as_mut()
                .expect("snapshot upload ticket")
                .wait_mut()
                .await;
            self.upload = None;
            self.uploaded = Some(result?);
        }
        if self.publication.is_none() {
            self.publication = Some(Publication::prepare(
                self.objects.clone(),
                self.parent.as_ref(),
                self.snapshot.database.clone(),
                self.snapshot.fence.clone(),
                format::identity(self.uploaded.as_ref().expect("confirmed snapshot upload"))?,
                self.config.snapshot_bytes,
                self.lease.clone(),
            )?);
        }
        let current = self
            .publication
            .as_mut()
            .expect("GC publication owner")
            .finish(deadline)
            .await?;
        let allocation = self.writer.reserve_artifact_metadata(snapshot_allocation(
            current.snapshot().length,
            &self.config,
        )?)?;
        let recovered = Recovered {
            current,
            tree: self.snapshot.tree()?,
            source: self.snapshot.source_tree()?,
            snapshot: self.snapshot.clone(),
            _lease: allocation,
        };
        self.confirmed = Some(recovered.clone());
        Ok(recovered)
    }
}

/// Recover from confirmed authority only. Missing snapshots are errors, never
/// empty queues. Pack pages stay lazy and use the pinned PageReader below.
pub async fn recover<S: DataObjects>(
    objects: &S,
    writer: &Arc<FileWriter<S>>,
    database: &str,
    config: &GcPersistenceConfig,
    deadline: Instant,
) -> Result<Recovered, EngineError> {
    config
        .validate()
        .map_err(|error| EngineError::InvalidInput {
            reason: error.to_string(),
        })?;
    let control_lease = writer.reserve_artifact_metadata(config.snapshot_decoded_bytes)?;
    let current = control::load(objects, database, config.snapshot_bytes, deadline).await?;
    checkpoint::bound(
        "GC snapshot bytes",
        current.snapshot().length,
        config.snapshot_bytes as u64,
    )?;
    let lease = writer
        .reserve_artifact_metadata(snapshot_allocation(current.snapshot().length, config)?)?;
    drop(control_lease);
    let bytes = writer
        .read_metadata_before(current.snapshot().clone(), config.snapshot_bytes, deadline)
        .await?;
    // Decode under the reserved metadata budget off the async worker.
    let owned_config = config.clone();
    let held = lease.clone();
    let snapshot = tokio::task::spawn_blocking(move || {
        let _lease = held;
        format::Snapshot::decode(&bytes, &owned_config)
    })
    .await
    .map_err(checkpoint::worker_error)??;
    if snapshot.database != database
        || snapshot.revision != current.revision()
        || snapshot.fence != current.fence()
    {
        return Err(checkpoint::corrupt("GC snapshot authority binding"));
    }
    let tree = snapshot.tree()?;
    let source = snapshot.source_tree()?;
    Ok(Recovered {
        current,
        snapshot,
        tree,
        source,
        _lease: lease,
    })
}

fn snapshot_allocation(encoded: u64, config: &GcPersistenceConfig) -> Result<u64, EngineError> {
    let decoded = encoded
        .checked_mul(32)
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| checkpoint::corrupt("GC snapshot allocation overflow"))?;
    checkpoint::bound("GC snapshot decode", decoded, config.snapshot_decoded_bytes)?;
    Ok(decoded)
}

#[cfg(test)]
mod tests;
