//! File metadata publication. Only changed shard arrays acquire new charges.
use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::FutureExt;

use super::{FreezeState, Ready};
use crate::checkpoint::analytics::{format_error, metadata};
use crate::checkpoint::compaction::catalog::FileChange;
use crate::checkpoint::corrupt;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::LeafValue;
use crate::format::{DirectoryKind, PageRef, SelectionMode};
use crate::resources::Retained;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::Mutation;
use crate::storage::analytics::{ObjectKind, references, zonemap};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn file_metadata(
        &self,
        state: &mut FreezeState,
        previous: &DirectorySnapshot,
        entries: Vec<zonemap::Entry>,
        changes: &[FileChange],
    ) -> Result<Arc<zonemap::Snapshot>, EngineError> {
        let layout = zonemap::Layout::new(
            &previous.identity.table_id,
            &previous.identity.history_id,
            metadata::statistics_schema(self.view.schema()),
            previous.format.layout().bloom_keys().to_vec(),
        )
        .map_err(format_error)?
        .for_table(self.view.schema().clone());
        let empty = zonemap::Directory::new(Vec::new()).map_err(format_error)?;
        let directory = previous
            .files
            .as_ref()
            .map_or(&empty, |snapshot| &snapshot.directory);
        let removed = self
            .removed
            .iter()
            .map(|key| key.file_id().to_owned())
            .collect::<Vec<_>>();
        let updates = directory
            .update(
                &layout,
                entries,
                &removed,
                self.config.zonemap_shard_rows,
                self.view.schema().limits().max_key_bytes,
            )
            .map_err(format_error)?;
        let caps = previous.format.limits().zonemap;
        let mut file_edits = BTreeMap::new();
        if let Some(previous) = &previous.files {
            let reused = updates
                .iter()
                .filter_map(|change| match change {
                    zonemap::Change::Reuse(shard) => Some(shard.object.key()),
                    _ => None,
                })
                .collect::<std::collections::HashSet<_>>();
            let mut index = 0usize;
            let count = previous.directory.shards.len() + 2;
            let deadline = state
                .deadline
                .ok_or_else(|| corrupt("file metadata deadline"))?;
            while index < count {
                let mut batch = Vec::new();
                while index < count && batch.len() < self.metadata_width() {
                    let reference = match index {
                        0 => &previous.index,
                        1 if self.ordinal.is_some() => {
                            index += 1;
                            continue;
                        }
                        1 => &previous.deletions,
                        i => {
                            let object = &previous.directory.shards[i - 2].object;
                            if reused.contains(object.key()) {
                                index += 1;
                                continue;
                            }
                            let shard = &previous.directory.shards[i - 2].shard;
                            file_edits
                                .insert(shard.key(0).map_err(format_error)?.directory_key(), None);
                            object
                        }
                    };
                    let lease = match self.decode_lease(caps.decoded) {
                        Ok(lease) => lease,
                        Err(
                            EngineError::ReservationRejected(_)
                            | EngineError::ResourceExhausted { .. },
                        ) if !batch.is_empty() => break,
                        Err(error) => return Err(error),
                    };
                    let identity = super::object_identity(reference)?;
                    index += 1;
                    batch.push(
                        async move {
                            let bytes = self
                                .writer
                                .read_metadata_before(
                                    identity.clone(),
                                    caps.encoded as usize,
                                    deadline,
                                )
                                .await?;
                            Ok::<_, EngineError>((identity, bytes, lease))
                        }
                        .boxed(),
                    );
                }
                for result in futures_util::future::join_all(batch).await {
                    let (identity, bytes, _lease) = result?;
                    self.output.borrowed_metadata(identity, &bytes, caps)?;
                }
            }
        }
        let caps = self.table()?.service.config.gc.graph_write_caps(caps);
        let mut shards = Vec::new();
        let mut issued = Vec::new();
        let mut pending = updates;
        pending.reverse();
        while let Some(update) = pending.pop() {
            let index = shards.len() + issued.len();
            match update {
                zonemap::Change::Reuse(shard) => shards.push(shard),
                zonemap::Change::Build(shard) => {
                    let workspace = Retained::from_arc(
                        self.writer
                            .reserve_file_metadata(shard.memory_bytes() as u64)?,
                    );
                    let bytes = match shard.encode(caps) {
                        Err(crate::format::FormatError::ResourceExhausted(_))
                            if shard.len() > 1 =>
                        {
                            let [left, right] = shard
                                .bisect(&layout, self.view.schema().limits().max_key_bytes)
                                .map_err(format_error)?;
                            pending.push(zonemap::Change::Build(right));
                            pending.push(zonemap::Change::Build(left));
                            continue;
                        }
                        result => result.map_err(format_error)?,
                    };
                    let name = format!("zonemap-shard-{index}");
                    let rows = shard.len();
                    drop(shard);
                    let mapped = self
                        .exact_resources
                        .project(
                            &self.exact_directory,
                            &self.exact_work,
                            bytes::Bytes::copy_from_slice(&bytes),
                            workspace.clone(),
                        )
                        .await?;
                    let batch = crate::format::zonemap::codec::decode_authenticated(
                        mapped,
                        layout.shard.clone(),
                        caps,
                        rows,
                    )
                    .map_err(format_error)?;
                    let shard = zonemap::Shard::from_batch(batch, &layout).map_err(format_error)?;
                    let retention = self
                        .writer
                        .reserve_file_metadata(shard.header_bytes() as u64)?;
                    self.issue_object(state, &name, ObjectKind::FileMetadata, bytes, caps)
                        .await?;
                    issued.push((name, Arc::new(shard.retain(Retained::from_arc(retention)))));
                }
            }
            if issued.len() >= self.metadata_width()
                || !matches!(pending.last(), Some(zonemap::Change::Build(_)))
            {
                state.finish_uploads().await?;
                for (name, shard) in issued.drain(..) {
                    let object = state.receipt(&name)?;
                    let mut children = Vec::new();
                    for row in 0..shard.len() {
                        let entry = shard
                            .entry(&layout, row, self.view.schema().limits().max_key_bytes)
                            .map_err(format_error)?;
                        for object in [entry.file.data(), entry.file.metadata(), &entry.sparse] {
                            children.push(references::identity(object)?);
                        }
                        for bloom in entry.blooms.values().chain(entry.patches.objects()) {
                            children.push(references::identity(bloom)?);
                        }
                    }
                    self.output.confirmed(
                        references::identity(&object)?,
                        references::unique(children)?,
                    )?;
                    let stored = zonemap::StoredShard { object, shard };
                    file_edits.insert(
                        stored.shard.key(0).map_err(format_error)?.directory_key(),
                        Some(stored.leaf().map_err(format_error)?),
                    );
                    shards.push(stored);
                }
            }
        }
        let old = &directory.trees;
        let mut directory = directory.transition(shards).map_err(format_error)?;
        let mut roots = previous
            .files
            .as_ref()
            .map_or_else(imbl::OrdMap::new, |snapshot| snapshot.roots.clone());
        let mut deletion_edits = BTreeMap::new();
        for change in changes {
            let id = change.key.file_id();
            let prior = roots.get(id);
            let next = change
                .value
                .as_ref()
                .map(|f| f.deleted())
                .filter(|r| !matches!(r.mode(), SelectionMode::None));
            if let Some(file) = &change.value {
                directory
                    .check_domain(&change.key, &layout, file.deleted())
                    .map_err(format_error)?;
            }
            if prior == next {
                continue;
            }
            directory
                .overrides
                .change(prior.map(Arc::as_ref), next.map(Arc::as_ref))
                .map_err(format_error)?;
            let value = if let Some(root) = next {
                let (_, _, file, rows) = root.domain();
                if file != id {
                    return Err(corrupt("deletion file identity"));
                }
                roots.insert(id.to_owned(), root.clone());
                Some(LeafValue::Deletion {
                    rows,
                    deleted: root.cardinality(),
                    object: match root.mode() {
                        SelectionMode::Flat(object) => Some(object.clone()),
                        SelectionMode::All => None,
                        SelectionMode::None => return Err(corrupt("empty deletion override")),
                    },
                })
            } else {
                roots.remove(id);
                None
            };
            deletion_edits.insert(change.key.directory_key(), value);
        }
        directory.trees = zonemap::Roots {
            files: self
                .update_pages(
                    state,
                    DirectoryKind::Files,
                    "file-tree",
                    &old.files,
                    file_edits,
                )
                .await?,
            deletions: self
                .update_pages(
                    state,
                    DirectoryKind::Deletions,
                    "deletion-tree",
                    &old.deletions,
                    deletion_edits,
                )
                .await?,
            generation: previous
                .generation
                .checked_add(1)
                .ok_or_else(|| corrupt("checkpoint generation"))?,
            schema: *self.view.schema().fingerprint(),
        };
        directory.verify(roots.len()).map_err(format_error)?;
        let trees = &directory.trees;
        let deletions = if self.ordinal.is_some() {
            if trees.deletions != old.deletions {
                return Err(corrupt("ordinal deletion change"));
            }
            previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("ordinal deletion root"))?
                .deletions
                .clone()
        } else {
            let bytes = trees
                .encode_deletions(&layout, caps)
                .map_err(format_error)?;
            let object = self
                .object(state, "deletions", ObjectKind::FileMetadata, bytes, caps)
                .await?;
            self.output
                .confirmed(references::identity(&object)?, children(&trees.deletions)?)?;
            object
        };
        let bytes = trees
            .encode_index(&layout, &deletions, caps)
            .map_err(format_error)?;
        let index = self
            .object(
                state,
                "zonemap-index",
                ObjectKind::FileMetadata,
                bytes,
                caps,
            )
            .await?;
        self.output
            .confirmed(references::identity(&index)?, children(&trees.files)?)?;
        let memory_bytes = (directory.lookup_bytes() as u64)
            .checked_add(directory.overrides.bytes)
            .ok_or_else(|| corrupt("file metadata bytes"))?;
        let retention = self.writer.reserve_file_metadata(memory_bytes)?;
        Ok(Arc::new(zonemap::Snapshot {
            index,
            deletions,
            directory,
            layout,
            roots,
            retention: Retained::from_arc(retention),
        }))
    }

    async fn update_pages(
        &self,
        state: &mut FreezeState,
        kind: DirectoryKind,
        name: &str,
        old: &Option<Arc<PageRef>>,
        edits: BTreeMap<Vec<u8>, Option<LeafValue>>,
    ) -> Result<Option<Arc<PageRef>>, EngineError> {
        if edits.is_empty() {
            return Ok(old.clone());
        }
        let tree = self.tree(kind, old.clone())?;
        let mutations = edits
            .into_iter()
            .map(|(key, value)| Mutation {
                key,
                value,
                expected: Default::default(),
            })
            .collect();
        self.directory(state, name, tree, mutations).await
    }
}
fn children(
    root: &Option<Arc<PageRef>>,
) -> Result<Vec<crate::object_store::ObjectIdentity>, EngineError> {
    root.iter()
        .map(|r| references::identity(r.pack().object()))
        .collect()
}
