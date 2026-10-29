//! File metadata publication. Only changed shard arrays acquire new charges.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::BooleanArray;

use super::{FreezeState, Ready};
use crate::api::EngineError;
use crate::checkpoint::analytics::{format_error, metadata};
use crate::checkpoint::corrupt;
use crate::index::base::DirectorySnapshot;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::tree::Mutation;
use crate::storage::analytics::{ObjectKind, references, zonemap};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn file_metadata(
        &self,
        state: &mut FreezeState,
        previous: &DirectorySnapshot,
        mut entries: Vec<zonemap::Entry>,
        changes: &[Mutation],
    ) -> Result<Arc<zonemap::Snapshot>, EngineError> {
        let layout = zonemap::Layout::new(
            &previous.identity.table_id,
            &previous.identity.history_epoch,
            metadata::statistics_schema(self.view.schema()),
            previous.format.layout().bloom_keys().to_vec(),
        )
        .map_err(format_error)?;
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
        // The previous exact generation is installed. Confirm only surviving
        // entries from that generation; new compaction outputs stay uncovered.
        if previous
            .exact
            .as_ref()
            .is_some_and(|exact| exact.generation().0 == previous.generation)
        {
            let replaced = entries
                .iter()
                .map(|entry| entry.file.file_id().to_owned())
                .chain(removed.iter().cloned())
                .collect::<std::collections::HashSet<_>>();
            for stored in &directory.shards {
                let covered = stored
                    .shard
                    .batch()
                    .column_by_name("pk_covered")
                    .and_then(|array| array.as_any().downcast_ref::<BooleanArray>())
                    .ok_or_else(|| corrupt("file metadata coverage column"))?;
                if covered.true_count() == covered.len() {
                    continue;
                }
                for row in 0..stored.shard.len() {
                    if covered.value(row) {
                        continue;
                    }
                    let mut entry = stored
                        .shard
                        .entry(&layout, row, self.view.schema().limits().max_key_bytes)
                        .map_err(format_error)?;
                    if !entry.pk_covered && !replaced.contains(entry.file.file_id()) {
                        entry.pk_covered = true;
                        entries.push(entry);
                    }
                }
            }
        }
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
        if let Some(previous) = &previous.files {
            let reused = updates
                .iter()
                .filter_map(|change| match change {
                    zonemap::Change::Reuse(shard) => Some(shard.object.key()),
                    _ => None,
                })
                .collect::<std::collections::HashSet<_>>();
            let references = std::iter::once(&previous.index)
                .chain(std::iter::once(&previous.deletions))
                .chain(
                    previous
                        .directory
                        .shards
                        .iter()
                        .filter(|shard| !reused.contains(shard.object.key()))
                        .map(|shard| &shard.object),
                );
            for reference in references {
                let identity = super::object_identity(reference)?;
                let _lease = self.writer.reserve_artifact_metadata(caps.decoded)?;
                let bytes = self
                    .writer
                    .read_metadata_before(
                        identity.clone(),
                        caps.encoded as usize,
                        state
                            .deadline
                            .ok_or_else(|| corrupt("file metadata deadline"))?,
                    )
                    .await?;
                self.output.borrowed_metadata(identity, &bytes, caps)?;
            }
        }
        let mut shards = Vec::new();
        for (index, update) in updates.into_iter().enumerate() {
            match update {
                zonemap::Change::Reuse(shard) => shards.push(shard),
                zonemap::Change::Build(shard) => {
                    let retention = self
                        .writer
                        .reserve_file_metadata(shard.memory_bytes() as u64)?;
                    let bytes = shard.encode(caps).map_err(format_error)?;
                    let object = self
                        .object(
                            state,
                            &format!("zonemap-shard-{index}"),
                            ObjectKind::FileMetadata,
                            bytes,
                            caps,
                        )
                        .await?;
                    let mut children = Vec::new();
                    for row in 0..shard.len() {
                        let entry = shard
                            .entry(&layout, row, self.view.schema().limits().max_key_bytes)
                            .map_err(format_error)?;
                        for object in [
                            entry.file.data(),
                            entry.file.integrity(),
                            entry.file.metadata(),
                            &entry.sparse,
                        ] {
                            children.push(references::identity(object)?);
                        }
                        for bloom in entry.blooms.values() {
                            children.push(references::identity(bloom)?);
                        }
                    }
                    self.output.confirmed(
                        references::identity(&object)?,
                        references::unique(children)?,
                    )?;
                    shards.push(zonemap::StoredShard {
                        object,
                        shard: Arc::new(shard.retain(retention)),
                    });
                }
            }
        }
        let directory = zonemap::Directory::new(shards).map_err(format_error)?;
        let mut roots = previous
            .files
            .as_ref()
            .map_or_else(BTreeMap::new, |snapshot| snapshot.roots.clone());
        for id in removed {
            roots.remove(&id);
        }
        for change in changes {
            match &change.value {
                Some(LeafValue::File(file)) => {
                    roots.insert(file.data().file_id().to_owned(), file.deleted().clone());
                }
                None => {}
                _ => return Err(corrupt("file metadata mutation")),
            }
        }
        if roots.len() != directory.len() {
            return Err(corrupt("file metadata deletion coverage"));
        }
        let index_bytes = directory.index(&layout, caps).map_err(format_error)?;
        let index = self
            .object(
                state,
                "zonemap-index",
                ObjectKind::FileMetadata,
                index_bytes,
                caps,
            )
            .await?;
        self.output.confirmed(
            references::identity(&index)?,
            directory
                .shards
                .iter()
                .map(|shard| references::identity(&shard.object))
                .collect::<Result<Vec<_>, _>>()?,
        )?;
        let roots_vec = roots.values().cloned().collect::<Vec<_>>();
        let bytes = zonemap::deletions(&layout, &roots_vec, caps).map_err(format_error)?;
        let deletions = self
            .object(state, "deletions", ObjectKind::FileMetadata, bytes, caps)
            .await?;
        let mut children = Vec::new();
        for root in &roots_vec {
            if let crate::storage::analytics::SelectionMode::Flat(object) = root.mode() {
                children.push(references::identity(object)?);
            }
            if let crate::storage::analytics::SelectionMode::Paged(page) = root.mode() {
                children.push(references::identity(page.pack().object())?);
            }
        }
        self.output.confirmed(
            references::identity(&deletions)?,
            references::unique(children)?,
        )?;
        let memory_bytes = directory.lookup_bytes() as u64
            + roots
                .iter()
                .map(|(id, root)| {
                    (id.capacity()
                        + root.domain().0.len()
                        + root.domain().1.len()
                        + root.domain().2.len()
                        + 256
                        + match root.mode() {
                            crate::storage::analytics::SelectionMode::Flat(object) => {
                                object.object_bytes() + 128
                            }
                            _ => 0,
                        }) as u64
                })
                .sum::<u64>();
        let retention = self.writer.reserve_file_metadata(memory_bytes)?;
        Ok(Arc::new(zonemap::Snapshot {
            index,
            deletions,
            directory,
            layout,
            roots,
            retention,
        }))
    }
}
