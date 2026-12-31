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
use crate::resources::Retained;
use crate::storage::analytics::file_write::DataObjects;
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
                    let retention = self
                        .writer
                        .reserve_file_metadata(shard.memory_bytes() as u64)?;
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
                    shards.push(zonemap::StoredShard { object, shard });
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
            if let Some(file) = &change.value {
                roots.insert(file.data().file_id().to_owned(), file.deleted().clone());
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
        let deletions = if self.ordinal.is_some() {
            previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("ordinal deletion root"))?
                .deletions
                .clone()
        } else {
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
            }
            self.output.confirmed(
                references::identity(&deletions)?,
                references::unique(children)?,
            )?;
            deletions
        };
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
            retention: Retained::from_arc(retention),
        }))
    }
}
