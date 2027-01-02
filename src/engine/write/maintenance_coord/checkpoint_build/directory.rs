//! Directory bindings and scheduled page construction.
use std::sync::Arc;

use super::{FreezeState, Ready};
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::corrupt;
use crate::domain::error::EngineError;
use crate::object_store;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::{Mutation, Tree};
use crate::storage::analytics::{
    DirectoryKind, PageRef, PageSchema, pack, page_schema, read, schema_identity,
};

pub(super) struct CompletedRoot {
    root: Option<Arc<PageRef>>,
    _lease: Arc<crate::resources::Lease>,
}
impl<S: DataObjects + 'static> Ready<S> {
    pub(super) fn binding(&self, kind: DirectoryKind) -> Result<PageSchema, EngineError> {
        let comparator = match kind {
            DirectoryKind::GcWork
            | DirectoryKind::GcSource
            | DirectoryKind::GcGraph
            | DirectoryKind::GcGraphJob
            | DirectoryKind::GcSweep => {
                return Err(corrupt("GC directory in table checkpoint"));
            }
            DirectoryKind::Files | DirectoryKind::Deletions => {
                crate::object_store::digest(b"kivodb.file-key/1")
            }
            DirectoryKind::Operation => object_store::digest(b"kivodb.operation-utf8/1"),
            DirectoryKind::Revision => object_store::digest(b"kivodb.revision-u64/1"),
        };
        Ok(PageSchema {
            directory: kind,
            level: 0,
            table: self.view.identity().table_id.clone(),
            history: self.view.identity().history_id.clone(),
            comparator,
        })
    }

    pub(super) fn tree(
        &self,
        kind: DirectoryKind,
        root: Option<Arc<PageRef>>,
    ) -> Result<Tree, EngineError> {
        let mut binding = self.binding(kind)?;
        let mut limits = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("checkpoint history format"))?
            .limits()
            .clone();
        if matches!(kind, DirectoryKind::Files | DirectoryKind::Deletions) {
            let table = self.table()?;
            let gc = &table.service.config.gc;
            if gc.enabled {
                crate::format::zonemap::Roots::limit_pack(&mut limits, gc.graph_ipc());
            }
        }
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

    pub(super) async fn directory(
        &self,
        state: &mut FreezeState,
        name: &str,
        mut tree: Tree,
        mut changes: Vec<Mutation>,
    ) -> Result<Option<Arc<PageRef>>, EngineError> {
        if let Some(root) = state.roots.get(name) {
            return Ok(root.root.clone());
        }
        if !state.packs.contains_key(name) {
            changes.sort_by(|a, b| a.key.cmp(&b.key));
            if changes.windows(2).any(|w| w[0].key == w[1].key) {
                return Err(corrupt("duplicate directory mutation"));
            }
            let table = self.table()?;
            let reserved =
                crate::write::table_core::reserve_checkpoint_nodes(&table, tree.limits())?;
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
            if !candidate.mismatches.is_empty() {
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
        let (root, lease) = packed.into_root();
        state.roots.insert(
            name.into(),
            CompletedRoot {
                root: root.clone(),
                _lease: lease,
            },
        );
        state.packs.remove(name);
        Ok(root)
    }
}
