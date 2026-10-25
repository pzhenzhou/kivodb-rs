//! Directory bindings and scheduled page construction.
use std::sync::Arc;

use super::{FreezeState, Ready};
use crate::api::EngineError;
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::corrupt;
use crate::common::config;
use crate::object_store;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::{Mutation, Tree};
use crate::storage::analytics::{
    DirectoryKind, PageRef, PageSchema, pack, page_schema, read, schema_identity,
};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) fn binding(&self, kind: DirectoryKind) -> Result<PageSchema, EngineError> {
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
            DirectoryKind::Operation => object_store::digest(b"kivodb.operation-utf8/1"),
            DirectoryKind::Revision => object_store::digest(b"kivodb.revision-u64/1"),
            DirectoryKind::Selection => object_store::digest(b"kivodb.selection-u64/1"),
        };
        Ok(PageSchema {
            directory: kind,
            level: 0,
            table: self.view.identity().table_id.clone(),
            history: self.view.identity().history_epoch.clone(),
            comparator,
        })
    }

    pub(super) fn tree(
        &self,
        kind: DirectoryKind,
        root: Option<Arc<PageRef>>,
    ) -> Result<Tree, EngineError> {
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

    pub(super) async fn directory(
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
                / config::index_node_charge(tree.limits().directory_page.decoded)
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
