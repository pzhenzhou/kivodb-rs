//! Resolve immutable sparse replacements once. Keep the original projection for streaming.
use super::{
    BaseScan, BorrowedColumn, ColumnPhase, Cursor, DataType, EngineError, FieldRead,
    Materialization, MemoryConsumer, ProjectionSlot, WINDOW, failure, materialize, storage,
    strings,
};
use crate::format::{PatchPack, Selector};
use crate::query::cache::columns::{ColumnFill, PhysicalColumn, SparseKey};

fn member_packs<'a>(
    file: &'a super::FileScan,
    field: u64,
    path: Option<&'a super::CanonicalPath>,
) -> impl Iterator<Item = &'a PatchPack> {
    file.visibility.file().patches().packs().filter(move |p| {
        p.field() == field && path.is_none_or(|path| p.member_path() == Some(path))
    })
}

// A physical root depends on all live streams. An exact leaf depends only on
// its own span. Neither key includes runtime generations or derived JSON.
fn member_key<'a>(
    packs: impl Iterator<Item = &'a crate::format::PatchPack>,
    block: u64,
) -> Option<Box<SparseKey>> {
    use sha2::{Digest, Sha256};

    let mut deps = packs
        .filter_map(|p| p.span(block).map(|s| (p, s)))
        .collect::<Vec<_>>();
    if deps.is_empty() {
        return None;
    }
    deps.sort_unstable_by(|(a, _), (b, _)| a.stream().selector.cmp(&b.stream().selector));
    let mut hash = Sha256::new();
    hash.update(b"kivodb.resolved-root/1");
    let length = deps.len() as u64;
    for (p, span) in deps {
        let s = p.stream();
        match &s.selector {
            Selector::Fixed => hash.update([0]),
            Selector::Root => hash.update([1]),
            Selector::Member(path) => {
                hash.update([2]);
                hash.update((path.encoded().len() as u64).to_le_bytes());
                hash.update(path.encoded());
            }
            Selector::Residual => hash.update([3]),
        }
        let object = p.source().0;
        hash.update(object.digest());
        hash.update(object.length().to_le_bytes());
        hash.update([s.codec]);
        hash.update(s.flags.to_le_bytes());
        hash.update(s.slot.to_le_bytes());
        hash.update(s.total.to_le_bytes());
        hash.update(span.start.to_le_bytes());
        hash.update(span.end.to_le_bytes());
    }
    Some(Box::new(SparseKey {
        digest: hash.finalize().into(),
        length,
        span: 0..length,
    }))
}

impl FieldRead {
    /// The clean expression still describes the file. Only the resolved key
    /// and the materialization used after a successful fill change.
    pub(super) fn resolve_path(&mut self, spec: &super::extract::VirtualDynamicColumn) {
        self.key.path.clone_from(&spec.field_names);
        self.key.target = match &spec.target_type {
            DataType::Utf8 => DataType::Utf8View,
            target => target.clone(),
        };
        self.materialization = Materialization::Typed(spec.target_type.clone());
    }
}

impl Cursor {
    // Different targets on the same path share only the raw sparse input.
    pub(super) fn patch_key(&self, i: usize) -> super::PatchKey {
        let key = &self.reads[i].key;
        let path = if self.has_members(i) {
            self.slots[i].member_path()
        } else {
            None
        };
        (key.field, path)
    }

    fn has_members(&self, i: usize) -> bool {
        let block = self.reads[i].key.block;
        super::patches::needs_members(
            &self.file.visibility,
            self.reads[i].key.field,
            &(block..block + 1),
        )
    }

    pub(super) fn cached_read(&self, i: usize) -> &FieldRead {
        self.resolved[i].as_ref().unwrap_or(&self.reads[i])
    }

    pub(super) fn block_read(&mut self, i: usize) -> FieldRead {
        let mut read = self.reads[i].clone();
        let key = &mut read.key;
        if self.has_members(i) {
            let field = key.field;
            let path = self.slots[i].member_path();
            key.sparse = member_key(member_packs(&self.file, field, path.as_ref()), key.block);
            if key.sparse.is_some() {
                if let ProjectionSlot::Virtual(spec) = &self.slots[i] {
                    read.resolve_path(spec);
                }
                self.resolved[i] = Some(read.clone());
            }
            return read;
        }
        let Some((pack, span)) = self
            .file
            .visibility
            .file()
            .patches()
            .block(key.field, key.block)
        else {
            return read;
        };
        let source = pack.source().0;
        if pack.dense() {
            key.digest = *source.digest();
            key.length = source.length();
            key.block = span.start / WINDOW as u64;
            return read;
        }
        key.sparse = Some(Box::new(SparseKey {
            digest: *source.digest(),
            length: source.length(),
            span,
        }));
        if let ProjectionSlot::Virtual(spec) = &self.slots[i]
            && !spec.json_root()
        {
            read.resolve_path(spec);
        }
        self.resolved[i] = Some(read.clone());
        read
    }
}

impl BaseScan {
    pub(super) async fn load_patch(
        &self,
        cursor: &mut Cursor,
        i: usize,
    ) -> Result<(), EngineError> {
        let key = &cursor.reads[i].key;
        let members = cursor.has_members(i);
        let binding = (
            key.field,
            if members {
                cursor.slots[i].member_path()
            } else {
                None
            },
        );
        let std::collections::btree_map::Entry::Vacant(entry) = cursor.sparse_blocks.entry(binding)
        else {
            return Ok(());
        };
        let patch = if members {
            if let Some(path) = &entry.key().1 {
                let pack = member_packs(&cursor.file, key.field, Some(path))
                    .find(|p| p.span(key.block).is_some())
                    .ok_or_else(|| failure::corrupt("missing member span"))?;
                self.leaf_block(&cursor.file, pack, key.block).await?
            } else {
                self.member_block(&cursor.file, key.field, key.block)
                    .await?
            }
        } else {
            let (pack, _) = cursor
                .file
                .visibility
                .file()
                .patches()
                .block(key.field, key.block)
                .ok_or_else(|| failure::corrupt("missing sparse block"))?;
            self.block_patch(&cursor.file, pack, key.block, &cursor.slots)
                .await?
        };
        entry.insert(patch);
        Ok(())
    }

    pub(super) fn resolve_column(
        &self,
        cursor: &Cursor,
        i: usize,
        owner: ColumnFill,
        clean: &BorrowedColumn,
        phase: ColumnPhase,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        let source = &cursor.reads[i];
        let patch = &cursor.sparse_blocks[&cursor.patch_key(i)];
        let origin = source.key.block * WINDOW as u64;
        let rows =
            (cursor.file.visibility.file().data().row_count() - origin).min(WINDOW as u64) as usize;
        if clean.rows() != rows {
            return Err(failure::corrupt("sparse source row count"));
        }
        let pool = self.reads.registration.memory();
        let staging = MemoryConsumer::new("resolved block fill").register(pool);
        let _timer = self.cache.column_fill(phase);
        let mut result = PhysicalColumn::new(pool, &staging);
        let limit = owner.payload_limit();
        #[cfg(test)]
        {
            use crate::query::dynamic::probe;
            let history = cursor.file.visibility.schema.identity();
            probe::sparse_work(
                history,
                match &source.materialization {
                    Materialization::Declared(_) => "declared",
                    Materialization::Typed(_) => "typed",
                    Materialization::Partial(_) => "partial",
                    Materialization::Path(..) => "path",
                },
            );
            if probe::refuse_resolution(history) {
                return Ok(None);
            }
        }
        // Resolve the immutable physical root before selected JSON output.
        let slot = match &cursor.slots[i] {
            ProjectionSlot::Virtual(v) if v.json_root() => ProjectionSlot::Real(v.source_index),
            other => other.clone(),
        };
        let mut start = 0;
        while start < rows {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let (index, _, end) = clean.locate(start);
            let part = clean.part(index).clone();
            let work = staging.new_empty();
            let layout = match &source.materialization {
                Materialization::Declared(field) | Materialization::Path(field, _)
                    if storage::shredding::is_shredded(field, part.data_type()) =>
                {
                    Some(part.data_type())
                }
                _ => None,
            };
            let base = match &slot {
                ProjectionSlot::Virtual(_) => {
                    materialize::all(part.clone(), &source.cached(), &work, &self.cache, phase)?
                }
                ProjectionSlot::Real(_) => part.clone(),
            };
            let range = origin + start as u64..origin + end as u64;
            let merged = patch.merge(base, range.clone(), range, &slot, &work, layout)?;
            let merged = match slot {
                ProjectionSlot::Virtual(_) => materialize::compact(merged)?,
                ProjectionSlot::Real(_) => merged,
            };
            let array = strings::private_strings(merged)?;
            if !self
                .cache
                .append_column(&mut result, &array, phase, limit)?
            {
                return Ok(None);
            }
            start = end;
        }
        owner.publish(result).map(Some)
    }
}
