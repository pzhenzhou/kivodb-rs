//! Resolve immutable sparse replacements once. Keep the original projection for streaming.
use super::{
    BaseScan, BorrowedColumn, ColumnPhase, Cursor, DataType, EngineError, FieldRead,
    Materialization, MemoryConsumer, ProjectionSlot, WINDOW, failure, materialize, storage,
    strings,
};
use crate::query::cache::columns::{ColumnFill, PhysicalColumn, SparseKey};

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
    pub(super) fn cached_read(&self, i: usize) -> &FieldRead {
        self.resolved[i].as_ref().unwrap_or(&self.reads[i])
    }

    pub(super) fn block_read(&mut self, i: usize) -> FieldRead {
        let mut read = self.reads[i].clone();
        let key = &mut read.key;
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
        if let ProjectionSlot::Virtual(spec) = &self.slots[i] {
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
        if let std::collections::btree_map::Entry::Vacant(entry) =
            cursor.sparse_blocks.entry(key.field)
        {
            let (pack, _) = cursor
                .file
                .visibility
                .file()
                .patches()
                .block(key.field, key.block)
                .ok_or_else(|| failure::corrupt("missing sparse block"))?;
            entry.insert(
                self.block_patch(&cursor.file, pack, key.block, &cursor.slots)
                    .await?,
            );
        }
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
        let patch = &cursor.sparse_blocks[&source.key.field];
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
        let mut start = 0;
        while start < rows {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let (index, _, end) = clean.locate(start);
            let part = clean.part(index).clone();
            let work = staging.new_empty();
            let layout = match &source.materialization {
                Materialization::Declared(field)
                    if storage::shredding::is_shredded(field, part.data_type()) =>
                {
                    Some(part.data_type())
                }
                _ => None,
            };
            let base = match &cursor.slots[i] {
                ProjectionSlot::Virtual(_) => {
                    materialize::all(part.clone(), &source.cached(), &work, &self.cache, phase)?
                }
                ProjectionSlot::Real(_) => part.clone(),
            };
            let range = origin + start as u64..origin + end as u64;
            let merged =
                patch.merge(base, range.clone(), range, &cursor.slots[i], &work, layout)?;
            let merged = match cursor.slots[i] {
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
