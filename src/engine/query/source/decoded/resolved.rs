//! Resolve immutable sparse replacements once. Keep the original projection for streaming.
use super::{
    BaseScan, BorrowedColumn, ColumnPhase, Cursor, DataType, EngineError, FieldRead,
    Materialization, MemoryConsumer, ProjectionSlot, WINDOW, failure, materialize, storage,
    strings,
};
use crate::common::schema::LogicalType;
use crate::format::{PatchPack, Selector};
use crate::query::cache::columns::{ColumnFill, PhysicalColumn, SparseKey};
use crate::query::registry::Registration;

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
        debug_assert!(!spec.json_root());
        self.key.path.clone_from(&spec.field_names);
        self.key.target = match &spec.target_type {
            DataType::Utf8 => DataType::Utf8View,
            target => target.clone(),
        };
        self.materialization = Materialization::Typed(spec.target_type.clone());
    }
}

pub(super) enum BlockLoad {
    Acquire,
    ReadyOnly,
}

fn physical_rows(file: &super::FileScan, block: u64) -> usize {
    let origin = block * WINDOW as u64;
    (file.visibility.file().data().row_count() - origin).min(WINDOW as u64) as usize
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

    pub(super) fn block_read(&mut self, i: usize, surviving: usize) -> (FieldRead, BlockLoad) {
        let mut read = self.reads[i].clone();
        let key = &mut read.key;
        if self.has_members(i) {
            let field = key.field;
            let path = self.slots[i].member_path();
            key.sparse = member_key(member_packs(&self.file, field, path.as_ref()), key.block);
            if key.sparse.is_none() {
                return (read, BlockLoad::Acquire);
            }
            let load = match &self.slots[i] {
                ProjectionSlot::Virtual(spec) if !spec.json_root() => {
                    read.resolve_path(spec);
                    BlockLoad::Acquire
                }
                _ if !self.predicate[i]
                    && surviving.saturating_mul(4) < physical_rows(&self.file, key.block) =>
                {
                    BlockLoad::ReadyOnly
                }
                _ => BlockLoad::Acquire,
            };
            self.resolved[i] = Some(read.clone());
            return (read, load);
        }
        let Some((pack, span)) = self
            .file
            .visibility
            .file()
            .patches()
            .block(key.field, key.block)
        else {
            return (read, BlockLoad::Acquire);
        };
        let source = pack.source().0;
        if pack.dense() {
            key.digest = *source.digest();
            key.length = source.length();
            key.block = span.start / WINDOW as u64;
            return (read, BlockLoad::Acquire);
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
        (read, BlockLoad::Acquire)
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
        #[cfg(test)]
        if members
            && crate::query::dynamic::probe::refuse_patch(cursor.file.visibility.schema.identity())
        {
            crate::query::dynamic::probe::sparse_work(
                cursor.file.visibility.schema.identity(),
                "patch-refusal",
            );
            return Err(EngineError::ResourceExhausted {
                resource: "query memory",
            });
        }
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
}

impl Cursor {
    // Resolve only from this cursor's pinned physical inputs. BaseScan owns
    // I/O and flight election, and supplies the query and cache budgets.
    pub(super) async fn resolve_column(
        &self,
        registration: &Registration,
        cache: &crate::query::cache::ReadCache,
        i: usize,
        owner: ColumnFill,
        clean: &BorrowedColumn,
        phase: ColumnPhase,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        let source = &self.reads[i];
        let patch = &self.sparse_blocks[&self.patch_key(i)];
        let origin = source.key.block * WINDOW as u64;
        let rows = physical_rows(&self.file, source.key.block);
        if clean.rows() != rows {
            return Err(failure::corrupt("sparse source row count"));
        }
        let pool = registration.memory();
        let staging = MemoryConsumer::new("resolved block fill").register(pool);
        let _timer = cache.column_fill(phase);
        let mut result = PhysicalColumn::new(pool, &staging);
        let limit = owner.payload_limit();
        #[cfg(test)]
        {
            use crate::query::dynamic::probe;
            let history = self.file.visibility.schema.identity();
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
        let slot = match &self.slots[i] {
            ProjectionSlot::Virtual(v) if v.json_root() => ProjectionSlot::Real(v.source_index),
            other => other.clone(),
        };
        let root = matches!(
            &slot,
            ProjectionSlot::Real(index)
                if matches!(self.file.visibility.schema.fields()[*index].logical_type, LogicalType::Dynamic)
        );
        let mut start = 0;
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        while start < rows {
            let (index, offset, part_end) = clean.locate(start);
            let work = staging.new_empty();
            let part = clean.part(index);
            // Bound a read-runtime turn. A sliced Binary array can still
            // retain its entire parent, which append would copy per piece.
            let end = if root {
                part_end.min(start + 256)
            } else {
                part_end
            };
            let part = if offset == 0 && end == part_end {
                part.clone()
            } else {
                let slice = part.slice(offset, end - start);
                let all = super::selection::Selection::new(
                    arrow_buffer::BooleanBuffer::new_set(slice.len()),
                    usize::MAX,
                    &work,
                )?;
                work.try_grow(all.allocation_bound(&slice)?)
                    .map_err(super::from_datafusion)?;
                all.detached_selection(&slice)?
            };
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
                    materialize::all(part.clone(), &source.cached(), &work, cache, phase)?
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
            if !cache.append_column(&mut result, &array, phase, limit)? {
                return Ok(None);
            }
            if root {
                crate::common::metrics::Pressure::RootRows.add((end - start) as u64);
                #[cfg(test)]
                crate::query::dynamic::probe::root_piece(
                    self.file.visibility.schema.identity(),
                    end - start,
                )
                .await;
            }
            start = end;
            if start < rows {
                resume_resolution(registration).await?;
            }
        }
        if registration.is_cancelled() {
            return Err(registration.stop_reason());
        }
        owner.publish(result).map(Some)
    }
}

/// Keep the flight and its staging reservation on this task. Check
/// cancellation after giving queued readers a turn, before more CPU work.
async fn resume_resolution(registration: &Registration) -> Result<(), EngineError> {
    tokio::task::yield_now().await;
    if registration.is_cancelled() {
        return Err(registration.stop_reason());
    }
    Ok(())
}

#[tokio::test]
async fn m9_resolution_yields_before_next_piece() {
    let registration = crate::query::tests::registration();
    let (result, ()) =
        tokio::join!(biased; resume_resolution(&registration), async {registration.cancel()});
    assert!(matches!(result, Err(EngineError::Cancelled)));
    assert_eq!(registration.memory().reserved(), 0);
}
