//! Assignment endpoints for historical cuts and advancing publication.
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_select::interleave::interleave;

use super::{
    Container, EncodedKey, FieldId, IndexSnapshot, KeyCodec, MemRef, Tile, UpdateSegment, Window,
};
use crate::common::identity::MutationStamp;
use crate::common::schema::TableDef;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::domain::record::CommitBody;
use crate::index::TailVersion;
use crate::index::snapshot::FileOverlay;
use crate::storage::analytics::ceiling;
use crate::storage::runs::RunPin;

type Windows<'a> = BTreeMap<(FieldId, Window), BTreeMap<u16, (&'a ArrayRef, usize, u64)>>;

impl IndexSnapshot {
    /// A cut needs only the final establishing mutation for keys with an
    /// Patch. Ordinary Put/Delete winners stay in the sorted primary pass.
    pub(crate) fn cut_endpoint(
        def: &TableDef,
        dirs: &Arc<DirectorySnapshot>,
        pin: &RunPin,
        indexed: Option<&Self>,
        limit: u64,
    ) -> Result<Self, EngineError> {
        let mut roots = Self::empty(def);
        let mut assigned = HashSet::new();
        for raw in &pin.records {
            if raw.record.is_patch()
                && let CommitBody::Data { mutations, .. } = &raw.record.body
            {
                assigned.extend(mutations.iter().map(|m| m.primary_key.as_slice()));
            }
        }
        for raw in &pin.records {
            let csn = raw.record.csn;
            let CommitBody::Data {
                mutations, payload, ..
            } = &raw.record.body
            else {
                continue;
            };
            if raw.record.is_patch() {
                continue;
            }
            for (i, m) in mutations.iter().enumerate() {
                if assigned.contains(m.primary_key.as_slice()) {
                    roots.replace_primary(
                        EncodedKey::from_record(&m.primary_key)?,
                        Arc::new(TailVersion {
                            stamp: MutationStamp {
                                csn,
                                mutation_ordinal: i as u64,
                            },
                            kind: m.kind,
                            location: m.payload_row.map(|row| MemRef {
                                run: raw.run,
                                csn,
                                row,
                            }),
                            keys: None,
                            rows: payload.as_ref().map_or(0, |b| b.num_rows() as u64),
                            cost: 0,
                        }),
                    );
                }
            }
        }
        drop(assigned);
        roots.replay_patches(def, Some(dirs), pin, None, limit)?;
        roots.mask_saved(def, dirs, pin, indexed, limit)?;
        Ok(roots)
    }

    // Only a merge with an existing sparse object needs the cut's mask
    // before the ordinary deletion pass. Q can include later deletions.
    fn mask_saved(
        &mut self,
        def: &TableDef,
        dirs: &Arc<DirectorySnapshot>,
        pin: &RunPin,
        indexed: Option<&Self>,
        limit: u64,
    ) -> Result<(), EngineError> {
        let Some(files) = &dirs.files else {
            return Ok(());
        };
        let mut masks = BTreeMap::new();
        for (id, container) in self.updates.base_files() {
            let Container::Base(key) = container else {
                continue;
            };

            let pos = files
                .directory
                .position(id)
                .ok_or_else(|| corrupt("cut file"))?;
            let slot = (pos.shard, pos.row);
            if let std::collections::btree_map::Entry::Vacant(entry) = masks.entry(slot)
                && files.file(key).map_err(corrupt)?.is_some_and(|f| {
                    f.patches()
                        .legacy(crate::format::LegacyPatch::Dynamic)
                        .is_some()
                        || f.patches()
                            .packs()
                            .any(|p| !p.dense() && self.updates.touches(container, p.field()))
                })
            {
                entry.insert(key);
            }
        }
        if masks.is_empty() {
            return Ok(());
        }
        let evidence = indexed.and_then(|q| q.predecessors(dirs));
        let codec = KeyCodec::new(def.limits());
        let mut hide = |pos: &crate::format::zonemap::FilePosition, ordinal| {
            if let Some(&key) = masks.get(&(pos.shard, pos.row)) {
                let rows = files
                    .directory
                    .stored(pos.shard)
                    .map_err(corrupt)?
                    .shard
                    .row_count(pos.row)
                    .map_err(corrupt)?;
                let root = files.root(key.file_id(), rows).map_err(corrupt)?;
                self.overlay
                    .entry(key.clone())
                    .or_insert_with(|| FileOverlay::empty(&root))
                    .insert(ordinal)?;
            }
            Ok::<_, EngineError>(())
        };
        for raw in &pin.records {
            let CommitBody::Data { mutations, .. } = &raw.record.body else {
                continue;
            };
            if raw.record.is_patch() {
                continue;
            }
            let mut keys = Vec::new();
            for m in mutations {
                let key = codec
                    .physical_primary(
                        def,
                        dirs.format.layout(),
                        &EncodedKey::from_record(&m.primary_key)?,
                    )
                    .map_err(corrupt)?;
                if let Some(evidence) = evidence {
                    if let Some(hit) = evidence.hit(&key) {
                        hide(&hit.position, hit.ordinal)?
                    }
                } else {
                    keys.push(key);
                }
            }
            if !keys.is_empty() {
                let exact = dirs
                    .exact
                    .as_ref()
                    .ok_or_else(|| corrupt("missing cut directory"))?;
                for hit in exact.lookup_batch(&keys, limit)?.into_iter().flatten() {
                    let pos = files
                        .directory
                        .position(hit.file.file_id())
                        .ok_or_else(|| corrupt("cut file"))?;
                    hide(&pos, hit.ordinal)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn replay_patches(
        &mut self,
        def: &TableDef,
        dirs: Option<&DirectorySnapshot>,
        pin: &RunPin,
        source: Option<(&Self, Option<&DirectorySnapshot>)>,
        limit: u64,
    ) -> Result<(), EngineError> {
        let mut pending = Windows::new();
        let mut work = 0;
        let prior = source.map(|(s, _)| s.updates.as_ref());
        for raw in &pin.records {
            if let CommitBody::Data {
                path_effect: Some(effect),
                mutations,
                payload,
                ..
            } = &raw.record.body
            {
                let (changes, _) =
                    self.locate(def, dirs, mutations, limit, Some(raw.record.csn))?;
                Arc::make_mut(&mut self.updates).path_patch(
                    raw.record.csn,
                    effect,
                    payload.as_ref(),
                    mutations,
                    changes,
                )?;
                continue;
            }
            let CommitBody::Data {
                payload: Some(batch),
                mutations,
                ..
            } = &raw.record.body
            else {
                continue;
            };
            if !raw.record.is_patch() {
                if source.is_some() {
                    self.establish(def, raw.record.csn, batch);
                }
                continue;
            }
            if let Some((source, Some(old))) = source
                && let (Some(old), Some(new)) = (&old.files, dirs.and_then(|d| d.files.as_ref()))
            {
                Arc::make_mut(&mut self.updates).reuse_unmoved(
                    &source.updates,
                    old,
                    new,
                    mutations,
                );
            }
            let (changes, _) = self.locate(def, dirs, mutations, limit, Some(raw.record.csn))?;
            for (field, values) in batch.schema_ref().fields().iter().zip(batch.columns()) {
                let id = def
                    .fields()
                    .iter()
                    .find(|f| f.name == *field.name())
                    .ok_or_else(|| corrupt("assignment field"))?
                    .id;
                for (window, rows) in &changes {
                    let edits = pending.entry((id, window.clone())).or_default();
                    for (&ordinal, &i) in rows {
                        edits.insert(ordinal, (values, i, raw.record.csn));
                    }
                    work += 256 + rows.len() as u64 * 64;
                }
            }
            if work >= limit / 2 {
                Arc::make_mut(&mut self.updates).apply_windows(
                    def,
                    std::mem::take(&mut pending),
                    None,
                )?;
                work = 0;
            }
        }
        Arc::make_mut(&mut self.updates).apply_windows(def, pending, prior)
    }
}

impl UpdateSegment {
    fn apply_windows(
        &mut self,
        def: &TableDef,
        pending: Windows<'_>,
        prior: Option<&Self>,
    ) -> Result<(), EngineError> {
        for ((id, window), changes) in pending {
            let windows = self.columns.entry(id).or_default();
            let old = windows.get(&window);
            // A complete surviving window at the same physical address
            // already has its final values in the pinned source.
            let tile = if let Some(tile) = prior.and_then(|p| p.columns.get(&id)?.get(&window))
                && old.is_none()
                && tile.ordinals.iter().eq(changes.keys())
            {
                tile.clone()
            } else {
                let inputs = changes
                    .values()
                    .map(|(a, _, _)| a.as_ref())
                    .collect::<Vec<_>>();
                let indices = changes
                    .values()
                    .enumerate()
                    .map(|(i, (_, row, _))| (i, *row))
                    .collect::<Vec<_>>();
                let values = interleave(&inputs, &indices).map_err(corrupt)?;
                let offsets = changes
                    .keys()
                    .enumerate()
                    .map(|(i, &ord)| (ord, i))
                    .collect();
                let stamps = changes
                    .values()
                    .map(|(_, i, csn)| super::Stamp(*csn, *i as u32))
                    .collect::<Vec<_>>();
                Arc::new(Tile::replace(
                    def,
                    id,
                    old.map(AsRef::as_ref),
                    &values,
                    &offsets,
                    |i| stamps[i],
                )?)
            };
            windows.insert(window.clone(), tile.clone());
            let field = def
                .fields()
                .iter()
                .find(|f| f.id == id)
                .expect("assigned field");
            if ceiling::variable(&field.logical_type) {
                self.observe(id, window.0, ceiling::maximum(&tile.values));
            }
        }
        Ok(())
    }
}
