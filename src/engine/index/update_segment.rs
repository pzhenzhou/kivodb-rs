//! Immutable column replacements over physical rows in a single pinned view.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_select::interleave::interleave;
use imbl::OrdMap;

use super::{IndexSnapshot, KeyCodec, MemRef};
use crate::common::identity::CommitSeq;
use crate::common::schema::{FieldId, TableDef};
use crate::directory::{DirectorySnapshot, ExactLocation};
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::domain::record::Mutation;
use crate::format::page::FileKey;
use crate::index::EncodedKey;

#[path = "members.rs"]
mod members;
pub(crate) use members::MemberPlan;

use super::remap::{self, RemapBudget, column_bytes};
use crate::domain::path::Stamp;
const WINDOW: u64 = 8192;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeafPlan {
    Clean,
    Replacements,
    Member,
    Document,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Container {
    Base(FileKey),
    Tail(u64),
}
type Window = (Container, u64);
type Changes = BTreeMap<Window, BTreeMap<u16, usize>>;

impl Container {
    fn locate(self, row: u64) -> (Window, u16) {
        ((self, row / WINDOW), (row % WINDOW) as u16)
    }
}

struct Tile {
    stamps: Option<Arc<[Stamp]>>,
    ordinals: Arc<[u16]>,
    values: ArrayRef,
    extrema: Option<(usize, usize)>,
    row_hashes: Option<Arc<[u64]>>,
    remap: Option<Arc<crate::resources::Lease>>,
}
impl Tile {
    fn revision_bytes(&self, cells: usize) -> u64 {
        // Older revisions already pay for their cells. The incoming
        // array covers the compact values. Charge each COW window,
        // array headers, persistent map paths and parallel vectors.
        let width = 2 + if self.row_hashes.is_some() { 8 } else { 0 };

        (size_of::<Tile>() + size_of::<Window>() + 256 + cells * width) as u64
    }

    fn physical_rows(&self, window: u64) -> impl Iterator<Item = (usize, u64)> {
        self.ordinals
            .iter()
            .enumerate()
            .map(move |(i, &offset)| (i, window * WINDOW + u64::from(offset)))
    }

    fn replace(
        def: &TableDef,
        field: FieldId,
        old: Option<&Self>,
        values: &ArrayRef,
        changes: &BTreeMap<u16, usize>,
        incoming: impl Fn(usize) -> Stamp,
    ) -> Result<Self, EngineError> {
        Self::assemble(def, field, old, changes, incoming, |rows| {
            let mut inputs = vec![values.as_ref()];
            if let Some(tile) = old {
                inputs.push(tile.values.as_ref());
            }
            interleave(&inputs, rows).map_err(corrupt)
        })
    }

    fn assemble(
        def: &TableDef,
        field: FieldId,
        old: Option<&Self>,
        changes: &BTreeMap<u16, usize>,
        incoming: impl Fn(usize) -> Stamp,
        materialize: impl FnOnce(&[(usize, usize)]) -> Result<ArrayRef, EngineError>,
    ) -> Result<Self, EngineError> {
        let prior = old.map_or(&[][..], |t| t.ordinals.as_ref());
        let mut offsets = Vec::with_capacity(prior.len() + changes.len());
        let mut rows = Vec::with_capacity(offsets.capacity());
        let mut changed = Vec::with_capacity(changes.len());
        let mut next = 0;
        for (&offset, &row) in changes {
            while next < prior.len() && prior[next] < offset {
                offsets.push(prior[next]);
                rows.push((1, next));
                next += 1;
            }
            if prior.get(next) == Some(&offset) {
                next += 1;
            }
            changed.push(rows.len());
            offsets.push(offset);
            rows.push((0, row));
        }
        offsets.extend_from_slice(&prior[next..]);
        rows.extend((next..prior.len()).map(|i| (1, i)));
        let values = materialize(&rows)?;
        let declared = def
            .fields()
            .iter()
            .find(|f| f.id == field)
            .expect("declared field");
        let mut extrema = None;
        if declared.logical_type.is_key_type() {
            let compare = datafusion::arrow::array::make_comparator(
                values.as_ref(),
                values.as_ref(),
                Default::default(),
            )
            .map_err(corrupt)?;
            let retained = old
                .and_then(|t| t.extrema)
                .map(|(lo, hi)| (prior[lo], prior[hi]));
            let rescan = retained
                .is_some_and(|(lo, hi)| changes.contains_key(&lo) || changes.contains_key(&hi));
            let mut include = |i: usize| {
                if values.is_null(i) {
                    return;
                }
                let (lo, hi) = extrema.unwrap_or((i, i));
                extrema = Some((
                    if compare(i, lo).is_lt() { i } else { lo },
                    if compare(i, hi).is_gt() { i } else { hi },
                ));
            };
            if rescan {
                (0..values.len()).for_each(include);
            } else {
                changed.into_iter().for_each(&mut include);
                if let Some((lo, hi)) = retained {
                    let a = offsets.binary_search(&lo).expect("retained minimum");
                    let b = offsets.binary_search(&hi).expect("retained maximum");
                    let (l, h) = extrema.unwrap_or((a, b));
                    extrema = Some((
                        if compare(l, a).is_lt() { l } else { a },
                        if compare(h, b).is_gt() { h } else { b },
                    ));
                }
            }
        }
        let named = def
            .keys()
            .iter()
            .any(|key| key.fields.len() == 1 && key.fields[0].0 == [field]);
        let row_hashes = if named {
            let codec = KeyCodec::new(def.limits());
            let mut hashes = Vec::with_capacity(rows.len());
            for (i, &(source, row)) in rows.iter().enumerate() {
                let hash = if source == 1 {
                    old.and_then(|t| t.row_hashes.as_ref())
                        .expect("named key hashes")[row]
                } else {
                    let key = codec
                        .field_tuple(values.as_ref(), &declared.logical_type, i)
                        .map_err(corrupt)?;
                    crate::format::zonemap::bloom::Bloom::hash_key(key.as_bytes())
                };
                hashes.push(hash);
            }
            Some(hashes.into())
        } else {
            None
        };
        let stamps =
            (declared.logical_type == crate::common::schema::LogicalType::Dynamic).then(|| {
                rows.iter()
                    .map(|&(source, row)| {
                        if source == 0 {
                            incoming(row)
                        } else {
                            old.and_then(|t| t.stamps.as_ref())
                                .expect("prior Dynamic stamps")[row]
                        }
                    })
                    .collect()
            });
        Ok(Self {
            stamps,
            ordinals: offsets.into(),
            values,
            extrema,
            row_hashes,
            remap: old.and_then(|tile| tile.remap.clone()),
        })
    }
}

#[derive(Default, Clone)]
pub(crate) struct UpdateSegment {
    members: members::Members,
    columns: OrdMap<FieldId, OrdMap<Window, Arc<Tile>>>,
    base_locations: OrdMap<EncodedKey, ExactLocation>,
    // Sum of key bytes, rebinding and one possible position per location.
    location_costs: OrdMap<FileKey, u64>,
    tail_maxima: OrdMap<FieldId, u64>,
    maxima: OrdMap<(FieldId, Container), u64>,
    ceiling: OrdMap<FieldId, u64>,
}

impl UpdateSegment {
    pub(super) fn remap_bytes(&self, input: &FileKey) -> u128 {
        let source = Container::Base(input.clone());
        let mut bytes = self.location_costs.get(input).copied().unwrap_or_default() as u128;
        for id in self.columns.keys() {
            for tile in self.tiles(*id, &source) {
                bytes += column_bytes(&tile.values);
            }
        }
        bytes
    }

    pub(crate) fn touches(&self, container: &Container, field: FieldId) -> bool {
        self.has_members(container, field)
            || self.columns.get(&field).is_some_and(|windows| {
                windows
                    .range((container.clone(), 0)..=(container.clone(), u64::MAX))
                    .next()
                    .is_some()
            })
    }

    pub(crate) fn contains(&self, container: &Container) -> bool {
        self.members.ordinals(container).next().is_some()
            || self
                .columns
                .keys()
                .any(|&field| self.touches(container, field))
    }

    pub(crate) fn base_files(&self) -> impl Iterator<Item = (&str, &Container)> {
        self.columns
            .values()
            .flat_map(|map| map.keys())
            .map(|k| &k.0)
            .chain(self.members.containers())
            .filter_map(|c| match c {
                Container::Base(file) => Some((file.file_id(), c)),
                _ => None,
            })
    }

    fn tiles(&self, id: FieldId, container: &Container) -> impl Iterator<Item = &Tile> {
        self.columns
            .get(&id)
            .into_iter()
            .flat_map(move |windows| {
                windows.range((container.clone(), 0)..=(container.clone(), u64::MAX))
            })
            .map(|(_, tile)| tile.as_ref())
    }

    pub(crate) fn bounds(
        &self,
        id: FieldId,
        container: &Container,
        minimum: bool,
    ) -> impl Iterator<Item = (&ArrayRef, usize)> {
        self.tiles(id, container).filter_map(move |tile| {
            tile.extrema
                .map(|(lo, hi)| (&tile.values, if minimum { lo } else { hi }))
        })
    }

    pub(crate) fn may_contain(&self, id: FieldId, container: &Container, hash: u64) -> bool {
        self.tiles(id, container).any(|tile| {
            tile.row_hashes
                .as_ref()
                .is_none_or(|values| values.contains(&hash))
        })
    }

    pub(crate) fn patched_rows(
        &self,
        field: FieldId,
        container: &Container,
    ) -> impl Iterator<Item = (u64, &ArrayRef, usize)> {
        self.columns
            .get(&field)
            .into_iter()
            .flat_map(move |windows| {
                windows.range((container.clone(), 0)..=(container.clone(), u64::MAX))
            })
            .flat_map(|((_, window), tile)| {
                tile.physical_rows(*window)
                    .map(move |(i, ord)| (ord, &tile.values, i))
            })
    }

    pub(crate) fn base_location(&self, key: &[u8]) -> Option<&ExactLocation> {
        self.base_locations.get(key)
    }

    pub(crate) fn maximum(&self, id: FieldId, container: Option<&Container>) -> u64 {
        let tail = self.tail_maxima.get(&id).copied().unwrap_or_default();
        match container {
            Some(Container::Tail(_)) => tail,
            Some(c) => self
                .maxima
                .get(&(id, c.clone()))
                .copied()
                .unwrap_or_default(),
            None => tail.max(self.ceiling.get(&id).copied().unwrap_or_default()),
        }
    }

    fn observe(&mut self, field: FieldId, container: Container, bytes: u64) {
        if matches!(container, Container::Tail(_)) {
            if self.tail_maxima.get(&field).is_none_or(|&old| old < bytes) {
                self.tail_maxima.insert(field, bytes);
            }
            return;
        }
        if self.maximum(field, Some(&container)) < bytes {
            self.maxima.insert((field, container), bytes);
            let max = self.ceiling.entry(field).or_default();
            *max = (*max).max(bytes);
        }
    }

    fn establish(&mut self, def: &TableDef, csn: CommitSeq, batch: &RecordBatch) {
        for (field, array) in def.fields().iter().zip(batch.columns()) {
            if crate::storage::analytics::ceiling::variable(&field.logical_type) {
                self.observe(
                    field.id,
                    Container::Tail(csn),
                    crate::storage::analytics::ceiling::maximum(array),
                );
            }
        }
    }

    /// Physical ordinals are absolute within the pinned file or revision.
    pub(crate) fn overlay_range(
        &self,
        field: FieldId,
        container: &Container,
        base: ArrayRef,
        rows: std::ops::Range<u64>,
    ) -> Result<ArrayRef, EngineError> {
        if self.has_members(container, field) {
            return self.overlay(field, container, base, rows);
        }
        let Some(windows) = self.columns.get(&field) else {
            return Ok(base);
        };
        let mut hits = Vec::new();
        let mut inputs = Vec::new();
        for number in rows.start / WINDOW..rows.end.div_ceil(WINDOW) {
            let Some(tile) = windows.get(&(container.clone(), number)) else {
                continue;
            };
            let start = number * WINDOW;
            let left = tile
                .ordinals
                .partition_point(|&n| start + u64::from(n) < rows.start);
            let right = tile
                .ordinals
                .partition_point(|&n| start + u64::from(n) < rows.end);
            if left == right {
                continue;
            }
            let src = inputs.len();
            inputs.push(tile.values.clone());
            hits.extend((left..right).map(|i| {
                (
                    (start + u64::from(tile.ordinals[i]) - rows.start) as usize,
                    src,
                    i,
                )
            }));
        }
        scatter(base, inputs, hits)
    }

    pub(crate) fn overlay(
        &self,
        field: FieldId,
        container: &Container,
        base: ArrayRef,
        rows: impl Iterator<Item = u64>,
    ) -> Result<ArrayRef, EngineError> {
        if !self.has_members(container, field) {
            return self.overlay_with(field, container, base, rows, None);
        }
        let ordinals = rows.collect::<Vec<_>>();
        let roots = self.overlay_with(field, container, base, ordinals.iter().copied(), None)?;
        self.member_overlay(field, container, roots, &ordinals)
    }

    pub(crate) fn overlay_with(
        &self,
        field: FieldId,
        container: &Container,
        base: ArrayRef,
        rows: impl Iterator<Item = u64>,
        transform: Option<&Extract<'_>>,
    ) -> Result<ArrayRef, EngineError> {
        let Some(windows) = self.columns.get(&field) else {
            return Ok(base);
        };
        let mut inputs = Vec::new();
        let mut hits = Vec::new();
        let mut rows = rows.enumerate().peekable();
        while let Some(&(_, first)) = rows.peek() {
            let window = first / WINDOW;
            let tile = windows.get(&(container.clone(), window));
            let begin = hits.len();
            let mut offset = 0;
            let mut last = None;
            while let Some(&(i, row)) = rows.peek() {
                if row / WINDOW != window {
                    break;
                }
                rows.next();
                let Some(tile) = tile else { continue };
                let ordinal = (row % WINDOW) as u16;
                // A Tail PK group may arrive in key order instead of payload order.
                if last.is_none_or(|prev| prev > ordinal) {
                    offset = tile.ordinals.partition_point(|&x| x < ordinal);
                } else {
                    while tile.ordinals.get(offset).is_some_and(|&x| x < ordinal) {
                        offset += 1;
                    }
                }
                last = Some(ordinal);
                if tile.ordinals.get(offset) == Some(&ordinal) {
                    hits.push((i, inputs.len(), offset));
                }
            }
            if begin == hits.len() {
                continue;
            }
            let values = &tile.expect("matched tile").values;
            let source = if let Some(extract) = transform {
                let indices = arrow_array::UInt32Array::from_iter_values(
                    hits[begin..]
                        .iter_mut()
                        .enumerate()
                        .map(|(i, hit)| std::mem::replace(&mut hit.2, i) as u32),
                );
                let selected =
                    arrow_select::take::take(values.as_ref(), &indices, None).map_err(corrupt)?;
                extract(&selected)?
            } else {
                values.clone()
            };
            inputs.push(source);
        }
        scatter(base, inputs, hits)
    }

    fn patch(
        &mut self,
        def: &TableDef,
        batch: &RecordBatch,
        changes: Changes,
        csn: u64,
    ) -> Result<u64, EngineError> {
        let mut retained = 0;
        let maxima = self.maxima.len() + self.tail_maxima.len() + self.ceiling.len();
        for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let declared = def
                .fields()
                .iter()
                .find(|f| f.name == *field.name())
                .ok_or_else(|| corrupt("unknown assignment field"))?;
            let maximum = crate::storage::analytics::ceiling::variable(&declared.logical_type)
                .then(|| crate::storage::analytics::ceiling::maximum(array));
            for (window, rows) in &changes {
                let windows = self.columns.entry(declared.id).or_default();
                let tile = Tile::replace(
                    def,
                    declared.id,
                    windows.get(window).map(AsRef::as_ref),
                    array,
                    rows,
                    |i| Stamp(csn, i as u32),
                )?;
                retained += tile.revision_bytes(rows.len());
                windows.insert(window.clone(), Arc::new(tile));
                if let Some(bytes) = maximum {
                    self.observe(declared.id, window.0.clone(), bytes)
                }
            }
        }
        let added = self.maxima.len() + self.tail_maxima.len() + self.ceiling.len() - maxima;
        Ok(retained + added as u64 * 128 + batch.get_array_memory_size() as u64)
    }
}

impl IndexSnapshot {
    pub(crate) fn replay_member_credit(
        &self,
        def: &TableDef,
        dirs: Option<&DirectorySnapshot>,
        effect: &crate::domain::path::PathEffect,
        mutations: &[Mutation],
        limit: u64,
    ) -> Result<u64, EngineError> {
        let (changes, _) = self.clone().locate(def, dirs, mutations, limit, None)?;
        let positions = changes.into_iter().flat_map(|((c, block), rows)| {
            rows.into_keys()
                .map(move |pos| (c.clone(), block * WINDOW + u64::from(pos)))
        });
        self.updates
            .member_plan(effect.field, &effect.edits, positions, &mut BTreeMap::new())
            .map(|plan| plan.bytes(0))
    }

    pub(super) fn patch(
        &mut self,
        def: &TableDef,
        dirs: Option<&DirectorySnapshot>,
        record: &crate::domain::record::CommitRecord,
        limit: u64,
    ) -> Result<u64, EngineError> {
        let crate::domain::record::CommitBody::Data {
            mutations,
            payload,
            path_effect,
            ..
        } = &record.body
        else {
            return Err(corrupt("patch body"));
        };
        let (changes, locations) = self.locate(def, dirs, mutations, limit, None)?;
        let segment = Arc::make_mut(&mut self.updates);
        let bytes = locations
            + if let Some(effect) = path_effect {
                segment.path_patch(record.csn, effect, payload.as_ref(), mutations, changes)?
            } else {
                segment.patch(
                    def,
                    payload
                        .as_ref()
                        .ok_or_else(|| corrupt("assignment payload"))?,
                    changes,
                    record.csn,
                )?
            };
        self.estimated_bytes = self.estimated_bytes.saturating_add(bytes);
        Ok(bytes)
    }

    /// Patch keeps the establishing Put live. A tombstone is decisive, even
    /// when the same key still has an older entry in the exact directory.
    fn locate(
        &mut self,
        def: &TableDef,
        dirs: Option<&DirectorySnapshot>,
        mutations: &[Mutation],
        limit: u64,
        replay: Option<u64>,
    ) -> Result<(Changes, u64), EngineError> {
        let mut locations = 0;
        let mut changes = Changes::new();
        let mut missing = BTreeMap::new();
        for (i, m) in mutations.iter().enumerate() {
            if let Some(version) = self.winner(m.primary_key.as_slice()) {
                if replay.is_some_and(|rev| version.stamp.csn > rev) {
                    continue;
                }
                let MemRef { csn, row, .. } = version
                    .location
                    .ok_or_else(|| corrupt("assignment after deletion"))?;
                let (window, offset) = Container::Tail(csn).locate(row);
                changes.entry(window).or_default().insert(offset, i);
            } else if let Some(hit) = self.updates.base_location(&m.primary_key) {
                let (window, offset) = Container::Base(hit.file.clone()).locate(hit.ordinal);
                changes.entry(window).or_default().insert(offset, i);
            } else {
                missing.insert(m.primary_key.as_slice(), i);
            }
        }
        if !missing.is_empty() {
            let dirs = dirs.ok_or_else(|| corrupt("assignment without predecessor"))?;
            let exact = dirs
                .exact
                .as_ref()
                .ok_or_else(|| corrupt("assignment without directory"))?;
            let codec = KeyCodec::new(def.limits());
            let keys = missing
                .keys()
                .map(|key| {
                    codec
                        .physical_primary(def, dirs.format.layout(), &EncodedKey::from_record(key)?)
                        .map_err(corrupt)
                })
                .collect::<Result<Vec<_>, EngineError>>()?;
            let hits = exact.lookup_batch(&keys, limit)?;
            if hits.len() != missing.len() {
                return Err(corrupt("assignment lookup count"));
            }
            let segment = Arc::make_mut(&mut self.updates);
            for ((key, i), hit) in missing.into_iter().zip(hits) {
                let location = hit.ok_or_else(|| corrupt("assignment without live row"))?;
                let (window, offset) =
                    Container::Base(location.file.clone()).locate(location.ordinal);
                locations += segment.cache_location(EncodedKey::from_record(key)?, location);
                changes.entry(window).or_default().insert(offset, i);
            }
        }
        Ok((changes, locations))
    }
}
impl UpdateSegment {
    // Keep the per-file reservation in sync with the PK cache. Reused
    // predecessors can occur repeatedly in a checkpoint suffix.
    fn cache_location(&mut self, key: EncodedKey, location: ExactLocation) -> u64 {
        if self.base_locations.contains_key(&key) {
            return 0;
        }
        let file = &location.file;
        let fresh = !self.location_costs.contains_key(file);
        let bytes = key.as_bytes().len() as u64;
        *self.location_costs.entry(file.clone()).or_default() +=
            bytes + remap::LOCATION + remap::POSITION;
        let retained = 128
            + bytes
            + (file.cluster_min().len() + file.file_id().len()) as u64
            + u64::from(fresh) * 128;
        self.base_locations.insert(key, location);
        retained
    }

    pub(super) fn invalidate(self: &mut Arc<Self>, key: &EncodedKey) {
        if self.base_locations.contains_key(key) {
            let segment = Arc::make_mut(self);
            let old = segment
                .base_locations
                .remove(key)
                .expect("cached predecessor");
            let bytes = segment
                .location_costs
                .get_mut(&old.file)
                .expect("cached file");
            *bytes -= key.as_bytes().len() as u64 + remap::LOCATION + remap::POSITION;
            if *bytes == 0 {
                segment.location_costs.remove(&old.file);
            }
        }
    }
}

impl IndexSnapshot {
    pub(super) fn establish(&mut self, def: &TableDef, csn: CommitSeq, batch: &RecordBatch) {
        if def
            .fields()
            .iter()
            .any(|f| crate::storage::analytics::ceiling::variable(&f.logical_type))
        {
            Arc::make_mut(&mut self.updates).establish(def, csn, batch);
        }
    }

    /// Replay the suffix against the new directory. Primary already contains
    /// the endpoint winners, so a newer Put or Delete supersedes this delta.
    pub(crate) fn rebind(
        &mut self,
        def: &TableDef,
        dirs: &DirectorySnapshot,
        pin: &crate::storage::runs::RunPin,
        source: &Self,
        previous: Option<&DirectorySnapshot>,
        limit: u64,
    ) -> Result<(), EngineError> {
        self.replay_patches(def, Some(dirs), pin, Some((source, previous)), limit)
    }
}

#[path = "assignment_replay.rs"]
mod replay;

impl UpdateSegment {
    // A moved Base row necessarily changes its original file's deletion root.
    fn reuse_unmoved(
        &mut self,
        prior: &Self,
        old: &crate::format::zonemap::Snapshot,
        new: &crate::format::zonemap::Snapshot,
        mutations: &[Mutation],
    ) {
        for m in mutations {
            let key = m.primary_key.as_slice();
            if let Some((key, location)) = prior.base_locations.get_key_value(key) {
                let id = location.file.file_id();
                if new.directory.position(id).is_some()
                    && old.directory.position(id).is_some()
                    && let (Ok(next), Ok(prior)) = (new.override_root(id), old.override_root(id))
                    && next == prior
                {
                    self.cache_location(key.clone(), location.clone());
                }
            }
        }
    }

    // Base locations are keyed by PK. Column tiles can also contain
    // assignments hidden by later deletes. Visit their union in file order.
    fn relocation(
        &self,
        file: &FileKey,
        rows: usize,
        mut lookup: impl FnMut(u64) -> Result<(usize, u64), EngineError>,
        budget: &mut RemapBudget,
    ) -> Result<Vec<(u64, usize, u64)>, EngineError> {
        use arrow_buffer::BooleanBufferBuilder;
        let mask = remap::mask_bytes(rows as u64);
        budget.charge(mask)?;
        let mut seen = BooleanBufferBuilder::new(rows);
        seen.advance(rows);
        for loc in self.base_locations.values().filter(|loc| &loc.file == file) {
            seen.set_bit(loc.ordinal as usize, true);
        }
        let source = Container::Base(file.clone());
        for id in self.columns.keys() {
            for (ordinal, _, _) in self.patched_rows(*id, &source) {
                seen.set_bit(ordinal as usize, true);
            }
        }
        for ord in self.members.ordinals(&source) {
            seen.set_bit(ord as usize, true);
        }
        let selected = seen.finish();
        let count = selected.count_set_bits();
        budget.charge(count as u64 * remap::POSITION)?;
        let mut positions = Vec::with_capacity(count);
        for ordinal in selected.set_indices() {
            let (target, row) = lookup(ordinal as u64)?;
            positions.push((ordinal as u64, target, row));
        }
        Ok(positions)
    }

    /// Same-C compaction changes coordinates only. The replacement file has
    /// the same logical predecessor as the input at the installed checkpoint.
    pub(super) fn remap(
        &mut self,
        moved: &mut MovedColumns,
        state: &crate::storage::analytics::FileState,
        outputs: &[crate::storage::analytics::FileState],
        lookup: impl FnMut(u64) -> Result<(usize, u64), EngineError>,
        budget: &mut RemapBudget,
        lease: &Arc<crate::resources::Lease>,
    ) -> Result<(), EngineError> {
        let input = FileKey::from_file(state.data());
        let positions =
            self.relocation(&input, state.data().row_count() as usize, lookup, budget)?;
        let resolve = |ordinal| {
            let i = positions
                .binary_search_by_key(&ordinal, |p| p.0)
                .expect("collected input ordinal");
            let (_, target, row) = positions[i];
            let file = outputs
                .get(target)
                .filter(|f| row < f.data().row_count())
                .ok_or_else(|| corrupt("assignment mapping outside output"))?;
            Ok::<_, EngineError>((FileKey::from_file(file.data()), row))
        };
        self.location_costs.remove(&input);
        let pinned = self.base_locations.clone();
        for (key, old) in pinned.iter().filter(|(_, loc)| loc.file == input) {
            let rebind = key.as_bytes().len() as u64 + remap::LOCATION;
            budget.charge(rebind)?;
            let loc = self
                .base_locations
                .get_mut(key)
                .expect("cached predecessor");
            (loc.file, loc.ordinal) = resolve(old.ordinal)?;
            *self.location_costs.entry(loc.file.clone()).or_default() += rebind + remap::POSITION;
        }
        let source = Container::Base(input);
        self.remap_members(&source, resolve, lease, budget)?;
        for id in self.columns.keys().copied().collect::<Vec<_>>() {
            let windows = self.columns.get_mut(&id).expect("existing field");
            let keys = windows
                .range((source.clone(), 0)..=(source.clone(), u64::MAX))
                .map(|(k, _)| k.clone())
                .collect::<Vec<_>>();
            let max = self.maxima.remove(&(id, source.clone()));
            for key in keys {
                let cost = column_bytes(&windows[&key].values);
                budget.charge(cost.try_into().map_err(|_| remap::exhausted())?)?;
                let tile = windows.remove(&key).expect("existing window");
                for (row, ordinal) in tile.physical_rows(key.1) {
                    let (file, ord) = resolve(ordinal)?;
                    let (dest, offset) = Container::Base(file).locate(ord);
                    if let Some(max) = max {
                        let bound = self.maxima.entry((id, dest.0.clone())).or_default();
                        *bound = (*bound).max(max);
                    }
                    moved
                        .0
                        .entry((id, dest))
                        .or_default()
                        .insert(offset, (tile.clone(), row));
                }
            }
        }
        Ok(())
    }
}

// Materialize a destination once. Replacing a partial tile per source
// would repeatedly copy earlier values, including arbitrarily large Lists.
type MovedRows = BTreeMap<u16, (Arc<Tile>, usize)>;
#[derive(Default)]
pub(super) struct MovedColumns(BTreeMap<(FieldId, Window), MovedRows>);
impl MovedColumns {
    pub(super) fn finish(
        self,
        segment: &mut UpdateSegment,
        def: &TableDef,
        lease: &Arc<crate::resources::Lease>,
    ) -> Result<(), EngineError> {
        for ((id, dest), rows) in self.0 {
            let refs = rows.values().collect::<Vec<_>>();
            let arrays = refs
                .iter()
                .map(|(tile, _)| tile.values.as_ref())
                .collect::<Vec<_>>();
            let indices = refs
                .iter()
                .enumerate()
                .map(|(i, (_, row))| (i, *row))
                .collect::<Vec<_>>();
            let changes = rows
                .keys()
                .enumerate()
                .map(|(i, &offset)| (offset, i))
                .collect();
            let mut tile = Tile::assemble(
                def,
                id,
                None,
                &changes,
                |i| {
                    let (tile, row) = refs[i];
                    tile.stamps.as_ref().expect("Dynamic stamp")[*row]
                },
                |_| interleave(&arrays, &indices).map_err(corrupt),
            )?;
            tile.remap = Some(lease.clone());
            segment
                .columns
                .get_mut(&id)
                .expect("existing field")
                .insert(dest, Arc::new(tile));
        }
        Ok(())
    }
}

type Extract<'a> = dyn Fn(&ArrayRef) -> Result<ArrayRef, EngineError> + 'a;
type Hit = (usize, usize, usize);

fn scatter(
    base: ArrayRef,
    mut inputs: Vec<ArrayRef>,
    hits: Vec<Hit>,
) -> Result<ArrayRef, EngineError> {
    use arrow_array::cast::AsArray;
    use arrow_buffer::{BooleanBufferBuilder, NullBuffer};
    use arrow_schema::DataType;
    if hits.is_empty() {
        return Ok(base);
    }
    for values in &mut inputs {
        if values.data_type() != base.data_type() {
            *values = arrow_cast::cast(values, base.data_type()).map_err(corrupt)?;
        }
    }
    let validity = || {
        if base.null_count() == 0 && inputs.iter().all(|a| a.null_count() == 0) {
            return None;
        }
        let mut b = BooleanBufferBuilder::new(base.len());
        if let Some(nulls) = base.nulls() {
            b.append_buffer(nulls.inner());
        } else {
            b.append_n(base.len(), true);
        }
        for &(dst, src, i) in &hits {
            b.set_bit(dst, inputs[src].is_valid(i));
        }
        Some(NullBuffer::new(b.finish()))
    };
    let array = base.as_ref();
    arrow_array::downcast_primitive_array!(array => {
        Ok(primitive(array, &inputs, &hits, validity()))
    }
    DataType::Boolean => {
        let mut b = BooleanBufferBuilder::new(base.len());
        b.append_buffer(base.as_boolean().values());
        for &(dst, src, i) in &hits {
            b.set_bit(dst, inputs[src].as_boolean().value(i));
        }
        Ok(Arc::new(arrow_array::BooleanArray::new(b.finish(), validity())))
    }
    _ => {
        let mut indices: Vec<_> = (0..base.len()).map(|row| (0, row)).collect();
        for (dst, src, i) in hits {
            indices[dst] = (1 + src, i);
        }
        inputs.insert(0, base);
        interleave(&inputs.iter().map(AsRef::as_ref).collect::<Vec<_>>(), &indices)
            .map_err(corrupt)
    })
}

fn primitive<T: arrow_array::ArrowPrimitiveType>(
    array: &arrow_array::PrimitiveArray<T>,
    inputs: &[ArrayRef],
    hits: &[Hit],
    validity: Option<arrow_buffer::NullBuffer>,
) -> ArrayRef {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    let mut values = array.values().to_vec();
    for &(dst, src, i) in hits {
        values[dst] = inputs[src].as_primitive::<T>().value(i);
    }
    Arc::new(
        arrow_array::PrimitiveArray::<T>::new(values.into(), validity)
            .with_data_type(array.data_type().clone()),
    )
}
