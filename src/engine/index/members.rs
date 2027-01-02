//! Persistent member tiles. The logical window is 8192 rows. Splitting its
//! cell slice at 64 offsets bounds copy-on-write before the destination is known.
use super::super::remap::{MapCost, NODE_BYTES, allocation, path_bytes, path_exhausted};
use super::*;
use crate::domain::path::{CanonicalPath, Cell, PathEffect, Shape, Stamp};
use crate::storage::members::{self, Edits, Value};

const CHUNK: u16 = 64;
// A missing path is a search boundary before all real paths of a chunk.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    container: Container,
    field: FieldId,
    block: u64,
    chunk: u16,
    path: Option<CanonicalPath>,
}

impl Key {
    fn new(field: FieldId, (container, block): Window, path: CanonicalPath, chunk: u16) -> Self {
        Self {
            container,
            field,
            block,
            chunk,
            path: Some(path),
        }
    }

    fn path(&self) -> &CanonicalPath {
        self.path.as_ref().expect("stored member key")
    }
}

#[cfg(test)]
thread_local! { static LOOKUPS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)}; static VISITS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)}; }

#[derive(Clone)]
struct Member {
    pos: u16,
    cell: Cell<Value>,
    maximum: Shape,
    certificate: Arc<[u64; 7]>,
    remap: Option<Arc<crate::resources::Lease>>,
}

#[derive(Clone, Default)]
pub(super) struct Members {
    entries: OrdMap<Arc<Key>, Arc<[Member]>>,
    charged: u64,
}

type Entry = (Arc<Key>, Arc<[Member]>);
const _: () = assert!(size_of::<Entry>() <= 24 && align_of::<Entry>() <= 8);

/// The commit owner can add disjoint writes after lookup. Each earlier
/// cell can create one key and can enlarge at most one touched slice.
#[derive(Default)]
pub(crate) struct MemberPlan {
    slices: u64,
    tiles: usize,
    cardinality: usize,
}

impl MemberPlan {
    pub(crate) fn bytes(&self, earlier: usize) -> u64 {
        let peak = MapCost::at(self.cardinality.saturating_add(earlier)).peak;
        let copies = earlier.min(self.tiles.saturating_mul(CHUNK as usize - 1));
        self.slices
            .saturating_add(peak.saturating_mul(self.tiles as u64))
            .saturating_add((copies as u64).saturating_mul(size_of::<Member>() as u64))
    }
}

impl Members {
    fn tiles(
        &self,
        c: &Container,
        field: Option<FieldId>,
        blocks: std::ops::Range<u64>,
    ) -> impl Iterator<Item = (&Key, &[Member])> {
        let lo = Key {
            container: c.clone(),
            field: field.unwrap_or(0),
            block: blocks.start,
            chunk: 0,
            path: None,
        };
        let hi = Key {
            container: c.clone(),
            field: field.unwrap_or(u64::MAX),
            block: blocks.end,
            chunk: 0,
            path: None,
        };
        self.range(lo, hi)
    }

    fn range(&self, lo: Key, hi: Key) -> impl Iterator<Item = (&Key, &[Member])> {
        self.entries.range(lo..hi).map(|(k, v)| {
            #[cfg(test)]
            VISITS.set(VISITS.get() + 1);
            (k.as_ref(), v.as_ref())
        })
    }

    pub(super) fn ordinals(&self, c: &Container) -> impl Iterator<Item = u64> {
        self.tiles(c, None, 0..u64::MAX).flat_map(|(k, tile)| {
            tile.iter()
                .map(move |m| k.block * WINDOW + u64::from(m.pos))
        })
    }

    pub(super) fn containers(&self) -> impl Iterator<Item = &Container> {
        std::iter::successors(self.entries.get_min().map(|(k, _)| &k.container), |c| {
            let end = Key {
                container: (*c).clone(),
                field: u64::MAX,
                block: u64::MAX,
                chunk: 0,
                path: None,
            };
            self.entries.get_next(&end).map(|(k, _)| &k.container)
        })
    }

    fn tile_bytes(container: u64, path: &CanonicalPath, count: usize) -> Result<u64, EngineError> {
        Ok(allocation::<Key>(1)? + container + allocation::<Member>(count)? + path_bytes(path)?)
    }

    fn merge(&mut self, key: Key, changes: BTreeMap<u16, Member>) -> Result<u64, EngineError> {
        let mut cells = BTreeMap::new();
        let old = self.entries.get(&key);
        if let Some(old) = old {
            cells.extend(old.iter().map(|m| (m.pos, m.clone())));
        }
        for (pos, mut m) in changes {
            if let Some(old) = cells.get(&pos) {
                m.remap.clone_from(&old.remap);
                m.cell.fold(&old.cell);
                m.maximum = m.maximum.join(old.maximum);
            }
            cells.insert(pos, m);
        }
        let cost = MapCost::at(self.entries.len() + usize::from(old.is_none()));
        let map = if old.is_some() {
            cost.replace
        } else {
            cost.insert
        };
        let bytes = map + Self::tile_bytes(key.container.bytes(), key.path(), cells.len())?;
        self.charged = self.charged.saturating_add(map);
        self.entries
            .insert(Arc::new(key), cells.into_values().collect());
        Ok(bytes)
    }
}

impl Container {
    fn bytes(&self) -> u64 {
        match self {
            Self::Base(k) => {
                (k.cluster_min().len() + k.file_id().len() + size_of::<[usize; 8]>()) as u64
            }
            Self::Tail(_) => 0,
        }
    }
}

impl UpdateSegment {
    pub(crate) fn member_map_charge(&self) -> u64 {
        self.members.charged
    }

    pub(crate) fn clustered_chunks(rows: usize) -> usize {
        rows.div_ceil(usize::from(CHUNK))
    }

    /// Before lookup each action could copy a separate, already full chunk.
    pub(crate) fn member_cost(&self, rows: usize, edits: usize, path_bytes: u64) -> u64 {
        let cells = rows.saturating_mul(edits);
        let unit = MapCost::at(self.members.entries.len().saturating_add(cells)).peak
            + size_of::<Member>() as u64 * u64::from(CHUNK)
            + size_of::<Key>() as u64
            + 8192;
        (cells as u64)
            .saturating_mul(unit)
            .saturating_add((rows as u64).saturating_mul(path_bytes))
            .saturating_add(1024)
    }

    /// Group the matched ordinals before probing. Each touched chunk supplies
    /// both the predecessor maxima and the size of its replacement slices.
    pub(crate) fn member_plan(
        &self,
        id: FieldId,
        edits: &[(CanonicalPath, bool)],
        positions: impl Iterator<Item = (Container, u64)>,
        prior: &mut BTreeMap<(Container, u64), BTreeMap<CanonicalPath, Shape>>,
    ) -> Result<MemberPlan, EngineError> {
        let mut chunks = BTreeMap::<(Container, u64, u16), u64>::new();
        for (c, row) in positions {
            let pos = (row % WINDOW) as u16;
            *chunks.entry((c, row / WINDOW, pos / CHUNK)).or_default() |= 1u64 << (pos % CHUNK);
        }
        if chunks.is_empty() {
            return Ok(MemberPlan::default());
        }
        let mut bytes = 128 + allocation::<[u64; 7]>(1)?;
        let count = chunks.len().saturating_mul(edits.len());
        let mut added = count;
        let mut previous = None;
        for ((c, block, chunk), mask) in chunks {
            let window = (c.clone(), block);
            if previous.as_ref() != Some(&window) {
                bytes += 3 * 128;
                previous = Some(window.clone());
            }
            let roots = self
                .columns
                .get(&id)
                .and_then(|windows| windows.get(&window));
            let lo = Key {
                container: c.clone(),
                field: id,
                block,
                chunk,
                path: None,
            };
            let hi = Key {
                chunk: chunk + 1,
                ..lo.clone()
            };
            let mut sizes = BTreeMap::new();
            for (key, tile) in self.members.range(lo, hi) {
                sizes.insert(key.path(), tile.len());
                for m in tile {
                    if mask & (1u64 << (m.pos % CHUNK)) != 0
                        && m.cell.stamp > roots.and_then(|t| t.stamp(m.pos)).unwrap_or_default()
                    {
                        prior
                            .entry((c.clone(), block * WINDOW + u64::from(m.pos)))
                            .or_default()
                            .insert(key.path().clone(), m.maximum);
                    }
                }
            }
            for (path, _) in edits {
                let existing = sizes.get(path).copied().unwrap_or(0);
                added -= usize::from(existing != 0);
                let size = (existing + mask.count_ones() as usize).min(CHUNK as usize);
                bytes = bytes.saturating_add(Members::tile_bytes(c.bytes(), path, size)?);
            }
        }
        Ok(MemberPlan {
            slices: bytes,
            tiles: count,
            cardinality: self.members.entries.len().saturating_add(added),
        })
    }

    pub(crate) fn affects(&self, c: &Container, id: u64, path: Option<&CanonicalPath>) -> bool {
        if self.columns.get(&id).is_some_and(|windows| {
            windows
                .range((c.clone(), 0)..=(c.clone(), u64::MAX))
                .next()
                .is_some()
        }) {
            return true;
        }
        self.members
            .tiles(c, Some(id), 0..u64::MAX)
            .any(|(k, _)| path.is_none_or(|p| p.overlaps(k.path())))
    }

    /// Classify one pinned Tail span once. A root-only update can
    /// extract from replacement values directly. Mixed levels require
    /// the ordered document reducer.
    pub(crate) fn leaf_plan(
        &self,
        c: &Container,
        id: FieldId,
        path: Option<&CanonicalPath>,
    ) -> LeafPlan {
        let roots = self.columns.get(&id).is_some_and(|windows| {
            windows
                .range((c.clone(), 0)..=(c.clone(), u64::MAX))
                .next()
                .is_some()
        });
        let mut plan = if roots {
            LeafPlan::Replacements
        } else {
            LeafPlan::Clean
        };
        for (k, _) in self.members.tiles(c, Some(id), 0..u64::MAX) {
            let Some(p) = path else {
                return LeafPlan::Document;
            };
            if roots || (p != k.path() && p.overlaps(k.path())) {
                return LeafPlan::Document;
            }
            if p == k.path() {
                plan = LeafPlan::Member;
            }
        }
        plan
    }

    /// A virtual leaf can consume a same-path edit directly. A replacement
    /// at any other overlapping level needs the ordered document reducer.
    pub(crate) fn needs_root(
        &self,
        c: &Container,
        id: u64,
        path: &CanonicalPath,
        blocks: &std::ops::Range<u64>,
    ) -> bool {
        self.columns.get(&id).is_some_and(|windows| {
            windows
                .range((c.clone(), blocks.start)..(c.clone(), blocks.end))
                .next()
                .is_some()
        }) || self
            .members
            .tiles(c, Some(id), blocks.clone())
            .any(|(k, _)| k.path() != path && k.path().overlaps(path))
    }

    /// Read only the selected cells in the exact path's COW tiles. Gather
    /// the Set leaves once. Unset writes SQL null even for a non-null Base.
    pub(crate) fn overlay_member(
        &self,
        id: u64,
        c: &Container,
        path: &CanonicalPath,
        base: ArrayRef,
        rows: impl Iterator<Item = u64>,
        extract: &Extract<'_>,
    ) -> Result<ArrayRef, EngineError> {
        let mut hits = Vec::new();
        let mut sources = Vec::new();
        let mut indices = Vec::new();
        let mut key = Key::new(id, (c.clone(), 0), path.clone(), 0);
        // Keep one entry per requested chunk (including misses). Ordered
        // selection only appends. Switch to indexed grouping on the first
        // inversion, keeping the original destination order for scatter.
        let mut ordered = Vec::new();
        let mut grouped = None;
        let mut fetch = |row: u64| {
            key.block = row / WINDOW;
            key.chunk = (row % WINDOW) as u16 / CHUNK;
            #[cfg(test)]
            LOOKUPS.set(LOOKUPS.get() + 1);
            self.members.entries.get(&key).map(AsRef::as_ref)
        };
        for (dst, row) in rows.enumerate() {
            let chunk = row / u64::from(CHUNK);
            if grouped.is_none() && ordered.last().is_some_and(|&(n, _)| chunk < n) {
                grouped = Some(
                    std::mem::take(&mut ordered)
                        .into_iter()
                        .collect::<BTreeMap<_, _>>(),
                );
            }
            let tile = if let Some(map) = &mut grouped {
                *map.entry(chunk).or_insert_with(|| fetch(row))
            } else if let Some(&(_, v)) = ordered.last().filter(|(n, _)| *n == chunk) {
                v
            } else {
                let v = fetch(row);
                ordered.push((chunk, v));
                v
            };
            let Some(tile) = tile else { continue };
            let pos = (row % WINDOW) as u16;
            let Ok(i) = tile.binary_search_by_key(&pos, |m| m.pos) else {
                continue;
            };
            if let Some((values, index)) = &tile[i].cell.value {
                hits.push((dst, 1, indices.len()));
                indices.push((sources.len(), *index as usize));
                sources.push(values.as_ref());
            } else {
                hits.push((dst, 0, 0));
            }
        }
        if hits.is_empty() {
            return Ok(base);
        }
        let mut inputs = vec![arrow_array::new_null_array(base.data_type(), 1)];
        if !indices.is_empty() {
            let values = interleave(&sources, &indices).map_err(corrupt)?;
            inputs.push(extract(&values)?);
        }
        scatter(base, inputs, hits)
    }

    pub(crate) fn has_members(&self, c: &Container, id: u64) -> bool {
        self.members
            .tiles(c, Some(id), 0..u64::MAX)
            .next()
            .is_some()
    }

    pub(crate) fn member_rows<'a>(
        &'a self,
        c: &'a Container,
        id: u64,
    ) -> impl Iterator<Item = (u64, &'a CanonicalPath, &'a Cell<Value>, Shape)> + 'a {
        self.members
            .tiles(c, Some(id), 0..u64::MAX)
            .flat_map(move |(key, tile)| {
                let roots = self
                    .columns
                    .get(&id)
                    .and_then(|windows| windows.get(&(c.clone(), key.block)));
                tile.iter().filter_map(move |m| {
                    let reset = roots.and_then(|t| t.stamp(m.pos)).unwrap_or_default();
                    if m.cell.stamp <= reset {
                        return None;
                    }
                    Some((
                        key.block * WINDOW + u64::from(m.pos),
                        key.path(),
                        &m.cell,
                        m.maximum,
                    ))
                })
            })
    }

    pub(crate) fn root(
        &self,
        id: u64,
        c: &Container,
        row: u64,
    ) -> Option<(&ArrayRef, usize, Stamp)> {
        let (window, pos) = c.clone().locate(row);
        let t = self.columns.get(&id)?.get(&window)?;
        let i = t.ordinals.binary_search(&pos).ok()?;
        Some((&t.values, i, t.stamp(pos).unwrap_or_default()))
    }

    pub(super) fn member_overlay(
        &self,
        id: u64,
        c: &Container,
        base: ArrayRef,
        ordinals: &[u64],
    ) -> Result<ArrayRef, EngineError> {
        let mut rows: BTreeMap<usize, (Stamp, Edits)> = BTreeMap::new();
        // Each tile is visited once, including when a Tail group is in PK order.
        let mut requested = BTreeMap::<u64, Vec<usize>>::new();
        for (i, &row) in ordinals.iter().enumerate() {
            requested.entry(row).or_default().push(i);
        }
        for (row, path, cell, _) in self.member_rows(c, id) {
            let Some(indices) = requested.get(&row) else {
                continue;
            };
            for &i in indices {
                rows.entry(i)
                    .or_insert_with(|| {
                        (
                            self.root(id, c, row).map_or(Stamp::default(), |r| r.2),
                            Edits::new(),
                        )
                    })
                    .1
                    .insert(path.clone(), cell.clone());
            }
        }
        members::apply(base, &rows)
    }

    pub(super) fn path_patch(
        &mut self,
        csn: u64,
        effect: &PathEffect,
        batch: Option<&RecordBatch>,
        mutations: &[Mutation],
        changes: Changes,
    ) -> Result<u64, EngineError> {
        let Some(bound) = effect.bound else {
            return Ok(0);
        };
        let certificate = Arc::new(bound);
        let mut retained = 128
            + allocation::<[u64; 7]>(1)?
            + batch.map_or(0, |b| {
                crate::resources::arrow_memory::retained_bytes(b.columns()) as u64
            });
        let mut occurrences = BTreeMap::<&[u8], Vec<usize>>::new();
        for (i, m) in mutations.iter().enumerate() {
            occurrences.entry(&m.primary_key).or_default().push(i);
        }
        for (window, changes) in changes {
            let mut columns = batch.into_iter().flat_map(RecordBatch::columns);
            for (path, set) in &effect.edits {
                let values = if *set {
                    Some(columns.next().ok_or_else(|| corrupt("missing path Set"))?)
                } else {
                    None
                };
                let mut chunks = BTreeMap::<u16, BTreeMap<u16, Member>>::new();
                for (&pos, &i) in &changes {
                    let mut maximum = Shape::default();
                    if let Some(array) = values {
                        for &row in &occurrences[mutations[i].primary_key.as_slice()] {
                            let (s, _) = members::stored_shape(array, row)?;
                            maximum = maximum.join(s.at(path)?);
                        }
                    }
                    let stamp = Stamp(csn, i as u32);
                    let cell = Cell::new(stamp, values.map(|a| (a.clone(), i as u32)));
                    chunks.entry(pos / CHUNK).or_default().insert(
                        pos,
                        Member {
                            pos,
                            cell,
                            maximum,
                            remap: None,
                            certificate: certificate.clone(),
                        },
                    );
                }
                for (chunk, rows) in chunks {
                    let key = Key::new(effect.field, window.clone(), path.clone(), chunk);
                    retained += self.members.merge(key, rows)?;
                }
            }
            self.observe(
                effect.field,
                window.0,
                crate::storage::analytics::ceiling::document(bound[6]),
            );
            retained += 3 * 128;
        }
        Ok(retained)
    }
}

impl Tile {
    fn stamp(&self, pos: u16) -> Option<Stamp> {
        Some(self.stamps.as_ref()?[self.ordinals.binary_search(&pos).ok()?])
    }
}

pub(in crate::index::snapshot) struct MemberRemap {
    pub bytes: u128,
    pub owners: u64,
    pub map: MapCost,
    pub pricing: super::super::remap::RemapPricing,
}

fn recopy(inputs: usize) -> u64 {
    inputs.saturating_sub(1).min(CHUNK as usize - 1) as u64 * size_of::<Member>() as u64
}

impl UpdateSegment {
    /// Before relocation, any two cells can land in different output chunks.
    /// After installation only the final slices survive. Arrow owners may span
    /// multiple source files and are retained once per generation.
    pub(in crate::index::snapshot) fn member_remap_bytes(
        &self,
        inputs: &[crate::storage::analytics::FileState],
        outputs: Option<&[crate::storage::analytics::FileState]>,
        allowance: u64,
    ) -> Result<MemberRemap, EngineError> {
        let destination = outputs
            .into_iter()
            .flatten()
            .map(|f| Container::Base(FileKey::from_file(f.data())).bytes())
            .max()
            .unwrap_or(0);
        let mut owners = std::collections::HashSet::new();
        let mut arrays = Vec::new();
        let mut cells = 0usize;
        let mut paths = 0u64;
        let mut removals = 0u64;
        let mut bytes = 0u128;
        for file in inputs {
            let source = Container::Base(FileKey::from_file(file.data()));
            for (key, tile) in self.members.tiles(&source, None, 0..u64::MAX) {
                for m in tile {
                    if let Some((a, _)) = &m.cell.value
                        && owners.insert(Arc::as_ptr(a).cast::<()>())
                    {
                        arrays.push(a);
                    }
                }
                cells = cells.checked_add(tile.len()).ok_or_else(path_exhausted)?;
                let (copies, count, width) = if outputs.is_some() {
                    // Two COW paths to remove the old binding, one per new key.
                    removals += 1;
                    (tile.len() as u64, 1, destination)
                } else {
                    (1, tile.len(), source.bytes())
                };
                paths += copies;
                bytes += copies as u128 * Members::tile_bytes(width, key.path(), count)? as u128;
            }
        }
        // Each suffix cell pays at least one full destination chunk.
        // It can add one key anywhere in the map and one relocated key.
        let chunk = allocation::<Member>(CHUNK as usize)?;
        let smax = usize::try_from(allowance / chunk).map_err(|_| path_exhausted())?;
        let n = self.members.entries.len();
        let len = if outputs.is_some() {
            n.checked_add(cells)
                .and_then(|v| v.checked_add(2 * smax))
                .ok_or_else(path_exhausted)?
        } else {
            n
        };
        let map = MapCost::at(len);
        let copy = recopy(inputs.len());
        let unit = if outputs.is_some() {
            map.peak + copy + super::super::remap::POSITION
        } else {
            map.insert
        };
        let owners = crate::resources::arrow_memory::retained_bytes(arrays) as u64;
        bytes +=
            owners as u128 + removals as u128 * map.remove as u128 + paths as u128 * unit as u128;
        let member_unit = allocation::<Key>(1)?
            + destination
            + chunk
            + map.remove
            + map.peak
            + copy
            + super::super::remap::POSITION;
        Ok(MemberRemap {
            bytes,
            owners,
            map,
            pricing: super::super::remap::RemapPricing::Physical { member_unit },
        })
    }

    pub(super) fn remap_members(
        &mut self,
        source: &Container,
        resolve: impl Fn(u64) -> Result<(FileKey, u64), EngineError>,
        lease: &Arc<crate::resources::Lease>,
        budget: &mut super::super::remap::RemapBudget,
    ) -> Result<(), EngineError> {
        let mut next = BTreeMap::<Key, BTreeMap<u16, Member>>::new();
        let prior = self.members.clone();
        for (key, tile) in prior.tiles(source, None, 0..u64::MAX) {
            budget.charge(budget.map.remove)?;
            for item in tile.iter() {
                let (file, row) = resolve(key.block * WINDOW + u64::from(item.pos))?;
                let (window, pos) = Container::Base(file).locate(row);
                budget
                    .charge(Members::tile_bytes(window.0.bytes(), key.path(), 1)? + NODE_BYTES)?;
                self.observe(
                    key.field,
                    window.0.clone(),
                    crate::storage::analytics::ceiling::document(item.certificate[6]),
                );
                let row = Member {
                    pos,
                    remap: Some(lease.clone()),
                    ..item.clone()
                };
                next.entry(Key::new(key.field, window, key.path().clone(), pos / CHUNK))
                    .or_default()
                    .insert(pos, row);
            }
            self.members.entries.remove(key);
        }
        for (key, rows) in next {
            // A prior cell is recopied once per later input that fills
            // a new position in its chunk, at most CHUNK - 1 times.
            let prior = self.members.entries.get(&key).map_or(0, |tile| tile.len());
            budget.charge(budget.map.insert + (prior * size_of::<Member>()) as u64)?;
            self.members.merge(key, rows)?;
        }
        Ok(())
    }
}

#[test]
fn m9_path_lease_lifetime() {
    let mut segment = UpdateSegment::default();
    let key = Key::new(
        5,
        (Container::Tail(7), 0),
        CanonicalPath::new(vec!["a".into()], 64).unwrap(),
        0,
    );
    let proof = Arc::new([1; 7]);
    let row = Member {
        pos: 3,
        remap: None,
        cell: Cell::new(Stamp(9, 0), None),
        maximum: Shape::default(),
        certificate: proof.clone(),
    };
    let estimate = |segment: &UpdateSegment| {
        segment
            .member_plan(
                5,
                &[(key.path().clone(), false)],
                std::iter::once((Container::Tail(7), 3)),
                &mut BTreeMap::new(),
            )
            .unwrap()
    };
    let predicted = estimate(&segment).bytes(0);
    let charged = segment
        .members
        .merge(key.clone(), BTreeMap::from([(3, row)]))
        .unwrap();
    assert!(charged >= MapCost::at(1).insert + allocation::<Member>(1).unwrap());
    assert_eq!(
        predicted,
        charged + NODE_BYTES + 128 + allocation::<[u64; 7]>(1).unwrap() + 3 * 128
    );
    let pin = segment.members.clone();
    let next = Member {
        pos: 3,
        remap: None,
        cell: Cell::new(Stamp(10, 0), None),
        maximum: Shape::default(),
        certificate: Arc::new([2; 7]),
    };
    let predicted = estimate(&segment).bytes(0);
    let charged = segment
        .members
        .merge(key, BTreeMap::from([(3, next)]))
        .unwrap();
    assert!(predicted >= charged);
    assert_eq!(Arc::strong_count(&proof), 2);
    drop(pin);
    assert_eq!(Arc::strong_count(&proof), 1);
}

#[test]
fn m9_member_lookup_bounded_visits() {
    let mut segment = UpdateSegment::default();
    let a = CanonicalPath::new(vec!["a".into()], 64).unwrap();
    let b = CanonicalPath::new(vec!["b".into()], 64).unwrap();
    let file = |i| Container::Base(FileKey::new(vec![1], format!("file-{i}")).unwrap());
    let proof = Arc::new([1; 7]);
    for i in 0..100 {
        for block in 0..6 {
            let key = Key::new(5, (file(i), block), a.clone(), 0);
            let cell = Member {
                pos: 0,
                cell: Cell::new(Stamp(1, 0), None),
                maximum: Shape::default(),
                certificate: proof.clone(),
                remap: None,
            };
            segment
                .members
                .merge(key, BTreeMap::from([(0, cell)]))
                .unwrap();
        }
    }
    assert_eq!(segment.members.entries.len(), 600);
    assert_eq!(segment.members.containers().count(), 100);
    let fresh = file(101);
    VISITS.set(0);
    assert!(!segment.touches(&fresh, 4));
    assert!(!segment.affects(&fresh, 5, Some(&b)));
    assert!(!segment.needs_root(&fresh, 5, &a, &(0..2)));
    assert!(segment.member_rows(&fresh, 5).next().is_none());
    assert!(segment.members.ordinals(&fresh).next().is_none());
    assert_eq!(VISITS.get(), 0);
    let c = file(50);
    assert!(!segment.affects(&c, 5, Some(&b)));
    assert_eq!(VISITS.replace(0), 6);
    assert!(!segment.needs_root(&c, 5, &a, &(2..4)));
    assert_eq!(VISITS.replace(0), 2);
    assert!(!segment.needs_root(&c, 5, &a, &(7..10)));
    assert_eq!(VISITS.get(), 0);
    let mut prior = BTreeMap::new();
    let cost = segment
        .member_plan(
            5,
            &[(a.clone(), true)],
            (0..100).map(|row| (c.clone(), row)),
            &mut prior,
        )
        .unwrap();
    assert_eq!(prior.len(), 1);
    assert!((1..=3).contains(&VISITS.get()));
    assert!(cost.bytes(0) >= 2 * MapCost::at(601).peak + allocation::<Member>(100).unwrap());
    assert_eq!(
        cost.bytes(4519) - cost.bytes(0),
        2 * (MapCost::at(5120).peak - MapCost::at(601).peak) + 126 * size_of::<Member>() as u64
    );
}

#[cfg(test)]
#[path = "member_tests.rs"]
mod tests;

// Merge a distinct position per source into one destination chunk. The
// triangular recopy term must be charged even with no ordinary columns.
#[test]
fn physical_completion_member_merge_fan_in() {
    use super::super::remap::RemapBudget;
    use crate::resources::{Lease, Ledger};
    let chunk = allocation::<Member>(64).unwrap();
    for (k, n) in [(1, 0), (2, 1), (64, 63), (65, 63)] {
        assert_eq!(recopy(k), n * size_of::<Member>() as u64);
    }
    let p = CanonicalPath::new(vec!["xyz".into()], 64).unwrap();
    assert_eq!((p.encoded().len(), path_bytes(&p).unwrap()), (9, 32));
    let plan = UpdateSegment::default()
        .member_remap_bytes(&[], Some(&[]), 5 * chunk)
        .unwrap();
    assert_eq!(plan.map.peak, MapCost::at(10).peak);
    let d = crate::domain::record::RemapDemand::paths(1, 0, 0, [&p].into_iter()).unwrap();
    assert_eq!(
        plan.pricing.quote(d).unwrap(),
        4096 + 2 * 24 + Members::tile_bytes(0, &p, 64).unwrap() + plan.map.peak + plan.map.remove
    );
    let path = CanonicalPath::new(vec!["a".into()], 64).unwrap();
    let output = FileKey::new(vec![1], "output".into()).unwrap();
    let dest = Container::Base(output.clone());
    let lease = Arc::new(Lease::from_reserved(Arc::new(Ledger::default()), vec![]));
    for n in [1u64, 2, 64] {
        let mut segment = UpdateSegment::default();
        let source = |i: u64| Container::Base(FileKey::new(vec![1], format!("input-{i}")).unwrap());
        for i in 0..n {
            let key = Key::new(5, (source(i), 0), path.clone(), 0);
            let row = Member {
                pos: 0,
                cell: Cell::new(Stamp(i + 1, 0), None),
                maximum: Shape::default(),
                certificate: Arc::new([1; 7]),
                remap: None,
            };
            segment
                .members
                .merge(key, BTreeMap::from([(0, row)]))
                .unwrap();
        }
        let map = MapCost::at(2 * n as usize);
        let unit = map.remove + map.peak + Members::tile_bytes(dest.bytes(), &path, 1).unwrap();
        let expected = n * unit + n * (n - 1) / 2 * size_of::<Member>() as u64;
        assert!(expected <= n * (unit + recopy(n as usize)));
        let mut budget = RemapBudget::new(expected, map);
        for i in 0..n {
            if i + 1 == n {
                let mut short = RemapBudget::new(expected - budget.charged - 1, map);
                let mut private = segment.clone();
                assert!(matches!(
                    private.remap_members(
                        &source(i),
                        |_| Ok((output.clone(), i)),
                        &lease,
                        &mut short
                    ),
                    Err(EngineError::ResourceExhausted { .. })
                ));
                assert_eq!(private.members.ordinals(&dest).count(), i as usize);
            }
            segment
                .remap_members(&source(i), |_| Ok((output.clone(), i)), &lease, &mut budget)
                .unwrap();
        }
        assert_eq!(budget.charged, expected, "fan-in {n}");
        assert_eq!(segment.members.ordinals(&dest).count(), n as usize);
    }
}
