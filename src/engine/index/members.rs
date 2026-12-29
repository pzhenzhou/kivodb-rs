//! Persistent member tiles. The logical window is 8192 rows. Splitting its
//! cell slice at 64 offsets bounds copy-on-write before the destination is known.
use std::alloc::Layout;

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
thread_local! { static VISITS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)}; }

#[derive(Clone)]
struct Member {
    pos: u16,
    cell: Cell<Value>,
    maximum: Shape,
    certificate: Arc<[u64; 7]>,
    remap: Option<Arc<crate::resources::Lease>>,
}

#[derive(Clone, Default)]
pub(super) struct Members(OrdMap<Arc<Key>, Arc<[Member]>>);

fn exhausted() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "path tile reservation",
    }
}

fn allocation<T>(n: usize) -> Result<u64, EngineError> {
    let data = Layout::array::<T>(n).map_err(|_| exhausted())?;
    Ok(Layout::new::<[usize; 2]>()
        .extend(data)
        .map_err(|_| exhausted())?
        .0
        .pad_to_align()
        .size() as u64)
}
fn map_bytes(n: usize) -> u64 {
    let h = 1 + u64::from(usize::BITS - n.leading_zeros());
    (2 * h + 3) * 768
}

const _: () = assert!(size_of::<Arc<Key>>() <= 16 && size_of::<Arc<[Member]>>() <= 16);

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
        let height = map_bytes(self.cardinality.saturating_add(earlier));
        let copies = earlier.min(self.tiles.saturating_mul(CHUNK as usize - 1));
        self.slices
            .saturating_add(height.saturating_mul(self.tiles as u64))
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
        self.0.range(lo..hi).map(|(k, v)| {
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
        std::iter::successors(self.0.get_min().map(|(k, _)| &k.container), |c| {
            let end = Key {
                container: (*c).clone(),
                field: u64::MAX,
                block: u64::MAX,
                chunk: 0,
                path: None,
            };
            self.0.get_next(&end).map(|(k, _)| &k.container)
        })
    }

    fn tile_bytes(container: u64, path: &CanonicalPath, count: usize) -> Result<u64, EngineError> {
        Ok(allocation::<Key>(1)?
            + container
            + allocation::<Member>(count)?
            + allocation::<u8>(path.encoded().len())?)
    }

    fn merge(&mut self, key: Key, changes: BTreeMap<u16, Member>) -> Result<u64, EngineError> {
        let mut cells = BTreeMap::new();
        if let Some(old) = self.0.get(&key) {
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
        let len = self.0.len() + usize::from(!self.0.contains_key(&key));
        let bytes =
            map_bytes(len) + Self::tile_bytes(key.container.bytes(), key.path(), cells.len())?;
        self.0.insert(Arc::new(key), cells.into_values().collect());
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
    /// Before lookup each action could copy a separate, already full chunk.
    pub(crate) fn member_cost(&self, rows: usize, edits: usize, path_bytes: u64) -> u64 {
        let cells = rows.saturating_mul(edits);
        let unit = map_bytes(self.members.0.len().saturating_add(cells))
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
            cardinality: self.members.0.len().saturating_add(added),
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
        for (dst, row) in rows.enumerate() {
            key.block = row / WINDOW;
            let pos = (row % WINDOW) as u16;
            key.chunk = pos / CHUNK;
            let Some(tile) = self.members.0.get(&key) else {
                continue;
            };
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

impl UpdateSegment {
    /// Before relocation, any two cells can land in different output chunks.
    /// After installation only the final slices survive. Arrow owners may span
    /// multiple source files and are retained once per generation.
    pub(in crate::index::snapshot) fn member_remap_bytes(
        &self,
        inputs: &[crate::storage::analytics::FileState],
        outputs: Option<&[crate::storage::analytics::FileState]>,
    ) -> u64 {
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
        let mut bytes = 0u64;
        for file in inputs {
            let source = Container::Base(FileKey::from_file(file.data()));
            let before = cells;
            for (key, tile) in self.members.tiles(&source, None, 0..u64::MAX) {
                for m in tile {
                    if let Some((a, _)) = &m.cell.value
                        && owners.insert(Arc::as_ptr(a).cast::<()>())
                    {
                        arrays.push(a);
                    }
                }
                cells = cells.saturating_add(tile.len());
                let (copies, count, width) = if outputs.is_some() {
                    // Two COW paths to remove the old binding, one per new key.
                    paths = paths.saturating_add(2);
                    (tile.len() as u64, 1, destination)
                } else {
                    (1, tile.len(), source.bytes())
                };
                paths = paths.saturating_add(copies);
                let data = Members::tile_bytes(width, key.path(), count).unwrap_or(u64::MAX);
                bytes = bytes.saturating_add(copies.saturating_mul(data));
            }
            if outputs.is_some() {
                // Each earlier cell can be recopied at most once by this input.
                let copied = before.min((cells - before).saturating_mul(CHUNK as usize - 1));
                bytes = bytes
                    .saturating_add((copied as u64).saturating_mul(size_of::<Member>() as u64));
            }
        }
        let len = if outputs.is_some() {
            self.members.0.len().saturating_add(cells)
        } else {
            self.members.0.len()
        };
        bytes
            .saturating_add(paths.saturating_mul(map_bytes(len)))
            .saturating_add(crate::resources::arrow_memory::retained_bytes(arrays) as u64)
    }

    pub(super) fn remap_members(
        &mut self,
        source: &Container,
        resolve: impl Fn(u64) -> Result<(FileKey, u64), EngineError>,
        lease: &Arc<crate::resources::Lease>,
    ) -> Result<u64, EngineError> {
        let mut next = BTreeMap::<Key, BTreeMap<u16, Member>>::new();
        let prior = self.members.clone();
        let mut bytes = 0;
        for (key, tile) in prior.tiles(source, None, 0..u64::MAX) {
            for item in tile.iter() {
                let (file, row) = resolve(key.block * WINDOW + u64::from(item.pos))?;
                let (window, pos) = Container::Base(file).locate(row);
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
            self.members.0.remove(key);
            bytes += map_bytes(prior.0.len()) * 2;
        }
        for (key, rows) in next {
            bytes += self.members.merge(key, rows)?;
        }
        Ok(bytes)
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
    assert!(charged >= map_bytes(1) + allocation::<Member>(1).unwrap());
    assert_eq!(
        predicted,
        charged + 128 + allocation::<[u64; 7]>(1).unwrap() + 3 * 128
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
    assert_eq!(segment.members.0.len(), 600);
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
    assert!(cost.bytes(0) >= 2 * map_bytes(601) + allocation::<Member>(100).unwrap());
    assert_eq!(
        cost.bytes(423) - cost.bytes(0),
        2 * (map_bytes(1024) - map_bytes(601)) + 126 * size_of::<Member>() as u64
    );
}
