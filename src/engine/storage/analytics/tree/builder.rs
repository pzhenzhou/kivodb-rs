//! Batched node construction, splits, merges, and resource charges.
use std::sync::Arc;

use super::node::{
    Branch, BuildError, Contents, Expectation, Link, LocalRef, Mismatch, Mutation, Node, PageSet,
    link_summary,
};
use super::resources::NodeReservation;
use super::view::load;
use crate::common::config::AnalyticsFormatLimits;
use crate::format::page::LeafEntry;
use crate::resources::WorkLimit;
use crate::storage::analytics::{
    FormatError, IpcBounds, PageRef, PageSchema, PageShape, ReferenceBound, page, page_schema,
};

pub(super) struct Builder<'a> {
    pub(super) unique_insert: Option<&'static str>,
    pub(super) mismatches: Vec<Mismatch>,
    pub(super) reservation: Option<&'a mut NodeReservation>,
    pub(super) binding: PageSchema,
    pub(super) next_id: u64,
    pub(super) limits: AnalyticsFormatLimits,
    pub(super) reference: ReferenceBound,
    pub(super) work_limit: Option<Arc<WorkLimit>>,
    pub(super) pages: &'a PageSet,
    pub(super) remaining: u64,
    pub(super) used: u64,
    pub(super) replaced: Vec<Arc<PageRef>>,
    pub(super) schemas: Vec<Option<arrow_schema::SchemaRef>>,
}
/// Apply key-ordered mutations to key-ordered entries in one pass. Equal keys
/// apply in input order, so the last mutation of a key decides its final state.
/// Returns `None` when no entry changes.
pub(super) fn merge_leaf(
    entries: Vec<LeafEntry>,
    mutations: &[Mutation],
    mismatches: &mut Vec<Mismatch>,
    unique_insert: Option<&'static str>,
) -> Result<Option<Vec<LeafEntry>>, BuildError> {
    let mut out = Vec::with_capacity(entries.len() + mutations.len());
    let mut changed = false;
    let mut existing = entries.into_iter().peekable();
    let mut start = 0;
    while start < mutations.len() {
        let key = &mutations[start].key;
        let mut last = start;
        while last + 1 < mutations.len() && mutations[last + 1].key == *key {
            last += 1;
        }
        while let Some(e) = existing.next_if(|e| e.key < *key) {
            out.push(e);
        }
        let original = existing
            .next_if(|entry| entry.key == *key)
            .map(|entry| entry.value);
        let mut value = original.as_ref();
        for mutation in &mutations[start..=last] {
            let matches = match &mutation.expected {
                Expectation::Unchecked => true,
                Expectation::Absent => value.is_none(),
                Expectation::Value(expected) => value == Some(expected),
            };
            if matches {
                value = mutation.value.as_ref();
            } else {
                if let Some(reason) = unique_insert {
                    return Err(FormatError::Corruption(reason).into());
                }
                mismatches.push(Mismatch { key: key.clone() });
            }
        }
        changed |= value != original.as_ref();
        if let Some(value) = value {
            out.push(LeafEntry {
                key: key.clone(),
                value: value.clone(),
            });
        }
        start = last + 1;
    }
    out.extend(existing);
    Ok(changed.then_some(out))
}
fn branch_key_bytes(e: &Branch) -> usize {
    e.lower.as_ref().map_or(0, Vec::len)
}
/// Longest object string of a child reference: actual for a remote child,
/// planned for a local child that has no pack identity yet.
fn branch_object_bytes(e: &Branch, reference: ReferenceBound) -> usize {
    match &e.link {
        Link::Remote(r) => r.pack().object().object_bytes(),
        Link::Local(_) => reference.object_bytes(),
    }
}
fn internal_shape(rows: usize, key_bytes: usize, object_bytes: usize) -> PageShape {
    PageShape {
        rows: rows as u64,
        file_keys: 0,
        key_bytes: key_bytes as u64,
        object_bytes: object_bytes as u64,
        selection_items: 0,
    }
}
impl Builder<'_> {
    pub(super) fn reserve(&mut self, bytes: u64) -> Result<(), BuildError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or(FormatError::ResourceExhausted("tree workspace"))?;
        self.used += bytes;
        Ok(())
    }

    fn replaced(&mut self, link: &Link) {
        if let Link::Remote(r) = link
            && !self.replaced.contains(r)
        {
            self.replaced.push(r.clone());
        }
    }

    /// Page schemas are fixed per level; sizing reuses them across boundaries.
    fn schema(&mut self, level: u8) -> Result<arrow_schema::SchemaRef, FormatError> {
        let level_index = usize::from(level);
        if self.schemas.len() <= level_index {
            self.schemas.resize(level_index + 1, None);
        }
        if let Some(schema) = &self.schemas[level_index] {
            return Ok(schema.clone());
        }
        let mut binding = self.binding.clone();
        binding.level = level;
        let schema = page_schema(&binding)?;
        self.schemas[level_index] = Some(schema.clone());
        Ok(schema)
    }

    /// Bounds from the shape alone. Entries were validated when they entered
    /// the tree, so sizing does not copy or revalidate them.
    fn bounds(&mut self, level: u8, c: &Contents) -> Result<IpcBounds, FormatError> {
        let shape = match c {
            Contents::Leaf(v) => {
                if v.is_empty() {
                    return Ok(IpcBounds {
                        encoded: 0,
                        decoded: 0,
                    });
                }
                let mut layout = page::LeafShape::default();
                for e in v {
                    layout.push(e);
                }
                layout.shape()
            }
            Contents::Internal(v) => internal_shape(
                v.len(),
                v.iter().map(branch_key_bytes).max().unwrap_or(0),
                v.iter()
                    .map(|e| branch_object_bytes(e, self.reference))
                    .max()
                    .unwrap_or(0),
            ),
        };
        IpcBounds::for_schema(self.schema(level)?.as_ref(), shape)
    }

    pub(super) fn make(&mut self, level: u8, contents: Contents) -> Result<Link, BuildError> {
        if let Some(limit) = &self.work_limit {
            limit
                .charge(1)
                .map_err(|_| FormatError::ResourceExhausted("compaction directory page work"))?;
        }
        let bounds = self.bounds(level, &contents)?;
        self.reserve(bounds.decoded)?;
        let summary = match &contents {
            Contents::Leaf(v) => page::leaf_summary(&self.binding, v)?,
            Contents::Internal(v) => page::combine(
                self.binding.directory,
                &v.iter()
                    .map(|e| link_summary(&e.link).clone())
                    .collect::<Vec<_>>(),
            )?,
        };
        let id = LocalRef(self.next_id);
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or(FormatError::ResourceExhausted("local page identity"))?;
        Ok(Link::Local(Arc::new(Node {
            _charge: self
                .reservation
                .as_mut()
                .map(|r| r.allocate(bounds.decoded))
                .transpose()?,
            id,
            level,
            contents,
            summary,
            bounds,
        })))
    }

    fn minimum(&self, link: &Link, level: u8) -> Result<Vec<u8>, BuildError> {
        if level >= 32 {
            return Err(FormatError::Corruption("minimum traversal depth").into());
        }
        match link {
            Link::Local(n) => match &n.contents {
                Contents::Leaf(v) => v
                    .first()
                    .map(|e| e.key.clone())
                    .ok_or_else(|| FormatError::Corruption("empty child").into()),
                Contents::Internal(v) => {
                    if let Some(k) = &v[0].lower {
                        Ok(k.clone())
                    } else {
                        self.minimum(&v[0].link, level - 1)
                    }
                }
            },
            Link::Remote(r) => {
                let page = self
                    .pages
                    .get(r)
                    .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?;
                if page.binding().level == 0 {
                    page.key(0)
                        .map(<[u8]>::to_vec)
                        .ok_or_else(|| FormatError::Corruption("empty child").into())
                } else if let Some(k) = page.lower(0) {
                    Ok(k.to_vec())
                } else {
                    self.minimum(&Link::Remote(page.child(0)?), level - 1)
                }
            }
        }
    }

    pub(super) fn branches(
        &self,
        links: Vec<Link>,
        first: Option<Vec<u8>>,
    ) -> Result<Vec<Branch>, BuildError> {
        links
            .into_iter()
            .enumerate()
            .map(|(i, link)| {
                let lower = if i == 0 {
                    first.clone()
                } else {
                    let level = match &link {
                        Link::Local(n) => n.level,
                        Link::Remote(_) => {
                            return Err(FormatError::Corruption("split remote child").into());
                        }
                    };
                    Some(self.minimum(&link, level)?)
                };
                Ok(Branch { lower, link })
            })
            .collect()
    }

    /// Split by bytes. Prefix shapes grow monotonically, so one pass over the
    /// entries evaluates every boundary and the first prefix that does not fit
    /// ends the search (compare PostgreSQL `_bt_findsplitloc`).
    pub(super) fn split(
        &mut self,
        level: u8,
        contents: Contents,
        right_edge: bool,
    ) -> Result<Vec<Link>, BuildError> {
        let count = match &contents {
            Contents::Leaf(v) => v.len(),
            Contents::Internal(v) => v.len(),
        };
        if count == 0 {
            return Ok(vec![]);
        }
        let caps = self.limits.directory_page;
        let fits = |b: IpcBounds| b.fits(caps.encoded, caps.decoded);
        if fits(self.bounds(level, &contents)?) && (level == 0 || count <= 128) {
            return Ok(vec![self.make(level, contents)?]);
        }
        let min = if level == 0 { 1 } else { 2 };
        if count < 2 * min {
            return Err(FormatError::ResourceExhausted("unsplittable page").into());
        }
        let target = self
            .limits
            .fill_target_bytes(right_edge)
            .map_err(|_| FormatError::ResourceExhausted("fill target"))?;
        let schema = self.schema(level)?;
        let mut best: Option<(usize, u64)> = None;
        let mut consider = |rows: usize, shape: PageShape| -> Result<bool, FormatError> {
            let left = IpcBounds::for_schema(schema.as_ref(), shape)?;
            if !fits(left) {
                return Ok(false);
            }
            let score = left.encoded.abs_diff(target);
            if best.is_none_or(|(_, s)| score < s) {
                best = Some((rows, score));
            }
            Ok(true)
        };
        match &contents {
            Contents::Leaf(v) => {
                let mut layout = page::LeafShape::default();
                for (i, e) in v[..count - min].iter().enumerate() {
                    layout.push(e);
                    if i + 1 >= min && !consider(i + 1, layout.shape())? {
                        break;
                    }
                }
            }
            Contents::Internal(v) => {
                let reference = self.reference;
                let (mut keys, mut objects) = (0, 0);
                for (i, e) in v[..count - min].iter().enumerate() {
                    keys = keys.max(branch_key_bytes(e));
                    objects = objects.max(branch_object_bytes(e, reference));
                    if i + 1 > 128 {
                        break;
                    }
                    if i + 1 >= min && !consider(i + 1, internal_shape(i + 1, keys, objects))? {
                        break;
                    }
                }
            }
        }
        let boundary = best
            .ok_or(FormatError::ResourceExhausted("split boundary"))?
            .0;
        let (left, right) = match contents {
            Contents::Leaf(mut v) => {
                let right = v.split_off(boundary);
                (Contents::Leaf(v), Contents::Leaf(right))
            }
            Contents::Internal(mut v) => {
                let right = v.split_off(boundary);
                (Contents::Internal(v), Contents::Internal(right))
            }
        };
        let mut output = vec![self.make(level, left)?];
        output.extend(self.split(level, right, right_edge)?);
        Ok(output)
    }

    fn deficient(&self, branch: &Branch) -> Result<bool, FormatError> {
        let Link::Local(n) = &branch.link else {
            return Ok(false);
        };
        let half = self
            .limits
            .fill_target_bytes(false)
            .map_err(|_| FormatError::ResourceExhausted("fill target"))?
            / 2;
        Ok(match &n.contents {
            Contents::Internal(c) => c.len() < 2 || n.bounds.encoded < half,
            Contents::Leaf(_) => n.bounds.encoded < half,
        })
    }

    /// Merge the deficient child at `at` with a sibling, then split by bytes.
    fn merge(
        &mut self,
        v: &mut Vec<Branch>,
        at: usize,
        level: u8,
        upper: Option<Vec<u8>>,
    ) -> Result<(), BuildError> {
        let left = at.saturating_sub(1);
        let right = left + 1;
        let right_hi = v.get(right + 1).and_then(|b| b.lower.clone()).or(upper);
        let mut parts = Vec::new();
        for j in [left, right] {
            let hi = if j == left {
                v[right].lower.clone()
            } else {
                right_hi.clone()
            };
            // One private copy per merged node; see `update`.
            self.reserve(match &v[j].link {
                Link::Local(n) => n.bounds.decoded,
                Link::Remote(p) => p.decoded_bytes(),
            })?;
            parts.push(load(
                &v[j].link,
                level - 1,
                &self.binding,
                self.pages,
                v[j].lower.as_deref(),
                hi.as_deref(),
            )?);
            self.replaced(&v[j].link.clone());
        }
        let right_contents = parts.pop().ok_or(FormatError::Corruption("merge right"))?;
        let mut combined = parts.pop().ok_or(FormatError::Corruption("merge left"))?;
        match (&mut combined, right_contents) {
            (Contents::Leaf(a), Contents::Leaf(b)) => a.extend(b),
            (Contents::Internal(a), Contents::Internal(b)) => a.extend(b),
            _ => return Err(FormatError::Corruption("merge levels").into()),
        };
        let split = self.split(level - 1, combined, false)?;
        let branches = self.branches(split, v[left].lower.clone())?;
        v.splice(left..=right, branches);
        Ok(())
    }

    /// Apply one key-ordered batch to the subtree at `link`. Each touched node
    /// is copied and rebuilt once per batch, not once per mutation.
    pub(super) fn update(
        &mut self,
        link: &Link,
        level: u8,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        mutations: &[Mutation],
        right_path: bool,
    ) -> Result<Vec<Link>, BuildError> {
        // One private copy of this node serves the whole batch. The decoded
        // bound already covers the IPC body, Arrow buffers, temporary cells and
        // owned values, so it also covers this copy and its merge scratch.
        // `make` charges each output node separately.
        self.reserve(match link {
            Link::Local(n) => n.bounds.decoded,
            Link::Remote(r) => r.decoded_bytes(),
        })?;
        let contents = load(
            link,
            level,
            &self.binding,
            self.pages,
            lower.as_deref(),
            upper.as_deref(),
        )?;
        let output = match contents {
            Contents::Leaf(v) => {
                // Right-edge fill applies when the batch ends past the old maximum.
                let append = right_path
                    && mutations.last().is_some_and(|m| {
                        m.value.is_some() && v.last().is_none_or(|e| m.key > e.key)
                    });
                let Some(merged) =
                    merge_leaf(v, mutations, &mut self.mismatches, self.unique_insert)?
                else {
                    return Ok(vec![link.clone()]);
                };
                self.split(0, Contents::Leaf(merged), append)?
            }
            Contents::Internal(v) => {
                let mut next_v = Vec::with_capacity(v.len());
                let mut deletes = Vec::new();
                let mut changed = false;
                let mut start = 0;
                for (i, branch) in v.iter().enumerate() {
                    let next_lower = v.get(i + 1).and_then(|b| b.lower.clone());
                    let end = match &next_lower {
                        Some(hi) => start + mutations[start..].partition_point(|m| m.key < *hi),
                        None => mutations.len(),
                    };
                    if start == end {
                        next_v.push(branch.clone());
                        continue;
                    }
                    let batch = &mutations[start..end];
                    start = end;
                    let next = self.update(
                        &branch.link,
                        level - 1,
                        branch.lower.clone(),
                        next_lower.or(upper.clone()),
                        batch,
                        right_path && i + 1 == v.len(),
                    )?;
                    if next.len() == 1 && same_link(&branch.link, &next[0]) {
                        next_v.push(branch.clone());
                        continue;
                    }
                    changed = true;
                    if batch.iter().any(|m| m.value.is_none())
                        && let Some(Link::Local(n)) = next.first()
                    {
                        deletes.push(n.id);
                    }
                    next_v.extend(self.branches(next, branch.lower.clone())?);
                }
                if !changed {
                    return Ok(vec![link.clone()]);
                }
                if !next_v.is_empty() {
                    next_v[0].lower = lower.clone();
                }
                // A deficient child changed by deletes merges with a sibling.
                for id in deletes {
                    if next_v.len() < 2 {
                        break;
                    }
                    let Some(at) = next_v
                        .iter()
                        .position(|b| matches!(&b.link, Link::Local(n) if n.id == id))
                    else {
                        continue;
                    };
                    if self.deficient(&next_v[at])? {
                        self.merge(&mut next_v, at, level, upper.clone())?;
                    }
                }
                self.split(level, Contents::Internal(next_v), false)?
            }
        };
        self.replaced(link);
        Ok(output)
    }
}
fn same_link(a: &Link, b: &Link) -> bool {
    match (a, b) {
        (Link::Remote(a), Link::Remote(b)) => a == b,
        (Link::Local(a), Link::Local(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}
