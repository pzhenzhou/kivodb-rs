//! Synchronous path-copying B+tree. See docs/index-tree-contract.md for the
//! bbolt algorithm reference and Kivo's ownership and byte-split adaptations.
//! This module performs no I/O and has no publication or reclamation authority.
use std::collections::BTreeSet;
use std::sync::Arc;

use super::page::{self, ChildEntry, Entries, LeafEntry, LeafValue, Page};
use super::*;
use crate::common::config::AnalyticsFormatLimits;

mod resources;
pub mod scheduler;
pub use resources::NodeReservation;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalRef(pub u64);
#[derive(Clone, Debug)]
pub enum Link {
    Remote(Arc<PageRef>),
    Local(Arc<Node>),
}
#[derive(Clone, Debug)]
pub struct Branch {
    pub lower: Option<Vec<u8>>,
    pub link: Link,
}
#[derive(Clone, Debug)]
pub enum Contents {
    Leaf(Vec<LeafEntry>),
    Internal(Vec<Branch>),
}
#[derive(Debug)]
pub struct Node {
    _charge: Option<Arc<resources::NodeCharge>>,
    id: LocalRef,
    level: u8,
    contents: Contents,
    summary: SubtreeSummary,
    bounds: IpcBounds,
}
impl Node {
    pub fn id(&self) -> LocalRef {
        self.id
    }

    pub fn level(&self) -> u8 {
        self.level
    }

    pub fn contents(&self) -> &Contents {
        &self.contents
    }

    pub fn summary(&self) -> &SubtreeSummary {
        &self.summary
    }

    pub fn bounds(&self) -> IpcBounds {
        self.bounds
    }

    /// Replace only LocalRefs whose child packs have confirmed identities.
    pub fn freeze(
        &self,
        binding: &PageSchema,
        key_cap: usize,
        limits: &AnalyticsFormatLimits,
        resolve: impl Fn(LocalRef) -> Result<Arc<PageRef>, FormatError>,
    ) -> Result<Page, FormatError> {
        let mut b = binding.clone();
        b.level = self.level;
        let entries = match &self.contents {
            Contents::Leaf(v) => Entries::Leaf(v.clone()),
            Contents::Internal(v) => Entries::Internal(
                v.iter()
                    .map(|c| {
                        Ok(ChildEntry {
                            lower: c.lower.clone(),
                            page: match &c.link {
                                Link::Remote(p) => p.clone(),
                                Link::Local(n) => resolve(n.id)?,
                            },
                        })
                    })
                    .collect::<Result<_, FormatError>>()?,
            ),
        };
        let page = Page::new(b, entries, key_cap, limits.directory_page)?;
        if page.summary() != &self.summary
            || page.bounds().encoded > self.bounds.encoded
            || page.bounds().decoded > self.bounds.decoded
        {
            return Err(FormatError::Corruption(
                "resolved page exceeds logical bound",
            ));
        }
        Ok(page)
    }
}
#[derive(Clone, Debug)]
pub struct Tree {
    binding: PageSchema,
    root: Option<Link>,
    next_id: u64,
    limits: AnalyticsFormatLimits,
    key_cap: usize,
}
/// Caller-owned immutable pages. Insertion checks all PageRef bindings against
/// an already decoded local page; it does not perform remote authentication.
#[derive(Default, Debug)]
pub struct PageSet {
    pages: Vec<(Arc<PageRef>, Arc<Page>)>,
}
impl PageSet {
    pub fn insert(&mut self, reference: Arc<PageRef>, page: Page) -> Result<(), FormatError> {
        let frozen = page.encode()?;
        if reference.schema() != &frozen.schema()
            || reference.digest() != &frozen.digest()
            || reference.range().length() != frozen.bytes().len() as u64
            || reference.summary() != page.summary()
            || reference.entries() != page.shape().rows
            || reference.decoded_bytes() < page.bounds().decoded
        {
            return Err(FormatError::Corruption("verified page reference"));
        }
        if let Some((_, old)) = self.pages.iter().find(|(r, _)| r == &reference) {
            if old.entries() != page.entries() {
                return Err(FormatError::Corruption("conflicting page identity"));
            }
            return Ok(());
        }
        self.pages.push((reference, Arc::new(page)));
        Ok(())
    }
}
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error(transparent)]
    Resource(#[from] crate::api::EngineError),
    #[error("missing verified pages")]
    NeedPages(Vec<Arc<PageRef>>),
    #[error(transparent)]
    Format(#[from] FormatError),
}
#[derive(Clone, Debug)]
pub struct Mutation {
    pub key: Vec<u8>,
    pub value: Option<LeafValue>,
}
/// Nothing escapes on failure. Reachable new pages are emitted child first;
/// superseded private intermediates do not occur in this list.
pub struct Candidate {
    pub tree: Tree,
    pub pages: Vec<Arc<Node>>,
    pub replaced: Vec<Arc<PageRef>>,
    pub workspace_charged: u64,
}
impl Tree {
    pub fn empty(
        mut binding: PageSchema,
        limits: AnalyticsFormatLimits,
    ) -> Result<Self, FormatError> {
        binding.level = 0;
        page_schema(&binding)?;
        let key_cap = derive_schema_limits(&limits)?.max_key_bytes;
        Ok(Self {
            binding,
            root: None,
            next_id: 0,
            limits,
            key_cap,
        })
    }

    pub fn reopen(
        binding: PageSchema,
        root: Arc<PageRef>,
        limits: AnalyticsFormatLimits,
    ) -> Result<Self, FormatError> {
        let mut tree = Self::empty(binding.clone(), limits)?;
        if binding.level >= 32
            || root.schema() != &schema_identity(page_schema(&binding)?.as_ref())?
        {
            return Err(FormatError::Corruption("root schema"));
        }
        tree.root = Some(Link::Remote(root));
        tree.binding.level = binding.level;
        Ok(tree)
    }

    pub fn root(&self) -> Option<&Link> {
        self.root.as_ref()
    }

    pub fn binding(&self) -> &PageSchema {
        &self.binding
    }

    pub fn limits(&self) -> &AnalyticsFormatLimits {
        &self.limits
    }

    pub fn key_cap(&self) -> usize {
        self.key_cap
    }

    pub fn summary(&self) -> Option<&SubtreeSummary> {
        self.root.as_ref().map(link_summary)
    }

    pub fn lookup(&self, key: &[u8], pages: &PageSet) -> Result<Option<LeafValue>, BuildError> {
        let Some(mut link) = self.root.clone() else {
            return Ok(None);
        };
        let mut level = self.binding.level;
        let mut lower = None;
        let mut upper = None;
        loop {
            let (_, contents) = load(
                &link,
                level,
                &self.binding,
                pages,
                lower.as_deref(),
                upper.as_deref(),
            )?;
            match contents {
                Contents::Leaf(v) => {
                    return Ok(v
                        .binary_search_by(|e| e.key.as_slice().cmp(key))
                        .ok()
                        .map(|i| v[i].value.clone()));
                }
                Contents::Internal(v) => {
                    let i = route(&v, key);
                    lower = v[i].lower.clone();
                    upper = v.get(i + 1).and_then(|b| b.lower.clone()).or(upper);
                    link = v[i].link.clone();
                    level -= 1;
                }
            }
        }
    }

    /// Bounded ordered traversal. Missing referenced pages remain errors.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        pages: &PageSet,
        max_entries: usize,
    ) -> Result<Vec<LeafEntry>, BuildError> {
        let mut out = Vec::new();
        if let Some(root) = &self.root {
            scan(
                root,
                self.binding.level,
                &self.binding,
                pages,
                None,
                None,
                (start, end),
                max_entries,
                &mut out,
            )?;
        }
        Ok(out)
    }

    pub fn apply(
        &self,
        mutations: &[Mutation],
        pages: &PageSet,
        workspace: u64,
    ) -> Result<Candidate, BuildError> {
        self.apply_inner(mutations, pages, workspace, None)
    }

    /// Use capacity acquired by the write service before constructing nodes.
    pub fn apply_reserved(
        &self,
        mutations: &[Mutation],
        pages: &PageSet,
        workspace: u64,
        reservation: &mut NodeReservation,
    ) -> Result<Candidate, BuildError> {
        if reservation.identity.table_id != self.binding.table
            || reservation.identity.history_epoch != self.binding.history
        {
            return Err(FormatError::Conflict("node reservation history").into());
        }
        self.apply_inner(mutations, pages, workspace, Some(reservation))
    }

    fn apply_inner(
        &self,
        mutations: &[Mutation],
        pages: &PageSet,
        workspace: u64,
        reservation: Option<&mut NodeReservation>,
    ) -> Result<Candidate, BuildError> {
        // Input ordering is stable for equal keys: ordered batch semantics are kept.
        if mutations.windows(2).any(|w| w[0].key > w[1].key) {
            return Err(FormatError::Corruption("mutation order").into());
        }
        let mut build = Builder {
            reservation,
            tree: self.clone(),
            pages,
            remaining: workspace,
            used: 0,
            replaced: vec![],
        };
        for mutation in mutations {
            if mutation.key.is_empty()
                || mutation.key.len()
                    > self.key_cap
                        + if self.binding.directory == DirectoryKind::File {
                            IDENTITY_CAP
                        } else {
                            0
                        }
            {
                return Err(FormatError::ResourceExhausted("mutation key").into());
            }
            let links = match build.tree.root.clone() {
                Some(root) => {
                    build.update(&root, build.tree.binding.level, None, None, mutation, true)?
                }
                None => {
                    if let Some(value) = &mutation.value {
                        build.reserve(leaf_charge(
                            &build.tree,
                            &[LeafEntry {
                                key: mutation.key.clone(),
                                value: value.clone(),
                            }],
                        )?)?;
                        vec![build.make(
                            0,
                            Contents::Leaf(vec![LeafEntry {
                                key: mutation.key.clone(),
                                value: value.clone(),
                            }]),
                        )?]
                    } else {
                        vec![]
                    }
                }
            };
            let level = build.tree.binding.level;
            build.tree.root = match links.len() {
                0 => {
                    build.tree.binding.level = 0;
                    None
                }
                1 => Some(links[0].clone()),
                _ => {
                    build.tree.binding.level = level
                        .checked_add(1)
                        .filter(|l| *l < 32)
                        .ok_or(FormatError::ResourceExhausted("tree depth"))?;
                    let branches = build.branches(links, None)?;
                    Some(build.make(level + 1, Contents::Internal(branches))?)
                }
            };
            // Unary private roots collapse. A root interval always starts at -infinity.
            while let Some(Link::Local(root)) = build.tree.root.clone() {
                if let Contents::Internal(v) = &root.contents
                    && v.len() == 1
                {
                    let child = v[0].link.clone();
                    build.tree.binding.level -= 1;
                    build.tree.root = Some(child);
                    continue;
                }
                break;
            }
        }
        let mut output = Vec::new();
        if let Some(root) = &build.tree.root {
            reachable(
                root,
                &mut output,
                &mut BTreeSet::new(),
                &mut build.remaining,
                &mut build.used,
            )?;
        }
        Ok(Candidate {
            tree: build.tree,
            pages: output,
            replaced: build.replaced,
            workspace_charged: build.used,
        })
    }
}
fn link_summary(link: &Link) -> &SubtreeSummary {
    match link {
        Link::Remote(p) => p.summary(),
        Link::Local(n) => &n.summary,
    }
}
fn route(v: &[Branch], key: &[u8]) -> usize {
    v.partition_point(|b| b.lower.as_deref().is_none_or(|lo| lo <= key))
        .saturating_sub(1)
}
fn reachable(
    link: &Link,
    out: &mut Vec<Arc<Node>>,
    seen: &mut BTreeSet<LocalRef>,
    remaining: &mut u64,
    used: &mut u64,
) -> Result<(), BuildError> {
    if let Link::Local(n) = link {
        if seen.contains(&n.id) {
            return Ok(());
        }
        // A 512-byte cursor charge covers an output Arc, its spare capacity,
        // and a conservative BTreeSet node allocation per visited identity.
        // Reserve before either collection can allocate. Child-first output
        // remains stable, without scanning every prior output for each node.
        *remaining = remaining
            .checked_sub(512)
            .ok_or(FormatError::ResourceExhausted("candidate page cursor"))?;
        *used += 512;
        seen.insert(n.id);
        if let Contents::Internal(v) = &n.contents {
            for b in v {
                reachable(&b.link, out, seen, remaining, used)?;
            }
        }
        out.push(n.clone());
    }
    Ok(())
}
fn load(
    link: &Link,
    level: u8,
    binding: &PageSchema,
    pages: &PageSet,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(u8, Contents), BuildError> {
    let (actual, contents) = match link {
        Link::Local(n) => (n.level, n.contents.clone()),
        Link::Remote(r) => {
            let p = pages
                .pages
                .iter()
                .find(|(id, _)| id == r)
                .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?
                .1
                .as_ref();
            let mut expected = binding.clone();
            expected.level = level;
            if p.binding() != &expected {
                return Err(FormatError::Corruption("loaded page binding").into());
            }
            (
                p.binding().level,
                match p.entries() {
                    Entries::Leaf(v) => Contents::Leaf(v.clone()),
                    Entries::Internal(v) => Contents::Internal(
                        v.iter()
                            .map(|e| Branch {
                                lower: e.lower.clone(),
                                link: Link::Remote(e.page.clone()),
                            })
                            .collect(),
                    ),
                },
            )
        }
    };
    if actual != level {
        return Err(FormatError::Corruption("child level").into());
    }
    match &contents {
        Contents::Leaf(v) => {
            if v.iter().any(|e| {
                lower.is_some_and(|lo| e.key.as_slice() < lo)
                    || upper.is_some_and(|hi| e.key.as_slice() >= hi)
            }) {
                return Err(FormatError::Corruption("leaf interval").into());
            }
        }
        Contents::Internal(v) => {
            if v.first().and_then(|c| c.lower.as_deref()) != lower
                || v.iter().skip(1).any(|e| {
                    e.lower.as_deref().is_none_or(|k| {
                        lower.is_some_and(|lo| k <= lo) || upper.is_some_and(|hi| k >= hi)
                    })
                })
            {
                return Err(FormatError::Corruption("internal interval").into());
            }
        }
    }
    Ok((actual, contents))
}
#[allow(clippy::too_many_arguments)]
fn scan(
    link: &Link,
    level: u8,
    binding: &PageSchema,
    pages: &PageSet,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    range: (Option<&[u8]>, Option<&[u8]>),
    limit: usize,
    out: &mut Vec<LeafEntry>,
) -> Result<(), BuildError> {
    let (_, contents) = load(link, level, binding, pages, lower, upper)?;
    match contents {
        Contents::Leaf(v) => {
            for e in v {
                if range.0.is_none_or(|lo| e.key.as_slice() >= lo)
                    && range.1.is_none_or(|hi| e.key.as_slice() < hi)
                {
                    if out.len() == limit {
                        return Err(FormatError::ResourceExhausted("scan output").into());
                    }
                    out.push(e);
                }
            }
        }
        Contents::Internal(v) => {
            for (i, b) in v.iter().enumerate() {
                let hi = v.get(i + 1).and_then(|b| b.lower.as_deref()).or(upper);
                if hi.zip(range.0).is_some_and(|(hi, lo)| hi <= lo)
                    || b.lower
                        .as_deref()
                        .zip(range.1)
                        .is_some_and(|(lo, hi)| lo >= hi)
                {
                    continue;
                }
                scan(
                    &b.link,
                    level - 1,
                    binding,
                    pages,
                    b.lower.as_deref(),
                    hi,
                    range,
                    limit,
                    out,
                )?;
            }
        }
    }
    Ok(())
}
struct Builder<'a> {
    reservation: Option<&'a mut NodeReservation>,
    tree: Tree,
    pages: &'a PageSet,
    remaining: u64,
    used: u64,
    replaced: Vec<Arc<PageRef>>,
}
fn leaf_charge(tree: &Tree, rows: &[LeafEntry]) -> Result<u64, FormatError> {
    Ok(Page::new(
        PageSchema {
            level: 0,
            ..tree.binding.clone()
        },
        Entries::Leaf(rows.to_vec()),
        tree.key_cap,
        crate::common::config::ArtifactCaps {
            encoded: i32::MAX as u64,
            decoded: i32::MAX as u64,
        },
    )?
    .bounds()
    .decoded)
}
impl Builder<'_> {
    fn reserve(&mut self, bytes: u64) -> Result<(), BuildError> {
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

    fn bounds(&self, level: u8, c: &Contents) -> Result<IpcBounds, FormatError> {
        match c {
            Contents::Leaf(v) => {
                if v.is_empty() {
                    return Ok(IpcBounds {
                        encoded: 0,
                        decoded: 0,
                    });
                }
                let mut b = self.tree.binding.clone();
                b.level = 0;
                Ok(Page::new(
                    b,
                    Entries::Leaf(v.clone()),
                    self.tree.key_cap,
                    crate::common::config::ArtifactCaps {
                        encoded: i32::MAX as u64,
                        decoded: i32::MAX as u64,
                    },
                )?
                .bounds())
            }
            Contents::Internal(v) => {
                let mut b = self.tree.binding.clone();
                b.level = level;
                let keys = v
                    .iter()
                    .map(|e| {
                        e.lower
                            .as_ref()
                            .map_or(0, Vec::len)
                            .max(match link_summary(&e.link) {
                                SubtreeSummary::Files {
                                    cluster_min,
                                    cluster_max,
                                    ..
                                } => cluster_min.len().max(cluster_max.len()),
                                _ => 0,
                            })
                    })
                    .max()
                    .unwrap_or(0);
                IpcBounds::for_schema(
                    page_schema(&b)?.as_ref(),
                    PageShape {
                        rows: v.len() as u64,
                        file_keys: 0,
                        key_bytes: keys as u64,
                        selection_items: 0,
                    },
                )
            }
        }
    }

    fn make(&mut self, level: u8, contents: Contents) -> Result<Link, BuildError> {
        let bounds = self.bounds(level, &contents)?;
        self.reserve(bounds.decoded)?;
        let summary = match &contents {
            Contents::Leaf(v) => {
                let mut b = self.tree.binding.clone();
                b.level = 0;
                Page::new(
                    b,
                    Entries::Leaf(v.clone()),
                    self.tree.key_cap,
                    crate::common::config::ArtifactCaps {
                        encoded: i32::MAX as u64,
                        decoded: i32::MAX as u64,
                    },
                )?
                .summary()
                .clone()
            }
            Contents::Internal(v) => page::combine(
                self.tree.binding.directory,
                &v.iter()
                    .map(|e| link_summary(&e.link).clone())
                    .collect::<Vec<_>>(),
            )?,
        };
        let id = LocalRef(self.tree.next_id);
        self.tree.next_id = self
            .tree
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
                let p = self
                    .pages
                    .pages
                    .iter()
                    .find(|(id, _)| id == r)
                    .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?
                    .1
                    .as_ref();
                match p.entries() {
                    Entries::Leaf(v) => Ok(v[0].key.clone()),
                    Entries::Internal(v) => {
                        if let Some(k) = &v[0].lower {
                            Ok(k.clone())
                        } else {
                            self.minimum(&Link::Remote(v[0].page.clone()), level - 1)
                        }
                    }
                }
            }
        }
    }

    fn branches(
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

    fn split(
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
        let bounds = self.bounds(level, &contents)?;
        let fits = |b: IpcBounds| {
            b.fits(
                self.tree.limits.directory_page.encoded,
                self.tree.limits.directory_page.decoded,
            )
        };
        if fits(bounds) && (level == 0 || count <= 128) {
            return Ok(vec![self.make(level, contents)?]);
        }
        let min = if level == 0 { 1 } else { 2 };
        if count < 2 * min {
            return Err(FormatError::ResourceExhausted("unsplittable page").into());
        }
        let target = self
            .tree
            .limits
            .fill_target_bytes(right_edge)
            .map_err(|_| FormatError::ResourceExhausted("fill target"))?;
        let slice = |lo: usize, hi: usize| match &contents {
            Contents::Leaf(v) => Contents::Leaf(v[lo..hi].to_vec()),
            Contents::Internal(v) => Contents::Internal(v[lo..hi].to_vec()),
        };
        let mut best = None;
        for i in min..=count - min {
            if level > 0 && i > 128 {
                break;
            }
            let left = self.bounds(level, &slice(0, i))?;
            if fits(left) {
                let score = left.encoded.abs_diff(target);
                if best.is_none_or(|(_, s)| score < s) {
                    best = Some((i, score));
                }
            }
        }
        let i = best
            .ok_or(FormatError::ResourceExhausted("split boundary"))?
            .0;
        let left = self.make(level, slice(0, i))?;
        let mut output = vec![left];
        output.extend(self.split(level, slice(i, count), right_edge)?);
        Ok(output)
    }

    #[allow(clippy::too_many_arguments)]
    fn update(
        &mut self,
        link: &Link,
        level: u8,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        mutation: &Mutation,
        right_path: bool,
    ) -> Result<Vec<Link>, BuildError> {
        // Reserve a conservative copy and scratch envelope before loading a node.
        let bytes = match link {
            Link::Local(n) => n.bounds.decoded,
            Link::Remote(r) => r.decoded_bytes(),
        };
        self.reserve(
            bytes
                .checked_mul(4)
                .ok_or(FormatError::ResourceExhausted("workspace overflow"))?,
        )?;
        let (_, contents) = load(
            link,
            level,
            &self.tree.binding,
            self.pages,
            lower.as_deref(),
            upper.as_deref(),
        )?;
        let output = match contents {
            Contents::Leaf(mut v) => {
                let pos = v.binary_search_by(|e| e.key.cmp(&mutation.key));
                let append = right_path && pos == Err(v.len());
                match (&mutation.value, pos) {
                    (None, Err(_)) => return Ok(vec![link.clone()]),
                    (None, Ok(i)) => {
                        v.remove(i);
                    }
                    (Some(value), Ok(i)) => {
                        if v[i].value == *value {
                            return Ok(vec![link.clone()]);
                        }
                        v[i].value = value.clone();
                    }
                    (Some(value), Err(i)) => v.insert(
                        i,
                        LeafEntry {
                            key: mutation.key.clone(),
                            value: value.clone(),
                        },
                    ),
                }
                self.split(0, Contents::Leaf(v), append)?
            }
            Contents::Internal(mut v) => {
                let i = route(&v, &mutation.key);
                let hi = v.get(i + 1).and_then(|b| b.lower.clone()).or(upper.clone());
                let old = v[i].link.clone();
                let next = self.update(
                    &old,
                    level - 1,
                    v[i].lower.clone(),
                    hi,
                    mutation,
                    right_path && i + 1 == v.len(),
                )?;
                if next.len() == 1 && same_link(&old, &next[0]) {
                    return Ok(vec![link.clone()]);
                }
                let first = v[i].lower.clone();
                let branches = self.branches(next, first)?;
                v.splice(i..=i, branches);
                if !v.is_empty() {
                    v[0].lower = lower.clone();
                }
                // A deficient changed child merges with a sibling, then splits by bytes.
                if v.len() > 1 {
                    let at = i.min(v.len() - 1);
                    let deficient = match &v[at].link {
                        Link::Local(n) => match &n.contents {
                            Contents::Internal(c) => {
                                c.len() < 2
                                    || n.bounds.encoded
                                        < self.tree.limits.fill_target_bytes(false).map_err(
                                            |_| FormatError::ResourceExhausted("fill target"),
                                        )? / 2
                            }
                            Contents::Leaf(_) => {
                                n.bounds.encoded
                                    < self.tree.limits.fill_target_bytes(false).map_err(|_| {
                                        FormatError::ResourceExhausted("fill target")
                                    })? / 2
                            }
                        },
                        _ => false,
                    };
                    if mutation.value.is_none() && deficient {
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
                            let charge = match &v[j].link {
                                Link::Local(n) => n.bounds.decoded,
                                Link::Remote(p) => p.decoded_bytes(),
                            };
                            self.reserve(
                                charge
                                    .checked_mul(4)
                                    .ok_or(FormatError::ResourceExhausted("merge workspace"))?,
                            )?;
                            parts.push(
                                load(
                                    &v[j].link,
                                    level - 1,
                                    &self.tree.binding,
                                    self.pages,
                                    v[j].lower.as_deref(),
                                    hi.as_deref(),
                                )?
                                .1,
                            );
                            self.replaced(&v[j].link);
                        }
                        let right_contents =
                            parts.pop().ok_or(FormatError::Corruption("merge right"))?;
                        let mut combined =
                            parts.pop().ok_or(FormatError::Corruption("merge left"))?;
                        match (&mut combined, right_contents) {
                            (Contents::Leaf(a), Contents::Leaf(b)) => a.extend(b),
                            (Contents::Internal(a), Contents::Internal(b)) => a.extend(b),
                            _ => return Err(FormatError::Corruption("merge levels").into()),
                        };
                        let split = self.split(level - 1, combined, false)?;
                        let branches = self.branches(split, v[left].lower.clone())?;
                        v.splice(left..=right, branches);
                    }
                }
                self.split(level, Contents::Internal(v), false)?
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
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod profile;
