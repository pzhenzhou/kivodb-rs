//! Synchronous path-copying B+tree. See docs/index-tree-contract.md for the
//! bbolt algorithm reference and Kivo's ownership and byte-split adaptations.
//! This module performs no I/O and has no publication or reclamation authority.
use std::collections::BTreeSet;
use std::sync::Arc;

use super::page::{self, ChildEntry, Entries, LeafEntry, LeafValue, Page, VerifiedPage};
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
    pub(crate) protection: Option<Arc<crate::gc::Output>>,
    pub(crate) work_limit: Option<Arc<crate::resources::WorkLimit>>,
    binding: PageSchema,
    root: Option<Link>,
    next_id: u64,
    limits: AnalyticsFormatLimits,
    key_cap: usize,
    /// Planned reference lengths for local children; see `ReferenceBound`.
    reference: ReferenceBound,
}
/// Caller-owned immutable pages keyed by reference. Insertion accepts only
/// pages decoded against their own reference; it performs no remote reads.
#[derive(Default, Debug)]
pub struct PageSet {
    pages: std::collections::HashMap<Arc<PageRef>, VerifiedPage>,
}
impl PageSet {
    /// A repeated reference keeps the first page; both were verified against
    /// the same digest.
    pub fn insert(&mut self, page: VerifiedPage) {
        self.pages.entry(page.reference().clone()).or_insert(page);
    }

    pub fn get(&self, reference: &PageRef) -> Option<&VerifiedPage> {
        self.pages.get(reference)
    }

    pub fn contains(&self, reference: &PageRef) -> bool {
        self.pages.contains_key(reference)
    }

    pub fn len(&self) -> usize {
        self.pages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Arc<PageRef>) -> bool) {
        self.pages.retain(|r, _| keep(r));
    }

    /// Sum of the decoded bounds recorded in the references.
    pub fn decoded_bytes(&self) -> Result<u64, FormatError> {
        self.pages.keys().try_fold(0u64, |sum, r| {
            sum.checked_add(r.decoded_bytes())
                .ok_or(FormatError::ResourceExhausted("page decode sum"))
        })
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
/// An unchecked write, an absent key, or an exact old value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Expectation {
    #[default]
    Unchecked,
    Absent,
    Value(LeafValue),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub key: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct Mutation {
    pub expected: Expectation,
    pub key: Vec<u8>,
    pub value: Option<LeafValue>,
}
/// Nothing escapes on failure. Reachable new pages are emitted child first;
/// superseded private intermediates do not occur in this list.
pub struct Candidate {
    pub mismatches: Vec<Mismatch>,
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
        let reference = ReferenceBound::CAP.for_directory(binding.directory);
        Ok(Self {
            binding,
            root: None,
            next_id: 0,
            work_limit: None,
            protection: None,
            limits,
            key_cap,
            reference,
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

    /// Plan local child references with the uploading adapter's bound.
    pub fn with_reference_bound(mut self, reference: ReferenceBound) -> Self {
        self.reference = reference.for_directory(self.binding.directory);
        self
    }

    pub fn reference_bound(&self) -> ReferenceBound {
        self.reference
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
        let mut lower: Option<Vec<u8>> = None;
        let mut upper: Option<Vec<u8>> = None;
        loop {
            // Read-only routing borrows each node; it copies no entries.
            let (next_lower, next_upper, next) = match view(
                &link,
                level,
                &self.binding,
                pages,
                lower.as_deref(),
                upper.as_deref(),
            )? {
                View::Leaf(v) => {
                    return Ok(v
                        .binary_search_by(|e| e.key.as_slice().cmp(key))
                        .ok()
                        .map(|i| v[i].value.clone()));
                }
                View::RemoteLeaf(p) => return Ok(p.find(key)?),
                View::Internal(children) => {
                    let i = children.route(key);
                    (
                        children.lower(i).map(<[u8]>::to_vec),
                        children.lower(i + 1).map(<[u8]>::to_vec),
                        children.link(i)?,
                    )
                }
            };
            lower = next_lower;
            upper = next_upper.or(upper);
            link = next;
            level -= 1;
        }
    }

    /// Look up key-ordered keys against one page set. All missing pages that
    /// the set can reveal are returned together, so a caller loads them in one
    /// round per tree level instead of one round per key.
    pub fn lookup_batch(
        &self,
        keys: &[Vec<u8>],
        pages: &PageSet,
    ) -> Result<Vec<Option<LeafValue>>, BuildError> {
        let mut out = Vec::with_capacity(keys.len());
        let mut missing = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for key in keys {
            match self.lookup(key, pages) {
                Ok(value) => out.push(value),
                Err(BuildError::NeedPages(refs)) => {
                    for r in refs {
                        if seen.insert(r.clone()) {
                            missing.push(r);
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
        if missing.is_empty() {
            Ok(out)
        } else {
            Err(BuildError::NeedPages(missing))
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
                ScanLimit::Complete(max_entries),
                &mut out,
            )?;
        }
        Ok(out)
    }

    /// Bounded ordered traversal. Missing referenced pages remain errors.
    pub(crate) fn scan_page(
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
                ScanLimit::Page(max_entries),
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
        let mut leaf = self.binding.clone();
        leaf.level = 0;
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
            // New values are validated once here; sizing does not revalidate.
            if let Some(value) = &mutation.value {
                page::check_entry(
                    &leaf,
                    &LeafEntry {
                        key: mutation.key.clone(),
                        value: value.clone(),
                    },
                    self.key_cap,
                )?;
            }
        }
        let mut build = Builder {
            reservation,
            tree: self.clone(),
            pages,
            remaining: workspace,
            used: 0,
            replaced: vec![],
            schemas: vec![],
            mismatches: Vec::new(),
        };
        let mismatch_bytes = mutations
            .iter()
            .filter(|mutation| mutation.expected != Expectation::Unchecked)
            .try_fold(0u64, |sum, mutation| {
                sum.checked_add(mutation.key.len() as u64 + 64)
            })
            .ok_or(FormatError::ResourceExhausted(
                "conditional mutation results",
            ))?;
        build.reserve(mismatch_bytes)?;
        let mut level = build.tree.binding.level;
        let mut links = match build.tree.root.clone() {
            Some(root) => build.update(&root, level, None, None, mutations, true)?,
            None => {
                level = 0;
                match merge_leaf(Vec::new(), mutations, &mut build.mismatches) {
                    Some(entries) => build.split(0, Contents::Leaf(entries), true)?,
                    None => vec![],
                }
            }
        };
        // A root that splits gains levels until one node remains.
        while links.len() > 1 {
            level = level
                .checked_add(1)
                .filter(|l| *l < 32)
                .ok_or(FormatError::ResourceExhausted("tree depth"))?;
            let branches = build.branches(links, None)?;
            links = build.split(level, Contents::Internal(branches), false)?;
        }
        build.tree.root = links.pop();
        build.tree.binding.level = if build.tree.root.is_some() { level } else { 0 };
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
            mismatches: build.mismatches,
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
/// Children of a borrowed internal node, local or decoded remote.
pub(super) enum Children<'a> {
    Local(&'a [Branch]),
    /// A decoded remote page; rows are read in place from its columns.
    Remote(&'a VerifiedPage),
}
impl Children<'_> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Local(v) => v.len(),
            Self::Remote(p) => p.rows(),
        }
    }

    pub(super) fn lower(&self, i: usize) -> Option<&[u8]> {
        match self {
            Self::Local(v) => v.get(i).and_then(|b| b.lower.as_deref()),
            Self::Remote(p) => p.lower(i),
        }
    }

    pub(super) fn link(&self, i: usize) -> Result<Link, FormatError> {
        match self {
            Self::Local(v) => Ok(v[i].link.clone()),
            Self::Remote(p) => Ok(Link::Remote(p.child(i)?)),
        }
    }

    /// Index of the last child whose lower bound is absent or at most `key`.
    pub(super) fn route(&self, key: &[u8]) -> usize {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.lower(mid).is_none_or(|l| l <= key) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    }
}
pub(super) enum View<'a> {
    Leaf(&'a [LeafEntry]),
    /// A decoded remote leaf; lookups search its key column in place.
    RemoteLeaf(&'a VerifiedPage),
    Internal(Children<'a>),
}
/// Borrow a node and check its level and key interval. Entries are sorted
/// (`Page::new` and the builder both enforce it), so the endpoints decide the
/// interval check in constant time.
pub(super) fn view<'a>(
    link: &'a Link,
    level: u8,
    binding: &PageSchema,
    pages: &'a PageSet,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<View<'a>, BuildError> {
    let (actual, view) = match link {
        Link::Local(n) => (
            n.level,
            match &n.contents {
                Contents::Leaf(v) => View::Leaf(v),
                Contents::Internal(v) => View::Internal(Children::Local(v)),
            },
        ),
        Link::Remote(r) => {
            let p = pages
                .get(r)
                .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?;
            let mut expected = binding.clone();
            expected.level = level;
            if p.binding() != &expected {
                return Err(FormatError::Corruption("loaded page binding").into());
            }
            (
                p.binding().level,
                if p.binding().level == 0 {
                    View::RemoteLeaf(p)
                } else {
                    View::Internal(Children::Remote(p))
                },
            )
        }
    };
    if actual != level {
        return Err(FormatError::Corruption("child level").into());
    }
    match &view {
        View::Leaf(_) | View::RemoteLeaf(_) => {
            let (first, last) = match &view {
                View::Leaf(v) => (
                    v.first().map(|e| e.key.as_slice()),
                    v.last().map(|e| e.key.as_slice()),
                ),
                View::RemoteLeaf(p) => (p.key(0), p.key(p.rows().saturating_sub(1))),
                View::Internal(_) => unreachable!(),
            };
            if first.is_some_and(|k| lower.is_some_and(|lo| k < lo))
                || last.is_some_and(|k| upper.is_some_and(|hi| k >= hi))
            {
                return Err(FormatError::Corruption("leaf interval").into());
            }
        }
        View::Internal(c) => {
            let n = c.len();
            let outside = |i: usize| {
                c.lower(i).is_none_or(|k| {
                    lower.is_some_and(|lo| k <= lo) || upper.is_some_and(|hi| k >= hi)
                })
            };
            if n == 0 || c.lower(0) != lower || (n > 1 && (outside(1) || outside(n - 1))) {
                return Err(FormatError::Corruption("internal interval").into());
            }
        }
    }
    Ok(view)
}
/// An owned copy of a node for the builder, which rewrites it.
fn load(
    link: &Link,
    level: u8,
    binding: &PageSchema,
    pages: &PageSet,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(u8, Contents), BuildError> {
    let contents = match view(link, level, binding, pages, lower, upper)? {
        View::Leaf(v) => Contents::Leaf(v.to_vec()),
        View::Internal(Children::Local(v)) => Contents::Internal(v.to_vec()),
        // The builder rewrites this node, so it needs the validated owned page.
        View::RemoteLeaf(p) | View::Internal(Children::Remote(p)) => match p.page()?.entries() {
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
    };
    Ok((level, contents))
}
#[derive(Clone, Copy)]
enum ScanLimit {
    Complete(usize),
    Page(usize),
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
    limit: ScanLimit,
    out: &mut Vec<LeafEntry>,
) -> Result<(), BuildError> {
    if matches!(limit, ScanLimit::Page(max) if out.len() == max) {
        return Ok(());
    }
    let (_, contents) = load(link, level, binding, pages, lower, upper)?;
    match contents {
        Contents::Leaf(v) => {
            for e in v {
                if range.0.is_none_or(|lo| e.key.as_slice() >= lo)
                    && range.1.is_none_or(|hi| e.key.as_slice() < hi)
                {
                    match limit {
                        ScanLimit::Page(max) if out.len() == max => return Ok(()),
                        ScanLimit::Complete(max) if out.len() == max => {
                            return Err(FormatError::ResourceExhausted("scan output").into());
                        }
                        _ => {}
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
    mismatches: Vec<Mismatch>,
    reservation: Option<&'a mut NodeReservation>,
    tree: Tree,
    pages: &'a PageSet,
    remaining: u64,
    used: u64,
    replaced: Vec<Arc<PageRef>>,
    schemas: Vec<Option<arrow_schema::SchemaRef>>,
}
/// Apply key-ordered mutations to key-ordered entries in one pass. Equal keys
/// apply in input order, so the last mutation of a key decides its final state.
/// Returns `None` when no entry changes.
fn merge_leaf(
    entries: Vec<LeafEntry>,
    mutations: &[Mutation],
    mismatches: &mut Vec<Mismatch>,
) -> Option<Vec<LeafEntry>> {
    let mut out = Vec::with_capacity(entries.len() + mutations.len());
    let mut changed = false;
    let mut existing = entries.into_iter().peekable();
    let mut i = 0;
    while i < mutations.len() {
        let key = &mutations[i].key;
        let mut last = i;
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
        for mutation in &mutations[i..=last] {
            let matches = match &mutation.expected {
                Expectation::Unchecked => true,
                Expectation::Absent => value.is_none(),
                Expectation::Value(expected) => value == Some(expected),
            };
            if matches {
                value = mutation.value.as_ref();
            } else {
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
        i = last + 1;
    }
    out.extend(existing);
    changed.then_some(out)
}
fn branch_key_bytes(e: &Branch) -> usize {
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

    /// Page schemas are fixed per level; sizing reuses them across boundaries.
    fn schema(&mut self, level: u8) -> Result<arrow_schema::SchemaRef, FormatError> {
        let i = usize::from(level);
        if self.schemas.len() <= i {
            self.schemas.resize(i + 1, None);
        }
        if let Some(schema) = &self.schemas[i] {
            return Ok(schema.clone());
        }
        let mut binding = self.tree.binding.clone();
        binding.level = level;
        let schema = page_schema(&binding)?;
        self.schemas[i] = Some(schema.clone());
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
                    .map(|e| branch_object_bytes(e, self.tree.reference))
                    .max()
                    .unwrap_or(0),
            ),
        };
        IpcBounds::for_schema(self.schema(level)?.as_ref(), shape)
    }

    fn make(&mut self, level: u8, contents: Contents) -> Result<Link, BuildError> {
        if let Some(limit) = &self.tree.work_limit {
            limit
                .charge(1)
                .map_err(|_| FormatError::ResourceExhausted("compaction directory page work"))?;
        }
        let bounds = self.bounds(level, &contents)?;
        self.reserve(bounds.decoded)?;
        let summary = match &contents {
            Contents::Leaf(v) => page::leaf_summary(&self.tree.binding, v)?,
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
                    .get(r)
                    .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?;
                if p.binding().level == 0 {
                    p.key(0)
                        .map(<[u8]>::to_vec)
                        .ok_or_else(|| FormatError::Corruption("empty child").into())
                } else if let Some(k) = p.lower(0) {
                    Ok(k.to_vec())
                } else {
                    self.minimum(&Link::Remote(p.child(0)?), level - 1)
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

    /// Split by bytes. Prefix shapes grow monotonically, so one pass over the
    /// entries evaluates every boundary and the first prefix that does not fit
    /// ends the search (compare PostgreSQL `_bt_findsplitloc`).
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
        let caps = self.tree.limits.directory_page;
        let fits = |b: IpcBounds| b.fits(caps.encoded, caps.decoded);
        if fits(self.bounds(level, &contents)?) && (level == 0 || count <= 128) {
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
                let reference = self.tree.reference;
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
        let i = best
            .ok_or(FormatError::ResourceExhausted("split boundary"))?
            .0;
        let (left, right) = match contents {
            Contents::Leaf(mut v) => {
                let right = v.split_off(i);
                (Contents::Leaf(v), Contents::Leaf(right))
            }
            Contents::Internal(mut v) => {
                let right = v.split_off(i);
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
            .tree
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
    fn update(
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
        let (_, contents) = load(
            link,
            level,
            &self.tree.binding,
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
                let Some(merged) = merge_leaf(v, mutations, &mut self.mismatches) else {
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
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod profile;
