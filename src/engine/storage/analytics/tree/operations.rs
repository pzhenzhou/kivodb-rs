//! Tree snapshots, lookups, scans, and atomic candidate construction.
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use super::builder::{Builder, merge_leaf};
use super::node::{Contents, Link, LocalRef, Node};
use super::resources::NodeReservation;
use super::view;
use super::view::{ScanLimit, View, scan};
use crate::api::EngineError;
use crate::common::config::AnalyticsFormatLimits;
use crate::gc::Output;
use crate::resources::WorkLimit;
use crate::storage::analytics::page::{LeafEntry, LeafValue, VerifiedPage};
use crate::storage::analytics::{
    DirectoryKind, FormatError, IDENTITY_CAP, PageRef, PageSchema, ReferenceBound, SubtreeSummary,
    derive_schema_limits, page, page_schema, schema_identity,
};

/// An immutable tree snapshot. Every update returns a new snapshot in a
/// [`Candidate`]; the snapshot that produced it stays valid.
#[derive(Clone, Debug)]
pub struct Tree {
    pub(crate) protection: Option<Arc<Output>>,
    pub(crate) work_limit: Option<Arc<WorkLimit>>,
    pub(super) binding: PageSchema,
    pub(super) root: Option<Link>,
    pub(super) next_id: u64,
    pub(super) limits: AnalyticsFormatLimits,
    pub(super) key_cap: usize,
    /// Planned reference lengths for local children; see `ReferenceBound`.
    pub(super) reference: ReferenceBound,
}
/// Caller-owned immutable pages keyed by reference. Insertion accepts only
/// pages decoded against their own reference; it performs no remote reads.
#[derive(Default, Debug)]
pub struct PageSet {
    pages: HashMap<Arc<PageRef>, VerifiedPage>,
}
impl PageSet {
    /// A repeated reference keeps the first page; both were verified against
    /// the same digest.
    pub fn insert(&mut self, page: VerifiedPage) {
        self.pages.entry(page.reference().clone()).or_insert(page);
    }

    /// The verified page for `reference`, if the set holds it.
    pub fn get(&self, reference: &PageRef) -> Option<&VerifiedPage> {
        self.pages.get(reference)
    }

    /// Whether the set holds the page for `reference`.
    pub fn contains(&self, reference: &PageRef) -> bool {
        self.pages.contains_key(reference)
    }

    /// Number of pages in the set.
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// Whether the set holds no pages.
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Keep only the pages whose reference satisfies `keep`.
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
/// Failure of a tree read or update.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// A resource reservation or another engine operation failed.
    #[error(transparent)]
    Resource(#[from] EngineError),
    /// The page set lacks these referenced pages. The caller loads them and
    /// retries the same operation; nothing was published.
    #[error("missing verified pages")]
    NeedPages(Vec<Arc<PageRef>>),
    /// A page or input violates the format or its limits.
    #[error(transparent)]
    Format(#[from] FormatError),
}
/// An unchecked write, an absent key, or an exact old value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Expectation {
    /// Apply the mutation without a check.
    #[default]
    Unchecked,
    /// Apply the mutation only when the key has no value.
    Absent,
    /// Apply the mutation only when the key has exactly this value.
    Value(LeafValue),
}
/// A conditional mutation whose expectation did not hold. The mutation was
/// skipped; later mutations of the same key see the unchanged value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// Key of the skipped mutation.
    pub key: Vec<u8>,
}
/// One key update. Callers pass mutations sorted by key; mutations of equal
/// keys apply in input order.
#[derive(Clone, Debug)]
pub struct Mutation {
    /// Condition on the current value of `key`.
    pub expected: Expectation,
    /// Key to update.
    pub key: Vec<u8>,
    /// New value; `None` deletes the key.
    pub value: Option<LeafValue>,
}
/// Nothing escapes on failure. Reachable new pages are emitted child first;
/// superseded private intermediates do not occur in this list.
pub struct Candidate {
    /// Conditional mutations that were skipped, in input order.
    pub mismatches: Vec<Mismatch>,
    /// The updated snapshot.
    pub tree: Tree,
    /// New reachable local nodes, children before parents.
    pub pages: Vec<Arc<Node>>,
    /// Uploaded pages that the updated snapshot no longer references.
    pub replaced: Vec<Arc<PageRef>>,
    /// Workspace bytes that the update charged against its `workspace` budget.
    pub workspace_charged: u64,
}
impl Tree {
    /// An empty tree for `binding`. The root level starts at 0.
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

    /// A tree whose root is the uploaded page `root`. Returns `Corruption`
    /// when the root schema does not match `binding`.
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

    /// Planned reference lengths for local children.
    pub fn reference_bound(&self) -> ReferenceBound {
        self.reference
    }

    /// The root, or `None` for an empty tree.
    pub fn root(&self) -> Option<&Link> {
        self.root.as_ref()
    }

    /// Page schema of the root page; its level is the root level.
    pub fn binding(&self) -> &PageSchema {
        &self.binding
    }

    /// Format limits that bound every page of this tree.
    pub fn limits(&self) -> &AnalyticsFormatLimits {
        &self.limits
    }

    /// Largest key length in bytes that the limits allow.
    pub fn key_cap(&self) -> usize {
        self.key_cap
    }

    /// Summary of the whole tree, or `None` for an empty tree.
    pub fn summary(&self) -> Option<&SubtreeSummary> {
        self.root.as_ref().map(link_summary)
    }

    /// Value of `key`, or `None` when the key is absent. Returns `NeedPages`
    /// when `pages` lacks a page on the path.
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
        let mut seen = HashSet::new();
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

    /// Apply key-ordered `mutations` and return the updated snapshot. The
    /// update charges at most `workspace` bytes. On failure nothing escapes;
    /// `NeedPages` asks the caller to load pages and retry.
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
pub(super) fn link_summary(link: &Link) -> &SubtreeSummary {
    match link {
        Link::Remote(p) => p.summary(),
        Link::Local(n) => &n.summary,
    }
}
pub(super) fn reachable(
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
