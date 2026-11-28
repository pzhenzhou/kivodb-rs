//! Immutable local nodes, shared build types, and frozen page representation.
use std::collections::HashMap;
use std::sync::Arc;

use super::resources;
use crate::common::config::AnalyticsFormatLimits;
use crate::domain::error::EngineError;
use crate::format::page::{ChildEntry, Entries, LeafEntry, LeafValue, Page, VerifiedPage};
use crate::storage::analytics::{FormatError, IpcBounds, PageRef, PageSchema, SubtreeSummary};

/// Identity of a node that this process built and has not uploaded. A tree
/// assigns increasing values; [`Node::freeze`] replaces them with confirmed
/// page references.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalRef(pub u64);
/// A child reference.
#[derive(Clone, Debug)]
pub enum Link {
    /// An uploaded page. Reads resolve it through a caller-owned `PageSet`.
    Remote(Arc<PageRef>),
    /// A node that this process built and has not uploaded.
    Local(Arc<Node>),
}
/// One child of an internal node.
#[derive(Clone, Debug)]
pub struct Branch {
    /// Smallest key that routes to this child. `None` for the first child,
    /// whose interval starts at negative infinity.
    pub lower: Option<Vec<u8>>,
    /// The child subtree.
    pub link: Link,
}
/// Entries of one node, ordered by key.
#[derive(Clone, Debug)]
pub enum Contents {
    /// Level 0: the stored entries.
    Leaf(Vec<LeafEntry>),
    /// Level 1 and above: one branch per child.
    Internal(Vec<Branch>),
}
/// An immutable node built in this process. A node's resource charge, when
/// present, is released when the last reference drops.
#[derive(Debug)]
pub struct Node {
    pub(super) _charge: Option<Arc<resources::NodeCharge>>,
    pub(super) id: LocalRef,
    pub(super) level: u8,
    pub(super) contents: Contents,
    pub(super) summary: SubtreeSummary,
    pub(super) bounds: IpcBounds,
}
impl Node {
    /// Local identity of this node.
    pub fn id(&self) -> LocalRef {
        self.id
    }

    /// Tree level; leaves are level 0.
    pub fn level(&self) -> u8 {
        self.level
    }

    /// Entries of this node.
    pub fn contents(&self) -> &Contents {
        &self.contents
    }

    /// Summary of the subtree that this node roots.
    pub fn summary(&self) -> &SubtreeSummary {
        &self.summary
    }

    /// Encoded and decoded size bounds of the page that freezes this node.
    /// [`Node::freeze`] rejects a page that exceeds them.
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
        let mut page_binding = binding.clone();
        page_binding.level = self.level;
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
        let page = Page::new(page_binding, entries, key_cap, limits.directory_page)?;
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

pub(super) fn link_summary(link: &Link) -> &SubtreeSummary {
    match link {
        Link::Remote(p) => p.summary(),
        Link::Local(n) => &n.summary,
    }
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
