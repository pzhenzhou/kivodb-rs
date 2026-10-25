//! Immutable local nodes and frozen page representation.
use std::sync::Arc;

use super::resources;
use crate::common::config::AnalyticsFormatLimits;
use crate::storage::analytics::page::{ChildEntry, Entries, LeafEntry, Page};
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
