//! Borrowed page views and bounded scan traversal.
use super::node::{Branch, Contents, Link};
use super::operations::{BuildError, PageSet};
use crate::format::page::{Entries, LeafEntry, VerifiedPage};
use crate::storage::analytics::{FormatError, PageSchema};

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
            let page = pages
                .get(r)
                .ok_or_else(|| BuildError::NeedPages(vec![r.clone()]))?;
            let mut expected = binding.clone();
            expected.level = level;
            if page.binding() != &expected {
                return Err(FormatError::Corruption("loaded page binding").into());
            }
            (
                page.binding().level,
                if page.binding().level == 0 {
                    View::RemoteLeaf(page)
                } else {
                    View::Internal(Children::Remote(page))
                },
            )
        }
    };
    if actual != level {
        return Err(FormatError::Corruption("child level").into());
    }
    check_interval(&view, lower, upper)?;
    Ok(view)
}

pub(crate) fn check_page_interval(
    page: &VerifiedPage,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(), FormatError> {
    let view = if page.binding().level == 0 {
        View::RemoteLeaf(page)
    } else {
        View::Internal(Children::Remote(page))
    };
    check_interval(&view, lower, upper)
}

fn check_interval(
    view: &View<'_>,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(), FormatError> {
    match view {
        View::Leaf(_) | View::RemoteLeaf(_) => {
            let (first, last) = match view {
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
                return Err(FormatError::Corruption("leaf interval"));
            }
        }
        View::Internal(c) => {
            let count = c.len();
            let outside = |i: usize| {
                c.lower(i).is_none_or(|k| {
                    lower.is_some_and(|lo| k <= lo) || upper.is_some_and(|hi| k >= hi)
                })
            };
            if count == 0
                || c.lower(0) != lower
                || (count > 1 && (outside(1) || outside(count - 1)))
            {
                return Err(FormatError::Corruption("internal interval"));
            }
        }
    }
    Ok(())
}
/// An owned copy of a node for the builder, which rewrites it.
pub(super) fn load(
    link: &Link,
    level: u8,
    binding: &PageSchema,
    pages: &PageSet,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<Contents, BuildError> {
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
    Ok(contents)
}
#[derive(Clone, Copy)]
pub(super) enum ScanLimit {
    Complete(usize),
    Page(usize),
}
#[allow(clippy::too_many_arguments)]
pub(super) fn scan(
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
    let contents = load(link, level, binding, pages, lower, upper)?;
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
