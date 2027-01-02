//! A position in an immutable directory. Clone before an asynchronous
//! refill and commit the new position with its output. No task owns a lock.
use std::sync::Arc;

use tokio::time::Instant;

use super::{Layout, Roots};
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::format::page::{Entries, LeafEntry, LeafValue};
use crate::format::{DirectoryKind, PageRef, PageSchema, SubtreeSummary, format_error};
use crate::resources::Retained;
use crate::storage::analytics::tree::check_page_interval;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};

#[derive(Clone)]
struct Frame {
    page: Arc<PageRef>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    level: Option<u8>,
    _parent: Retained,
}

#[derive(Clone)]
pub(crate) struct DirectoryCursor {
    binding: PageSchema,
    stack: Vec<Frame>,
}

/// A page slice keeps the decode reservation alive while the caller
/// consumes its descriptors.
pub(crate) struct Slice {
    pub entries: std::vec::IntoIter<LeafEntry>,
    _lease: Retained,
}

impl DirectoryCursor {
    pub(crate) fn new(
        layout: &Layout,
        trees: &Roots,
        kind: DirectoryKind,
    ) -> Result<Self, EngineError> {
        let root = match kind {
            DirectoryKind::Files => &trees.files,
            DirectoryKind::Deletions => &trees.deletions,
            _ => return Err(corrupt("file directory kind")),
        };
        let metadata = layout.shard.metadata();
        let binding = PageSchema {
            table: metadata["kivodb.table"].clone(),
            history: metadata["kivodb.history"].clone(),
            directory: kind,
            level: 0,
            comparator: crate::object_store::digest(b"kivodb.file-key/1"),
        };
        Ok(Self {
            binding,
            stack: root
                .iter()
                .map(|p| Frame {
                    page: p.clone(),
                    lower: None,
                    upper: None,
                    level: None,
                    _parent: Retained::new(()),
                })
                .collect(),
        })
    }

    /// Only a proven inclusive immutable cluster interval may be supplied.
    /// Unknown statistics, mutable fields and residual predicates pass None.
    pub(crate) async fn next(
        &mut self,
        source: &dyn PageSource,
        range: Option<(&[u8], &[u8])>,
        reserve: &impl Fn(u64) -> Result<Retained, EngineError>,
        deadline: &impl Fn() -> Instant,
        progress: &impl Fn(),
    ) -> Result<Option<Slice>, EngineError> {
        if range.is_some_and(|(a, b)| a > b || self.binding.directory != DirectoryKind::Files) {
            return Err(corrupt("cluster interval"));
        }
        while let Some(frame) = self.stack.last() {
            let reference = &frame.page;
            let SubtreeSummary::Files(summary) = reference.summary() else {
                return Err(corrupt("directory summary"));
            };
            summary
                .validate(self.binding.directory == DirectoryKind::Deletions)
                .map_err(format_error)?;
            if range.is_some_and(|(lo, hi)| !summary.overlaps(lo, hi)) {
                self.stack.pop();
                continue;
            }
            let decoded = reference.decoded_bytes();
            let lease = reserve(
                decoded
                    .saturating_add(reference.range().length())
                    .saturating_add(reference.pack().footer().length()),
            )?;
            let mut pages = source
                .load(PageRequest {
                    references: vec![reference.clone()],
                    binding: self.binding.clone(),
                    decoded_bytes: decoded,
                    deadline: deadline(),
                    cancellation: Default::default(),
                    lease: lease.clone(),
                })
                .await?;
            let verified = pages
                .pop()
                .ok_or_else(|| corrupt("missing directory page"))?;
            let mut expected = self.binding.clone();
            expected.level = frame.level.unwrap_or(verified.binding().level);
            if !pages.is_empty()
                || verified.reference() != reference
                || verified.binding() != &expected
            {
                return Err(corrupt("file page binding"));
            }
            check_page_interval(&verified, frame.lower.as_deref(), frame.upper.as_deref())
                .map_err(format_error)?;
            let page = verified.page().map_err(format_error)?;
            let upper = frame.upper.clone();
            self.stack.pop();
            progress();
            match page.entries() {
                Entries::Internal(children) => {
                    for (i, child) in children.iter().enumerate().rev() {
                        self.stack.push(Frame {
                            page: child.page.clone(),
                            lower: child.lower.clone(),
                            upper: children
                                .get(i + 1)
                                .map_or_else(|| upper.clone(), |c| c.lower.clone()),
                            level: Some(expected.level - 1),
                            _parent: lease.clone(),
                        });
                    }
                }
                Entries::Leaf(rows) => {
                    let entries = rows
                        .iter()
                        .filter(|e| match (&e.value, range) {
                            (LeafValue::FileShard { summary, .. }, Some((lo, hi))) => {
                                summary.overlaps(lo, hi)
                            }
                            _ => true,
                        })
                        .cloned()
                        .collect::<Vec<_>>()
                        .into_iter();
                    return Ok(Some(Slice {
                        entries,
                        _lease: lease,
                    }));
                }
            }
        }
        Ok(None)
    }
}
