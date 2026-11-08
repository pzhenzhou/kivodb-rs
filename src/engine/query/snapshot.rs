//! The pinned relation of one query (HLD 3.3–3.5, V3, V4, V7, M2).
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryReservation;
use tokio::runtime::Handle;
use tokio::time::Instant;
use vortex::buffer::Buffer;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::objects::FileDeletions;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::FileKey;
use crate::format::row_selection::{Domain, DomainKind, Membership, RowSelection, SelectionPage};
use crate::format::{self, SelectionPayload};
use crate::index::snapshot::FileOverlay;
use crate::index::{LivePage, MemPageId};
use crate::object_store::ObjectError;
use crate::storage::analytics::{FileState, SELECTION_PAGE_ROWS, SelectionMode};
use crate::storage::runs::RunPin;
use crate::visibility::ReadView;

/// A ReadView at Q, plus the (Q, I] delta for a real-time query. Both parts come
/// from one publication capture.
///
/// Dropping the snapshot releases its reader lease. The last reference to a
/// large index root can be released here, so the release runs on a blocking
/// thread of the current runtime, not on an async worker (HLD 3.5).
pub(crate) struct QuerySnapshot {
    parts: Option<Parts>,
}

struct Parts {
    view: Arc<ReadView>,
    increment: Option<Increment>,
}

impl QuerySnapshot {
    /// `increment` is `None` for indexed visibility and for an empty delta (V7).
    pub(crate) fn new(view: Arc<ReadView>, increment: Option<Increment>) -> Self {
        Self {
            parts: Some(Parts { view, increment }),
        }
    }

    pub(crate) fn increment(&self) -> Option<&Increment> {
        self.parts().increment.as_ref()
    }

    pub(crate) fn view(&self) -> &Arc<ReadView> {
        &self.parts().view
    }

    /// The only constructor of visible-row selections (M2).
    pub(crate) fn visible_rows(&self) -> VisibleRows<'_> {
        VisibleRows { view: self.view() }
    }

    fn parts(&self) -> &Parts {
        self.parts
            .as_ref()
            .expect("snapshot parts are taken only by drop")
    }
}

impl Drop for QuerySnapshot {
    fn drop(&mut self) {
        let Some(parts) = self.parts.take() else {
            return;
        };
        match Handle::try_current() {
            // The runtime joins started blocking jobs before it shuts down.
            Ok(handle) => {
                handle.spawn_blocking(move || drop(parts));
            }
            Err(_) => drop(parts),
        }
    }
}

/// The non-empty (Q, I] raw records that the index has not processed.
pub(crate) struct Increment {
    delta: RunPin,
}

impl Increment {
    pub(crate) fn new(delta: RunPin) -> Self {
        Self { delta }
    }

    /// Logical bytes of the pinned records. Resolution memory is O(delta), so
    /// admission charges this size to the query grant (HLD 7.5).
    pub(crate) fn bytes(&self) -> u64 {
        self.delta
            .root
            .values()
            .map(|record| record.logical_bytes())
            .sum()
    }

    /// Replay the delta in memory into a private index (V4). The algorithm is
    /// not implemented, so a real-time query with unindexed data stops here.
    pub(crate) fn resolve(&self) -> Result<(), EngineError> {
        Err(EngineError::Unsupported {
            operation: "real-time increment resolution",
        })
    }
}

/// One Tail page and its live rows (M2).
#[derive(Clone)]
pub(crate) struct TailPage {
    pub id: MemPageId,
    pub live: Arc<LivePage>,
}

/// Visible rows at Q: base rows not deleted by the persistent selection nor
/// hidden by the in-memory `FileOverlay`, and Tail rows in `live` (M2, M5).
pub(crate) struct VisibleRows<'a> {
    view: &'a ReadView,
}

impl VisibleRows<'_> {
    /// The visibility of one base file of this snapshot's manifest.
    pub(crate) fn file(&self, file: FileState) -> FileVisibility {
        let overlay = self
            .view
            .roots
            .base_overlay()
            .get(&FileKey::from_file(file.data()))
            .cloned();
        FileVisibility {
            directories: self.view.directories.clone(),
            file,
            overlay,
        }
    }

    /// Tail pages with live raw-run positions.
    pub(crate) fn tail(&self) -> Vec<TailPage> {
        self.view
            .roots
            .live()
            .iter()
            .filter(|(_, live)| live.cardinality() != 0)
            .map(|(&id, live)| TailPage {
                id,
                live: live.clone(),
            })
            .collect()
    }
}

/// What a base scan reads from one file.
pub(crate) enum Visible {
    /// No row is visible. The scan skips the file.
    Nothing,
    /// The rows to read, in original file ordinals.
    Rows(Selection),
}

/// The inputs of one file's visible-row selection. It owns them, so a scan
/// task can carry it.
pub(crate) struct FileVisibility {
    directories: Option<Arc<DirectorySnapshot>>,
    file: FileState,
    overlay: Option<FileOverlay>,
}

impl FileVisibility {
    pub(crate) fn file(&self) -> &FileState {
        &self.file
    }

    /// Persistent pages and the overlay share the file's immutable row domain.
    pub(super) async fn selection(
        &self,
        deletions: &FileDeletions,
        charge: &MemoryReservation,
        deadline: Instant,
    ) -> Result<Visible, EngineError> {
        let deleted = self.file.deleted();
        match (deleted.mode(), &self.overlay) {
            (SelectionMode::All, _) => return Ok(Visible::Nothing),
            (SelectionMode::None, None) => return Ok(Visible::Rows(Selection::All)),
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(EngineError::Object(ObjectError::Transient(
                "selection read deadline expired".into(),
            )));
        }
        let (table, history, id, rows) = deleted.domain();
        let domain = Domain::new(
            table.into(),
            history.into(),
            DomainKind::File(id.into()),
            rows,
        )
        .map_err(failure::corrupt)?;
        if self
            .overlay
            .as_ref()
            .is_some_and(|overlay| overlay.domain != domain)
        {
            return Err(failure::corrupt("overlay file domain"));
        }
        let pages = if matches!(deleted.mode(), SelectionMode::Flat(_)) {
            let directories = self
                .directories
                .as_ref()
                .ok_or_else(|| failure::corrupt("a base file without a directory capture"))?;
            deletions
                .pages(&self.file, directories.format.limits())
                .await?
        } else {
            BTreeMap::new()
        };
        let decoded = pages
            .values()
            .map(|page| match page.payload() {
                SelectionPayload::All => 0,
                SelectionPayload::Ranges(values) => values.capacity() * size_of::<(u32, u32)>(),
                SelectionPayload::Positions(values) => values.capacity() * size_of::<u16>(),
                SelectionPayload::Bitmap(values) => values.capacity(),
            })
            .sum();
        charge.try_grow(decoded).map_err(|_| memory_error())?;
        let result = merge(rows, &pages, self.overlay.as_ref(), charge);
        drop(pages);
        charge.shrink(decoded);
        result
    }
}

fn memory_error() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "query memory",
    }
}

/// Count before materializing, so the output holds only the smaller set.
fn merge(
    rows: u64,
    deleted: &BTreeMap<u64, SelectionPage>,
    overlay: Option<&FileOverlay>,
    charge: &MemoryReservation,
) -> Result<Visible, EngineError> {
    let upper = usize::try_from(rows / 2)
        .ok()
        .and_then(|rows| rows.checked_mul(size_of::<u64>()))
        .ok_or_else(memory_error)?;
    charge.try_grow(upper).map_err(|_| memory_error())?;
    let mut count = 0;
    walk_deleted(rows, deleted, overlay, |_| count += 1)?;
    if count == rows {
        charge.shrink(upper);
        return Ok(Visible::Nothing);
    }
    let include = count > rows - count;
    let selected = if include { rows - count } else { count };
    let mut indices = Vec::with_capacity(selected as usize);
    let mut next = 0;
    walk_deleted(rows, deleted, overlay, |ordinal| {
        if include {
            indices.extend(next..ordinal);
            next = ordinal + 1;
        } else {
            indices.push(ordinal);
        }
    })?;
    if include {
        indices.extend(next..rows);
    }
    charge.shrink(upper - indices.len() * size_of::<u64>());
    let indices = StrictSortedBuffer::try_new(Buffer::from(indices)).map_err(failure::corrupt)?;
    Ok(Visible::Rows(if include {
        Selection::IncludeByIndex(indices)
    } else {
        Selection::ExcludeByIndex(indices)
    }))
}

/// Merge page numbers and page-local bits without a file-sized scratch buffer.
fn walk_deleted(
    rows: u64,
    deleted: &BTreeMap<u64, SelectionPage>,
    overlay: Option<&FileOverlay>,
    mut visit: impl FnMut(u64),
) -> Result<(), EngineError> {
    let mut persistent = deleted.iter().peekable();
    let mut recent = overlay
        .into_iter()
        .flat_map(|overlay| overlay.pages.iter())
        .peekable();
    while persistent.peek().is_some() || recent.peek().is_some() {
        let number = match (persistent.peek(), recent.peek()) {
            (Some((left, _)), Some((right, _))) => **left.min(right),
            (Some((number, _)), None) | (None, Some((number, _))) => **number,
            (None, None) => break,
        };
        let (start, end) = format::selection_span(rows, number).map_err(failure::corrupt)?;
        let mut words = [0u64; SELECTION_PAGE_ROWS / 64];
        let mut set = |offset: u64| {
            words[offset as usize / 64] |= 1 << (offset % 64);
        };
        if persistent.peek().is_some_and(|(page, _)| **page == number) {
            let (_, page) = persistent.next().expect("peeked persistent page");
            page.payload()
                .validate(end - start, page.cardinality())
                .map_err(failure::corrupt)?;
            match page.payload() {
                SelectionPayload::All => {
                    for offset in 0..end - start {
                        set(offset);
                    }
                }
                SelectionPayload::Ranges(ranges) => {
                    for &(start, end) in ranges {
                        for offset in start..end {
                            set(u64::from(offset));
                        }
                    }
                }
                SelectionPayload::Positions(positions) => {
                    for &offset in positions {
                        set(u64::from(offset));
                    }
                }
                SelectionPayload::Bitmap(bytes) => {
                    for (index, &byte) in bytes.iter().enumerate() {
                        let mut byte = byte;
                        while byte != 0 {
                            set(index as u64 * 8 + u64::from(byte.trailing_zeros()));
                            byte &= byte - 1;
                        }
                    }
                }
            }
        }
        if recent.peek().is_some_and(|(page, _)| **page == number) {
            let (_, page) = recent.next().expect("peeked overlay page");
            let domain = &overlay.expect("overlay page has an overlay").domain;
            let expected = RowSelection::new(domain.clone(), Membership::None)
                .and_then(|selection| selection.page(number))
                .map_err(failure::corrupt)?;
            if page.domain() != expected.domain() {
                return Err(failure::corrupt("overlay page domain"));
            }
            let Membership::Bitmap(bits) = page.membership() else {
                return Err(failure::corrupt("overlay page is not a bitmap"));
            };
            for offset in bits.set_indices() {
                set(offset as u64);
            }
        }
        for (index, mut word) in words.into_iter().enumerate() {
            while word != 0 {
                visit(start + index as u64 * 64 + u64::from(word.trailing_zeros()));
                word &= word - 1;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod tests;
