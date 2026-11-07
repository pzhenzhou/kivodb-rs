//! The pinned relation of one query (HLD 3.3–3.5, V3, V4, V7, M2).
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use tokio::runtime::Handle;
use tokio::time::Instant;
use vortex::scan::selection::Selection;

use super::memory::QueryMemoryView;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::row_selection::RowSelection;
use crate::index::base::{DeletionRequest, DeletionSource};
use crate::index::snapshot::FileOverlay;
use crate::index::{LivePage, MemPageId};
use crate::resources::Retained;
use crate::storage::analytics::{
    FileState, SELECTION_BITMAP_BYTES, SELECTION_PAGE_ROWS, SelectionMode,
};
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

    /// Combine the persistent deletion selection and the overlay. Deletion
    /// pages come from `deletions`; their buffers are charged to `memory`.
    pub(crate) async fn selection(
        &self,
        deletions: &dyn DeletionSource,
        memory: &Arc<QueryMemoryView>,
        deadline: Instant,
    ) -> Result<Visible, EngineError> {
        let deleted = self.file.deleted();
        match (deleted.mode(), &self.overlay) {
            (SelectionMode::All, _) => return Ok(Visible::Nothing),
            (SelectionMode::None, None) => return Ok(Visible::Rows(Selection::All)),
            _ => {}
        }
        let mut pages = Vec::new();
        if let SelectionMode::Flat(_) = deleted.mode() {
            let directories = self
                .directories
                .clone()
                .ok_or_else(|| EngineError::Corruption {
                    reason: "a base file without a directory capture".into(),
                })?;
            let count = self
                .file
                .data()
                .row_count()
                .div_ceil(SELECTION_PAGE_ROWS as u64);
            for number in 0..count {
                let reservation = MemoryConsumer::new("deletion page")
                    .register(&(memory.clone() as Arc<dyn MemoryPool>));
                reservation.try_grow(SELECTION_BITMAP_BYTES).map_err(|_| {
                    EngineError::ResourceExhausted {
                        resource: "query memory",
                    }
                })?;
                pages.push(
                    deletions
                        .page(DeletionRequest {
                            snapshot: directories.clone(),
                            file: self.file.clone(),
                            number,
                            output_bytes: SELECTION_BITMAP_BYTES as u64,
                            deadline,
                            lease: Retained::new(reservation),
                        })
                        .await?,
                );
            }
        }
        merge(&pages, self.overlay.as_ref())
    }
}

/// Merge deletion pages and overlay pages into one selection.
fn merge(
    _deleted: &[RowSelection],
    _overlay: Option<&FileOverlay>,
) -> Result<Visible, EngineError> {
    Err(EngineError::Unsupported {
        operation: "visible-row selection",
    })
}
