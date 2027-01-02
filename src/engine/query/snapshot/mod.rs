//! The pinned relation of one query.
mod block;
mod cache;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub(in crate::query) use block::{BLOCK_ROWS, BlockVisibility};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use tokio::runtime::Handle;
use tokio::time::Instant;
use vortex::buffer::Buffer;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

pub(crate) use self::cache::IncrementCache;
use super::cache::{FileDeletions, selection_pages_bytes};
use crate::common::config::WriteConfig;
use crate::common::schema::TableDef;
use crate::directory::{DirectorySnapshot, Generation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::FileKey;
use crate::format::row_selection::{Domain, SelectionPage};
use crate::format::{self, SelectionPayload};
#[cfg(test)]
use crate::index::snapshot;
use crate::index::snapshot::FileOverlay;
use crate::index::{EncodedKey, IndexSnapshot, KeyCodec, LivePage, MemPageId};
use crate::object_store::ObjectError;
use crate::storage::analytics::{FileState, SELECTION_PAGE_ROWS, SelectionMode};
use crate::storage::runs::RunPin;
use crate::visibility::ReadView;

/// A ReadView at Q, plus the (Q, I] delta for a real-time query. Both parts come
/// from one publication capture.
///
/// Dropping the snapshot releases its reader lease. The last reference to a
/// large index root can be released here, so the release runs on a blocking
/// thread of the current runtime, not on an async worker.
pub(crate) struct QuerySnapshot {
    parts: Option<Parts>,
}

struct Parts {
    view: Arc<ReadView>,
    delta: Delta,
    // The last snapshot owner releases its resolved increment and its charge together.
    grant: Option<datafusion::execution::memory_pool::MemoryReservation>,
    // Drop last so consolidation drains the blocking view release too.
    release_owner: Option<Arc<super::registry::Registration>>,
}

enum Delta {
    None,
    Pinned(Increment),
    Resolved {
        coverage: BaseCoverage,
        _cached: Option<Arc<dyn std::any::Any + Send + Sync>>,
    },
}

/// How a resolved `(Q, I]` increment identifies superseded base rows.
#[derive(Clone)]
enum BaseCoverage {
    Empty,
    Exact(Arc<BTreeMap<FileKey, Arc<[u64]>>>),
    Scan(Hidden),
}

impl BaseCoverage {
    pub(super) fn retained_bytes(&self) -> u64 {
        match self {
            Self::Empty | Self::Scan(_) => 0,
            Self::Exact(by_file) => by_file.values().fold(0_u64, |total, ordinals| {
                total
                    .saturating_add(size_of::<FileKey>() as u64 + 64)
                    .saturating_add((ordinals.len() as u64).saturating_mul(size_of::<u64>() as u64))
            }),
        }
    }
}

fn merge_base_coverage(previous: &BaseCoverage, delta: BaseCoverage) -> BaseCoverage {
    match (previous, delta) {
        (BaseCoverage::Empty, other) => other,
        (existing, BaseCoverage::Empty) => existing.clone(),
        (_, scan @ BaseCoverage::Scan(_)) => scan,
        (BaseCoverage::Scan(_), other) => other,
        (BaseCoverage::Exact(prev_map), BaseCoverage::Exact(delta_map)) => {
            let mut merged = (**prev_map).clone();
            for (file, incoming) in delta_map.iter() {
                match merged.get(file) {
                    None => {
                        merged.insert(file.clone(), incoming.clone());
                    }
                    Some(existing) => {
                        let mut combined = Vec::with_capacity(existing.len() + incoming.len());
                        let (mut left, mut right) = (0, 0);
                        while left < existing.len() && right < incoming.len() {
                            let next = match existing[left].cmp(&incoming[right]) {
                                std::cmp::Ordering::Less => {
                                    let value = existing[left];
                                    left += 1;
                                    value
                                }
                                std::cmp::Ordering::Greater => {
                                    let value = incoming[right];
                                    right += 1;
                                    value
                                }
                                std::cmp::Ordering::Equal => {
                                    let value = existing[left];
                                    left += 1;
                                    right += 1;
                                    value
                                }
                            };
                            combined.push(next);
                        }
                        combined.extend_from_slice(&existing[left..]);
                        combined.extend_from_slice(&incoming[right..]);
                        merged.insert(file.clone(), Arc::from(combined));
                    }
                }
            }
            BaseCoverage::Exact(Arc::new(merged))
        }
    }
}

fn shrink_grant(grant: &mut Option<MemoryReservation>, retained_bytes: u64) {
    let Some(reservation) = grant.as_mut() else {
        return;
    };
    let target = usize::try_from(retained_bytes).unwrap_or(usize::MAX);
    if reservation.size() > target {
        reservation.shrink(reservation.size() - target);
    }
}

/// Per-file base coverage attached to `FileVisibility`.
#[derive(Clone)]
pub(in crate::query) enum DeltaCoverage {
    None,
    Ordinals(Arc<[u64]>),
    Scan(Hidden),
}

impl QuerySnapshot {
    /// `increment` is `None` for indexed visibility and for an empty delta.
    pub(crate) fn new(view: Arc<ReadView>, increment: Option<Increment>) -> Self {
        Self::captured(view, increment.map_or(Delta::None, Delta::Pinned), None)
    }

    pub(super) fn consolidation(
        view: Arc<ReadView>,
        owner: Arc<super::registry::Registration>,
    ) -> Self {
        Self::captured(view, Delta::None, Some(owner))
    }

    fn captured(
        view: Arc<ReadView>,
        delta: Delta,
        release_owner: Option<Arc<super::registry::Registration>>,
    ) -> Self {
        Self {
            parts: Some(Parts {
                view,
                delta,
                grant: None,
                release_owner,
            }),
        }
    }

    pub(super) fn with_grant(
        mut self,
        grant: datafusion::execution::memory_pool::MemoryReservation,
    ) -> Self {
        if grant.size() > 0 {
            self.parts.as_mut().expect("captured snapshot").grant = Some(grant);
        }
        self
    }

    pub(crate) fn increment(&self) -> Option<&Increment> {
        match &self.parts().delta {
            Delta::Pinned(increment) => Some(increment),
            Delta::None | Delta::Resolved { .. } => None,
        }
    }

    pub(crate) fn view(&self) -> &Arc<ReadView> {
        &self.parts().view
    }

    /// The only constructor of visible-row selections.
    pub(crate) fn visible_rows(&self) -> VisibleRows<'_> {
        VisibleRows {
            parts: self.parts(),
        }
    }

    /// Resolve the complete captured increment on the read blocking pool.
    /// The query owner retains its admission grant until this job completes.
    #[cfg(test)]
    pub(crate) async fn resolve(
        self,
        read: &Handle,
        write: &WriteConfig,
        cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Result<Self, EngineError> {
        self.resolve_measured(read, write, None, cancelled).await
    }

    /// Resolve the captured increment and record blocking-pool queue delay when
    /// a query registration is attached.
    #[cfg(test)]
    pub(crate) async fn resolve_measured(
        mut self,
        read: &Handle,
        write: &WriteConfig,
        registration: Option<Arc<super::registry::Registration>>,
        cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Result<Self, EngineError> {
        if !matches!(self.parts().delta, Delta::Pinned(_)) {
            return Ok(self);
        }
        let write = write.clone();
        let queued_at = std::time::Instant::now();
        read.spawn_blocking(move || {
            if let Some(registration) = &registration {
                registration.record_read_blocking_queue(queued_at.elapsed());
            }
            let parts = self.parts.take().expect("resolution owns snapshot parts");
            let Delta::Pinned(increment) = parts.delta else {
                unreachable!("only pinned snapshots enter resolution");
            };
            let workspace = increment.delta.records().try_fold(0_u64, |sum, raw| {
                sum.checked_add(raw.q_workspace).ok_or_else(memory_error)
            })?;
            let built = snapshot::build_at(
                parts.view.roots(),
                parts.view.schema(),
                parts.view.directories().map(AsRef::as_ref),
                &increment.delta,
                &resolution_budget(&write, workspace),
                &cancelled,
            )
            .map_err(|error| match error {
                EngineError::Closed if cancelled() => EngineError::Cancelled,
                other => other,
            })?;
            let through = increment.delta.interval().1;
            if built.through != through {
                return Err(failure::corrupt("increment resolution did not reach I"));
            }
            let after = parts.view.indexed_csn();
            let tail = parts.view.tail().extend(&increment.delta)?;
            let mut view = (*parts.view).clone();
            let roots = Arc::new(built.roots);
            let coverage = resolve_base_coverage(
                &view,
                &roots,
                after,
                &built.new_keys,
                workspace,
                &cancelled,
            )?;
            let retained_bytes = built
                .retained_bytes
                .saturating_add(coverage.retained_bytes());
            let mut grant = parts.grant;
            shrink_grant(&mut grant, retained_bytes);
            view.roots = roots;
            view.tail = tail;
            view.indexed_csn = through;
            self.parts = Some(Parts {
                view: Arc::new(view),
                delta: Delta::Resolved {
                    coverage,
                    _cached: None,
                },
                grant,
                release_owner: parts.release_owner,
            });
            Ok(self)
        })
        .await
        .map_err(|error| EngineError::ComponentFailed {
            component: "increment resolution",
            reason: error.to_string(),
        })?
    }

    fn parts(&self) -> &Parts {
        self.parts
            .as_ref()
            .expect("snapshot parts are taken only by drop")
    }
}

impl Drop for QuerySnapshot {
    fn drop(&mut self) {
        let Some(mut parts) = self.parts.take() else {
            return;
        };
        // Release the M_query memory reservation synchronously so waiting queries
        // and mutations wake immediately without waiting on the blocking pool.
        drop(parts.grant.take());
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

    /// Write-time bounds for the increment's workspace and retained roots.
    /// Admission reads metadata only; missing reservations indicate corruption.
    pub(crate) fn grant_bytes(&self) -> Result<u64, EngineError> {
        self.delta.records().try_fold(0_u64, |sum, raw| {
            let lease = raw
                .q_lease
                .as_ref()
                .ok_or_else(|| failure::corrupt("increment record without Q reservation"))?;
            sum.checked_add(raw.q_workspace)
                .and_then(|sum| sum.checked_add(lease.amount("Q retained")))
                .ok_or_else(memory_error)
        })
    }
}

/// Lift only batching bounds. Mutation ordering and workspace accounting stay
/// with the index builder; one build must cover the entire captured interval.
fn resolution_budget(write: &WriteConfig, workspace: u64) -> WriteConfig {
    WriteConfig {
        index_max_revisions: usize::MAX,
        index_max_input_bytes: u64::MAX,
        index_cpu_budget: Duration::MAX,
        index_workspace_bytes: workspace,
        ..write.clone()
    }
}

/// Resolve base rows superseded by `(Q, I]` keys absent from `Q` using the
/// local exact PK directory (no remote S3 reads). Falls back to per-file PK
/// scans only when a test fixture lacks full exact directory coverage.
fn resolve_base_coverage(
    view: &ReadView,
    roots: &Arc<IndexSnapshot>,
    after: u64,
    new_keys: &[EncodedKey],
    workspace: u64,
    cancelled: &(impl Fn() -> bool + Send),
) -> Result<BaseCoverage, EngineError> {
    let Some(directories) = view.directories() else {
        return Ok(BaseCoverage::Empty);
    };
    let Some(files) = directories.files.as_ref() else {
        return Ok(BaseCoverage::Empty);
    };
    if files.directory.is_empty() || new_keys.is_empty() {
        return Ok(BaseCoverage::Empty);
    }
    let uncovered = files.has_uncovered_files().map_err(failure::corrupt)?;
    let Some(exact) = directories.exact.as_ref().filter(|_| !uncovered) else {
        return Ok(BaseCoverage::Scan(Hidden {
            roots: roots.clone(),
            after,
        }));
    };
    if exact.identity() != &directories.identity
        || exact.generation() != Generation(directories.generation)
    {
        return Err(failure::corrupt("exact PK version identity"));
    }
    let schema = view.schema();
    let layout = directories.format.layout();
    let codec = KeyCodec::new(schema.limits());
    let mut by_file: BTreeMap<FileKey, Vec<u64>> = BTreeMap::new();
    let mut retained_bytes = 0_u64;
    const LOOKUP_CHUNK: usize = 1024;
    let mut physical = Vec::with_capacity(new_keys.len().min(LOOKUP_CHUNK));
    for chunk in new_keys.chunks(LOOKUP_CHUNK) {
        if cancelled() {
            return Err(EngineError::Cancelled);
        }
        physical.clear();
        let mut chunk_bytes = 0_u64;
        for (index, key) in chunk.iter().enumerate() {
            if index % 256 == 0 && cancelled() {
                return Err(EngineError::Cancelled);
            }
            let encoded = codec
                .physical_primary(schema, layout, key)
                .map_err(failure::corrupt)?;
            chunk_bytes = chunk_bytes
                .checked_add(encoded.as_bytes().len() as u64 + size_of::<EncodedKey>() as u64)
                .filter(|bytes| retained_bytes.saturating_add(*bytes) <= workspace)
                .ok_or_else(memory_error)?;
            physical.push(encoded);
        }
        let lookup_budget = workspace.saturating_sub(retained_bytes.saturating_add(chunk_bytes));
        let found = exact.lookup_batch(&physical, lookup_budget)?;
        if found.len() != physical.len() {
            return Err(failure::corrupt("exact PK result count differs from keys"));
        }
        for location in found.into_iter().flatten() {
            if location.stamp.csn > directories.checkpoint {
                return Err(failure::corrupt("exact PK revision exceeds checkpoint"));
            }
            let root = files
                .domain_root(&location.file)
                .map_err(failure::corrupt)?;
            if location.ordinal >= root.domain().3 || root.cardinality() == root.domain().3 {
                return Err(failure::corrupt("exact PK row domain"));
            }
            let entry = by_file.entry(location.file);
            if matches!(entry, std::collections::btree_map::Entry::Vacant(_)) {
                retained_bytes = retained_bytes
                    .checked_add(size_of::<FileKey>() as u64 + 64)
                    .filter(|bytes| *bytes <= workspace)
                    .ok_or_else(memory_error)?;
            }
            retained_bytes = retained_bytes
                .checked_add(size_of::<u64>() as u64)
                .filter(|bytes| *bytes <= workspace)
                .ok_or_else(memory_error)?;
            entry.or_default().push(location.ordinal);
        }
    }
    if by_file.is_empty() {
        return Ok(BaseCoverage::Empty);
    }
    let finalized: BTreeMap<FileKey, Arc<[u64]>> = by_file
        .into_iter()
        .map(|(file, mut ordinals)| {
            ordinals.sort_unstable();
            ordinals.dedup();
            (file, Arc::from(ordinals))
        })
        .collect();
    Ok(BaseCoverage::Exact(Arc::new(finalized)))
}

/// The increment covers a base PK when its latest version is newer than Q.
#[derive(Clone)]
pub(crate) struct Hidden {
    roots: Arc<IndexSnapshot>,
    after: u64,
}

impl Hidden {
    pub(crate) fn covers(&self, key: &EncodedKey) -> bool {
        self.roots
            .winner(key.as_bytes())
            .is_some_and(|version| version.stamp.csn > self.after)
    }
}

/// One Tail page and its live rows.
#[derive(Clone)]
pub(crate) struct TailPage {
    pub id: MemPageId,
    pub live: Arc<LivePage>,
}

/// Visible rows at Q: base rows not deleted by the persistent selection nor
/// hidden by the in-memory `FileOverlay`, and Tail rows in `live`.
pub(crate) struct VisibleRows<'a> {
    parts: &'a Parts,
}

/// Snapshot row count. Resolved increments can still hide base rows on scan.
#[derive(Clone, Copy)]
pub(crate) struct VisibleCount {
    pub rows: u64,
    pub exact: bool,
}

impl VisibleRows<'_> {
    /// Count from memory only. Persistent deletions and FileOverlay are disjoint.
    pub(crate) fn count(&self) -> Result<VisibleCount, EngineError> {
        let view = &self.parts.view;
        let mut rows = 0_u64;
        if let Some(files) = view.directories().and_then(|dirs| dirs.files.as_ref()) {
            let counts = files.counts().map_err(failure::corrupt)?;
            rows = counts
                .physical_rows
                .checked_sub(counts.deleted_rows)
                .ok_or_else(|| failure::corrupt("durable row count underflow"))?;
            for (key, overlay) in view.roots.overlays() {
                let root = files.domain_root(key).map_err(failure::corrupt)?;
                let deleted = overlay.cardinality();
                if root
                    .domain()
                    .3
                    .checked_sub(root.cardinality())
                    .is_none_or(|remaining| deleted > remaining)
                {
                    return Err(failure::corrupt("visible row count underflow"));
                }
                overlay.validate_domain(&crate::format::row_selection::Domain::from_root(&root))?;
                rows = rows
                    .checked_sub(deleted)
                    .ok_or_else(|| failure::corrupt("visible row count underflow"))?;
            }
        } else if view.roots.overlays().len() != 0 {
            return Err(failure::corrupt("overlay without Base files"));
        }
        for (_, live) in view.roots.live_pages() {
            rows = rows
                .checked_add(live.cardinality())
                .ok_or_else(|| failure::corrupt("visible row count overflow"))?;
        }
        Ok(VisibleCount {
            rows,
            exact: matches!(self.parts.delta, Delta::None),
        })
    }

    /// The visibility of one base file of this snapshot's manifest.
    pub(crate) fn file(&self, file: FileState) -> FileVisibility {
        let key = FileKey::from_file(file.data());
        let overlay = self.parts.view.roots.overlay_for(&key).cloned();
        let delta = match &self.parts.delta {
            Delta::Resolved { coverage, .. } => match coverage {
                BaseCoverage::Empty => DeltaCoverage::None,
                BaseCoverage::Exact(by_file) => match by_file.get(&key) {
                    Some(ordinals) => DeltaCoverage::Ordinals(ordinals.clone()),
                    None => DeltaCoverage::None,
                },
                BaseCoverage::Scan(hidden) => DeltaCoverage::Scan(hidden.clone()),
            },
            Delta::None | Delta::Pinned(_) => DeltaCoverage::None,
        };
        FileVisibility {
            dynamic: self
                .parts
                .view
                .directories
                .as_ref()
                .and_then(|dirs| dirs.files.as_ref())
                .and_then(|files| files.directory.dynamic(key.file_id())),
            updates: self.parts.view.roots.updates(),
            container: crate::index::Container::Base(key),
            schema: self.parts.view.schema.clone(),
            delta,
            directories: self.parts.view.directories.clone(),
            file,
            overlay,
        }
    }

    /// A key absent from private primary has no increment shadow. Check its
    /// persistent deletion selection and overlay without a PK pre-read.
    pub(crate) fn file_for_key(&self, file: FileState) -> FileVisibility {
        let mut visibility = self.file(file);
        visibility.delta = DeltaCoverage::None;
        visibility
    }

    /// Tail pages with live raw-run positions.
    pub(crate) fn tail(&self) -> Vec<TailPage> {
        self.parts
            .view
            .roots
            .live_pages()
            .filter(|(_, live)| live.cardinality() != 0)
            .map(|(&id, live)| TailPage {
                id,
                live: live.clone(),
            })
            .collect()
    }
}

/// What a base scan reads from one file.
#[derive(Clone, Debug)]
pub(crate) enum Visible {
    /// No row is visible. The scan skips the file.
    Nothing,
    /// The rows to read, in original file ordinals.
    Rows(Selection),
}

impl Visible {
    fn from_cached(cached: Option<Selection>) -> Self {
        match cached {
            Some(selection) => Self::Rows(selection),
            None => Self::Nothing,
        }
    }

    fn as_cached(&self) -> Option<Selection> {
        match self {
            Self::Nothing => None,
            Self::Rows(selection) => Some(selection.clone()),
        }
    }

    /// Approximate heap bytes retained by this visible-row selection.
    fn approx_bytes(&self) -> usize {
        match self {
            Self::Nothing | Self::Rows(Selection::All) => size_of::<Self>(),
            Self::Rows(Selection::IncludeByIndex(indices) | Selection::ExcludeByIndex(indices)) => {
                size_of::<Self>() + indices.len() * size_of::<u64>()
            }
            Self::Rows(Selection::IncludeRoaring(bitmap) | Selection::ExcludeRoaring(bitmap)) => {
                size_of::<Self>() + bitmap.serialized_size()
            }
        }
    }
}

/// The inputs of one file's visible-row selection. It owns them, so a scan
/// task can carry it.
#[derive(Clone)]
pub(crate) struct FileVisibility {
    pub(super) dynamic: Option<bytes::Bytes>,
    pub(super) updates: Arc<crate::index::UpdateSegment>,
    pub(super) container: crate::index::Container,
    pub(super) schema: Arc<TableDef>,
    pub(super) delta: DeltaCoverage,
    pub(super) directories: Option<Arc<DirectorySnapshot>>,
    file: FileState,
    overlay: Option<FileOverlay>,
}

#[must_use]
pub(super) struct VisibleSelection {
    selection: Visible,
    _charge: MemoryReservation,
    _pin: Option<crate::query::memory::pins::LogicalPin>,
    _metadata: Option<Arc<crate::query::Metadata<Option<Selection>>>>,
}
impl AsRef<Visible> for VisibleSelection {
    fn as_ref(&self) -> &Visible {
        &self.selection
    }
}

impl FileVisibility {
    pub(in crate::query) fn path_patched(&self, field: u64, names: &[String]) -> bool {
        let path = crate::domain::path::CanonicalPath::new(names.to_vec(), 64).ok();
        let refs = self.file.patches();
        self.updates.affects(&self.container, field, path.as_ref())
            || refs
                .packs()
                .any(|p| p.field() == field && refs.depends(p, path.as_ref()))
    }

    pub(in crate::query) fn field_patched(&self, field: crate::common::schema::FieldId) -> bool {
        self.updates.touches(&self.container, field)
            || self.file.patches().has_blocks(field)
            || self.file.patches().fields().contains(&field)
            || self
                .file
                .patches()
                .legacy(crate::format::LegacyPatch::Dynamic)
                .is_some()
                && self.schema.fields().iter().any(|f| {
                    f.id == field
                        && matches!(f.logical_type, crate::common::schema::LogicalType::Dynamic)
                })
    }

    pub(super) async fn ordinary_selection(
        &self,
        cache: &super::cache::ReadCache,
        registration: &super::registry::Registration,
        blocks: impl Future<Output = Result<Arc<BlockVisibility>, EngineError>>,
    ) -> Result<VisibleSelection, EngineError> {
        let charge = MemoryConsumer::new("file visibility").register(registration.memory());
        let object = self.persistent_flat_only();
        let (selection, metadata) = if let Some(object) = object
            && let Some(hit) = cache.visible(object, registration.memory())?
        {
            registration.record_scan_bytes(object.length());
            (Visible::from_cached((**hit).clone()), Some(hit))
        } else {
            let selection = blocks.await?.selection(&charge)?;
            let metadata = object
                .map(|object| {
                    cache.put_visible(
                        object,
                        selection.as_cached(),
                        selection.approx_bytes(),
                        registration.memory(),
                    )
                })
                .transpose()?;
            (selection, metadata)
        };
        let pin = metadata
            .as_ref()
            .map(|m| m.pin(registration.memory(), Some(&charge)))
            .transpose()?
            .flatten();
        Ok(VisibleSelection {
            selection,
            _charge: charge,
            _metadata: metadata,
            _pin: pin,
        })
    }

    pub(crate) fn file(&self) -> &FileState {
        &self.file
    }

    /// Persistent deletion object when no overlay or `(Q, I]` delta applies.
    fn persistent_flat_only(&self) -> Option<&Arc<crate::storage::analytics::ObjectRef>> {
        if !matches!(self.delta, DeltaCoverage::None) || self.overlay.is_some() {
            return None;
        }
        match self.file.deleted().mode() {
            SelectionMode::Flat(object) => Some(object),
            SelectionMode::None | SelectionMode::All => None,
        }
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
    covered: &[u64],
    charge: &MemoryReservation,
) -> Result<Visible, EngineError> {
    let upper = usize::try_from(rows / 2)
        .ok()
        .and_then(|rows| rows.checked_mul(size_of::<u64>()))
        .ok_or_else(memory_error)?;
    charge.try_grow(upper).map_err(|_| memory_error())?;
    let mut count = 0;
    walk_deleted(rows, deleted, overlay, covered, |_| count += 1)?;
    if count == rows {
        charge.shrink(upper);
        return Ok(Visible::Nothing);
    }
    let include = count > rows - count;
    let selected = if include { rows - count } else { count };
    let mut indices = Vec::with_capacity(selected as usize);
    let mut next = 0;
    walk_deleted(rows, deleted, overlay, covered, |ordinal| {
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
    covered: &[u64],
    mut visit: impl FnMut(u64),
) -> Result<(), EngineError> {
    let mut persistent = deleted.iter().peekable();
    let mut recent = overlay
        .into_iter()
        .flat_map(|overlay| overlay.page_numbers())
        .peekable();
    if covered.last().is_some_and(|ordinal| *ordinal >= rows)
        || covered.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(failure::corrupt("covered row domain/order"));
    }
    let mut covered = covered.iter().copied().peekable();
    loop {
        let number = [
            persistent.peek().map(|(number, _)| **number),
            recent.peek().copied(),
            covered.peek().map(|row| row / SELECTION_PAGE_ROWS as u64),
        ]
        .into_iter()
        .flatten()
        .min();
        let Some(number) = number else { break };
        let (start, end) = format::selection_span(rows, number).map_err(failure::corrupt)?;
        let mut words = [0u64; SELECTION_PAGE_ROWS / 64];
        if persistent.peek().is_some_and(|(page, _)| **page == number) {
            let mut set = |offset: u64| {
                words[offset as usize / 64] |= 1 << (offset % 64);
            };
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
        if recent.peek() == Some(&number) {
            recent.next();
            if let Some(file) = overlay {
                file.merge_page(number, 0, &mut words);
            }
        }
        while covered.peek().is_some_and(|ordinal| *ordinal < end) {
            let offset = covered.next().expect("peeked covered ordinal") - start;
            words[offset as usize / 64] |= 1 << (offset % 64);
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
mod tests;

#[cfg(test)]
mod increment_tests;
#[cfg(test)]
pub(in crate::query) use increment_tests::empty_snapshot;

impl crate::query::memory::QueryMemory {
    /// Reserve the captured increment together with all executing operator minima.
    pub(crate) async fn admit(
        &self,
        view: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        registration: &crate::query::registry::Registration,
        instances: u64,
        mut capture: impl FnMut() -> Result<QuerySnapshot, EngineError>,
    ) -> Result<(QuerySnapshot, crate::query::memory::MemoryGrant), EngineError> {
        self.reserve_snapshot(view, registration, instances, || {
            let snapshot = capture()?;
            let bytes = snapshot
                .increment()
                .map_or(Ok(0), |increment| increment.grant_bytes())?;
            Ok((snapshot, bytes))
        })
        .await
    }
}
