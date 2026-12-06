//! Sealed analytical Tail micro-blocks and on-demand virtual Dynamic column cache.
//!
//! Uncheckpointed rows in `(C, Q]` arrive as small write batches (typically 100 rows).
//! Once a fixed 64-revision window `[start_rev..=end_rev]` is fully indexed (`end_rev <= Q`),
//! its raw payloads are immutable for `(LogIdentity, anchor_run)`. Coalescing that window once
//! into a contiguous `RecordBatch` and caching extracted `VirtualDynamicColumn` arrays
//! eliminates repeated per-query micro-batch concatenation and binary Variant decoding
//! without retaining any `RawRecord` or `q_lease` references.
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use arrow_select::{concat, take};

use crate::common::identity::{LogIdentity, RunId};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::RecordBody;
use crate::query::dynamic::extract::{self as dynamic_extract, VirtualDynamicColumn};
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::filter::ScanFilter;
use crate::storage::runs::TailBounds;

/// Number of contiguous revisions coalesced into one sealed analytical Tail block.
pub(in crate::query) const BLOCK_REVISIONS: u64 = 64;

/// Maximum rows coalesced into a single sealed block to keep memory and take vectors bounded.
const MAX_BLOCK_ROWS: usize = 16_384;

/// Minimum surviving rows (or 25% of block) to amortize full-block virtual Dynamic caching.
const CACHE_FILL_MIN_ROWS: usize = 256;

/// Identity of one sealed 64-revision Tail window in one memory domain.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct TailBlockKey {
    pub identity: LogIdentity,
    /// `RunId` of `start_rev`, distinguishing memory incarnations after WAL recovery.
    pub anchor_run: RunId,
    pub block_index: u64,
}

impl TailBlockKey {
    pub(in crate::query) fn revision_range(block_index: u64) -> Option<(u64, u64)> {
        let start = block_index.checked_mul(BLOCK_REVISIONS)?.checked_add(1)?;
        let end = start.checked_add(BLOCK_REVISIONS - 1)?;
        Some((start, end))
    }

    pub(in crate::query) fn block_for_revision(revision: u64) -> Option<u64> {
        revision
            .checked_sub(1)
            .map(|offset| offset / BLOCK_REVISIONS)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct VirtualColumnKey {
    source_index: usize,
    path_text: String,
    target_type: DataType,
}

impl VirtualColumnKey {
    fn from_spec(spec: &VirtualDynamicColumn) -> Self {
        Self {
            source_index: spec.source_index,
            path_text: spec.path_text.clone(),
            target_type: spec.target_type.clone(),
        }
    }
}

/// Contiguous row range of one `RawRecord` inside a `SealedTailBlock`.
#[derive(Clone, Copy, Debug)]
pub(in crate::query) struct RevisionSpan {
    pub revision: u64,
    pub run: RunId,
    pub start_row: u32,
}

/// Immutable coalesced batch of one sealed 64-revision window plus lazily extracted virtual columns.
pub(in crate::query) struct SealedTailBlock {
    key: TailBlockKey,
    batch: RecordBatch,
    bounds: TailBounds,
    spans: Box<[RevisionSpan]>,
    virtuals: Mutex<HashMap<VirtualColumnKey, ArrayRef>>,
    base_bytes: usize,
}

impl SealedTailBlock {
    pub(in crate::query) fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    pub(in crate::query) fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    pub(in crate::query) fn may_match(&self, filter: &ScanFilter) -> bool {
        !filter.has_bound_checks() || filter.may_match_bounds(&self.bounds)
    }

    pub(in crate::query) fn span_for(&self, revision: u64) -> Option<RevisionSpan> {
        self.spans
            .binary_search_by_key(&revision, |span| span.revision)
            .ok()
            .map(|idx| self.spans[idx])
    }

    /// Gather one real column for either the full block (`rows == None`) or selected row offsets.
    pub(in crate::query) fn select_column(
        &self,
        col_idx: usize,
        rows: Option<&[u64]>,
    ) -> Result<ArrayRef, EngineError> {
        let column = self
            .batch
            .columns()
            .get(col_idx)
            .ok_or_else(|| failure::corrupt("Tail column outside sealed block"))?;
        select_rows(column, rows)
    }

    /// Return a virtual Dynamic column for `rows` (`None` = full block), reusing cached
    /// whole-block extractions when available and caching cold paths when amortized.
    /// Returns `(array, newly_extracted_rows)` where `newly_extracted_rows > 0` means
    /// binary Variant decoding ran during this call.
    pub(in crate::query) fn virtual_column(
        &self,
        cache: &TailCache,
        spec: &VirtualDynamicColumn,
        rows: Option<&[u64]>,
        needed_rows: usize,
    ) -> Result<(ArrayRef, u64), EngineError> {
        let key = VirtualColumnKey::from_spec(spec);
        {
            let map = self.virtuals.lock().map_err(|_| poisoned())?;
            if let Some(cached) = map.get(&key) {
                return Ok((select_rows(cached, rows)?, 0));
            }
        }
        let total = self.batch.num_rows();
        let amortize = total > 0
            && (needed_rows >= CACHE_FILL_MIN_ROWS || needed_rows.saturating_mul(4) >= total);
        if amortize {
            let source = self
                .batch
                .columns()
                .get(spec.source_index)
                .ok_or_else(|| failure::corrupt("Tail virtual Dynamic source outside block"))?;
            let extracted = dynamic_extract::extract_from_unshredded(source, spec)?;
            let added_bytes = extracted.get_array_memory_size();
            let full = cache.admit_virtual(self, key, extracted, added_bytes)?;
            let decoded_rows = total as u64;
            return Ok((select_rows(&full, rows)?, decoded_rows));
        }
        let sliced = self.select_column(spec.source_index, rows)?;
        let extracted = dynamic_extract::extract_from_unshredded(&sliced, spec)?;
        Ok((extracted, needed_rows as u64))
    }

    fn total_bytes(&self) -> usize {
        let virtual_bytes = self
            .virtuals
            .lock()
            .map(|map| {
                map.values()
                    .map(|array| array.get_array_memory_size())
                    .sum::<usize>()
            })
            .unwrap_or(0);
        self.base_bytes.saturating_add(virtual_bytes)
    }
}

fn select_rows(array: &ArrayRef, rows: Option<&[u64]>) -> Result<ArrayRef, EngineError> {
    match rows {
        Some(rows) => {
            let indices = UInt64Array::from_iter_values(rows.iter().copied());
            take::take(array.as_ref(), &indices, None).map_err(failure::corrupt)
        }
        None => Ok(array.clone()),
    }
}

struct CacheState {
    entries: HashMap<TailBlockKey, Arc<SealedTailBlock>>,
    order: VecDeque<TailBlockKey>,
    last_evicted: HashMap<LogIdentity, u64>,
    bytes: usize,
}

/// Byte-bounded database-wide cache of immutable sealed Tail micro-blocks.
pub(in crate::query) struct TailCache {
    capacity_bytes: usize,
    state: Mutex<CacheState>,
    entry_count: AtomicUsize,
}

impl TailCache {
    pub(in crate::query) fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            state: Mutex::new(CacheState {
                entries: HashMap::new(),
                order: VecDeque::new(),
                last_evicted: HashMap::new(),
                bytes: 0,
            }),
            entry_count: AtomicUsize::new(0),
        }
    }

    pub(in crate::query) fn is_enabled(&self) -> bool {
        self.capacity_bytes > 0
    }

    /// Return whether `revision` lies inside a sealed 64-revision window of `snapshot`.
    pub(in crate::query) fn is_sealed_revision(
        &self,
        snapshot: &QuerySnapshot,
        revision: u64,
    ) -> bool {
        if !self.is_enabled() {
            return false;
        }
        let Some(block_index) = TailBlockKey::block_for_revision(revision) else {
            return false;
        };
        let Some((start_rev, end_rev)) = TailBlockKey::revision_range(block_index) else {
            return false;
        };
        let view = snapshot.view();
        start_rev > view.checkpoint() && end_rev <= view.queryable()
    }

    /// Evict sealed blocks fully covered by an advanced checkpoint `C`.
    pub(in crate::query) fn evict_before(
        &self,
        identity: &LogIdentity,
        checkpoint: u64,
    ) -> Result<(), EngineError> {
        if !self.is_enabled() || checkpoint == 0 || self.entry_count.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let mut dropped = Vec::new();
        {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if state
                .last_evicted
                .get(identity)
                .is_some_and(|&prev| checkpoint <= prev)
            {
                return Ok(());
            }
            state.last_evicted.insert(identity.clone(), checkpoint);
            let mut remaining = VecDeque::with_capacity(state.order.len());
            while let Some(key) = state.order.pop_front() {
                let stale = &key.identity == identity
                    && TailBlockKey::revision_range(key.block_index)
                        .is_some_and(|(_, end)| end <= checkpoint);
                if stale {
                    if let Some(block) = state.entries.remove(&key) {
                        state.bytes = state.bytes.saturating_sub(block.total_bytes());
                        dropped.push(block);
                    }
                } else {
                    remaining.push_back(key);
                }
            }
            state.order = remaining;
            self.entry_count
                .store(state.entries.len(), Ordering::Relaxed);
        }
        drop(dropped);
        Ok(())
    }

    /// Look up or build the sealed 64-revision block covering `revision` if eligible.
    /// Returns `Ok(None)` when the window is unsealed, exceeds bounds, or contains schema changes.
    pub(in crate::query) fn get_or_build(
        &self,
        snapshot: &QuerySnapshot,
        revision: u64,
    ) -> Result<Option<Arc<SealedTailBlock>>, EngineError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let Some(block_index) = TailBlockKey::block_for_revision(revision) else {
            return Ok(None);
        };
        let Some((start_rev, end_rev)) = TailBlockKey::revision_range(block_index) else {
            return Ok(None);
        };
        let view = snapshot.view();
        if start_rev <= view.checkpoint() || end_rev > view.queryable() {
            return Ok(None);
        }
        let Some(anchor) = view.tail().record(start_rev) else {
            return Ok(None);
        };
        let key = TailBlockKey {
            identity: view.identity().clone(),
            anchor_run: anchor.run,
            block_index,
        };
        {
            let state = self.state.lock().map_err(|_| poisoned())?;
            if let Some(existing) = state.entries.get(&key) {
                return Ok(Some(existing.clone()));
            }
        }
        let Some(built) = build_block(snapshot, key.clone(), start_rev, end_rev)? else {
            return Ok(None);
        };
        self.admit_block(built).map(Some)
    }

    fn admit_block(
        &self,
        built: Arc<SealedTailBlock>,
    ) -> Result<Arc<SealedTailBlock>, EngineError> {
        let key = built.key.clone();
        let block_bytes = built.base_bytes;
        if block_bytes > self.capacity_bytes {
            return Ok(built);
        }
        let mut evicted = Vec::new();
        let chosen = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if let Some(existing) = state.entries.get(&key) {
                existing.clone()
            } else {
                state.bytes = state.bytes.saturating_add(block_bytes);
                state.entries.insert(key.clone(), built.clone());
                state.order.push_back(key);
                evict_over_capacity(&mut state, self.capacity_bytes, &mut evicted);
                self.entry_count
                    .store(state.entries.len(), Ordering::Relaxed);
                built
            }
        };
        drop(evicted);
        Ok(chosen)
    }

    /// The state lock serializes publication and eviction. A virtual map is always
    /// locked second. An evicted block can still serve its existing query.
    fn admit_virtual(
        &self,
        block: &SealedTailBlock,
        key: VirtualColumnKey,
        column: ArrayRef,
        bytes: usize,
    ) -> Result<ArrayRef, EngineError> {
        let mut evicted = Vec::new();
        {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if !state
                .entries
                .get(&block.key)
                .is_some_and(|resident| std::ptr::eq(resident.as_ref(), block))
                || block.total_bytes().saturating_add(bytes) > self.capacity_bytes
            {
                return Ok(column);
            }
            let mut virtuals = block.virtuals.lock().map_err(|_| poisoned())?;
            if let Some(existing) = virtuals.get(&key) {
                return Ok(existing.clone());
            }
            virtuals.insert(key, column.clone());
            drop(virtuals);
            state.bytes += bytes;
            evict_over_capacity(&mut state, self.capacity_bytes, &mut evicted);
            self.entry_count
                .store(state.entries.len(), Ordering::Relaxed);
        }
        Ok(column)
    }
}

fn evict_over_capacity(
    state: &mut CacheState,
    capacity_bytes: usize,
    evicted: &mut Vec<Arc<SealedTailBlock>>,
) {
    while state.bytes > capacity_bytes {
        let oldest = state
            .order
            .pop_front()
            .expect("resident bytes have an eviction key");
        if let Some(block) = state.entries.remove(&oldest) {
            state.bytes -= block.total_bytes();
            evicted.push(block);
        }
    }
}

fn build_block(
    snapshot: &QuerySnapshot,
    key: TailBlockKey,
    start_rev: u64,
    end_rev: u64,
) -> Result<Option<Arc<SealedTailBlock>>, EngineError> {
    let tail = snapshot.view().tail();
    let mut batches: Vec<&RecordBatch> = Vec::with_capacity(BLOCK_REVISIONS as usize);
    let mut bounds_list: Vec<&TailBounds> = Vec::with_capacity(BLOCK_REVISIONS as usize);
    let mut spans = Vec::with_capacity(BLOCK_REVISIONS as usize);
    let mut total_rows = 0usize;
    let mut schema: Option<SchemaRef> = None;

    for revision in start_rev..=end_rev {
        let Some(raw) = tail.record(revision) else {
            return Ok(None);
        };
        let payload = match &raw.record.body {
            RecordBody::Data { payload, .. } => payload.as_ref(),
            RecordBody::Schema { .. } => None,
        };
        let Some(payload) = payload else {
            continue;
        };
        let rows = payload.num_rows();
        if rows == 0 {
            continue;
        }
        let next_total = total_rows.saturating_add(rows);
        if next_total > MAX_BLOCK_ROWS {
            return Ok(None);
        }
        if let Some(expected_schema) = &schema {
            if payload.schema().as_ref() != expected_schema.as_ref() {
                return Ok(None);
            }
        } else {
            schema = Some(payload.schema());
        }
        let Some(bounds) = raw.tail_bounds() else {
            return Ok(None);
        };
        spans.push(RevisionSpan {
            revision,
            run: raw.run,
            start_row: u32::try_from(total_rows)
                .map_err(|_| failure::corrupt("Tail block rows"))?,
        });
        batches.push(payload);
        bounds_list.push(bounds);
        total_rows = next_total;
    }

    let Some(schema) = schema else {
        return Ok(None);
    };
    let Some(bounds) = TailBounds::merge(bounds_list.into_iter()) else {
        return Ok(None);
    };
    let batch = concat::concat_batches(&schema, batches).map_err(failure::corrupt)?;
    let base_bytes = batch
        .get_array_memory_size()
        .saturating_add(spans.len() * size_of::<RevisionSpan>())
        .saturating_add(256);

    Ok(Some(Arc::new(SealedTailBlock {
        key,
        batch,
        bounds,
        spans: spans.into_boxed_slice(),
        virtuals: Mutex::new(HashMap::new()),
        base_bytes,
    })))
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "tail block cache",
        reason: "cache state unavailable".into(),
    }
}

#[cfg(test)]
#[test]
fn oversized_virtual_result_stays_outside_resident_tail_budget() {
    use arrow_array::Int32Array;
    use arrow_schema::Schema;
    let key = TailBlockKey {
        identity: LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
        anchor_run: RunId::fresh(),
        block_index: 0,
    };
    let cache = TailCache::new(128);
    let block = Arc::new(SealedTailBlock {
        key: key.clone(),
        batch: RecordBatch::new_empty(Arc::new(Schema::empty())),
        bounds: TailBounds {
            columns: Vec::new(),
        },
        spans: Box::default(),
        virtuals: Mutex::default(),
        base_bytes: 96,
    });
    cache.admit_block(block.clone()).unwrap();
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(0..128));
    let key = VirtualColumnKey {
        source_index: 0,
        path_text: "$.x".into(),
        target_type: DataType::Int32,
    };
    let result = cache
        .admit_virtual(&block, key, column.clone(), column.get_array_memory_size())
        .unwrap();
    assert!(Arc::ptr_eq(&result, &column));
    assert!(block.virtuals.lock().unwrap().is_empty());
    assert_eq!(block.total_bytes(), 96);
}
