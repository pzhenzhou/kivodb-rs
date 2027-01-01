//! Sealed analytical Tail micro-blocks and on-demand virtual Dynamic column cache.
//!
//! Uncheckpointed rows in `(C, Q]` arrive as small write batches (typically 100 rows).
//! Once a fixed 64-commit window `[start_rev..=end_rev]` is fully indexed (`end_rev <= Q`),
//! its raw payloads are immutable for `(TableHistory, anchor_run)`. Coalescing that window once
//! into a contiguous `RecordBatch` and caching extracted `VirtualDynamicColumn` arrays
//! eliminates repeated per-query micro-batch concatenation and binary Variant decoding
//! without retaining any `RawRecord` or `q_lease` references.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{Array, ArrayRef};
use arrow_schema::SchemaRef;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};

use super::{Rows, TailMemory, memory as stage_memory};
use crate::common::identity::CommitSeq;
#[cfg(test)]
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::CommitBody;
use crate::index::{Container, LeafPlan};
use crate::query::cache::columns::{BorrowedColumn, PhysicalColumn};
use crate::query::cache::store::{CacheKey as Key, CacheValue as Value, Store};
use crate::query::cache::strings;
use crate::query::cache::tail_block::{BorrowedTail, RevisionSpan, TailField};
pub(in crate::query) use crate::query::cache::tail_block::{SealedTailBlock, TailBlockKey};
use crate::query::dynamic::extract::{self, VirtualDynamicColumn};
use crate::query::error;
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::filter::ScanFilter;
use crate::storage::runs::TailBounds;

/// Number of contiguous revisions coalesced into one sealed analytical Tail block.
pub(in crate::query) const BLOCK_REVISIONS: u64 = 64;

/// Maximum rows coalesced into a single sealed block to bound column and bitmap allocations.
const MAX_BLOCK_ROWS: usize = 8192;

/// Minimum surviving rows (or 25% of block) to amortize full-block virtual Dynamic caching.
const CACHE_FILL_MIN_ROWS: usize = 256;

impl TailBlockKey {
    pub(in crate::query) fn csn_range(block_index: u64) -> Option<(u64, u64)> {
        let start = block_index.checked_mul(BLOCK_REVISIONS)?.checked_add(1)?;
        let end = start.checked_add(BLOCK_REVISIONS - 1)?;
        Some((start, end))
    }

    pub(in crate::query) fn block_for_csn(csn: CommitSeq) -> Option<u64> {
        csn.checked_sub(1).map(|offset| offset / BLOCK_REVISIONS)
    }
}

impl SealedTailBlock {
    pub(in crate::query) fn num_rows(&self) -> usize {
        self.rows
    }

    pub(in crate::query) fn num_columns(&self) -> usize {
        self.columns
    }

    pub(in crate::query) fn may_match(
        &self,
        filter: &ScanFilter,
        view: &crate::visibility::ReadView,
    ) -> bool {
        !filter.has_bound_checks()
            || filter.may_match_bounds(&self.bounds, view, self.spans.iter().map(|s| s.csn))
    }

    pub(in crate::query) fn span_for(&self, csn: CommitSeq) -> Option<RevisionSpan> {
        self.spans
            .binary_search_by_key(&csn, |span| span.csn)
            .ok()
            .map(|idx| self.spans[idx])
    }
}

pub(super) enum SealedColumn {
    Cached(BorrowedColumn),
    Owned(ArrayRef),
}

impl SealedColumn {
    pub(super) fn part(&self) -> &ArrayRef {
        match self {
            Self::Cached(column) => column.part(0),
            Self::Owned(array) => array,
        }
    }

    pub(super) fn select(
        &self,
        rows: &Rows,
        mem: &TailMemory,
        multiple: bool,
    ) -> Result<ArrayRef, EngineError> {
        match self {
            Self::Cached(column) => rows.cached(column, mem, multiple),
            Self::Owned(array) => rows.apply(array, mem),
        }
    }
}

pub(super) struct SealedRead<'a> {
    pub block: &'a SealedTailBlock,
    pub cache: &'a TailCache,
    pub snapshot: &'a QuerySnapshot,
    pub pool: &'a Arc<dyn MemoryPool>,
    pub mem: &'a TailMemory,
}

impl SealedRead<'_> {
    fn slot(&self, index: usize, path: Vec<String>, target: arrow_schema::DataType) -> Key {
        let source = self.snapshot.view().schema().fields()[index].id;
        Key::TailPath(
            self.block.key.clone(),
            TailField {
                source,
                path,
                target,
            },
        )
    }

    fn clean_column(&self, index: usize) -> Result<SealedColumn, EngineError> {
        let tail = self.snapshot.view().tail();
        let array = |span: &RevisionSpan| {
            let raw = tail
                .record(span.csn)
                .filter(|raw| raw.run == span.run)
                .ok_or_else(|| failure::corrupt("missing sealed Tail record"))?;
            let CommitBody::Data {
                payload: Some(batch),
                ..
            } = &raw.record.body
            else {
                return Err(failure::corrupt("missing sealed Tail payload"));
            };
            batch
                .columns()
                .get(index)
                .map(|a| a.slice(span.source_start as usize, span.len as usize))
                .ok_or_else(|| failure::corrupt("sealed Tail projection"))
        };
        let first = self
            .block
            .spans
            .first()
            .ok_or_else(|| failure::corrupt("empty sealed Tail"))?;
        let target = array(first)?.data_type().clone();
        let slot = self.slot(index, Vec::new(), target);
        self.cache.field(slot, self.pool, || {
            let parts = self
                .block
                .spans
                .iter()
                .map(array)
                .collect::<Result<Vec<_>, _>>()?;
            self.mem.assemble(&parts)
        })
    }

    pub(super) fn column(&self, index: usize) -> Result<SealedColumn, EngineError> {
        let physical = self.clean_column(index)?;
        let view = self.snapshot.view();
        let updates = view.roots().updates();
        let field = view.schema().fields()[index].id;
        if !self.patched(index) {
            return Ok(physical);
        }
        let mut parts = Vec::with_capacity(self.block.spans.len());
        for span in &self.block.spans {
            let part = physical
                .part()
                .slice(span.start_row as usize, span.len as usize);
            parts.push(updates.overlay_range(
                field,
                &Container::Tail(span.csn),
                part,
                span.source_start..span.source_start + u64::from(span.len),
            )?);
        }
        Ok(SealedColumn::Owned(self.mem.assemble(&parts)?))
    }

    fn patched(&self, index: usize) -> bool {
        let view = self.snapshot.view();
        let updates = view.roots().updates();
        let field = view.schema().fields()[index].id;
        self.block
            .spans
            .iter()
            .any(|s| updates.touches(&Container::Tail(s.csn), field))
    }

    pub(super) fn virtual_column(
        &self,
        spec: &VirtualDynamicColumn,
        rows: &Rows,
    ) -> Result<(ArrayRef, u64), EngineError> {
        let needed = rows.count();
        let view = self.snapshot.view();
        let updates = view.roots().updates();
        let field = view.schema().fields()[spec.source_index].id;
        let path = spec.member_path();
        let selected = |span: &RevisionSpan| rows.slice(span.start_row as usize, span.len as usize);
        // At most one span per revision. Plans cannot escape this pinned view.
        let mut slots = [LeafPlan::Clean; BLOCK_REVISIONS as usize];
        let plans = slots
            .get_mut(..self.block.spans.len())
            .ok_or_else(|| failure::corrupt("sealed Tail span count"))?;
        if spec.json_root()
            || self
                .block
                .spans
                .iter()
                .zip(plans.iter_mut())
                .any(|(span, plan)| {
                    if selected(span).count() != 0 {
                        *plan = updates.leaf_plan(&Container::Tail(span.csn), field, path.as_ref());
                    }
                    *plan == LeafPlan::Document
                })
        {
            let source = self.column(spec.source_index)?;
            let selected = source.select(rows, self.mem, true)?;
            return Ok((self.mem.extract(&selected, spec)?, needed as u64));
        }
        // Only typed paths can reach the sealed field cache. JSON above
        // is rendered on the final selection, including both filter stages.
        debug_assert!(!spec.json_root());
        let clean = plans.iter().all(|p| *p == LeafPlan::Clean);
        let mut extracted_rows = 0;
        let slot = self.slot(
            spec.source_index,
            spec.field_names.clone(),
            spec.target_type.clone(),
        );
        let full = if let Some(hit) = self.cache.hit(&slot, self.pool)? {
            SealedColumn::Cached(hit)
        } else if needed < CACHE_FILL_MIN_ROWS
            && needed.saturating_mul(4) < self.block.rows
            && clean
        {
            let source = self.clean_column(spec.source_index)?;
            let _space = self.mem.reserve(rows.gather_bound(source.part())?)?;
            let input = rows.gather(source.part(), false)?;
            return Ok((self.mem.extract(&input, spec)?, needed as u64));
        } else {
            self.cache.field(slot, self.pool, || {
                let source = self.clean_column(spec.source_index)?;
                extracted_rows = self.block.rows as u64;
                self.mem.extract(source.part(), spec)
            })?
        };
        if clean {
            return Ok((full.select(rows, self.mem, true)?, extracted_rows));
        }

        let staging = self.mem.window();
        let mut parts = Vec::with_capacity(self.block.spans.len());
        for (span, &plan) in self.block.spans.iter().zip(plans.iter()) {
            let span_rows = selected(span);
            if span_rows.count() == 0 {
                continue;
            }
            let clean = full
                .part()
                .slice(span.start_row as usize, span.len as usize);
            staging.scratch(span_rows.predicate_bound() + span_rows.gather_bound(&clean)?)?;
            let part = span_rows.gather(&clean, false)?;
            let container = Container::Tail(span.csn);
            if plan == LeafPlan::Clean {
                parts.push(part);
                continue;
            }
            // Charge the typed scatter and the replacement take before either runs.
            let bytes = if plan == LeafPlan::Replacements {
                updates
                    .patched_rows(field, &container)
                    .filter(|(row, _, _)| {
                        (span.source_start..span.source_start + u64::from(span.len)).contains(row)
                            && span_rows.contains((*row - span.source_start) as usize)
                    })
                    .fold(stage_memory::value_bytes(&part)?, |size, (_, values, i)| {
                        size.saturating_add(crate::storage::analytics::ceiling::contribution(
                            values,
                            i,
                            i + 1,
                        ) as usize)
                    })
            } else {
                updates
                    .member_rows(&container, field)
                    .filter(|(row, p, _, _)| {
                        Some(*p) == path.as_ref()
                            && (span.source_start..span.source_start + u64::from(span.len))
                                .contains(row)
                            && span_rows.contains((*row - span.source_start) as usize)
                    })
                    .fold(
                        stage_memory::value_bytes(&part)?,
                        |size, (_, _, cell, _)| {
                            let payload = cell.value.as_ref().map_or(0, |(a, i)| {
                                crate::storage::analytics::ceiling::contribution(
                                    a,
                                    *i as usize,
                                    *i as usize + 1,
                                ) as usize
                            });
                            size.saturating_add(64).saturating_add(payload)
                        },
                    )
            };
            staging.scratch(stage_memory::allocation(bytes, &part))?;
            let (result, count) = extract::overlay_leaf(
                &updates,
                field,
                &container,
                part,
                span_rows.ordinals(span.source_start),
                spec,
                path.as_ref().filter(|_| plan == LeafPlan::Member),
            )?;
            extracted_rows += count as u64;
            parts.push(result);
        }
        Ok((self.mem.assemble(&parts)?, extracted_rows))
    }
}

// Only a physically leased block can be shared across query pools.
type TailFlight = Arc<OnceLock<Result<Option<BorrowedColumn>, EngineError>>>;

pub(in crate::query) struct TailCache {
    store: Arc<Store>,
    flights: Mutex<HashMap<Key, TailFlight>>,
    #[cfg(test)]
    joined: Mutex<Option<Arc<std::sync::Barrier>>>,
}

impl TailCache {
    #[cfg(test)]
    pub(in crate::query) async fn new(capacity: usize) -> Self {
        Self::shared(Store::memory_only(capacity).await)
    }

    pub(in crate::query) fn shared(store: Arc<Store>) -> Self {
        Self {
            store,
            flights: Mutex::default(),
            #[cfg(test)]
            joined: Mutex::default(),
        }
    }

    pub(in crate::query) fn is_enabled(&self) -> bool {
        self.store.capacity > 0 && self.store.tiers().is_some()
    }

    /// Return whether `revision` lies inside a sealed 64-commit window of `snapshot`.
    pub(in crate::query) fn is_sealed_commit(
        &self,
        snapshot: &QuerySnapshot,
        csn: CommitSeq,
    ) -> bool {
        if !self.is_enabled() {
            return false;
        }
        let Some(block_index) = TailBlockKey::block_for_csn(csn) else {
            return false;
        };
        let Some((start_rev, end_rev)) = TailBlockKey::csn_range(block_index) else {
            return false;
        };
        let view = snapshot.view();
        start_rev > view.checkpoint_csn() && end_rev <= view.indexed_csn()
    }

    /// Look up or build the sealed 64-revision block covering `revision` if eligible.
    /// Returns `Ok(None)` when the window is unsealed, exceeds bounds, or contains schema changes.
    pub(in crate::query) fn get_or_build(
        &self,
        snapshot: &QuerySnapshot,
        csn: CommitSeq,
        ordinal: u64,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<BorrowedTail>, EngineError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let Some(block_index) = TailBlockKey::block_for_csn(csn) else {
            return Ok(None);
        };
        let Some((start_rev, end_rev)) = TailBlockKey::csn_range(block_index) else {
            return Ok(None);
        };
        let view = snapshot.view();
        if start_rev <= view.checkpoint_csn() || end_rev > view.indexed_csn() {
            return Ok(None);
        }
        let Some(anchor) = view.tail().record(start_rev) else {
            return Ok(None);
        };
        let mut position = ordinal;
        for prev in start_rev..csn {
            let Some(raw) = view.tail().record(prev) else {
                return Ok(None);
            };
            if let CommitBody::Data {
                payload: Some(payload),
                mutations,
                ..
            } = &raw.record.body
                && !mutations
                    .first()
                    .is_some_and(|m| m.kind == crate::domain::record::MutationKind::Patch)
            {
                position = position
                    .checked_add(payload.num_rows() as u64)
                    .ok_or_else(|| failure::corrupt("sealed Tail row count"))?;
            }
        }
        let key = TailBlockKey {
            identity: view.identity().clone(),
            anchor_run: anchor.run,
            block_index,
            row_block: position / MAX_BLOCK_ROWS as u64,
        };
        if let Some(Value::Tail(existing)) = self.store.get(&Key::Tail(key.clone())) {
            return existing.borrow(pool).map(Some);
        }
        let Some(built) = build_block(snapshot, key.clone(), start_rev, end_rev)? else {
            return Ok(None);
        };
        let weight = built.weight();
        if weight > self.store.entry_limit() {
            return Ok(None);
        }
        let block = Arc::new(SealedTailBlock {
            pins: Some(self.store.pins(weight)),
            ..built
        });
        let borrowed = block.borrow(pool)?;
        self.store.insert(Key::Tail(key), Value::Tail(block));
        Ok(Some(borrowed))
    }

    fn hit(
        &self,
        key: &Key,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        self.store.borrow_column(key, pool)
    }

    #[cfg(test)]
    fn next_waiter(&self) -> Arc<std::sync::Barrier> {
        let joined = Arc::new(std::sync::Barrier::new(2));
        *self.joined.lock().unwrap() = Some(joined.clone());
        joined
    }

    fn field(
        &self,
        key: Key,
        pool: &Arc<dyn MemoryPool>,
        mut build: impl FnMut() -> Result<ArrayRef, EngineError>,
    ) -> Result<SealedColumn, EngineError> {
        if let Some(array) = self.hit(&key, pool)? {
            return Ok(SealedColumn::Cached(array));
        }
        // Fills run synchronously without waiting for I/O or quotas.
        // Virtual fills depend only on declared columns.
        let mut compact = || -> Result<ArrayRef, EngineError> {
            let array = build()?;
            if !matches!(
                array.data_type(),
                arrow_schema::DataType::Utf8
                    | arrow_schema::DataType::Utf8View
                    | arrow_schema::DataType::BinaryView
            ) {
                return Ok(array);
            }
            let reserve = MemoryConsumer::new("Tail private views").register(pool);
            let bytes = stage_memory::value_bytes(&array)?.saturating_add(
                if array.data_type() == &arrow_schema::DataType::Utf8 {
                    array.len().saturating_mul(16)
                } else {
                    0
                },
            );
            reserve
                .try_grow(stage_memory::allocation(bytes, &array))
                .map_err(error::from_datafusion)?;
            let private = strings::private_strings(array)?;
            let compact = arrow_array::make_array(strings::compact_views(private.into_data())?);
            // A refused fill can escape directly. Its new descriptors and arenas
            // keep this reservation. GC can reuse validity and inline descriptors.
            let actual = compact.get_array_memory_size();
            reserve.try_resize(actual).map_err(error::from_datafusion)?;
            let owner = Arc::new(std::panic::AssertUnwindSafe(reserve));
            crate::storage::pin_data(compact.into_data(), &mut |_| Ok(owner.clone()))
                .map(arrow_array::make_array)
                .map_err(failure::corrupt)
        };
        loop {
            #[cfg(test)]
            let occupied;
            let flight = {
                let mut pending = self.flights.lock().map_err(|_| poisoned())?;
                let entry = pending.entry(key.clone());
                #[cfg(test)]
                {
                    occupied = matches!(entry, std::collections::hash_map::Entry::Occupied(_));
                }
                entry.or_default().clone()
            };
            #[cfg(test)]
            if occupied {
                let joined = self.joined.lock().unwrap().take();
                if let Some(joined) = joined {
                    joined.wait();
                }
            }

            let mut elected = false;
            let mut direct = None;
            let result = flight
                .get_or_init(|| {
                    elected = true;
                    if let Some(block) = self.store.borrow_column(&key, pool)? {
                        return Ok(Some(block));
                    }
                    let input = compact()?;
                    let staging = MemoryConsumer::new("sealed Tail field").register(pool);
                    let mut column = PhysicalColumn::new(pool, &staging);
                    match column.append(&input, self.store.entry_limit()) {
                        Ok(true) => {}
                        Ok(false) | Err(EngineError::ResourceExhausted { .. }) => {
                            direct = Some(input);
                            return Ok(None);
                        }
                        Err(error) => return Err(error),
                    }
                    let column = self.store.publish_column(key.clone(), column)?;
                    Ok(Some(column))
                })
                .clone();
            let mut pending = self.flights.lock().map_err(|_| poisoned())?;
            if pending
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &flight))
            {
                pending.remove(&key);
            }
            drop(pending);
            if !elected && result.as_ref().is_err_and(crate::query::cache::query_local) {
                continue;
            }
            return match result? {
                Some(col) => col.reborrow(pool).map(SealedColumn::Cached),
                None => match direct {
                    Some(owned) => Ok(SealedColumn::Owned(owned)),
                    None => compact().map(SealedColumn::Owned),
                },
            };
        }
    }
}

fn build_block(
    snapshot: &QuerySnapshot,
    key: TailBlockKey,
    start_rev: u64,
    end_rev: u64,
) -> Result<Option<SealedTailBlock>, EngineError> {
    let tail = snapshot.view().tail();

    let mut bounds_list: Vec<&TailBounds> = Vec::with_capacity(BLOCK_REVISIONS as usize);
    let mut spans = Vec::with_capacity(BLOCK_REVISIONS as usize);
    let mut total_rows = 0usize;
    let block_start = key.row_block * MAX_BLOCK_ROWS as u64;
    let block_end = block_start.saturating_add(MAX_BLOCK_ROWS as u64);
    let mut offset = 0u64;
    let mut schema: Option<SchemaRef> = None;

    for csn in start_rev..=end_rev {
        let Some(raw) = tail.record(csn) else {
            return Ok(None);
        };
        let payload = match &raw.record.body {
            CommitBody::Data { mutations, .. }
                if mutations
                    .first()
                    .is_some_and(|m| m.kind == crate::domain::record::MutationKind::Patch) =>
            {
                None
            }
            CommitBody::Data { payload, .. } => payload.as_ref(),
            CommitBody::Schema { .. } => None,
        };
        let Some(payload) = payload else {
            continue;
        };
        let rows = payload.num_rows();
        if rows == 0 {
            continue;
        }
        let source_start = block_start.saturating_sub(offset).min(rows as u64);
        let source_end = block_end.saturating_sub(offset).min(rows as u64);
        offset = offset
            .checked_add(rows as u64)
            .ok_or_else(|| failure::corrupt("sealed Tail row count"))?;
        if source_end <= source_start {
            continue;
        }
        let len = (source_end - source_start) as usize;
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
            csn,
            run: raw.run,
            source_start,
            len: len as u32,
            start_row: u32::try_from(total_rows)
                .map_err(|_| failure::corrupt("Tail block rows"))?,
        });

        bounds_list.push(bounds);
        total_rows += len;
        if offset >= block_end {
            break;
        }
    }

    let Some(schema) = schema else {
        return Ok(None);
    };
    let Some(bounds) = TailBounds::merge(bounds_list.into_iter()) else {
        return Ok(None);
    };
    Ok(Some(SealedTailBlock {
        key,
        rows: total_rows,
        columns: schema.fields().len(),
        bounds,
        spans: spans.into_boxed_slice(),
        pins: None,
    }))
}

fn poisoned() -> EngineError {
    EngineError::ComponentFailed {
        component: "tail block cache",
        reason: "cache state unavailable".into(),
    }
}

#[cfg(test)]
fn test_path() -> Key {
    Key::TailPath(
        TailBlockKey {
            identity: TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
            anchor_run: crate::common::identity::RunId::fresh(),
            block_index: 0,
            row_block: 0,
        },
        TailField {
            source: 1,
            path: vec!["x".into()],
            target: arrow_schema::DataType::Int32,
        },
    )
}

#[cfg(test)]
#[tokio::test]
async fn oversized_virtual_result_stays_outside_resident_tail_budget() {
    use arrow_array::Int32Array;

    use crate::query::memory::QueryMemory;
    let store = Store::memory_only(128).await;
    let cache = TailCache::shared(store.clone());
    let pool = QueryMemory::new(&Default::default())
        .unwrap()
        .view("small".into(), 4096);
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(0..128));
    let key = test_path();
    let result = cache
        .field(key.clone(), &pool, || Ok(column.clone()))
        .unwrap();
    assert!(Arc::ptr_eq(result.part(), &column));
    // A refused fill belongs to its query. A waiter must own its own scratch.
    let other = QueryMemory::new(&Default::default())
        .unwrap()
        .view("other".into(), 4096);
    let second: ArrayRef = Arc::new(Int32Array::from_iter_values(0..128));
    let joined = cache.next_waiter();
    let (started, wait) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|threads| {
        let leader = threads.spawn(|| {
            cache
                .field(key.clone(), &pool, || {
                    started.send(()).unwrap();
                    joined.wait();
                    Ok(column.clone())
                })
                .unwrap()
        });
        wait.recv().unwrap();
        let waiter = cache
            .field(key.clone(), &other, || Ok(second.clone()))
            .unwrap();
        assert!(Arc::ptr_eq(leader.join().unwrap().part(), &column));
        assert!(Arc::ptr_eq(waiter.part(), &second));
    });
    let mut sample = crate::query::sample::CacheWorkSample::default();
    store.observe(&mut sample);
    assert_eq!(sample.resident_charged_bytes, 0);
}

#[cfg(test)]
#[tokio::test]
async fn sixteen_contiguous_sealed_rows_release_the_block_before_coalescing() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_buffer::BooleanBuffer;
    use arrow_select::coalesce::BatchCoalescer;

    let registration = crate::query::tests::registration();
    let pool = registration.memory();
    let mem = TailMemory::new(&registration);
    let cache = TailCache::new(8 << 20).await;
    let key = Key::TailPath(
        TailBlockKey {
            identity: TableHistory {
                table_id: "events".into(),
                history_id: "retention".into(),
            },
            anchor_run: crate::common::identity::RunId::fresh(),
            block_index: 0,
            row_block: 0,
        },
        TailField {
            source: 1,
            path: vec![],
            target: arrow_schema::DataType::Int64,
        },
    );
    let initial = pool.reserved();
    drop(
        cache
            .field(key.clone(), pool, || {
                Ok(Arc::new(Int64Array::from_iter_values(0..4096)))
            })
            .unwrap(),
    );
    let column = cache
        .hit(&key, pool)
        .unwrap()
        .expect("resident sealed field");
    let text_key = match &key {
        Key::TailPath(block, _) => Key::TailPath(
            block.clone(),
            TailField {
                source: 2,
                path: vec![],
                target: arrow_schema::DataType::Utf8View,
            },
        ),
        _ => unreachable!(),
    };
    let text = cache
        .field(text_key.clone(), pool, || {
            Ok(Arc::new(arrow_array::StringViewArray::from_iter_values(
                (0..4096).map(|_| "long enough for an external arena"),
            )))
        })
        .unwrap();
    let SealedColumn::Cached(text) = text else {
        panic!("resident string field")
    };
    let view = text
        .part(0)
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
        .unwrap();
    assert_eq!(view.data_buffers().len(), 1);
    assert_eq!(view.data_buffers()[0].len(), view.total_buffer_bytes_used());
    let all = Rows::All(4096);
    for field in [&column, &text] {
        let selected = all.cached(field, &mem, true).unwrap();
        let original = field.part(0).to_data();
        let selected = selected.to_data();
        for (a, b) in original.buffers().iter().zip(selected.buffers()) {
            assert_eq!(a.as_ptr(), b.as_ptr());
        }
    }
    let rows = Rows::from_bits(BooleanBuffer::collect_bool(4096, |i| {
        (500..516).contains(&i)
    }));
    let ids = rows.cached(&column, &mem, true).unwrap();
    let names = rows.cached(&text, &mem, true).unwrap();
    assert_ne!(
        ids.to_data().buffers()[0].as_ptr(),
        column.part(0).to_data().buffers()[0].as_ptr()
    );
    assert_ne!(
        names.to_data().buffers()[1].as_ptr(),
        text.part(0).to_data().buffers()[1].as_ptr()
    );
    drop((column, text));
    cache.store.tiers().unwrap().remove(&key);
    cache.store.tiers().unwrap().remove(&text_key);
    assert!(cache.hit(&key, pool).unwrap().is_none());
    let result = RecordBatch::try_from_iter([("id", ids), ("name", names)]).unwrap();
    assert!(
        pool.reserved() <= initial + 4096,
        "guard must release the cache pin before push_batch"
    );
    let mut coalescer = BatchCoalescer::new(result.schema(), 1024);
    coalescer.push_batch(result).unwrap();
    assert!(coalescer.next_completed_batch().is_none());
    coalescer.finish_buffered_batch().unwrap();
    let out = coalescer.next_completed_batch().unwrap();
    assert_eq!(
        out.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        (500..516).collect::<Vec<_>>()
    );
    drop(out);
    drop(coalescer);
    assert_eq!(pool.reserved(), initial);
}

#[cfg(test)]
#[tokio::test]
async fn sparse_nested_fields_release_dictionary_and_list_storage() {
    use arrow_array::types::Int64Type;
    use arrow_array::{Int64Array, ListArray, StringArray, StructArray};
    use arrow_buffer::BooleanBuffer;
    use arrow_schema::{DataType, Field};
    let reg = crate::query::tests::registration();
    let mem = TailMemory::new(&reg);
    let pool = reg.memory();
    let initial = pool.reserved();
    let store = TailCache::new(8 << 20).await;
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..1024).map(|i| Some(vec![Some(i), Some(i + 1)])),
    ));
    let structure: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("points", list.data_type().clone(), false)),
        list.clone(),
    )]));
    let strings =
        StringArray::from_iter_values((0..1024).map(|i| format!("a long dictionary value {i}")));
    let dictionary = arrow_cast::cast(
        &strings,
        &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
    )
    .unwrap();
    for array in [
        list,
        structure,
        dictionary,
        Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef,
    ] {
        let key = Key::TailPath(
            TailBlockKey {
                identity: TableHistory {
                    table_id: "nested".into(),
                    history_id: "1".into(),
                },
                anchor_run: crate::common::identity::RunId::fresh(),
                block_index: 0,
                row_block: 0,
            },
            TailField {
                source: 1,
                path: vec![],
                target: array.data_type().clone(),
            },
        );
        let column = store
            .field(key.clone(), pool, || Ok(array.clone()))
            .unwrap();
        let rows = Rows::from_bits(BooleanBuffer::collect_bool(1024, |i| {
            [5, 131, 700].contains(&i)
        }));
        let result = column.select(&rows, &mem, true).unwrap();
        drop(column);
        store.store.tiers().unwrap().remove(&key);
        let mut counters = crate::query::sample::CacheWorkSample::default();
        store.store.observe(&mut counters);
        assert_eq!(counters.query_retained_bytes, Some(0));
        assert!(pool.reserved() < initial + 70000);
        for (row, id) in [5, 131, 700].into_iter().enumerate() {
            assert_eq!(
                datafusion::common::ScalarValue::try_from_array(&result, row).unwrap(),
                datafusion::common::ScalarValue::try_from_array(&array, id).unwrap()
            );
        }
        drop(result);
        assert_eq!(pool.reserved(), initial);
    }
}

#[cfg(test)]
#[tokio::test]
async fn tail_field_re_elects_only_for_local_errors() {
    use crate::query::memory::QueryMemory;
    let cache = TailCache::new(8 << 20).await;
    let memory = QueryMemory::new(&Default::default()).unwrap();
    let small = memory.view("small".into(), 32);
    let large = memory.view("large".into(), 1 << 20);
    let mut failures = Vec::new();
    for error in [
        EngineError::Cancelled,
        EngineError::ResourceExhausted {
            resource: "query memory",
        },
        failure::corrupt("bad field"),
    ] {
        let key = test_path();
        let joined = cache.next_waiter();
        let (started, wait) = std::sync::mpsc::sync_channel(0);
        std::thread::scope(|threads| {
            let owner = threads.spawn(|| {
                cache.field(key.clone(), &small, || {
                    started.send(()).unwrap();
                    joined.wait();
                    if matches!(error, EngineError::ResourceExhausted { .. }) {
                        MemoryConsumer::new("small")
                            .register(&small)
                            .try_grow(128)
                            .map_err(error::from_datafusion)?;
                    }
                    Err(error.clone())
                })
            });
            wait.recv().unwrap();
            let mut loads = 0;
            let result = cache.field(key.clone(), &large, || {
                loads += 1;
                Ok(Arc::new(arrow_array::Int32Array::from(vec![42])))
            });
            assert_eq!(
                owner.join().unwrap().err().unwrap().to_string(),
                error.to_string()
            );
            if matches!(error, EngineError::Corruption { .. }) {
                assert!(matches!(result, Err(EngineError::Corruption { .. })));
                assert_eq!(loads, 0);
            } else if loads != 1 || result.is_err() {
                failures.push((error.clone(), loads, result.err()));
            }
        });
    }
    assert!(failures.is_empty(), "{failures:?}");
}
