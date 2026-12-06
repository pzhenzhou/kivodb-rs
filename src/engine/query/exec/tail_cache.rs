//! Sealed analytical Tail micro-blocks and on-demand virtual Dynamic column cache.
//!
//! Uncheckpointed rows in `(C, Q]` arrive as small write batches (typically 100 rows).
//! Once a fixed 64-revision window `[start_rev..=end_rev]` is fully indexed (`end_rev <= Q`),
//! its raw payloads are immutable for `(LogIdentity, anchor_run)`. Coalescing that window once
//! into a contiguous `RecordBatch` and caching extracted `VirtualDynamicColumn` arrays
//! eliminates repeated per-query micro-batch concatenation and binary Variant decoding
//! without retaining any `RawRecord` or `q_lease` references.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{Array, ArrayRef, UInt64Array};
use arrow_schema::SchemaRef;
use arrow_select::{concat, take};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};

use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::RecordBody;
use crate::query::cache::columns::PhysicalColumn;
use crate::query::cache::resident::{Key, ResidentCache, Value};
use crate::query::cache::tail_block::{RevisionSpan, TailField};
pub(in crate::query) use crate::query::cache::tail_block::{SealedTailBlock, TailBlockKey};
use crate::query::dynamic::extract::{self as dynamic_extract, VirtualDynamicColumn};
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::filter::ScanFilter;
use crate::storage::runs::TailBounds;

/// Number of contiguous revisions coalesced into one sealed analytical Tail block.
pub(in crate::query) const BLOCK_REVISIONS: u64 = 64;

/// Maximum rows coalesced into a single sealed block to keep memory and take vectors bounded.
const MAX_BLOCK_ROWS: usize = 8192;

/// Minimum surviving rows (or 25% of block) to amortize full-block virtual Dynamic caching.
const CACHE_FILL_MIN_ROWS: usize = 256;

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

impl SealedTailBlock {
    pub(in crate::query) fn num_rows(&self) -> usize {
        self.rows
    }

    pub(in crate::query) fn num_columns(&self) -> usize {
        self.columns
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
}

pub(super) struct SealedRead<'a> {
    pub block: &'a SealedTailBlock,
    pub cache: &'a TailCache,
    pub snapshot: &'a QuerySnapshot,
    pub pool: &'a Arc<dyn MemoryPool>,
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

    pub(super) fn select_column(
        &self,
        index: usize,
        rows: Option<&[u64]>,
    ) -> Result<ArrayRef, EngineError> {
        let tail = self.snapshot.view().tail();
        let array = |span: &RevisionSpan| {
            let raw = tail
                .record(span.revision)
                .filter(|raw| raw.run == span.run)
                .ok_or_else(|| failure::corrupt("missing sealed Tail record"))?;
            let RecordBody::Data {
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
        let full = self.cache.field(slot, self.pool, || {
            let parts = self
                .block
                .spans
                .iter()
                .map(array)
                .collect::<Result<Vec<_>, _>>()?;
            let staging = MemoryConsumer::new("Tail concatenation").register(self.pool);
            let bytes = parts
                .iter()
                .map(|a| a.get_array_memory_size())
                .fold(256usize, usize::saturating_add);
            staging
                .try_grow(bytes)
                .map_err(crate::query::error::from_datafusion)?;
            let refs = parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
            let combined = concat::concat(&refs).map_err(failure::corrupt)?;
            let owner = Arc::new(std::panic::AssertUnwindSafe(staging));
            let data = crate::storage::pin_data(combined.to_data(), &mut |_| Ok(owner.clone()))
                .map_err(failure::corrupt)?;
            Ok(arrow_array::make_array(data))
        })?;
        select_rows(&full, rows)
    }

    pub(super) fn virtual_column(
        &self,
        spec: &VirtualDynamicColumn,
        rows: Option<&[u64]>,
        needed: usize,
    ) -> Result<(ArrayRef, u64), EngineError> {
        let slot = self.slot(
            spec.source_index,
            spec.field_names.clone(),
            spec.target_type.clone(),
        );
        if let Some(hit) = self.cache.hit(&slot, self.pool)? {
            return Ok((select_rows(&hit, rows)?, 0));
        }
        if needed < CACHE_FILL_MIN_ROWS && needed.saturating_mul(4) < self.block.rows {
            let input = self.select_column(spec.source_index, rows)?;
            return Ok((
                dynamic_extract::extract_from_unshredded(&input, spec)?,
                needed as u64,
            ));
        }
        let mut decoded = 0;
        let full = self.cache.field(slot, self.pool, || {
            let input = self.select_column(spec.source_index, None)?;
            decoded = self.block.rows as u64;
            dynamic_extract::extract_from_unshredded(&input, spec)
        })?;
        Ok((select_rows(&full, rows)?, decoded))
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

// Only a physically leased block can be shared across query pools.
type TailFlight = Arc<OnceLock<Result<Option<Arc<PhysicalColumn>>, EngineError>>>;

pub(in crate::query) struct TailCache {
    resident: Arc<ResidentCache>,
    flights: Mutex<HashMap<Key, TailFlight>>,
    last_evicted: Mutex<HashMap<LogIdentity, u64>>,
}

impl TailCache {
    #[cfg(test)]
    pub(in crate::query) fn new(capacity: usize) -> Self {
        Self::shared(ResidentCache::new(capacity))
    }

    pub(in crate::query) fn shared(resident: Arc<ResidentCache>) -> Self {
        Self {
            resident,
            flights: Mutex::default(),
            last_evicted: Mutex::default(),
        }
    }

    pub(in crate::query) fn is_enabled(&self) -> bool {
        self.resident.capacity > 0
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
        if checkpoint == 0 {
            return Ok(());
        }
        {
            let mut seen = self.last_evicted.lock().map_err(|_| poisoned())?;
            let prior = seen.entry(identity.clone()).or_default();
            if *prior >= checkpoint {
                return Ok(());
            }
            *prior = checkpoint;
        }
        self.resident.retire(|key| match key {
            Key::Tail(k) | Key::TailPath(k, _) => {
                k.identity == *identity
                    && TailBlockKey::revision_range(k.block_index)
                        .is_some_and(|(_, end)| end <= checkpoint)
            }
            _ => false,
        });
        Ok(())
    }

    /// Look up or build the sealed 64-revision block covering `revision` if eligible.
    /// Returns `Ok(None)` when the window is unsealed, exceeds bounds, or contains schema changes.
    pub(in crate::query) fn get_or_build(
        &self,
        snapshot: &QuerySnapshot,
        revision: u64,
        ordinal: u64,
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
        let mut position = ordinal;
        for prev in start_rev..revision {
            let Some(raw) = view.tail().record(prev) else {
                return Ok(None);
            };
            if let RecordBody::Data {
                payload: Some(payload),
                ..
            } = &raw.record.body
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
        if let Some(Value::Tail(existing)) = self.resident.get(&Key::Tail(key.clone())) {
            return Ok(Some(existing));
        }
        let Some(built) = build_block(snapshot, key.clone(), start_rev, end_rev)? else {
            return Ok(None);
        };
        let weight =
            built.spans.len() * size_of::<RevisionSpan>() + size_of::<SealedTailBlock>() + 512;
        let Some(permit) = self.resident.claim(weight) else {
            return Ok(None);
        };
        let block = Arc::new(SealedTailBlock {
            _credit: Some(Arc::new(permit)),
            ..built
        });
        self.resident
            .insert(Key::Tail(key), Value::Tail(block.clone()), weight, None);
        Ok(Some(block))
    }

    fn hit(&self, key: &Key, pool: &Arc<dyn MemoryPool>) -> Result<Option<ArrayRef>, EngineError> {
        if let Some(Value::Column(column)) = self.resident.get(key) {
            return column
                .pin_part(0, pool)
                .map(Some)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "Tail column pin",
                });
        }
        Ok(None)
    }

    #[cfg(test)]
    fn has_field_waiter(&self, key: &Key) -> bool {
        // The map and the producer each hold one reference.
        self.flights
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|flight| Arc::strong_count(flight) > 2)
    }

    fn field(
        &self,
        key: Key,
        pool: &Arc<dyn MemoryPool>,
        mut build: impl FnMut() -> Result<ArrayRef, EngineError>,
    ) -> Result<ArrayRef, EngineError> {
        if let Some(array) = self.hit(&key, pool)? {
            return Ok(array);
        }
        // All fills run synchronously on the current CPU slot and never wait on
        // I/O or quotas. Virtual fills only depend on declared slots.
        let flight = {
            let mut pending = self.flights.lock().map_err(|_| poisoned())?;
            pending.entry(key.clone()).or_default().clone()
        };

        let mut direct = None;
        let result = flight
            .get_or_init(|| {
                if let Some(Value::Column(block)) = self.resident.get(&key) {
                    return Ok(Some(block));
                }
                let input = crate::query::cache::strings::private_strings(build()?)?;
                let mut column = PhysicalColumn::default();
                let staging = MemoryConsumer::new("sealed Tail field").register(pool);
                match column.append(
                    &input,
                    self.resident.block_limit(),
                    |n| self.resident.claim(n),
                    &staging,
                ) {
                    Ok(true) => {}
                    Ok(false) | Err(EngineError::ResourceExhausted { .. }) => {
                        direct = Some(input);
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                }
                let weight = column.weight();
                let column = Arc::new(column);
                self.resident
                    .insert(key.clone(), Value::Column(column.clone()), weight, None);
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
        match result? {
            Some(col) => col.pin_part(0, pool).ok_or(EngineError::ResourceExhausted {
                resource: "Tail column pin",
            }),
            None => match direct {
                Some(owned) => Ok(owned),
                None => crate::query::cache::strings::private_strings(build()?),
            },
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
            revision,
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
        _credit: None,
    }))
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

    use crate::query::memory::QueryMemory;
    let resident = ResidentCache::new(128);
    let cache = TailCache::shared(resident.clone());
    let pool = QueryMemory::new(&Default::default())
        .unwrap()
        .view("small".into(), 4096);
    let key = TailBlockKey {
        identity: LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
        anchor_run: crate::common::identity::RunId::fresh(),
        block_index: 0,
        row_block: 0,
    };
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(0..128));
    let key = Key::TailPath(
        key,
        TailField {
            source: 1,
            path: vec!["x".into()],
            target: arrow_schema::DataType::Int32,
        },
    );
    let result = cache
        .field(key.clone(), &pool, || Ok(column.clone()))
        .unwrap();
    assert!(Arc::ptr_eq(&result, &column));
    // A refused fill belongs to its query. A waiter must own its own scratch.
    let other = QueryMemory::new(&Default::default())
        .unwrap()
        .view("other".into(), 4096);
    let second: ArrayRef = Arc::new(Int32Array::from_iter_values(0..128));
    let (started, wait) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|threads| {
        let leader = threads.spawn(|| {
            cache
                .field(key.clone(), &pool, || {
                    started.send(()).unwrap();
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while !cache.has_field_waiter(&key) {
                        assert!(std::time::Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    Ok(column.clone())
                })
                .unwrap()
        });
        wait.recv().unwrap();
        let waiter = cache
            .field(key.clone(), &other, || Ok(second.clone()))
            .unwrap();
        assert!(Arc::ptr_eq(&leader.join().unwrap(), &column));
        assert!(Arc::ptr_eq(&waiter, &second));
    });
    assert_eq!(resident.usage(), 0);
}
