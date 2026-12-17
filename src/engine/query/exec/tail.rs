//! Projected live Tail rows, pruned, filtered, and coalesced into bounded batches.
pub(in crate::query) mod cache;
mod evaluate;
mod memory;
mod selection;
#[cfg(test)]
use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
#[cfg(test)]
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::SchemaRef;
use arrow_select::coalesce::BatchCoalescer;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use evaluate::Source;
use futures_util::{TryStreamExt, stream};

use self::cache::{SealedRead, TailBlockKey, TailCache};
use self::memory::TailMemory;
use self::selection::Rows;
use super::cpu_slots::QueryCpuSlots;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::RecordBody;
use crate::format::{self, SELECTION_PAGE_ROWS};
use crate::query::access::FileProjection;
use crate::query::cache::tail_block::BorrowedTail;
use crate::query::error;
use crate::query::registry::Registration;
use crate::query::snapshot::{QuerySnapshot, TailPage};
use crate::query::source::filter::ScanFilter;
use crate::storage::runs::RawRecord;

#[cfg(test)]
#[derive(Clone, Copy, Default)]
struct TailCounters {
    pruned_pages: u64,
    extract_calls: u64,
    extract_rows: u64,
}

#[cfg(test)]
fn counters_map() -> &'static Mutex<HashMap<crate::common::identity::LogIdentity, TailCounters>> {
    static COUNTERS: OnceLock<Mutex<HashMap<crate::common::identity::LogIdentity, TailCounters>>> =
        OnceLock::new();
    COUNTERS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(test)]
pub(crate) fn reset_test_counters(identity: &crate::common::identity::LogIdentity) {
    counters_map().lock().unwrap().remove(identity);
}

#[cfg(test)]
pub(crate) fn test_counters(identity: &crate::common::identity::LogIdentity) -> (u64, u64, u64) {
    let entry = counters_map()
        .lock()
        .unwrap()
        .get(identity)
        .copied()
        .unwrap_or_default();
    (entry.pruned_pages, entry.extract_calls, entry.extract_rows)
}

/// Drop Tail pages whose immutable `RawRecord` bounds prove no row can satisfy `filter`.
/// Pages whose raw record is missing or mismatched are kept so `tail::scan` surfaces
/// `Corruption` as a sticky stream error during execution.
pub(super) fn prune_pages(
    snapshot: &QuerySnapshot,
    pages: Vec<TailPage>,
    filter: &ScanFilter,
) -> Vec<TailPage> {
    if !filter.has_bound_checks() {
        return pages;
    }
    let mut kept = Vec::with_capacity(pages.len());
    for page in pages {
        if let Ok(raw) = lookup_raw(snapshot, &page)
            && raw.tail_bounds().is_some_and(|bounds| {
                !filter.may_match_bounds(bounds, snapshot.view(), std::iter::once(page.id.revision))
            })
        {
            #[cfg(test)]
            {
                counters_map()
                    .lock()
                    .unwrap()
                    .entry(snapshot.view().identity().clone())
                    .or_default()
                    .pruned_pages += 1;
            }
            continue;
        }
        kept.push(page);
    }
    kept
}

/// Group whole pages in `(revision, page)` order so contiguous 64-revision sealed
/// blocks stay together in one partition. The row bound is the selection page's
/// domain size, not a separate tuning parameter.
pub(super) fn groups(mut pages: Vec<TailPage>) -> Vec<Arc<[TailPage]>> {
    pages.sort_unstable_by_key(|page| (page.id.revision, page.id.page, page.id.run));
    let mut groups = Vec::new();
    let mut group = Vec::new();
    let mut rows = 0;
    for page in pages {
        let count = page.live.cardinality();
        if rows + count > SELECTION_PAGE_ROWS as u64 && !group.is_empty() {
            groups.push(mem::take(&mut group).into());
            rows = 0;
        }
        rows += count;
        group.push(page);
    }
    if !group.is_empty() {
        groups.push(group.into());
    }
    groups
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan(
    snapshot: Arc<QuerySnapshot>,
    registration: Arc<Registration>,
    tail_cache: Arc<TailCache>,
    cpu_slots: Arc<QueryCpuSlots>,
    pages: Arc<[TailPage]>,
    projection: FileProjection,
    output: SchemaRef,
    filter: Arc<ScanFilter>,
    batch_size: usize,
) -> SendableRecordBatchStream {
    let memory = TailMemory::new(&registration);
    let state = Scan {
        memory,
        snapshot,
        registration,
        tail_cache,
        cpu_slots,
        pages,
        projection,
        output: output.clone(),
        filter,
        next_page: 0,
        consumed: 0,
        pending: None,
        coalescer: BatchCoalescer::new(output.clone(), batch_size),
        batch_size,
    };
    let batches = stream::try_unfold(state, |mut state| async move {
        loop {
            if let Some(batch) = state.coalescer.next_completed_batch() {
                return Ok(Some((batch, state)));
            }
            if let Some(batch) = state.pending.take() {
                let count = batch.num_rows().min(state.batch_size);
                if count < batch.num_rows() {
                    state.pending = Some(
                        state
                            .memory
                            .output(batch.slice(count, batch.num_rows() - count))?,
                    );
                }
                state
                    .coalescer
                    .push_batch(if count == batch.num_rows() {
                        batch
                    } else {
                        state.memory.output(batch.slice(0, count))?
                    })
                    .map_err(failure::corrupt)?;
                continue;
            }
            if state.registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let _turn = state.cpu_slots.acquire(&state.registration).await?;
            let mem = state.memory.window();
            let Some(work) = next_work(&mut state, &mem)? else {
                drop(_turn);
                state
                    .coalescer
                    .finish_buffered_batch()
                    .map_err(failure::corrupt)?;
                return Ok(state
                    .coalescer
                    .next_completed_batch()
                    .map(|batch| (batch, state)));
            };
            let chunk_started = Instant::now();
            let produced = match work {
                TailWork::Sealed(sealed) => {
                    Source::Sealed(&sealed, &state.tail_cache).evaluate(&state, &mem)?
                }
                TailWork::Pages(chunk) => Source::Raw(&chunk).evaluate(&state, &mem)?,
            };
            if let Some(batch) = produced
                && batch.num_rows() > 0
            {
                state.pending = Some(batch);
            }
            state.registration.record_tail_poll_us(
                u64::try_from(chunk_started.elapsed().as_micros()).unwrap_or(u64::MAX),
            );
            drop(_turn);
            if state.registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            // Yield between chunks so selective tail scans do not monopolize a
            // read worker across dozens of filtered chunks.
            tokio::task::yield_now().await;
            if state.registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
        }
    })
    .map_err(error::to_datafusion);
    Box::pin(RecordBatchStreamAdapter::new(output, batches))
}

struct Scan {
    memory: TailMemory,
    snapshot: Arc<QuerySnapshot>,
    registration: Arc<Registration>,
    tail_cache: Arc<TailCache>,
    cpu_slots: Arc<QueryCpuSlots>,
    pages: Arc<[TailPage]>,
    projection: FileProjection,
    output: SchemaRef,
    filter: Arc<ScanFilter>,
    next_page: usize,
    consumed: u64,
    pending: Option<RecordBatch>,
    coalescer: BatchCoalescer,
    batch_size: usize,
}

enum TailWork {
    Sealed(SealedWork),
    Pages(Chunk),
}

struct SealedWork {
    block: BorrowedTail,
    live: Rows,
    #[cfg(test)]
    page_count: usize,
}

struct ChunkPage {
    raw: Arc<RawRecord>,
    payload: RecordBatch,
    start: u64,
    end: u64,
    live: Arc<crate::index::LivePage>,
    full_live: bool,
    skip: u64,
    row_count: usize,
    chunk_offset: u64,
}

struct Chunk {
    pages: Vec<ChunkPage>,
    total_rows: usize,
}

fn lookup_raw<'a>(
    snapshot: &'a QuerySnapshot,
    page: &TailPage,
) -> Result<&'a Arc<RawRecord>, EngineError> {
    snapshot
        .view()
        .tail()
        .record(page.id.revision)
        .filter(|raw| raw.run == page.id.run)
        .ok_or_else(|| failure::corrupt("Tail page without its raw record"))
}

fn next_work(state: &mut Scan, mem: &TailMemory) -> Result<Option<TailWork>, EngineError> {
    while let Some(first) = state.pages.get(state.next_page) {
        if first.live.cardinality() == 0 {
            state.next_page += 1;
            continue;
        }
        if let Some(block) = state.tail_cache.get_or_build(
            &state.snapshot,
            first.id.revision,
            first
                .id
                .page
                .checked_mul(SELECTION_PAGE_ROWS as u64)
                .and_then(|n| n.checked_add(state.consumed))
                .ok_or_else(|| failure::corrupt("Tail ordinal out of range"))?,
            state.registration.memory(),
        )? {
            if let Some(sealed) = collect_sealed_work(state, block, mem)? {
                return Ok(Some(TailWork::Sealed(sealed)));
            }
            continue;
        }
        return Ok(next_chunk(state)?.map(TailWork::Pages));
    }
    Ok(None)
}

fn collect_sealed_work(
    state: &mut Scan,
    block: BorrowedTail,
    mem: &TailMemory,
) -> Result<Option<SealedWork>, EngineError> {
    let first_rev = state.pages[state.next_page].id.revision;
    let Some(block_index) = TailBlockKey::block_for_revision(first_rev) else {
        return Ok(None);
    };
    let Some((start_rev, end_rev)) = TailBlockKey::revision_range(block_index) else {
        return Ok(None);
    };
    let block_rows = block.num_rows() as u64;
    let mut live_rows: Option<BooleanBufferBuilder> = None;
    let mut expected_next = 0_u64;
    #[cfg(test)]
    let mut page_count = 0usize;

    while let Some(page) = state.pages.get(state.next_page) {
        if page.id.revision < start_rev || page.id.revision > end_rev {
            break;
        }
        let raw = lookup_raw(&state.snapshot, page)?;
        let RecordBody::Data {
            payload: Some(payload),
            ..
        } = &raw.record.body
        else {
            return Err(failure::corrupt("Tail page without its payload"));
        };
        let (start, end) = format::selection_span(payload.num_rows() as u64, page.id.page)
            .map_err(failure::corrupt)?;
        if u64::from(page.live.span()) != end - start {
            return Err(failure::corrupt("Tail page span differs from its payload"));
        }
        let Some(span) = block
            .span_for(page.id.revision)
            .filter(|span| span.run == page.id.run)
        else {
            break;
        };
        let from = start + state.consumed;
        if from < span.source_start || from >= span.source_start + u64::from(span.len) {
            break;
        }
        let until = end.min(span.source_start + u64::from(span.len));
        let base = u64::from(span.start_row) + from - span.source_start;
        if page.live.cardinality() == end - start && base == expected_next && live_rows.is_none() {
            expected_next += until - from;
        } else {
            if live_rows.is_none() {
                mem.scratch((block_rows as usize).div_ceil(8) + 64)?;
                let mut bits = BooleanBufferBuilder::new(block_rows as usize);
                bits.append_n(expected_next as usize, true);
                bits.advance((block_rows - expected_next) as usize);
                live_rows = Some(bits);
            }
            let bits = live_rows.as_mut().expect("initialized live bitmap");
            for pos in page
                .live
                .offsets()
                .map(|i| start + u64::from(i))
                .filter(|i| *i >= from && *i < until)
            {
                bits.set_bit((base + pos - from) as usize, true);
            }
        }
        #[cfg(test)]
        {
            page_count += 1;
        }
        if until < end {
            state.consumed = until - start;
            break;
        }
        state.consumed = 0;
        state.next_page += 1;
    }

    let live = match live_rows {
        None if expected_next == 0 => return Ok(None),
        None if expected_next == block_rows => Rows::All(block_rows as usize),
        None => {
            mem.scratch((block_rows as usize).div_ceil(8) + 64)?;
            let mut bits = BooleanBufferBuilder::new(block_rows as usize);
            bits.append_n(expected_next as usize, true);
            bits.advance((block_rows - expected_next) as usize);
            Rows::from_bits(bits.finish())
        }
        Some(mut bits) => Rows::from_bits(bits.finish()),
    };
    if live.count() == 0 {
        return Ok(None);
    }
    Ok(Some(SealedWork {
        block,
        live,
        #[cfg(test)]
        page_count,
    }))
}

fn next_chunk(state: &mut Scan) -> Result<Option<Chunk>, EngineError> {
    let mut pages = Vec::new();
    let mut total_rows = 0usize;
    while let Some(page) = state.pages.get(state.next_page) {
        if !pages.is_empty()
            && state
                .tail_cache
                .is_sealed_revision(&state.snapshot, page.id.revision)
        {
            break;
        }
        let raw = lookup_raw(&state.snapshot, page)?;
        let RecordBody::Data {
            payload: Some(payload),
            ..
        } = &raw.record.body
        else {
            return Err(failure::corrupt("Tail page without its payload"));
        };
        let (start, end) = format::selection_span(payload.num_rows() as u64, page.id.page)
            .map_err(failure::corrupt)?;
        if u64::from(page.live.span()) != end - start {
            return Err(failure::corrupt("Tail page span differs from its payload"));
        }
        if raw.tail_bounds().is_some_and(|bounds| {
            !state.filter.may_match_bounds(
                bounds,
                state.snapshot.view(),
                std::iter::once(page.id.revision),
            )
        }) {
            #[cfg(test)]
            {
                counters_map()
                    .lock()
                    .unwrap()
                    .entry(state.snapshot.view().identity().clone())
                    .or_default()
                    .pruned_pages += 1;
            }
            state.next_page += 1;
            state.consumed = 0;
            continue;
        }
        let skip = state.consumed;
        let row_count = if skip == 0 {
            page.live.cardinality() as usize
        } else {
            page.live
                .offsets()
                .filter(|&i| u64::from(i) >= skip)
                .count()
        };
        if row_count == 0 {
            state.next_page += 1;
            state.consumed = 0;
            continue;
        }
        if !pages.is_empty() && total_rows.saturating_add(row_count) > state.batch_size {
            break;
        }
        let full_live = page.live.cardinality() == end - start;
        // Materialize only one output window at a time, even when a single
        // live page spans multiple batches under a small query memory grant.
        let (until, row_count) = if row_count > state.batch_size {
            let next = if full_live {
                skip + state.batch_size as u64
            } else {
                u64::from(
                    page.live
                        .offsets()
                        .filter(|&i| u64::from(i) >= skip)
                        .nth(state.batch_size - 1)
                        .expect("window has enough live rows"),
                ) + 1
            };
            (start + next, state.batch_size)
        } else {
            (end, row_count)
        };
        pages.push(ChunkPage {
            raw: raw.clone(),
            payload: payload.clone(),
            start: start + skip,
            end: until,
            skip,
            live: page.live.clone(),
            full_live,
            row_count,
            chunk_offset: total_rows as u64,
        });
        total_rows += row_count;
        if until < end {
            state.consumed = until - start;
            break;
        }
        state.next_page += 1;
        state.consumed = 0;
        if total_rows >= state.batch_size {
            break;
        }
    }
    if pages.is_empty() {
        return Ok(None);
    }
    Ok(Some(Chunk { pages, total_rows }))
}
