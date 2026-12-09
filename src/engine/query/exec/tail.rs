//! Projected live Tail rows, pruned, filtered, and coalesced into bounded batches.
use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
#[cfg(test)]
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt64Array};
use arrow_schema::SchemaRef;
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::{concat, take};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{TryStreamExt, stream};

use super::cpu_slots::QueryCpuSlots;
use super::tail_cache::{SealedRead, SealedTailBlock, TailBlockKey, TailCache};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::RecordBody;
use crate::format::{self, SELECTION_PAGE_ROWS};
use crate::query::access::{FileProjection, ProjectionSlot};
use crate::query::cache::tail_block::BorrowedTail;
use crate::query::dynamic::extract as dynamic_extract;
use crate::query::registry::Registration;
use crate::query::snapshot::{QuerySnapshot, TailPage};
use crate::query::source::conform;
use crate::query::source::filter::{RowSelectionOutcome, ScanFilter};
use crate::query::{error, memory};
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
            && raw
                .tail_bounds()
                .is_some_and(|bounds| !filter.may_match_bounds(bounds))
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
    let state = Scan {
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
                    state.pending = Some(batch.slice(count, batch.num_rows() - count));
                }
                state
                    .coalescer
                    .push_batch(batch.slice(0, count))
                    .map_err(failure::corrupt)?;
                continue;
            }
            if state.registration.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let _turn = state.cpu_slots.acquire(&state.registration).await?;
            let Some(work) = next_work(&mut state)? else {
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
                TailWork::Sealed(sealed) => eval_sealed(
                    &state.snapshot,
                    &state.registration,
                    &state.tail_cache,
                    &sealed,
                    &state.projection,
                    &state.output,
                    &state.filter,
                )?,
                TailWork::Pages(chunk) => eval_chunk(
                    &state.snapshot,
                    &state.registration,
                    &chunk,
                    &state.projection,
                    &state.output,
                    &state.filter,
                )?,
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
    /// `None` means all rows `0..block.num_rows()` are live in order.
    live_rows: Option<Vec<u64>>,
    live_count: usize,
    #[cfg(test)]
    page_count: usize,
}

struct ChunkPage {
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

fn next_work(state: &mut Scan) -> Result<Option<TailWork>, EngineError> {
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
            if let Some(sealed) = collect_sealed_work(state, block)? {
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
) -> Result<Option<SealedWork>, EngineError> {
    let first_rev = state.pages[state.next_page].id.revision;
    let Some(block_index) = TailBlockKey::block_for_revision(first_rev) else {
        return Ok(None);
    };
    let Some((start_rev, end_rev)) = TailBlockKey::revision_range(block_index) else {
        return Ok(None);
    };
    let block_rows = block.num_rows() as u64;
    let mut live_rows: Option<Vec<u64>> = None;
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
            let rows = live_rows.get_or_insert_with(|| (0..expected_next).collect());
            rows.extend(
                page.live
                    .offsets()
                    .map(|i| start + u64::from(i))
                    .filter(|&i| i >= from && i < until)
                    .map(|i| base + (i - from)),
            );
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

    let (live_rows, live_count) = match live_rows {
        None => {
            if expected_next == 0 {
                return Ok(None);
            }
            if expected_next == block_rows {
                (None, block_rows as usize)
            } else {
                let rows: Vec<u64> = (0..expected_next).collect();
                let count = rows.len();
                (Some(rows), count)
            }
        }
        Some(rows) if rows.is_empty() => return Ok(None),
        Some(rows) => {
            let count = rows.len();
            (Some(rows), count)
        }
    };
    Ok(Some(SealedWork {
        block,
        live_rows,
        live_count,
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
        if raw
            .tail_bounds()
            .is_some_and(|bounds| !state.filter.may_match_bounds(bounds))
        {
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
        pages.push(ChunkPage {
            payload: payload.clone(),
            start: start + skip,
            end,
            skip,
            live: page.live.clone(),
            full_live,
            row_count,
            chunk_offset: total_rows as u64,
        });
        total_rows += row_count;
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

enum PageSlice {
    Full {
        page_idx: usize,
        start: usize,
        len: usize,
    },
    Take {
        page_idx: usize,
        indices: UInt64Array,
    },
}

/// Reusable per-page row selection built once per filter stage and shared
/// across all projected real columns and per-page virtual Dynamic extractions.
struct PageSlicePlan {
    slices: Vec<PageSlice>,
}

impl PageSlicePlan {
    fn full_chunk(chunk: &Chunk) -> Self {
        let mut slices = Vec::with_capacity(chunk.pages.len());
        for (page_idx, page) in chunk.pages.iter().enumerate() {
            if page.full_live {
                slices.push(PageSlice::Full {
                    page_idx,
                    start: page.start as usize,
                    len: (page.end - page.start) as usize,
                });
            } else {
                let indices = UInt64Array::from_iter_values(
                    page.live
                        .offsets()
                        .filter(|&offset| u64::from(offset) >= page.skip)
                        .map(|offset| (page.start - page.skip) + u64::from(offset)),
                );
                slices.push(PageSlice::Take { page_idx, indices });
            }
        }
        Self { slices }
    }

    fn for_selection(chunk: &Chunk, selected: &[u64]) -> Self {
        let mut slices = Vec::new();
        let mut cursor = 0usize;
        for (page_idx, page) in chunk.pages.iter().enumerate() {
            if cursor >= selected.len() {
                break;
            }
            let page_end = page.chunk_offset + page.row_count as u64;
            if selected[cursor] >= page_end {
                continue;
            }
            let mut page_end_cursor = cursor;
            while page_end_cursor < selected.len() && selected[page_end_cursor] < page_end {
                page_end_cursor += 1;
            }
            let page_rows = &selected[cursor..page_end_cursor];
            cursor = page_end_cursor;

            if page.full_live {
                let first = page_rows[0];
                let last = page_rows[page_rows.len() - 1];
                if last - first + 1 == page_rows.len() as u64 {
                    slices.push(PageSlice::Full {
                        page_idx,
                        start: (page.start + (first - page.chunk_offset)) as usize,
                        len: page_rows.len(),
                    });
                } else {
                    let indices = UInt64Array::from_iter_values(
                        page_rows
                            .iter()
                            .map(|&row| page.start + (row - page.chunk_offset)),
                    );
                    slices.push(PageSlice::Take { page_idx, indices });
                }
            } else {
                let offsets: Vec<u64> = page
                    .live
                    .offsets()
                    .filter(|&offset| u64::from(offset) >= page.skip)
                    .map(|offset| (page.start - page.skip) + u64::from(offset))
                    .collect();
                let indices = UInt64Array::from_iter_values(
                    page_rows
                        .iter()
                        .map(|&row| offsets[(row - page.chunk_offset) as usize]),
                );
                slices.push(PageSlice::Take { page_idx, indices });
            }
        }
        Self { slices }
    }
}

fn eval_chunk(
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    registration: &Registration,
    chunk: &Chunk,
    projection: &FileProjection,
    output: &SchemaRef,
    filter: &ScanFilter,
) -> Result<Option<RecordBatch>, EngineError> {
    registration.record_tail_chunk();
    let num_real = chunk.pages[0].payload.num_columns();
    if output.fields().is_empty() && !filter.has_row_filter() {
        let options = RecordBatchOptions::new().with_row_count(Some(chunk.total_rows));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map(Some)
            .map_err(failure::corrupt);
    }

    // Stage 1: evaluate non-dynamic real-column predicates before touching Dynamic `value`.
    let full_plan: std::cell::OnceCell<PageSlicePlan> = std::cell::OnceCell::new();
    let mut cached_full_real: HashMap<usize, ArrayRef> = HashMap::new();
    let stage1_rows: Option<Vec<u64>> =
        match filter.eval_real_stage(chunk.total_rows, |col_idx| {
            let plan = full_plan.get_or_init(|| PageSlicePlan::full_chunk(chunk));
            let array = gather_plan_column(chunk, col_idx, plan)?;
            cached_full_real.insert(col_idx, array.clone());
            Ok(array)
        })? {
            RowSelectionOutcome::Empty => return Ok(None),
            RowSelectionOutcome::All => None,
            RowSelectionOutcome::Selected(rows) => Some(rows),
        };
    let stage1_count = stage1_rows
        .as_ref()
        .map_or(chunk.total_rows, |rows| rows.len());
    registration.record_tail_stage1_survivors(stage1_count as u64);

    // Stage 2: evaluate filter-referenced virtual Dynamic columns on Stage-1 survivors only.
    let mut stage1_plan: std::cell::OnceCell<PageSlicePlan> = std::cell::OnceCell::new();
    let mut cached_stage2_raw_slices: Option<(usize, Vec<ArrayRef>)> = None;
    let stage1_ref = stage1_rows.clone();
    let stage2 = filter.eval_virtual_stage(
        stage1_rows,
        chunk.total_rows,
        |col_idx| {
            if let Some(full) = cached_full_real.get(&col_idx) {
                return match stage1_ref.as_deref() {
                    Some(rows) => take_indices(full, rows),
                    None => Ok(full.clone()),
                };
            }
            let plan = match stage1_ref.as_deref() {
                Some(rows) => stage1_plan.get_or_init(|| PageSlicePlan::for_selection(chunk, rows)),
                None => full_plan.get_or_init(|| PageSlicePlan::full_chunk(chunk)),
            };
            gather_plan_column(chunk, col_idx, plan)
        },
        |spec| {
            let slices = match &cached_stage2_raw_slices {
                Some((cached_idx, slices)) if *cached_idx == spec.source_index => slices,
                _ => {
                    let plan = match stage1_ref.as_deref() {
                        Some(rows) => {
                            stage1_plan.get_or_init(|| PageSlicePlan::for_selection(chunk, rows))
                        }
                        None => full_plan.get_or_init(|| PageSlicePlan::full_chunk(chunk)),
                    };
                    let gathered = gather_plan_slices(chunk, spec.source_index, plan)?;
                    cached_stage2_raw_slices = Some((spec.source_index, gathered));
                    &cached_stage2_raw_slices.as_ref().expect("just populated").1
                }
            };
            extract_unshredded_slices(snapshot, registration, slices, stage1_count, spec)
        },
    )?;
    let final_rows = match stage2.final_rows {
        RowSelectionOutcome::Empty => return Ok(None),
        RowSelectionOutcome::All => None,
        RowSelectionOutcome::Selected(rows) => Some(rows),
    };
    let stage2_relative = stage2.stage2_relative;
    let cached_stage2_virtuals = stage2.extracted;

    let surviving_count = final_rows
        .as_ref()
        .map_or(chunk.total_rows, |rows| rows.len());
    if surviving_count == 0 {
        return Ok(None);
    }
    if output.fields().is_empty() {
        let options = RecordBatchOptions::new().with_row_count(Some(surviving_count));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map(Some)
            .map_err(failure::corrupt);
    }

    // Stage 3: materialize remaining output columns on final surviving rows only.
    // Reuse the Stage-1 plan directly when Stage 2 did not narrow the selection.
    let mut final_plan: Option<PageSlicePlan> = if stage2_relative.is_none() {
        stage1_plan.take()
    } else {
        None
    };
    let mut final_raw_slices: Option<(usize, Vec<ArrayRef>)> = if stage2_relative.is_none() {
        cached_stage2_raw_slices.take()
    } else {
        None
    };
    let slots = projection.slots_or_all(num_real);
    let mut columns = Vec::with_capacity(slots.len());
    for slot in &slots {
        match slot {
            ProjectionSlot::Real(col_idx) => {
                if let Some(full) = cached_full_real.get(col_idx) {
                    let array = match final_rows.as_deref() {
                        Some(rows) => take_indices(full, rows)?,
                        None => full.clone(),
                    };
                    columns.push(array);
                } else {
                    let plan = match final_rows.as_deref() {
                        Some(rows) => final_plan
                            .get_or_insert_with(|| PageSlicePlan::for_selection(chunk, rows)),
                        None => full_plan.get_or_init(|| PageSlicePlan::full_chunk(chunk)),
                    };
                    columns.push(gather_plan_column(chunk, *col_idx, plan)?);
                }
            }
            ProjectionSlot::Virtual(spec) => {
                if let Some(already) = cached_stage2_virtuals.get(&spec.name) {
                    let array = match &stage2_relative {
                        Some(relative) => take_indices(already, relative)?,
                        None => already.clone(),
                    };
                    columns.push(array);
                    continue;
                }
                let slices = match &final_raw_slices {
                    Some((cached_idx, slices)) if *cached_idx == spec.source_index => slices,
                    _ => {
                        let plan = match final_rows.as_deref() {
                            Some(rows) => final_plan
                                .get_or_insert_with(|| PageSlicePlan::for_selection(chunk, rows)),
                            None => full_plan.get_or_init(|| PageSlicePlan::full_chunk(chunk)),
                        };
                        let gathered = gather_plan_slices(chunk, spec.source_index, plan)?;
                        final_raw_slices = Some((spec.source_index, gathered));
                        &final_raw_slices.as_ref().expect("just populated").1
                    }
                };
                columns.push(extract_unshredded_slices(
                    snapshot,
                    registration,
                    slices,
                    surviving_count,
                    spec,
                )?);
            }
        }
    }
    let batch = conform::conform(columns, output)?;
    Ok(Some(batch))
}

fn extract_unshredded_slices(
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    registration: &Registration,
    slices: &[ArrayRef],
    total_rows: usize,
    spec: &crate::query::dynamic::extract::VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    registration.record_tail_dynamic_extract(total_rows as u64);
    #[cfg(test)]
    {
        let mut map = counters_map().lock().unwrap();
        let entry = map.entry(snapshot.view().identity().clone()).or_default();
        entry.extract_calls += 1;
        entry.extract_rows += total_rows as u64;
    }
    let mut parts = Vec::with_capacity(slices.len());
    for slice in slices {
        parts.push(dynamic_extract::extract_from_unshredded(slice, spec)?);
    }
    concat_arrays(parts)
}

fn gather_plan_slices(
    chunk: &Chunk,
    col_idx: usize,
    plan: &PageSlicePlan,
) -> Result<Vec<ArrayRef>, EngineError> {
    let mut parts = Vec::with_capacity(plan.slices.len());
    for slice in &plan.slices {
        match slice {
            PageSlice::Full {
                page_idx,
                start,
                len,
            } => {
                let column = chunk.pages[*page_idx]
                    .payload
                    .columns()
                    .get(col_idx)
                    .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
                parts.push(column.slice(*start, *len));
            }
            PageSlice::Take { page_idx, indices } => {
                let column = chunk.pages[*page_idx]
                    .payload
                    .columns()
                    .get(col_idx)
                    .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
                parts.push(take::take(column.as_ref(), indices, None).map_err(failure::corrupt)?);
            }
        }
    }
    Ok(parts)
}

fn gather_plan_column(
    chunk: &Chunk,
    col_idx: usize,
    plan: &PageSlicePlan,
) -> Result<ArrayRef, EngineError> {
    concat_arrays(gather_plan_slices(chunk, col_idx, plan)?)
}

fn take_indices(array: &ArrayRef, rows: &[u64]) -> Result<ArrayRef, EngineError> {
    let indices = UInt64Array::from_iter_values(rows.iter().copied());
    take::take(array.as_ref(), &indices, None).map_err(failure::corrupt)
}

fn select_optional(array: &ArrayRef, rows: Option<&[u64]>) -> Result<ArrayRef, EngineError> {
    match rows {
        Some(rows) => take_indices(array, rows),
        None => Ok(array.clone()),
    }
}

fn compose_rows(outer: Option<&[u64]>, inner: Option<Vec<u64>>) -> Option<Vec<u64>> {
    match (outer, inner) {
        (None, None) => None,
        (None, Some(rows)) => Some(rows),
        (Some(outer), None) => Some(outer.to_vec()),
        (Some(outer), Some(rows)) => {
            Some(rows.into_iter().map(|idx| outer[idx as usize]).collect())
        }
    }
}

fn eval_sealed(
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    registration: &Registration,
    tail_cache: &TailCache,
    sealed: &SealedWork,
    projection: &FileProjection,
    output: &SchemaRef,
    filter: &ScanFilter,
) -> Result<Option<RecordBatch>, EngineError> {
    if !sealed.block.may_match(filter) {
        #[cfg(test)]
        {
            let mut map = counters_map().lock().unwrap();
            let entry = map.entry(snapshot.view().identity().clone()).or_default();
            entry.pruned_pages += sealed.page_count as u64;
        }
        return Ok(None);
    }
    registration.record_tail_chunk();
    let num_real = sealed.block.num_columns();
    if output.fields().is_empty() && !filter.has_row_filter() {
        let options = RecordBatchOptions::new().with_row_count(Some(sealed.live_count));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map(Some)
            .map_err(failure::corrupt);
    }

    let reader = SealedRead {
        block: &sealed.block,
        cache: tail_cache,
        snapshot,
        pool: registration.memory(),
    };
    let mut cached_full_real: HashMap<usize, ArrayRef> = HashMap::new();
    let stage1_local: Option<Vec<u64>> =
        match filter.eval_real_stage(sealed.live_count, |col_idx| {
            let array = reader.select_column(col_idx, sealed.live_rows.as_deref())?;
            cached_full_real.insert(col_idx, array.clone());
            Ok(array)
        })? {
            RowSelectionOutcome::Empty => return Ok(None),
            RowSelectionOutcome::All => None,
            RowSelectionOutcome::Selected(rows) => Some(rows),
        };
    let stage1_count = stage1_local
        .as_ref()
        .map_or(sealed.live_count, |rows| rows.len());
    registration.record_tail_stage1_survivors(stage1_count as u64);
    let stage1_block_rows = compose_rows(sealed.live_rows.as_deref(), stage1_local.clone());

    let stage1_local_ref = stage1_local.clone();
    let stage2 = filter.eval_virtual_stage(
        stage1_local,
        sealed.live_count,
        |col_idx| {
            if let Some(full) = cached_full_real.get(&col_idx) {
                return select_optional(full, stage1_local_ref.as_deref());
            }
            reader.select_column(col_idx, stage1_block_rows.as_deref())
        },
        |spec| {
            extract_sealed_virtual(
                &sealed.block,
                tail_cache,
                snapshot,
                registration,
                stage1_block_rows.as_deref(),
                stage1_count,
                spec,
            )
        },
    )?;

    let final_local = match stage2.final_rows {
        RowSelectionOutcome::Empty => return Ok(None),
        RowSelectionOutcome::All => None,
        RowSelectionOutcome::Selected(rows) => Some(rows),
    };
    let surviving_count = final_local
        .as_ref()
        .map_or(sealed.live_count, |rows| rows.len());
    if surviving_count == 0 {
        return Ok(None);
    }
    if output.fields().is_empty() {
        let options = RecordBatchOptions::new().with_row_count(Some(surviving_count));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map(Some)
            .map_err(failure::corrupt);
    }

    let final_block_rows = compose_rows(sealed.live_rows.as_deref(), final_local.clone());
    let slots = projection.slots_or_all(num_real);
    let mut columns = Vec::with_capacity(slots.len());
    for slot in &slots {
        match slot {
            ProjectionSlot::Real(col_idx) => {
                if let Some(full) = cached_full_real.get(col_idx) {
                    columns.push(select_optional(full, final_local.as_deref())?);
                } else {
                    columns.push(reader.select_column(*col_idx, final_block_rows.as_deref())?);
                }
            }
            ProjectionSlot::Virtual(spec) => {
                if let Some(already) = stage2.extracted.get(&spec.name) {
                    columns.push(select_optional(already, stage2.stage2_relative.as_deref())?);
                } else {
                    columns.push(extract_sealed_virtual(
                        &sealed.block,
                        tail_cache,
                        snapshot,
                        registration,
                        final_block_rows.as_deref(),
                        surviving_count,
                        spec,
                    )?);
                }
            }
        }
    }
    let reservation = datafusion::execution::memory_pool::MemoryConsumer::new("Tail scan output")
        .register(registration.memory());
    let columns = if output
        .fields()
        .iter()
        .any(|f| f.data_type() == &arrow_schema::DataType::Utf8View)
    {
        columns
    } else {
        columns
            .into_iter()
            .map(|array| {
                crate::query::cache::strings::canonical(
                    array,
                    &reservation,
                    memory::provenance(registration.memory()).as_ref(),
                )
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    let out = conform::conform(columns, output)?;
    Ok(Some(out))
}

fn extract_sealed_virtual(
    block: &SealedTailBlock,
    tail_cache: &TailCache,
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    registration: &Registration,
    block_rows: Option<&[u64]>,
    needed_rows: usize,
    spec: &crate::query::dynamic::extract::VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    let (array, extracted_rows) = SealedRead {
        block,
        cache: tail_cache,
        snapshot,
        pool: registration.memory(),
    }
    .virtual_column(spec, block_rows, needed_rows)?;
    if extracted_rows > 0 {
        registration.record_tail_dynamic_extract(extracted_rows);
        #[cfg(test)]
        {
            let mut map = counters_map().lock().unwrap();
            let entry = map.entry(snapshot.view().identity().clone()).or_default();
            entry.extract_calls += 1;
            entry.extract_rows += extracted_rows;
        }
    }
    Ok(array)
}

fn concat_arrays(mut parts: Vec<ArrayRef>) -> Result<ArrayRef, EngineError> {
    if parts.len() == 1 {
        return Ok(parts.pop().expect("single array part"));
    }
    let refs: Vec<&dyn Array> = parts.iter().map(Arc::as_ref).collect();
    concat::concat(&refs).map_err(failure::corrupt)
}
