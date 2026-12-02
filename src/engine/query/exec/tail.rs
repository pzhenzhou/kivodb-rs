//! Projected live Tail rows, pruned, filtered, and coalesced into bounded batches.
use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
#[cfg(test)]
use std::sync::{Mutex, OnceLock};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt64Array};
use arrow_schema::SchemaRef;
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::{concat, take};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{TryStreamExt, stream};

use super::tail_filter::{RowSelectionOutcome, TailFilter};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::record::RecordBody;
use crate::format::{self, SELECTION_PAGE_ROWS};
use crate::query::access::{FileProjection, ProjectionSlot};
use crate::query::dynamic::extract as dynamic_extract;
use crate::query::error;
use crate::query::registry::Registration;
use crate::query::snapshot::{QuerySnapshot, TailPage};
use crate::query::source::conform;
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
    filter: &TailFilter,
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

/// Group whole pages in MemPageId order. The row bound is the selection
/// page's domain size, not a separate tuning parameter.
pub(super) fn groups(pages: Vec<TailPage>) -> Vec<Arc<[TailPage]>> {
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

pub(super) fn scan(
    snapshot: Arc<QuerySnapshot>,
    registration: Arc<Registration>,
    pages: Arc<[TailPage]>,
    projection: FileProjection,
    output: SchemaRef,
    filter: Arc<TailFilter>,
    batch_size: usize,
) -> SendableRecordBatchStream {
    let state = Scan {
        snapshot,
        registration,
        pages,
        projection,
        output: output.clone(),
        filter,
        next_page: 0,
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
            let Some(chunk) = next_chunk(&mut state)? else {
                state
                    .coalescer
                    .finish_buffered_batch()
                    .map_err(failure::corrupt)?;
                return Ok(state
                    .coalescer
                    .next_completed_batch()
                    .map(|batch| (batch, state)));
            };
            if let Some(batch) = eval_chunk(
                &state.snapshot,
                &chunk,
                &state.projection,
                &state.output,
                &state.filter,
            )? && batch.num_rows() > 0
            {
                state.pending = Some(batch);
            }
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
    pages: Arc<[TailPage]>,
    projection: FileProjection,
    output: SchemaRef,
    filter: Arc<TailFilter>,
    next_page: usize,
    pending: Option<RecordBatch>,
    coalescer: BatchCoalescer,
    batch_size: usize,
}

struct ChunkPage {
    payload: RecordBatch,
    start: u64,
    end: u64,
    live: Arc<crate::index::LivePage>,
    full_live: bool,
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

fn next_chunk(state: &mut Scan) -> Result<Option<Chunk>, EngineError> {
    let mut pages = Vec::new();
    let mut total_rows = 0usize;
    while let Some(page) = state.pages.get(state.next_page) {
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
            continue;
        }
        let row_count = page.live.cardinality() as usize;
        if row_count == 0 {
            state.next_page += 1;
            continue;
        }
        if !pages.is_empty() && total_rows.saturating_add(row_count) > state.batch_size {
            break;
        }
        let full_live = page.live.cardinality() == end - start;
        pages.push(ChunkPage {
            payload: payload.clone(),
            start,
            end,
            live: page.live.clone(),
            full_live,
            row_count,
            chunk_offset: total_rows as u64,
        });
        total_rows += row_count;
        state.next_page += 1;
        if total_rows >= state.batch_size {
            break;
        }
    }
    if pages.is_empty() {
        return Ok(None);
    }
    Ok(Some(Chunk { pages, total_rows }))
}

fn eval_chunk(
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    chunk: &Chunk,
    projection: &FileProjection,
    output: &SchemaRef,
    filter: &TailFilter,
) -> Result<Option<RecordBatch>, EngineError> {
    let num_real = chunk.pages[0].payload.num_columns();
    if output.fields().is_empty() && !filter.has_row_filter() {
        let options = RecordBatchOptions::new().with_row_count(Some(chunk.total_rows));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map(Some)
            .map_err(failure::corrupt);
    }

    // Stage 1: evaluate non-dynamic real-column predicates before touching Dynamic `value`.
    let mut cached_full_real: HashMap<usize, ArrayRef> = HashMap::new();
    let stage1_rows: Option<Vec<u64>> =
        match filter.eval_real_stage(chunk.total_rows, |col_idx| {
            let array = gather_chunk_column(chunk, col_idx)?;
            cached_full_real.insert(col_idx, array.clone());
            Ok(array)
        })? {
            RowSelectionOutcome::Empty => return Ok(None),
            RowSelectionOutcome::All => None,
            RowSelectionOutcome::Selected(rows) => Some(rows),
        };

    // Stage 2: evaluate filter-referenced virtual Dynamic columns on Stage-1 survivors only.
    let mut cached_stage2_raw: Option<(usize, ArrayRef)> = None;
    let stage1_ref = stage1_rows.clone();
    let stage2 = filter.eval_virtual_stage(
        stage1_rows,
        chunk.total_rows,
        |col_idx| load_real_for_selection(chunk, col_idx, stage1_ref.as_deref(), &cached_full_real),
        |spec| {
            let raw_value = match &cached_stage2_raw {
                Some((cached_idx, array)) if *cached_idx == spec.source_index => array.clone(),
                _ => {
                    let array = load_real_for_selection(
                        chunk,
                        spec.source_index,
                        stage1_ref.as_deref(),
                        &cached_full_real,
                    )?;
                    cached_stage2_raw = Some((spec.source_index, array.clone()));
                    array
                }
            };
            extract_unshredded_counted(snapshot, &raw_value, spec)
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
    let slots = projection.slots_or_all(num_real);
    let mut final_raw_dynamic: Option<(usize, ArrayRef)> = None;
    let mut columns = Vec::with_capacity(slots.len());
    for slot in &slots {
        match slot {
            ProjectionSlot::Real(col_idx) => {
                columns.push(load_real_for_selection(
                    chunk,
                    *col_idx,
                    final_rows.as_deref(),
                    &cached_full_real,
                )?);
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
                let raw_value = match &final_raw_dynamic {
                    Some((cached_idx, array)) if *cached_idx == spec.source_index => array.clone(),
                    _ => {
                        let array = match &cached_stage2_raw {
                            Some((cached_idx, stage2_raw)) if *cached_idx == spec.source_index => {
                                match &stage2_relative {
                                    Some(relative) => take_indices(stage2_raw, relative)?,
                                    None => stage2_raw.clone(),
                                }
                            }
                            _ => load_real_for_selection(
                                chunk,
                                spec.source_index,
                                final_rows.as_deref(),
                                &cached_full_real,
                            )?,
                        };
                        final_raw_dynamic = Some((spec.source_index, array.clone()));
                        array
                    }
                };
                columns.push(extract_unshredded_counted(snapshot, &raw_value, spec)?);
            }
        }
    }
    let batch = conform::conform(columns, output)?;
    Ok(Some(batch))
}

fn extract_unshredded_counted(
    #[cfg_attr(not(test), allow(unused_variables))] snapshot: &QuerySnapshot,
    raw_value: &ArrayRef,
    spec: &crate::query::dynamic::extract::VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    #[cfg(test)]
    {
        let mut map = counters_map().lock().unwrap();
        let entry = map.entry(snapshot.view().identity().clone()).or_default();
        entry.extract_calls += 1;
        entry.extract_rows += raw_value.len() as u64;
    }
    dynamic_extract::extract_from_unshredded(raw_value, spec)
}

fn load_real_for_selection(
    chunk: &Chunk,
    col_idx: usize,
    selected: Option<&[u64]>,
    cached_full_real: &HashMap<usize, ArrayRef>,
) -> Result<ArrayRef, EngineError> {
    if let Some(full) = cached_full_real.get(&col_idx) {
        return match selected {
            Some(rows) => take_indices(full, rows),
            None => Ok(full.clone()),
        };
    }
    match selected {
        Some(rows) => gather_selected_column(chunk, col_idx, rows),
        None => gather_chunk_column(chunk, col_idx),
    }
}

fn take_indices(array: &ArrayRef, rows: &[u64]) -> Result<ArrayRef, EngineError> {
    let indices = UInt64Array::from_iter_values(rows.iter().copied());
    take::take(array.as_ref(), &indices, None).map_err(failure::corrupt)
}

fn gather_chunk_column(chunk: &Chunk, col_idx: usize) -> Result<ArrayRef, EngineError> {
    let mut parts = Vec::with_capacity(chunk.pages.len());
    for page in &chunk.pages {
        let column = page
            .payload
            .columns()
            .get(col_idx)
            .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
        if page.full_live {
            parts.push(column.slice(page.start as usize, (page.end - page.start) as usize));
        } else {
            let indices = UInt64Array::from_iter_values(
                page.live
                    .offsets()
                    .map(|offset| page.start + u64::from(offset)),
            );
            parts.push(take::take(column.as_ref(), &indices, None).map_err(failure::corrupt)?);
        }
    }
    concat_arrays(parts)
}

fn gather_selected_column(
    chunk: &Chunk,
    col_idx: usize,
    selected: &[u64],
) -> Result<ArrayRef, EngineError> {
    let mut parts = Vec::new();
    let mut cursor = 0usize;
    for page in &chunk.pages {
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

        let column = page
            .payload
            .columns()
            .get(col_idx)
            .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
        if page.full_live && page_rows.len() == page.row_count {
            parts.push(column.slice(page.start as usize, (page.end - page.start) as usize));
        } else if page.full_live {
            let indices = UInt64Array::from_iter_values(
                page_rows
                    .iter()
                    .map(|&row| page.start + (row - page.chunk_offset)),
            );
            parts.push(take::take(column.as_ref(), &indices, None).map_err(failure::corrupt)?);
        } else {
            let offsets: Vec<u64> = page
                .live
                .offsets()
                .map(|offset| page.start + u64::from(offset))
                .collect();
            let indices = UInt64Array::from_iter_values(
                page_rows
                    .iter()
                    .map(|&row| offsets[(row - page.chunk_offset) as usize]),
            );
            parts.push(take::take(column.as_ref(), &indices, None).map_err(failure::corrupt)?);
        }
    }
    concat_arrays(parts)
}

fn concat_arrays(mut parts: Vec<ArrayRef>) -> Result<ArrayRef, EngineError> {
    if parts.len() == 1 {
        return Ok(parts.pop().expect("single array part"));
    }
    let refs: Vec<&dyn Array> = parts.iter().map(Arc::as_ref).collect();
    concat::concat(&refs).map_err(failure::corrupt)
}
