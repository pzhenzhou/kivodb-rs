//! Projected live Tail rows, coalesced into bounded output batches.
use std::mem;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt64Array};
use arrow_schema::SchemaRef;
use arrow_select::coalesce::BatchCoalescer;
use arrow_select::take;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{TryStreamExt, stream};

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
    batch_size: usize,
) -> SendableRecordBatchStream {
    let state = Scan {
        snapshot,
        registration,
        pages,
        projection,
        output: output.clone(),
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
            let Some(page) = state.pages.get(state.next_page) else {
                state
                    .coalescer
                    .finish_buffered_batch()
                    .map_err(failure::corrupt)?;
                return Ok(state
                    .coalescer
                    .next_completed_batch()
                    .map(|batch| (batch, state)));
            };
            state.pending = Some(read_page(
                &state.snapshot,
                page,
                &state.projection,
                &state.output,
            )?);
            state.next_page += 1;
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
    next_page: usize,
    pending: Option<RecordBatch>,
    coalescer: BatchCoalescer,
    batch_size: usize,
}

fn read_page(
    snapshot: &QuerySnapshot,
    page: &TailPage,
    projection: &FileProjection,
    output: &SchemaRef,
) -> Result<RecordBatch, EngineError> {
    let raw = snapshot
        .view()
        .tail()
        .record(page.id.revision)
        .filter(|raw| raw.run == page.id.run)
        .ok_or_else(|| failure::corrupt("Tail page without its raw record"))?;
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
    if output.fields().is_empty() {
        let options =
            RecordBatchOptions::new().with_row_count(Some(page.live.cardinality() as usize));
        return RecordBatch::try_new_with_options(output.clone(), Vec::new(), &options)
            .map_err(failure::corrupt);
    }
    let indices =
        UInt64Array::from_iter_values(page.live.offsets().map(|offset| start + u64::from(offset)));
    let slots = projection.slots_or_all(payload.num_columns());
    let mut taken_dynamic: Option<(usize, arrow_array::ArrayRef)> = None;
    let mut columns = Vec::with_capacity(slots.len());
    for slot in &slots {
        match slot {
            ProjectionSlot::Real(index) => {
                let column = payload
                    .columns()
                    .get(*index)
                    .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
                columns
                    .push(take::take(column.as_ref(), &indices, None).map_err(failure::corrupt)?);
            }
            ProjectionSlot::Virtual(spec) => {
                let raw_value = match &taken_dynamic {
                    Some((cached_index, array)) if *cached_index == spec.source_index => {
                        array.clone()
                    }
                    _ => {
                        let column = payload.columns().get(spec.source_index).ok_or_else(|| {
                            failure::corrupt("Tail virtual source outside payload")
                        })?;
                        let array = take::take(column.as_ref(), &indices, None)
                            .map_err(failure::corrupt)?;
                        taken_dynamic = Some((spec.source_index, array.clone()));
                        array
                    }
                };
                columns.push(dynamic_extract::extract_from_unshredded(&raw_value, spec)?);
            }
        }
    }
    let batch = conform::conform(columns, output)?;
    Ok(batch)
}
