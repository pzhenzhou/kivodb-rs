//! Two-stage evaluation in live-row coordinates, with one gather per physical domain.
use std::cell::OnceCell;
use std::collections::HashMap;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;

use super::cache::SealedColumn;
use super::{Chunk, Rows, SealedRead, SealedWork, TailCache, TailMemory, memory};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::access::ProjectionSlot;
use crate::query::dynamic::extract;
use crate::query::dynamic::extract::VirtualDynamicColumn;
use crate::query::exec::views::retained;
use crate::query::registry::Registration;
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::conform;

pub(super) enum Source<'a> {
    Raw(&'a Chunk),
    Sealed(&'a SealedWork, &'a TailCache),
}

struct Page {
    index: usize,
    rows: Rows,
}

// A view on one filter stage. Page masks and virtual source slices are reused across fields.
struct Window<'a> {
    source: &'a Source<'a>,
    snapshot: &'a QuerySnapshot,
    mem: &'a TailMemory,
    rows: Rows,
    multiple: bool,
    pages: OnceCell<Result<Vec<Page>, EngineError>>,
    dynamic: Option<(usize, Vec<ArrayRef>)>,
}

impl<'a> Window<'a> {
    fn new(
        source: &'a Source<'a>,
        snapshot: &'a QuerySnapshot,
        mem: &'a TailMemory,
        local: &Rows,
        multiple: bool,
    ) -> Result<Self, EngineError> {
        let rows = match source {
            Source::Sealed(sealed, _) => sealed.live.compose(local, mem)?,
            Source::Raw(_) => local.clone(),
        };
        mem.scratch(rows.predicate_bound())?;
        Ok(Self {
            source,
            snapshot,
            mem,
            rows,
            multiple,
            pages: OnceCell::new(),
            dynamic: None,
        })
    }

    fn pages(&self, chunk: &Chunk) -> Result<&[Page], EngineError> {
        self.pages
            .get_or_init(|| {
                let mut scratch = 0usize;
                for page in &chunk.pages {
                    if !page.full_live || !matches!(self.rows, Rows::All(_)) {
                        let span = (page.end - page.start) as usize;
                        scratch = scratch
                            .saturating_add(span.div_ceil(8) + 2 * span * size_of::<usize>() + 256);
                    }
                }
                self.mem.scratch(scratch)?;
                let mut plan = Vec::with_capacity(chunk.pages.len());
                for (index, page) in chunk.pages.iter().enumerate() {
                    let selected = self.rows.slice(page.chunk_offset as usize, page.row_count);
                    if selected.count() == 0 {
                        continue;
                    }
                    let rows = if page.full_live {
                        selected
                    } else {
                        let len = (page.end - page.start) as usize;
                        let offsets = page
                            .live
                            .offsets()
                            .map(u64::from)
                            .filter(|pos| *pos >= page.skip)
                            .take(page.row_count)
                            .map(|pos| (pos - page.skip) as usize);
                        selected.scattered_live(len, offsets)
                    };
                    plan.push(Page { index, rows });
                }
                Ok(plan)
            })
            .as_ref()
            .map(Vec::as_slice)
            .map_err(Clone::clone)
    }

    fn slices(
        &self,
        chunk: &Chunk,
        index: usize,
        staging: &TailMemory,
    ) -> Result<Vec<ArrayRef>, EngineError> {
        let pages = self.pages(chunk)?;
        let mut parts = Vec::with_capacity(pages.len());
        let mut bound = 0usize;
        for piece in pages {
            let page = &chunk.pages[piece.index];
            let input = page
                .payload
                .columns()
                .get(index)
                .ok_or_else(|| failure::corrupt("Tail projection outside payload"))?;
            let span = if page.start == 0 && page.end as usize == input.len() {
                input.clone()
            } else {
                input.slice(page.start as usize, (page.end - page.start) as usize)
            };
            let view = self.snapshot.view();
            let span = view.roots().updates().overlay_range(
                view.schema().fields()[index].id,
                &crate::index::Container::Tail(page.raw.record.revision),
                span,
                page.start..page.end,
            )?;
            bound = bound.saturating_add(piece.rows.gather_bound(&span)?);
            parts.push(span);
        }
        staging.scratch(bound)?;
        for (part, piece) in parts.iter_mut().zip(pages) {
            *part = piece.rows.gather(part, self.multiple)?;
        }
        Ok(parts)
    }

    fn sealed_read<'b>(
        &'b self,
        work: &'b SealedWork,
        cache: &'b TailCache,
        reg: &'b Registration,
    ) -> SealedRead<'b> {
        SealedRead {
            block: &work.block,
            cache,
            snapshot: self.snapshot,
            pool: reg.memory(),
            mem: self.mem,
        }
    }

    fn column(&self, index: usize, reg: &Registration) -> Result<ArrayRef, EngineError> {
        match self.source {
            Source::Raw(chunk) => {
                let stage = self.mem.window();
                let parts = self.slices(chunk, index, &stage)?;
                let pages = self.pages(chunk)?;
                if let [piece] = pages {
                    let result = parts.into_iter().next().expect("one page");
                    let page = &chunk.pages[piece.index];
                    if piece.rows.copies() && memory::copies_values(result.data_type()) {
                        return self.mem.own(result, stage.into_charge());
                    }
                    if !piece.rows.copies()
                        && result.len().saturating_mul(2) >= page.payload.num_rows()
                        && retained::fits_column(&result, page.raw.logical_bytes as usize)?
                    {
                        return self.mem.raw_alias(result, &page.raw);
                    }
                    return self.mem.detach(&result);
                }
                self.assemble(&parts)
            }
            Source::Sealed(work, cache) => self
                .sealed_read(work, cache, reg)
                .column(index)?
                .select(&self.rows, self.mem, self.multiple),
        }
    }

    fn assemble(&self, parts: &[ArrayRef]) -> Result<ArrayRef, EngineError> {
        let bytes = parts.iter().try_fold(0usize, |sum, a| {
            memory::value_bytes(a).map(|n| sum.saturating_add(n))
        })?;
        let owner = self.mem.reserve(memory::allocation(bytes, &parts[0]))?;
        let result = memory::concat(parts)?;
        if memory::copies_values(result.data_type()) {
            self.mem.own(result, owner)
        } else {
            // Nested concat or byte views may share several record or staging owners.
            // Detach this escaping field before releasing those input reservations.
            self.mem.detach(&result)
        }
    }

    fn virtual_column(
        &mut self,
        spec: &VirtualDynamicColumn,
        reg: &Registration,
    ) -> Result<ArrayRef, EngineError> {
        let (array, extracted_rows) = match self.source {
            Source::Raw(chunk) => {
                if self
                    .dynamic
                    .as_ref()
                    .is_none_or(|(idx, _)| *idx != spec.source_index)
                {
                    self.dynamic = Some((
                        spec.source_index,
                        self.slices(chunk, spec.source_index, self.mem)?,
                    ));
                }
                let slices = &self.dynamic.as_ref().expect("initialized source slices").1;
                let bound = slices.iter().try_fold(0usize, |sum, a| {
                    memory::extract_bound(a).map(|n| sum.saturating_add(n))
                })?;
                let owner = self.mem.reserve(bound)?;
                let parts = slices
                    .iter()
                    .map(|a| extract::extract_from_unshredded(a, spec))
                    .collect::<Result<Vec<_>, _>>()?;
                let array = if let [one] = parts.as_slice() {
                    if spec.declared_path {
                        self.mem.detach(one)?
                    } else {
                        self.mem.own(one.clone(), owner)?
                    }
                } else {
                    self.assemble(&parts)?
                };
                (array, self.rows.count() as u64)
            }
            Source::Sealed(work, cache) => self.sealed_read(work, cache, reg).virtual_column(
                spec,
                &self.rows,
                self.rows.count(),
            )?,
        };
        if extracted_rows > 0 {
            reg.record_tail_dynamic_extract(extracted_rows);
            #[cfg(test)]
            {
                let mut map = super::counters_map().lock().unwrap();
                let entry = map
                    .entry(self.snapshot.view().identity().clone())
                    .or_default();
                entry.extract_calls += 1;
                entry.extract_rows += extracted_rows;
            }
        }
        Ok(array)
    }
}

impl Source<'_> {
    pub(super) fn evaluate(
        &self,
        state: &super::Scan,
        mem: &TailMemory,
    ) -> Result<Option<RecordBatch>, EngineError> {
        let reg = &state.registration;
        let (live, num_real) = match self {
            Self::Raw(chunk) => (chunk.total_rows, chunk.pages[0].payload.num_columns()),
            Self::Sealed(work, _) => {
                if !work.block.may_match(&state.filter, state.snapshot.view()) {
                    #[cfg(test)]
                    {
                        let mut map = super::counters_map().lock().unwrap();
                        map.entry(state.snapshot.view().identity().clone())
                            .or_default()
                            .pruned_pages += work.page_count as u64;
                    }
                    return Ok(None);
                }
                (work.live.count(), work.block.num_columns())
            }
        };
        reg.record_tail_chunk();
        if state.output.fields().is_empty() && !state.filter.has_row_filter() {
            return count(&state.output, live);
        }

        mem.scratch(state.filter.mask_bytes(live))?;
        let all = Rows::All(live);
        let projected = state.output.fields().len();
        let (real_inputs, virtual_inputs) = state.filter.stage_widths();
        let full = Window::new(
            self,
            &state.snapshot,
            mem,
            &all,
            if real_inputs == 0 {
                projected > 1
            } else {
                real_inputs > 1
            },
        )?;
        let mut sealed_fields = HashMap::<usize, SealedColumn>::new();
        let mut real = HashMap::new();
        let stage1 = state
            .filter
            .eval_real_stage(|idx| {
                if let Self::Sealed(work, cache) = self {
                    let field = full.sealed_read(work, cache, reg).column(idx)?;
                    mem.scratch(full.rows.gather_bound(field.part())?)?;
                    let array = full.rows.gather(field.part(), full.multiple)?;
                    sealed_fields.insert(idx, field);
                    return Ok(array);
                }
                let a = full.column(idx, reg)?;
                real.insert(idx, a.clone());
                Ok(a)
            })?
            .map(Rows::from_bits)
            .unwrap_or_else(|| all.clone());
        if stage1.count() == 0 {
            return Ok(None);
        }
        reg.record_tail_stage1_survivors(stage1.count() as u64);
        let virtual_multiple = if virtual_inputs == 0 {
            projected > 1
        } else {
            virtual_inputs > 1
        };
        let mut first = if matches!(stage1, Rows::All(_)) {
            full
        } else {
            Window::new(self, &state.snapshot, mem, &stage1, virtual_multiple)?
        };
        first.multiple = virtual_multiple;
        let virtuals = state.filter.eval_virtual_stage(|slot| match slot {
            ProjectionSlot::Real(idx) => match real.get(&idx) {
                Some(a) => stage1.apply(a, mem),
                None => {
                    if let Self::Sealed(work, cache) = self {
                        let col = match sealed_fields.entry(idx) {
                            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                            std::collections::hash_map::Entry::Vacant(entry) => {
                                entry.insert(first.sealed_read(work, cache, reg).column(idx)?)
                            }
                        };
                        mem.scratch(first.rows.gather_bound(col.part())?)?;
                        first.rows.gather(col.part(), first.multiple)
                    } else {
                        first.column(idx, reg)
                    }
                }
            },
            ProjectionSlot::Virtual(spec) => first.virtual_column(&spec, reg),
        })?;
        let relative = virtuals
            .relative
            .map(Rows::from_bits)
            .unwrap_or(Rows::All(stage1.count()));
        if relative.count() == 0 {
            return Ok(None);
        }
        if state.output.fields().is_empty() {
            return count(&state.output, relative.count());
        }
        let final_rows = stage1.compose(&relative, mem)?;
        let mut final_window = if matches!(relative, Rows::All(_)) {
            first
        } else {
            Window::new(self, &state.snapshot, mem, &final_rows, projected > 1)?
        };
        final_window.multiple = projected > 1;
        let mut columns = Vec::new();
        for slot in state.projection.slots_or_all(num_real) {
            columns.push(match slot {
                ProjectionSlot::Real(idx) => match real.get(&idx) {
                    Some(a) => final_rows.apply(a, mem)?,
                    None => {
                        if let Some(col) = sealed_fields.get(&idx) {
                            col.select(&final_window.rows, mem, projected > 1)?
                        } else {
                            final_window.column(idx, reg)?
                        }
                    }
                },
                ProjectionSlot::Virtual(spec) => match virtuals.extracted.get(&spec.name) {
                    Some(a) => relative.apply(a, mem)?,
                    None => final_window.virtual_column(&spec, reg)?,
                },
            });
        }
        if matches!(self, Self::Sealed(..))
            && !state
                .output
                .fields()
                .iter()
                .any(|f| f.data_type() == &arrow_schema::DataType::Utf8View)
        {
            for col in &mut columns {
                *col = mem.canonical(col.clone())?;
            }
        }
        conform::conform(columns, &state.output).map(Some)
    }
}
fn count(schema: &SchemaRef, len: usize) -> Result<Option<RecordBatch>, EngineError> {
    RecordBatch::try_new_with_options(
        schema.clone(),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(len)),
    )
    .map(Some)
    .map_err(failure::corrupt)
}
