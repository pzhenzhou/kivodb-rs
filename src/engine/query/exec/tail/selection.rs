//! Prepared selections over one ordered Tail domain.
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::DataType;
use arrow_select::filter::{FilterBuilder, FilterPredicate};
use datafusion::physical_expr_common::utils::scatter;

use super::memory::{self, TailMemory};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::BorrowedColumn;
use crate::query::error::from_datafusion;

#[derive(Clone)]
pub(super) enum Rows {
    Empty(usize),
    All(usize),
    Mask(Arc<Masked>),
}

pub(super) struct Masked {
    bits: BooleanBuffer,
    count: usize,
    contiguous: Option<usize>,
    predicate: OnceLock<FilterPredicate>,
}

impl Rows {
    pub(super) fn from_bits(bits: BooleanBuffer) -> Self {
        let count = bits.count_set_bits();
        if count == 0 {
            return Self::Empty(bits.len());
        }
        if count == bits.len() {
            return Self::All(bits.len());
        }
        let contiguous = bits
            .set_slices()
            .next()
            .and_then(|(lo, hi)| (hi - lo == count).then_some(lo));
        Self::Mask(Arc::new(Masked {
            bits,
            count,
            contiguous,
            predicate: OnceLock::new(),
        }))
    }

    pub(super) fn count(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::Empty(_) => 0,
            Self::Mask(mask) => mask.count,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::All(n) | Self::Empty(n) => *n,
            Self::Mask(mask) => mask.bits.len(),
        }
    }

    pub(super) fn slice(&self, start: usize, len: usize) -> Self {
        if start == 0 && len == self.len() {
            return self.clone();
        }
        match self {
            Self::All(_) => Self::All(len),
            Self::Empty(_) => Self::Empty(len),
            Self::Mask(mask) => Self::from_bits(mask.bits.slice(start, len)),
        }
    }

    /// Source ordinals in exactly the order returned by gather.
    pub(super) fn ordinals(&self, start: u64) -> impl Iterator<Item = u64> + '_ {
        let (all, bits) = match self {
            Self::All(n) => (*n, None),
            Self::Empty(_) => (0, None),
            Self::Mask(mask) => (0, Some(&mask.bits)),
        };
        (0..all)
            .chain(bits.into_iter().flat_map(BooleanBuffer::set_indices))
            .map(move |offset| start + offset as u64)
    }

    /// The inner selection indexes compact survivors in rank order.
    pub(super) fn compose(&self, inner: &Self, mem: &TailMemory) -> Result<Self, EngineError> {
        debug_assert_eq!(self.count(), inner.len());
        match (self, inner) {
            (_, Self::Empty(_)) | (Self::Empty(_), _) => Ok(Self::Empty(self.len())),
            (_, Self::All(_)) => Ok(self.clone()),
            (Self::All(_), _) => Ok(inner.clone()),
            (Self::Mask(outer), Self::Mask(relative)) => {
                mem.scratch(3 * self.len().div_ceil(8) + 192)?;
                let full = scatter(
                    &BooleanArray::new(outer.bits.clone(), None),
                    &BooleanArray::new(relative.bits.clone(), None),
                )
                .map_err(from_datafusion)?;
                let mask = full
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("Boolean scatter");
                let bits = match mask.nulls() {
                    Some(validity) => mask.values() & validity.inner(),
                    None => mask.values().clone(),
                };
                Ok(Self::from_bits(bits))
            }
        }
    }

    pub(super) fn predicate_bound(&self) -> usize {
        match self {
            Self::Mask(mask) if mask.contiguous.is_none() => mask
                .bits
                .len()
                .saturating_mul(2 * size_of::<usize>())
                .saturating_add(128),
            _ => 0,
        }
    }

    pub(super) fn contains(&self, offset: usize) -> bool {
        match self {
            Self::All(_) => true,
            Self::Empty(_) => false,
            Self::Mask(mask) => mask.bits.value(offset),
        }
    }

    pub(super) fn scattered_live(&self, span: usize, offsets: impl Iterator<Item = usize>) -> Self {
        let mut bits = BooleanBufferBuilder::new(span);
        bits.advance(span);
        for (rank, offset) in offsets.enumerate() {
            if self.contains(rank) {
                bits.set_bit(offset, true);
            }
        }
        Self::from_bits(bits.finish())
    }

    pub(super) fn copies(&self) -> bool {
        matches!(self, Self::Mask(mask) if mask.contiguous.is_none())
    }

    /// Scratch for the predicate and output must already belong to the window.
    pub(super) fn gather(&self, input: &ArrayRef, multiple: bool) -> Result<ArrayRef, EngineError> {
        debug_assert_eq!(input.len(), self.len());
        match self {
            Self::Empty(_) => Ok(input.slice(0, 0)),
            Self::All(_) => Ok(input.clone()),
            Self::Mask(mask) => {
                if let Some(start) = mask.contiguous {
                    return Ok(input.slice(start, mask.count));
                }
                let predicate = mask.predicate.get_or_init(|| {
                    let builder = FilterBuilder::new(&BooleanArray::new(mask.bits.clone(), None));
                    if multiple || FilterBuilder::is_optimize_beneficial(input.data_type()) {
                        builder.optimize().build()
                    } else {
                        builder.build()
                    }
                });
                predicate.filter(input.as_ref()).map_err(failure::corrupt)
            }
        }
    }

    pub(super) fn gather_bound(&self, input: &ArrayRef) -> Result<usize, EngineError> {
        if !self.copies() {
            return Ok(0);
        }
        let width = match input.data_type() {
            DataType::Boolean => Some(1),
            DataType::Utf8View | DataType::BinaryView => Some(16),
            t => t.primitive_width(),
        };
        let bytes = match width {
            Some(w) => self.count().saturating_mul(w + 1),
            None => memory::value_bytes(input)?,
        };
        Ok(memory::allocation(bytes, input))
    }

    /// Select from a cache entry without exporting an unpinned part.
    pub(super) fn cached(
        &self,
        column: &BorrowedColumn,
        mem: &TailMemory,
        multiple: bool,
    ) -> Result<ArrayRef, EngineError> {
        let part = column.part(0);
        let view = matches!(part.data_type(), DataType::Utf8View | DataType::BinaryView);
        let retain = || {
            let mask = match self {
                Self::Mask(m) => &m.bits,
                _ => &BooleanBuffer::new_unset(0),
            };
            column.can_retain(0, 0, mask, self.count())
        };
        let nested =
            part.data_type().is_nested() || matches!(part.data_type(), DataType::Dictionary(..));
        if !self.copies()
            && (retain()
                || (nested
                    && self.count().saturating_mul(2) >= part.len()
                    && crate::query::exec::views::retained::fits_column(
                        &self.gather(part, multiple)?,
                        column.weight(),
                    )?))
        {
            return self.gather(&column.pin_part(0)?, multiple);
        }
        let owner = mem.reserve(self.gather_bound(part)?)?;
        if self.copies() && view {
            use arrow_array::cast::AsArray;
            let inline = match part.data_type() {
                DataType::Utf8View => part.as_string_view().data_buffers().is_empty(),
                _ => part.as_binary_view().data_buffers().is_empty(),
            };
            if inline {
                return mem.own(self.gather(part, multiple)?, owner);
            }
            if !retain() {
                let selected = self.gather(part, multiple)?;
                return mem.compact_filtered_view(selected);
            }
            let result = self.gather(&column.pin_part(0)?, multiple)?;
            return mem.own_headers(result, owner);
        }
        let selected = self.gather(part, multiple)?;
        if self.copies() && memory::copies_values(part.data_type()) {
            return mem.own(selected, owner);
        }
        // Arrow may share descriptors, dictionary values, or nested children.
        // Only a cache lease may escape with any of those buffers.
        mem.detach(&selected)
    }

    /// Input already owns its backing. Recheck new aliases after a partial selection.
    pub(super) fn apply(
        &self,
        input: &ArrayRef,
        mem: &TailMemory,
    ) -> Result<ArrayRef, EngineError> {
        if matches!(self, Self::All(_)) {
            return Ok(input.clone());
        }
        mem.scratch(self.predicate_bound())?;
        let owner = mem.reserve(self.gather_bound(input)?)?;
        let selected = self.gather(input, true)?;
        if self.copies() && memory::copies_values(input.data_type()) {
            return mem.own(selected, owner);
        }
        if !self.copies()
            && self.count().saturating_mul(2) >= input.len()
            && mem.can_keep_slice(&selected)?
        {
            return Ok(selected);
        }
        mem.detach(&selected)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int32Array;

    use super::*;

    #[test]
    fn compact_survivors_scatter_through_sliced_live_and_stage_masks() {
        let registration = crate::query::tests::registration();
        let mem = TailMemory::new(&registration);
        let live = Rows::from_bits(BooleanBuffer::collect_bool(83, |i| i % 3 != 0).slice(7, 65));
        let real = Rows::from_bits(BooleanBuffer::collect_bool(live.count(), |i| i % 2 == 0));
        let second = Rows::from_bits(BooleanBuffer::collect_bool(real.count(), |i| i % 3 == 0));
        let selected = live
            .compose(&real.compose(&second, &mem).unwrap(), &mem)
            .unwrap();
        let input: ArrayRef = Arc::new(Int32Array::from_iter_values(0..65));
        let expected = (0..65)
            .filter(|i| (i + 7) % 3 != 0)
            .step_by(2)
            .step_by(3)
            .collect::<Vec<_>>();
        for _ in 0..2 {
            let result = selected.apply(&input, &mem).unwrap();
            assert_eq!(
                result
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                expected
            );
        }
        let Rows::Mask(mask) = &selected else {
            panic!("holey domain")
        };
        assert!(mask.predicate.get().is_some());
    }
}

#[cfg(test)]
#[test]
fn clipped_span_ordinals_match_gather() {
    let span = crate::query::cache::tail_block::RevisionSpan {
        csn: 2,
        run: crate::common::identity::RunId::fresh(),
        source_start: 101,
        start_row: 3,
        len: 5,
    };
    let selected = Rows::from_bits(BooleanBuffer::collect_bool(10, |i| {
        [1, 3, 5, 6, 9].contains(&i)
    }));
    let rows = selected.slice(span.start_row as usize, span.len as usize);
    let input: ArrayRef = Arc::new(arrow_array::UInt64Array::from_iter_values(98..108));
    let values = rows
        .gather(
            &input.slice(span.start_row as usize, span.len as usize),
            false,
        )
        .unwrap();
    let ids = rows.ordinals(span.source_start).collect::<Vec<_>>();
    assert_eq!(ids, [101, 103, 104]);
    assert_eq!(
        values.as_ref(),
        &arrow_array::UInt64Array::from(ids) as &dyn Array
    );
}

#[cfg(test)]
#[test]
fn page_rank_mapping_matches_scatter_with_offsets_and_holes() {
    let registration = crate::query::tests::registration();
    let mem = TailMemory::new(&registration);
    for skip in [0, 1, 7, 19] {
        let visible = BooleanBuffer::collect_bool(151, |i| i % 5 != 0).slice(skip, 128);
        for step in [1, 3, 12, 256] {
            let count = visible.count_set_bits();
            let selected = Rows::from_bits(
                BooleanBuffer::collect_bool(count + 5, |i| i % step == 0).slice(5, count),
            );
            let actual = selected.scattered_live(visible.len(), visible.set_indices());
            let expected = Rows::from_bits(visible.clone())
                .compose(&selected, &mem)
                .unwrap();
            let input: ArrayRef = Arc::new(arrow_array::Int32Array::from_iter_values(0..128));
            assert_eq!(
                actual.gather(&input, false).unwrap().to_data(),
                expected.gather(&input, false).unwrap().to_data()
            );
        }
    }
}
