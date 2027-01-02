//! Visibility for a captured file. Persistent pages cover eight Arrow blocks.
use arrow_buffer::{BooleanBuffer, MutableBuffer};

use super::*;
pub(in crate::query) use crate::query::cache::BLOCK_ROWS;

pub(in crate::query) struct BlockVisibility {
    rows: u64,
    hidden: bool,
    pages: Arc<crate::query::Metadata<BTreeMap<u64, SelectionPage>>>,
    overlay: Option<FileOverlay>,
    covered: Arc<[u64]>,
    _charge: MemoryReservation,
    _pin: Option<crate::query::memory::pins::LogicalPin>,
}

#[cfg(test)]
pub(super) fn check_block_masks(
    rows: u64,
    pages: &BTreeMap<u64, SelectionPage>,
    overlay: &FileOverlay,
    covered: &[u64],
    expected: &[u64],
    charge: &MemoryReservation,
) {
    let blocks = BlockVisibility {
        rows,
        hidden: false,
        pages: Arc::new(pages.clone().into()),
        overlay: Some(overlay.clone()),
        covered: covered.into(),
        _charge: charge.new_empty(),
        _pin: None,
    };
    let mut actual = Vec::new();
    for start in (0..rows as usize).step_by(BLOCK_ROWS) {
        let end = (start + BLOCK_ROWS).min(rows as usize);
        let mask = blocks.mask(start..end).unwrap();
        assert!(mask.inner().len() <= 1024);
        actual.extend(mask.set_indices().map(|i| (i + start) as u64));
        if end > start + 3 {
            assert_eq!(
                mask.slice(3, end - start - 3),
                blocks.mask(start + 3..end).unwrap()
            );
        }
    }
    assert_eq!(&actual, expected);
    for start in (0..rows).step_by(SELECTION_PAGE_ROWS) {
        let end = rows.min(start + SELECTION_PAGE_ROWS as u64);
        let pool =
            crate::query::memory::QueryMemory::new(&crate::common::config::QueryConfig::default())
                .unwrap()
                .view("range".into(), (end - start) * 4 + 16384);
        let work = MemoryConsumer::new("range selection").register(&pool);
        let selection = blocks.range_selection(&(start..end), &work).unwrap();
        let actual = match selection {
            Visible::Nothing => vec![],
            Visible::Rows(selection) => (start..end)
                .filter(|i| selection.row_count_in_range(&(*i..*i + 1)) == 1)
                .collect::<Vec<_>>(),
        };
        assert_eq!(
            actual,
            expected
                .iter()
                .copied()
                .filter(|i| (start..end).contains(i))
                .collect::<Vec<_>>()
        );
        assert!(work.size() <= 8 * ((end - start) as usize / 2));
    }
}

impl FileVisibility {
    pub(in crate::query) async fn block_visibility(
        &self,
        deletions: &FileDeletions,
        covered: Arc<[u64]>,
        charge: MemoryReservation,
        deadline: Instant,
    ) -> Result<BlockVisibility, EngineError> {
        let stored = self.file.deleted();
        let domain = Domain::from_root(stored);
        let rows = domain.rows();
        if covered.last().is_some_and(|&r| r >= rows) || covered.windows(2).any(|p| p[0] >= p[1]) {
            return Err(failure::corrupt("covered row domain/order"));
        }
        if let Some(overlay) = &self.overlay {
            overlay.validate_domain(&domain)?;
        }
        let pages = if matches!(stored.mode(), SelectionMode::Flat(_)) {
            if Instant::now() >= deadline {
                return Err(EngineError::Object(ObjectError::Transient(
                    "selection read deadline expired".into(),
                )));
            }
            let dirs = self
                .directories
                .as_ref()
                .ok_or_else(|| failure::corrupt("base file without directory capture"))?;
            deletions.pages(&self.file, dirs.format.limits()).await?
        } else {
            Arc::default()
        };
        let pin = pages.pin(deletions.memory(), None)?;
        if pin.is_none() {
            charge
                .try_grow(selection_pages_bytes(&pages))
                .map_err(|_| memory_error())?;
        }
        Ok(BlockVisibility {
            _pin: pin,
            rows,
            hidden: matches!(stored.mode(), SelectionMode::All),
            pages,
            overlay: self.overlay.clone(),
            covered,
            _charge: charge,
        })
    }
}

impl BlockVisibility {
    /// Absolute indices apply only inside this Vortex row range. Never
    /// publish them under the file-wide visible selection key.
    pub(in crate::query) fn range_selection(
        &self,
        rows: &std::ops::Range<u64>,
        charge: &MemoryReservation,
    ) -> Result<Visible, EngineError> {
        if self.hidden {
            return Ok(Visible::Nothing);
        }
        if self.pages.is_empty() && self.overlay.is_none() && self.covered.is_empty() {
            return Ok(Visible::Rows(Selection::All));
        }
        let start = usize::try_from(rows.start).map_err(|_| memory_error())?;
        let end = usize::try_from(rows.end).map_err(|_| memory_error())?;
        let len = end - start;
        let scratch = charge.new_empty();
        scratch
            .try_grow(len.div_ceil(BLOCK_ROWS) * (BLOCK_ROWS / 8 + size_of::<BooleanBuffer>()))
            .map_err(|_| memory_error())?;
        let masks = (start..end)
            .step_by(BLOCK_ROWS)
            .map(|i| self.mask(i..end.min(i + BLOCK_ROWS)))
            .collect::<Result<Vec<_>, _>>()?;
        Self::indices(start, len, &masks, charge)
    }

    fn indices(
        start: usize,
        len: usize,
        masks: &[BooleanBuffer],
        charge: &MemoryReservation,
    ) -> Result<Visible, EngineError> {
        let live = masks
            .iter()
            .map(BooleanBuffer::count_set_bits)
            .sum::<usize>();
        if live == 0 {
            return Ok(Visible::Nothing);
        }
        if live == len {
            return Ok(Visible::Rows(Selection::All));
        }
        let count = live.min(len - live);
        charge
            .try_grow(count * size_of::<u64>())
            .map_err(|_| memory_error())?;
        let include = live == count;
        let mut ids = Vec::with_capacity(count);
        for (block, mask) in masks.iter().enumerate() {
            let origin = start + block * BLOCK_ROWS;
            ids.extend(
                mask.iter()
                    .enumerate()
                    .filter_map(|(i, set)| (set == include).then_some((origin + i) as u64)),
            );
        }
        let ids = StrictSortedBuffer::try_new(Buffer::from(ids)).map_err(failure::corrupt)?;
        Ok(Visible::Rows(if include {
            Selection::IncludeByIndex(ids)
        } else {
            Selection::ExcludeByIndex(ids)
        }))
    }

    pub(in crate::query) fn selection(
        &self,
        charge: &MemoryReservation,
    ) -> Result<Visible, EngineError> {
        if self.hidden {
            return Ok(Visible::Nothing);
        }
        if self.pages.is_empty() && self.overlay.is_none() && self.covered.is_empty() {
            return Ok(Visible::Rows(Selection::All));
        }
        merge(
            self.rows,
            &self.pages,
            self.overlay.as_ref(),
            &self.covered,
            charge,
        )
    }

    /// One block-local bitmap. Offsets need not be word-aligned because a native
    /// Arrow part or a partition can end in the middle of a logical block.
    pub(in crate::query) fn mask(
        &self,
        rows: std::ops::Range<usize>,
    ) -> Result<BooleanBuffer, EngineError> {
        let n = rows.len();
        if n == 0 || self.hidden {
            return Ok(BooleanBuffer::new_unset(n));
        }
        if rows.end as u64 > self.rows || rows.start / BLOCK_ROWS != (rows.end - 1) / BLOCK_ROWS {
            return Err(failure::corrupt("visibility block range"));
        }
        let begin = rows.start / BLOCK_ROWS * BLOCK_ROWS;
        let len = usize::try_from((self.rows - begin as u64).min(BLOCK_ROWS as u64))
            .map_err(failure::corrupt)?;
        let number = (begin / SELECTION_PAGE_ROWS) as u64;
        let off = begin % SELECTION_PAGE_ROWS;
        let p = self.pages.get(&number);
        let overlay = self.overlay.as_ref().filter(|o| o.has_page(number));
        let lo = self.covered.partition_point(|&x| x < begin as u64);
        let hi = self.covered.partition_point(|&x| x < (begin + len) as u64);
        if p.is_none() && overlay.is_none() && lo == hi {
            return Ok(BooleanBuffer::new_set(n));
        }
        let mut out = MutableBuffer::from_len_zeroed(len.div_ceil(64) * 8);
        let words = out.typed_data_mut::<u64>();
        merge_page_words(words, p.map(SelectionPage::payload), off, len);
        if let Some(page) = overlay {
            page.merge_page(number, off, words);
        }
        for &v in &self.covered[lo..hi] {
            let j = v as usize - begin;
            words[j / 64] |= 1 << (j % 64);
        }
        visible_words(words, len);
        Ok(BooleanBuffer::new(out.into(), rows.start - begin, n))
    }
}

/// Intersect file deletion encodings with the selected physical row window.
fn merge_page_words(words: &mut [u64], payload: Option<&SelectionPayload>, off: usize, len: usize) {
    match payload {
        Some(SelectionPayload::All) => words.fill(u64::MAX),
        Some(SelectionPayload::Bitmap(bits)) => {
            for (word, bytes) in words
                .iter_mut()
                .zip(bits[off / 8..].as_chunks::<8>().0.iter())
            {
                *word = u64::from_le_bytes(*bytes);
            }
        }
        Some(SelectionPayload::Positions(pos)) => {
            let ends = pos.partition_point(|&v| (v as usize) < off + len);
            for &v in &pos[pos.partition_point(|&v| (v as usize) < off)..ends] {
                let j = v as usize - off;
                words[j / 64] |= 1 << (j % 64);
            }
        }
        Some(SelectionPayload::Ranges(ranges)) => {
            for &(a, b) in &ranges[ranges.partition_point(|&(_, b)| b as usize <= off)
                ..ranges.partition_point(|&(a, _)| (a as usize) < off + len)]
            {
                let first = (a as usize).max(off) - off;
                let end = (b as usize).min(off + len) - off;
                for (i, w) in words
                    .iter_mut()
                    .enumerate()
                    .take(end.div_ceil(64))
                    .skip(first / 64)
                {
                    let low = first.saturating_sub(i * 64);
                    let high = (end - i * 64).min(64);
                    *w |= (u64::MAX << low) & (u64::MAX >> (64 - high));
                }
            }
        }
        None => (),
    }
}

/// Clear padding bits before exposing a partial final block.
fn visible_words(words: &mut [u64], len: usize) {
    for w in &mut *words {
        *w = (!*w).to_le();
    }
    if !len.is_multiple_of(64) {
        words[len / 64] &= ((1u64 << (len % 64)) - 1).to_le();
    }
}
