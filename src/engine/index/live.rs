//! Fixed bitmap for live positions in one immutable memory-run page.
use crate::domain::error::EngineError;
use crate::format::selection_span;

/// Private updates copy one bounded page. Published snapshots share the page.
#[derive(Clone, Debug)]
pub struct LivePage {
    span: u32,
    words: Box<[u64]>,
}

impl LivePage {
    pub(crate) fn allocation_bytes(rows: u64, page: u64) -> Result<u64, EngineError> {
        let (start, end) = selection_span(rows, page).map_err(crate::domain::failure::corrupt)?;
        Ok((end - start).div_ceil(64) * 8)
    }

    pub(crate) fn empty_for(rows: u64, page: u64) -> Result<Self, EngineError> {
        let (start, end) = selection_span(rows, page).map_err(crate::domain::failure::corrupt)?;
        Ok(Self {
            span: (end - start) as u32,
            words: vec![0; (end - start).div_ceil(64) as usize].into_boxed_slice(),
        })
    }

    pub(crate) fn set_member(&mut self, offset: u64, present: bool) -> Result<(), EngineError> {
        if offset >= u64::from(self.span) {
            return Err(crate::domain::failure::corrupt(
                "live page position outside domain",
            ));
        }
        let word = &mut self.words[offset as usize / 64];
        let mask = 1 << (offset % 64);
        if present {
            *word |= mask;
        } else {
            *word &= !mask;
        }
        Ok(())
    }

    pub(crate) fn bytes(&self) -> u64 {
        (self.words.len() * 8) as u64
    }

    pub fn span(&self) -> u32 {
        self.span
    }

    pub fn cardinality(&self) -> u64 {
        self.words
            .iter()
            .map(|word| u64::from(word.count_ones()))
            .sum()
    }

    pub fn contains(&self, offset: u16) -> bool {
        u32::from(offset) < self.span
            && self.words[offset as usize / 64] & (1 << (offset % 64)) != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_copy_and_partial_domain_are_bounded() {
        let mut old = LivePage::empty_for(65_540, 1).unwrap();
        old.set_member(3, true).unwrap();
        let mut next = old.clone();
        next.set_member(3, false).unwrap();
        assert!(old.contains(3));
        assert_eq!(old.cardinality(), 1);
        assert_eq!(next.cardinality(), 0);
        assert!(!old.contains(4));
        assert!(old.set_member(4, true).is_err());
        assert_eq!(LivePage::allocation_bytes(65_540, 1).unwrap(), 8);
        assert_eq!(LivePage::allocation_bytes(65_536, 0).unwrap(), 8192);
        assert!(LivePage::empty_for(u64::MAX, u64::MAX).is_err());
    }
}
