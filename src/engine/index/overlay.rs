//! Page-local masks. Only the modified tile needs a new bitmap on promotion.
use std::sync::{Arc, LazyLock};

use crate::domain::layout::FormatError;

const TILE_ROWS: usize = 4096;
const WORDS: usize = TILE_ROWS / 64;
const TILES: usize = crate::format::SELECTION_PAGE_ROWS / TILE_ROWS;
const PROMOTE: usize = 64;
const INLINE: usize = 7;

#[derive(Clone)]
pub(super) enum Tile {
    Sparse(Arc<[u16]>),
    Dense(Arc<[u64; WORDS]>),
}

impl Tile {
    fn insert(&mut self, offset: u16) {
        let index = usize::from(offset);
        match self {
            Self::Sparse(items) => {
                let Err(at) = items.binary_search(&offset) else {
                    return;
                };
                if items.len() + 1 < PROMOTE {
                    let mut values = [0; PROMOTE - 1];
                    values[..at].copy_from_slice(&items[..at]);
                    values[at] = offset;
                    values[at + 1..=items.len()].copy_from_slice(&items[at..]);
                    *items = Arc::from(&values[..items.len() + 1]);
                    return;
                }
                let mut bits = [0; WORDS];
                for &value in items.iter().chain([offset].iter()) {
                    bits[usize::from(value) / 64] |= 1 << (value % 64);
                }
                *self = Self::Dense(Arc::new(bits));
            }
            Self::Dense(bits) => Arc::make_mut(bits)[index / 64] |= 1 << (index % 64),
        }
    }

    fn merge(&self, words: &mut [u64]) {
        match self {
            Self::Dense(bits) => {
                for (word, bits) in words.iter_mut().zip(bits.iter()) {
                    *word |= bits;
                }
            }
            Self::Sparse(items) => {
                for &offset in items.iter() {
                    words[usize::from(offset) / 64] |= 1 << (offset % 64);
                }
            }
        }
    }
}

#[derive(Clone)]
pub(super) enum OverlayPage {
    Inline { len: u8, values: [u16; INLINE] },
    Tiles(Arc<[Tile; TILES]>),
}

impl Default for OverlayPage {
    fn default() -> Self {
        Self::Inline {
            len: 0,
            values: [0; INLINE],
        }
    }
}

impl OverlayPage {
    pub(super) fn insert(&mut self, offset: u16) {
        if let Self::Inline { len, values } = self {
            let n = usize::from(*len);
            let Err(at) = values[..n].binary_search(&offset) else {
                return;
            };
            if n < INLINE {
                values.copy_within(at..n, at + 1);
                values[at] = offset;
                *len += 1;
                return;
            }
            static EMPTY: LazyLock<Arc<[u16]>> = LazyLock::new(|| Arc::from([]));
            let mut tiles = std::array::from_fn(|_| Tile::Sparse(EMPTY.clone()));
            for &v in values.iter().chain([offset].iter()) {
                tiles[usize::from(v) / TILE_ROWS].insert(v % TILE_ROWS as u16);
            }
            *self = Self::Tiles(Arc::new(tiles));
        } else if let Self::Tiles(tiles) = self {
            Arc::make_mut(tiles)[usize::from(offset) / TILE_ROWS].insert(offset % TILE_ROWS as u16);
        }
    }

    pub(super) fn copy_cost(&self, prior: Option<&Self>, offset: u16) -> u64 {
        match self {
            Self::Inline { len, .. } => {
                let copied = matches!(prior,Some(Self::Inline{len:n,..}) if n==len);
                let promotion = usize::from(*len) == INLINE;
                512 * u64::from(copied) + 704 * u64::from(promotion)
            }
            Self::Tiles(tiles) => {
                let index = usize::from(offset) / TILE_ROWS;
                let directory = matches!(prior,Some(Self::Tiles(old)) if Arc::ptr_eq(old,tiles));
                let allocation = match &tiles[index] {
                    Tile::Dense(bits) => 640 * u64::from(directory || Arc::strong_count(bits) > 1),
                    Tile::Sparse(items) if items.len() == PROMOTE - 1 => 640,
                    Tile::Sparse(items)
                        if items.is_empty() || directory || Arc::strong_count(items) > 1 =>
                    {
                        160
                    }
                    _ => 0,
                };
                allocation + 832 * u64::from(directory)
            }
        }
    }

    // Allocation classes include the Arc header. Inline offsets occupy the
    // map entry itself. Empty tiles share one static allocation.
    pub(super) fn heap_bytes(&self) -> u64 {
        match self {
            Self::Inline { .. } => 0,
            Self::Tiles(tiles) => {
                320 + tiles
                    .iter()
                    .map(|tile| match tile {
                        Tile::Dense(_) => 640,
                        Tile::Sparse(v) if v.is_empty() => 0,
                        Tile::Sparse(v) => (16 + 2 * v.len() as u64).next_multiple_of(16) * 4 / 3,
                    })
                    .sum::<u64>()
            }
        }
    }

    pub(super) fn cardinality(&self) -> u64 {
        match self {
            Self::Inline { len, .. } => u64::from(*len),
            Self::Tiles(tiles) => tiles
                .iter()
                .map(|tile| match tile {
                    Tile::Sparse(offsets) => offsets.len() as u64,
                    Tile::Dense(bits) => bits.iter().map(|x| u64::from(x.count_ones())).sum(),
                })
                .sum(),
        }
    }

    pub(super) fn contains(&self, ordinal: u64) -> Result<bool, FormatError> {
        let offset =
            u16::try_from(ordinal).map_err(|_| FormatError::Corruption("overlay page ordinal"))?;
        Ok(match self {
            Self::Inline { len, values } => {
                values[..usize::from(*len)].binary_search(&offset).is_ok()
            }
            Self::Tiles(tiles) => {
                let local = offset % TILE_ROWS as u16;
                match &tiles[usize::from(offset) / TILE_ROWS] {
                    Tile::Sparse(values) => values.binary_search(&local).is_ok(),
                    Tile::Dense(bits) => bits[usize::from(local) / 64] & (1 << (local % 64)) != 0,
                }
            }
        })
    }

    /// Read a tile-aligned block, or the entire page. Only the final block
    /// may end before a tile boundary.
    pub(super) fn merge(&self, off: usize, words: &mut [u64]) {
        debug_assert!(off.is_multiple_of(TILE_ROWS));
        match self {
            Self::Inline { len, values } => {
                for &value in &values[..usize::from(*len)] {
                    if let Some(i) = usize::from(value).checked_sub(off)
                        && let Some(word) = words.get_mut(i / 64)
                    {
                        *word |= 1 << (i % 64);
                    }
                }
            }
            Self::Tiles(tiles) => {
                for (tile, words) in tiles[off / TILE_ROWS..].iter().zip(words.chunks_mut(WORDS)) {
                    tile.merge(words);
                }
            }
        }
    }

    pub(super) fn offsets(&self) -> impl Iterator<Item = usize> {
        let mut words = [0; WORDS * TILES];
        self.merge(0, &mut words);
        words.into_iter().enumerate().flat_map(|(i, mut bits)| {
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let offset = i * 64 + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(offset)
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{INLINE, OverlayPage, PROMOTE, TILE_ROWS, Tile};
    use crate::format::SELECTION_PAGE_ROWS;
    #[test]
    fn single_rep_overlay_boundaries_match_positions() {
        use crate::format::row_selection::{Domain, Membership, RowSelection};
        use crate::format::{SelectionMode, SelectionRoot};
        use crate::index::snapshot::FileOverlay;
        let rows = SELECTION_PAGE_ROWS as u64 + 3;
        let root = SelectionRoot::new(
            "table".into(),
            "history".into(),
            "file".into(),
            rows,
            0,
            SelectionMode::None,
        )
        .unwrap();
        let mut overlay = FileOverlay::empty(&root);
        let mut hits = Vec::new();
        for ordinal in (0..=PROMOTE as u64).chain([TILE_ROWS as u64, rows - 4, rows - 1]) {
            hits.push(ordinal);
            overlay.insert(ordinal).unwrap();
            overlay.insert(ordinal).unwrap();
            if hits.len() < INLINE || (hits.len() > INLINE + 1 && hits.len() < PROMOTE - 1) {
                continue;
            }
            let oracle = RowSelection::new(
                Domain::from_root(&root),
                Membership::Positions(hits.clone().into()),
            )
            .unwrap();
            assert_eq!(overlay.cardinality(), oracle.cardinality());
            for i in 0..rows {
                let size = SELECTION_PAGE_ROWS as u64;
                assert_eq!(
                    overlay.page_mask(i / size)(i % size).unwrap(),
                    oracle.contains(i).unwrap()
                );
            }
        }
        assert!(overlay.insert(rows).is_err());
    }
    #[test]
    fn immutable_sparse_and_dense_tiles() {
        assert_eq!(size_of::<OverlayPage>(), 16);
        assert_eq!(size_of::<Tile>(), 16);
        let mut page = OverlayPage::default();
        let last_sparse = (PROMOTE - 1) as u16;
        for i in 0..last_sparse {
            page.insert(i);
        }
        let old = page.clone();
        for i in last_sparse..=u16::MAX {
            page.insert(i);
        }
        page.insert(u16::MAX);
        assert_eq!(old.cardinality(), u64::from(last_sparse));
        assert!(old.heap_bytes() < page.heap_bytes());
        assert_eq!(page.heap_bytes(), 320 + 640 * super::TILES as u64);
        assert!(!old.contains(u64::from(last_sparse)).unwrap());
        assert_eq!(page.cardinality(), SELECTION_PAGE_ROWS as u64);
        assert!(page.offsets().eq(0..SELECTION_PAGE_ROWS));
        let mut words = [0; 128];
        page.merge(8192, &mut words);
        assert_eq!(words, [u64::MAX; 128]);
    }
}
