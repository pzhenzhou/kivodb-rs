//! Fixed-domain selection value checks. Arrow IPC remains the page codec.
use super::FormatError;

/// Number of local positions represented by one persistent selection page.
pub const SELECTION_PAGE_ROWS: usize = 65_536;
/// Fixed Binary payload length for the Bitmap encoding.
pub const SELECTION_BITMAP_BYTES: usize = SELECTION_PAGE_ROWS / 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectionPayload {
    All,
    Ranges(Vec<(u32, u32)>),
    Positions(Vec<u16>),
    Bitmap(Vec<u8>),
}
impl SelectionPayload {
    /// Fixed UInt8 wire discriminants; zero and unknown tags are invalid.
    pub fn tag(&self) -> u8 {
        match self {
            Self::All => 1,
            Self::Ranges(_) => 2,
            Self::Positions(_) => 3,
            Self::Bitmap(_) => 4,
        }
    }

    pub fn validate(&self, span: u64, cardinality: u64) -> Result<(), FormatError> {
        if span == 0 || span > SELECTION_PAGE_ROWS as u64 || cardinality == 0 || cardinality > span
        {
            return Err(FormatError::Corruption("selection span or cardinality"));
        }
        let count = match self {
            Self::All => span,
            Self::Ranges(ranges) => {
                if ranges.len() > 32768 {
                    return Err(FormatError::Corruption("selection range count"));
                }
                let mut previous = None;
                let mut count = 0;
                for &(start, end) in ranges {
                    if start >= end || u64::from(end) > span || previous.is_some_and(|p| start <= p)
                    {
                        return Err(FormatError::Corruption("selection ranges"));
                    }
                    count += u64::from(end - start);
                    previous = Some(end);
                }
                count
            }
            Self::Positions(positions) => {
                if positions.len() > 65536
                    || positions.windows(2).any(|w| w[0] >= w[1])
                    || positions.last().is_some_and(|p| u64::from(*p) >= span)
                {
                    return Err(FormatError::Corruption("selection positions"));
                }
                positions.len() as u64
            }
            Self::Bitmap(bytes) => {
                if bytes.len() != SELECTION_BITMAP_BYTES {
                    return Err(FormatError::Corruption("selection bitmap size"));
                }
                let mut count = 0;
                for (index, byte) in bytes.iter().enumerate() {
                    let remaining = span.saturating_sub(index as u64 * 8).min(8);
                    let mask = ((1u16 << remaining) - 1) as u8;
                    if byte & !mask != 0 {
                        return Err(FormatError::Corruption("selection bitmap domain"));
                    }
                    count += u64::from(byte.count_ones());
                }
                count
            }
        };
        if count != cardinality {
            return Err(FormatError::Corruption("selection payload cardinality"));
        }
        Ok(())
    }
}

/// The last physical page can end at u64::MAX without overflowing its boundary.
pub fn selection_span(rows: u64, page: u64) -> Result<(u64, u64), FormatError> {
    let start = page
        .checked_mul(65536)
        .filter(|start| *start < rows)
        .ok_or(FormatError::Corruption("selection page domain"))?;
    Ok((start, start.saturating_add(65536).min(rows)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selection_encodings_and_last_u64_page_are_bounded() {
        SelectionPayload::All.validate(65536, 65536).unwrap();
        SelectionPayload::Ranges(vec![(0, 1), (65535, 65536)])
            .validate(65536, 2)
            .unwrap();
        SelectionPayload::Positions(vec![0, 65535])
            .validate(65536, 2)
            .unwrap();
        for values in [vec![0, 65535], (0..65536).collect()] {
            let mut bytes = vec![0; SELECTION_BITMAP_BYTES];
            for &position in &values {
                bytes[position / 8] |= 1 << (position % 8);
            }
            SelectionPayload::Bitmap(bytes.clone())
                .validate(65536, values.len() as u64)
                .unwrap();
            bytes.push(0);
            assert!(
                SelectionPayload::Bitmap(bytes)
                    .validate(65536, values.len() as u64)
                    .is_err()
            );
        }
        let mut partial = vec![0; SELECTION_BITMAP_BYTES];
        partial[0] = 0b0100_0001;
        SelectionPayload::Bitmap(partial.clone())
            .validate(7, 2)
            .unwrap();
        assert!(
            SelectionPayload::Bitmap(partial.clone())
                .validate(6, 2)
                .is_err()
        );
        assert!(
            SelectionPayload::Bitmap(partial.clone())
                .validate(7, 1)
                .is_err()
        );
        partial[1] = 1;
        assert!(SelectionPayload::Bitmap(partial).validate(7, 3).is_err());
        assert!(
            SelectionPayload::Bitmap(vec![0; SELECTION_BITMAP_BYTES - 1])
                .validate(65536, 1)
                .is_err()
        );
        assert!(
            SelectionPayload::Ranges(vec![(0, 1), (1, 2)])
                .validate(2, 2)
                .is_err()
        );
        assert!(
            SelectionPayload::Positions(vec![1, 1])
                .validate(2, 2)
                .is_err()
        );
        assert!(SelectionPayload::All.validate(1, 0).is_err());
        let (start, end) = selection_span(u64::MAX, u64::MAX / 65536).unwrap();
        assert_eq!(end, u64::MAX);
        assert_eq!(end - start, 65535);
        assert!(selection_span(0, 0).is_err());
        assert!(selection_span(u64::MAX, u64::MAX).is_err());
        let mut hostile = vec![0; 16];
        hostile[..4].copy_from_slice(&12346u32.to_le_bytes());
        hostile[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(SelectionPayload::Bitmap(hostile).validate(1, 1).is_err());
    }
}
