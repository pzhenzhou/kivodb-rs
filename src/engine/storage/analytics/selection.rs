//! Fixed-domain selection value checks. Arrow IPC remains the page codec.
use std::io::Cursor;

use super::FormatError;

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
        if span == 0 || span > 65536 || cardinality == 0 || cardinality > span {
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
                preflight_roaring(bytes)?;
                let mut cursor = Cursor::new(bytes);
                let bitmap = roaring::RoaringBitmap::deserialize_from(&mut cursor)
                    .map_err(|_| FormatError::Corruption("selection bitmap"))?;
                if cursor.position() != bytes.len() as u64
                    || bitmap.max().is_some_and(|p| u64::from(p) >= span)
                {
                    return Err(FormatError::Corruption(
                        "selection bitmap domain or trailing bytes",
                    ));
                }
                bitmap.len()
            }
        };
        if count != cardinality {
            return Err(FormatError::Corruption("selection payload cardinality"));
        }
        Ok(())
    }
}

/// Each page's local offsets fit one Roaring container with high key zero.
/// Inspect counts and offsets before the library allocates its container arrays.
fn preflight_roaring(bytes: &[u8]) -> Result<(), FormatError> {
    if bytes.len() > 131072 || bytes.len() < 9 {
        return Err(FormatError::Corruption("selection bitmap size"));
    }
    let cookie = u32::from_le_bytes(
        bytes[..4]
            .try_into()
            .map_err(|_| FormatError::Corruption("bitmap cookie"))?,
    );
    let (description, payload, run) = if cookie == 12346 {
        let count = u32::from_le_bytes(
            bytes[4..8]
                .try_into()
                .map_err(|_| FormatError::Corruption("bitmap count"))?,
        );
        if count != 1 || bytes.len() < 16 || bytes[12..16] != 16u32.to_le_bytes() {
            return Err(FormatError::Corruption("bitmap container count or offset"));
        }
        (8, 16, false)
    } else if cookie == 12347 {
        // Run-cookie size is encoded in its upper 16 bits. Exact cookie fixes
        // one container. Its one-byte bitmap has no unused set bits.
        if bytes[4] > 1 {
            return Err(FormatError::Corruption("bitmap run flags"));
        }
        (5, 9, bytes[4] == 1)
    } else {
        return Err(FormatError::Corruption("bitmap cookie or container count"));
    };
    if bytes[description..description + 2] != [0, 0] {
        return Err(FormatError::Corruption("bitmap high key"));
    }
    let count = u16::from_le_bytes(
        bytes[description + 2..description + 4]
            .try_into()
            .map_err(|_| FormatError::Corruption("bitmap cardinality"))?,
    ) as usize
        + 1;
    let payload_bytes = if run {
        if bytes.len() < payload + 2 {
            return Err(FormatError::Corruption("bitmap runs"));
        }
        let runs = u16::from_le_bytes(
            bytes[payload..payload + 2]
                .try_into()
                .map_err(|_| FormatError::Corruption("bitmap runs"))?,
        ) as usize;
        if runs == 0 || runs > 32768 {
            return Err(FormatError::Corruption("bitmap run count"));
        }
        2 + runs * 4
    } else if count <= 4096 {
        count * 2
    } else {
        8192
    };
    if bytes.len() != payload + payload_bytes {
        return Err(FormatError::Corruption("bitmap payload length"));
    }
    Ok(())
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
            let bitmap: roaring::RoaringBitmap = values.into_iter().collect();
            let mut bytes = Vec::new();
            bitmap.serialize_into(&mut bytes).unwrap();
            SelectionPayload::Bitmap(bytes.clone())
                .validate(65536, bitmap.len())
                .unwrap();
            bytes.push(0);
            assert!(
                SelectionPayload::Bitmap(bytes)
                    .validate(65536, bitmap.len())
                    .is_err()
            );
        }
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
