//! Roaring implementation for the legacy posting format. Analytics selections
//! use Arrow buffers and do not depend on this codec.
use std::io::Cursor;

use roaring::RoaringBitmap;

use super::PostingError;
use crate::common::config::PostingLimits;

/// One immutable page. Offsets occupy a domain of at most 65,536 rows.
#[derive(Clone, Debug)]
pub struct PostingPage {
    span: u32,
    bitmap: RoaringBitmap,
}

impl PostingPage {
    pub(crate) fn empty_for(rows: u64, page: u64) -> Result<Self, PostingError> {
        let start = page.checked_mul(65_536).ok_or(PostingError::InvalidInput)?;
        let remaining = rows
            .checked_sub(start)
            .filter(|n| *n > 0)
            .ok_or(PostingError::InvalidInput)?;
        Ok(Self {
            span: remaining.min(65_536) as u32,
            bitmap: RoaringBitmap::new(),
        })
    }

    pub(crate) fn set_member(&mut self, offset: u64, present: bool) -> Result<(), PostingError> {
        if offset >= u64::from(self.span) {
            return Err(PostingError::InvalidInput);
        }
        if present {
            self.bitmap.insert(offset as u32);
        } else {
            self.bitmap.remove(offset as u32);
        }
        Ok(())
    }

    /// Decode the standard portable Roaring format with an external descriptor.
    /// Check allocation-driving container counts before invoking the library.
    pub fn decode(
        bytes: &[u8],
        span: u32,
        cardinality: u64,
        limits: &PostingLimits,
    ) -> Result<Self, PostingError> {
        if !(1..=65_536).contains(&span) {
            return Err(PostingError::InvalidInput);
        }
        limits.validate().map_err(|_| PostingError::InvalidInput)?;
        if bytes.len() > limits.max_payload_bytes {
            return Err(PostingError::ResourceExhausted);
        }
        let bad = || PostingError::Corruption("header, cardinality, or page domain".into());
        if cardinality > u64::from(span) {
            return Err(bad());
        }
        let word = |offset: usize| -> Result<u32, PostingError> {
            Ok(u32::from_le_bytes(
                bytes
                    .get(offset..offset + 4)
                    .ok_or_else(bad)?
                    .try_into()
                    .map_err(|_| bad())?,
            ))
        };
        let cookie = word(0)?;
        let containers = if cookie == 12346 {
            word(4)?
        } else if cookie & 0xffff == 12347 {
            (cookie >> 16) + 1
        } else {
            return Err(bad());
        };
        // One low-16-bit domain can contain only one Roaring container.
        if containers > 1 {
            return Err(bad());
        }
        if containers == 1 {
            let descriptor = if cookie == 12346 { 8 } else { 5 };
            let description = word(descriptor)?;
            if description & 0xffff != 0 || u64::from((description >> 16) + 1) != cardinality {
                return Err(bad());
            }
            // The upstream checked reader skips portable offset values. Verify
            // the sole offset against the actual header before decoding.
            if cookie == 12346 && word(12)? != 16 {
                return Err(bad());
            }
            if cookie != 12346 && bytes.get(4).is_none_or(|bits| *bits > 1) {
                return Err(bad());
            }
        }
        let mut reader = Cursor::new(bytes);
        let bitmap = RoaringBitmap::deserialize_from(&mut reader)
            .map_err(|e| PostingError::Corruption(e.to_string()))?;
        if reader.position() != bytes.len() as u64
            || bitmap.len() != cardinality
            || bitmap.max().is_some_and(|offset| offset >= span)
        {
            return Err(bad());
        }
        Ok(Self { span, bitmap })
    }

    /// Encode only logical page membership; no tree or pointer layout is stored.
    pub fn encode(&self, limits: &PostingLimits) -> Result<Vec<u8>, PostingError> {
        limits.validate().map_err(|_| PostingError::InvalidInput)?;
        if self.bitmap.serialized_size() > limits.max_payload_bytes {
            return Err(PostingError::ResourceExhausted);
        }
        let mut bytes = Vec::with_capacity(self.bitmap.serialized_size());
        self.bitmap
            .serialize_into(&mut bytes)
            .map_err(|e| PostingError::Corruption(e.to_string()))?;
        Ok(bytes)
    }

    pub fn span(&self) -> u32 {
        self.span
    }

    pub fn cardinality(&self) -> u64 {
        self.bitmap.len()
    }

    pub fn contains(&self, offset: u16) -> bool {
        self.bitmap.contains(u32::from(offset))
    }
}
