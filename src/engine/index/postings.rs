//! Immutable membership pages scoped to one memory run or persisted file.

use std::io::Cursor;
use std::sync::Arc;

use imbl::OrdMap;
use roaring::RoaringBitmap;
use thiserror::Error;

use crate::common::config::PostingLimits;
use crate::common::identity::{LogIdentity, OperationId};

/// Memory and persisted ordinal spaces are never interchangeable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostingDomain {
    Memory {
        history: LogIdentity,
        run: OperationId,
    },
    File {
        history: LogIdentity,
        file: String,
    },
}

#[derive(Debug, Error)]
pub enum PostingError {
    #[error("invalid posting domain or ordinal")]
    InvalidInput,
    #[error("posting payload exceeds configured byte limit")]
    ResourceExhausted,
    #[error("corrupt posting payload: {0}")]
    Corruption(String),
}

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

/// A persistent page directory for one field value in one explicit row domain.
/// Clones share immutable pages and map nodes. Private updates copy affected
/// paths/pages only. This structure does not publish an index root or advance Q.
#[derive(Clone, Debug)]
pub struct PostingDirectory {
    domain: PostingDomain,
    rows: u64,
    pages: OrdMap<u64, Arc<PostingPage>>,
}

impl PostingDirectory {
    pub fn new(domain: PostingDomain, rows: u64) -> Result<Self, PostingError> {
        let history = match &domain {
            PostingDomain::Memory { history, .. } => history,
            PostingDomain::File { history, file } if !file.is_empty() => history,
            _ => return Err(PostingError::InvalidInput),
        };
        if history.table_id.is_empty() || history.history_epoch.is_empty() {
            return Err(PostingError::InvalidInput);
        }
        Ok(Self {
            domain,
            rows,
            pages: OrdMap::new(),
        })
    }

    pub fn domain(&self) -> &PostingDomain {
        &self.domain
    }

    pub fn page(&self, page_no: u64) -> Option<&Arc<PostingPage>> {
        self.pages.get(&page_no)
    }

    /// Apply membership to a private generation. Old generations remain valid.
    pub fn with_member(&self, ordinal: u64, present: bool) -> Result<Self, PostingError> {
        if ordinal >= self.rows {
            return Err(PostingError::InvalidInput);
        }
        let page_no = ordinal / 65_536;
        let span = (self.rows - page_no * 65_536).min(65_536) as u32;
        let mut page = self
            .pages
            .get(&page_no)
            .map(|page| page.as_ref().clone())
            .unwrap_or_else(|| PostingPage {
                span,
                bitmap: RoaringBitmap::new(),
            });
        let offset = (ordinal % 65_536) as u32;
        if present {
            page.bitmap.insert(offset);
        } else {
            page.bitmap.remove(offset);
        }
        let mut next = self.clone();
        if page.bitmap.is_empty() {
            next.pages.remove(&page_no);
        } else {
            next.pages.insert(page_no, Arc::new(page));
        }
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_membership_and_checked_page_domain() {
        fn shared<T: Send + Sync>() {}
        shared::<PostingDirectory>();
        let limits = PostingLimits::default();
        let domain = PostingDomain::Memory {
            history: LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            run: OperationId::new("op".into()).unwrap(),
        };
        let old = PostingDirectory::new(domain, 65_540)
            .unwrap()
            .with_member(65_535, true)
            .unwrap()
            .with_member(65_539, true)
            .unwrap();
        let next = old.with_member(65_535, false).unwrap();
        assert!(old.page(0).unwrap().contains(65_535));
        assert!(next.page(0).is_none());
        let page = next.page(1).unwrap().clone();
        drop(next);
        let bytes = page.encode(&limits).unwrap();
        assert!(
            PostingPage::decode(&bytes, 4, 1, &limits)
                .unwrap()
                .contains(3)
        );
        assert!(matches!(
            PostingPage::decode(&bytes, 3, 1, &limits),
            Err(PostingError::Corruption(_))
        ));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(PostingPage::decode(&trailing, 4, 1, &limits).is_err());
        let mut oversized = 12346_u32.to_le_bytes().to_vec();
        oversized.extend_from_slice(&65536_u32.to_le_bytes());
        assert!(matches!(
            PostingPage::decode(&oversized, 4, 1, &limits),
            Err(PostingError::Corruption(_))
        ));
        assert!(old.with_member(65_540, true).is_err());
        let large = PostingDirectory::new(old.domain().clone(), (1_u64 << 32) + 4)
            .unwrap()
            .with_member((1_u64 << 32) + 3, true)
            .unwrap();
        assert!(large.page(65_536).unwrap().contains(3));
        assert_eq!(large.page(65_536).unwrap().span(), 4);
        assert!(PostingPage::empty_for(u64::MAX, u64::MAX).is_err());
    }
}
