//! Immutable membership pages scoped to one memory run or persisted file.

use std::sync::Arc;

use imbl::OrdMap;
use thiserror::Error;

mod legacy_bitmap;
pub use legacy_bitmap::PostingPage;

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
        let mut page = self
            .pages
            .get(&page_no)
            .map(|page| Ok(page.as_ref().clone()))
            .unwrap_or_else(|| PostingPage::empty_for(self.rows, page_no))?;
        page.set_member(ordinal % 65_536, present)?;
        let mut next = self.clone();
        if page.cardinality() == 0 {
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
    use crate::common::config::PostingLimits;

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
