//! Controlled single-page storage for tree and directory tests.
use std::collections::HashMap;

use super::*;
use crate::common::config::ArtifactCaps;
use crate::storage::analytics::tree;

struct StoredPage {
    bytes: bytes::Bytes,
    binding: PageSchema,
}
/// Pages stored as single-block fixture packs: exact IPC block bytes behind
/// controlled references. Every read decodes and verifies the bytes again,
/// as a remote source would. This is not a pack writer or an S3 reader.
pub(crate) struct StoredPages {
    pages: HashMap<Arc<PageRef>, StoredPage>,
    key_cap: usize,
    caps: ArtifactCaps,
}
impl StoredPages {
    pub(crate) fn new(key_cap: usize, caps: ArtifactCaps) -> Self {
        Self {
            pages: Default::default(),
            key_cap,
            caps,
        }
    }

    /// Encode `page` and return the reference that its parent records.
    pub(crate) fn store(&mut self, page: &page::Page) -> Arc<PageRef> {
        self.store_with_version(page, "fixture-v1".into())
    }

    /// As `store`, with a chosen pack version token.
    pub(crate) fn store_with_version(
        &mut self,
        page: &page::Page,
        version: String,
    ) -> Arc<PageRef> {
        let frozen = page.encode().unwrap();
        let length = frozen.bytes().len() as u64;
        let object = Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/fixture/{}", self.pages.len()),
                version,
                length + 128,
                [0; 32],
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackRef::new(
                object,
                ByteRange::new(length + 8, 100, length + 128).unwrap(),
                [0; 32],
            )
            .unwrap(),
        );
        let reference = Arc::new(
            PageRef::new(
                pack,
                ByteRange::new(8, length, length + 128).unwrap(),
                frozen.digest(),
                frozen.schema(),
                page.bounds().decoded,
                page.shape().rows,
                page.summary().clone(),
            )
            .unwrap(),
        );
        self.pages.insert(
            reference.clone(),
            StoredPage {
                bytes: frozen.bytes().clone(),
                binding: page.binding().clone(),
            },
        );
        reference
    }

    pub(crate) fn verified(
        &self,
        reference: &Arc<PageRef>,
    ) -> Result<page::VerifiedPage, FormatError> {
        let stored = self
            .pages
            .get(reference)
            .ok_or(FormatError::Corruption("missing fixture page"))?;
        page::VerifiedPage::decode(
            reference.clone(),
            stored.bytes.clone(),
            stored.binding.clone(),
            self.key_cap,
            self.caps,
        )
    }

    pub(crate) fn level(&self, reference: &PageRef) -> u8 {
        self.pages[reference].binding.level
    }

    pub(crate) fn references(&self) -> impl Iterator<Item = &Arc<PageRef>> {
        self.pages.keys()
    }

    /// Every stored page, decoded and verified, for in-memory traversals.
    pub(crate) fn page_set(&self) -> tree::PageSet {
        let mut set = tree::PageSet::default();
        for reference in self.pages.keys() {
            set.insert(self.verified(reference).unwrap());
        }
        set
    }
}
