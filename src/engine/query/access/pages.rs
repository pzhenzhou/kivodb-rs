//! One scan cursor reuses only the most recent authenticated pack footer.
use std::sync::{Arc, Mutex};

use datafusion::execution::memory_pool::MemoryConsumer;
use futures_util::future::BoxFuture;

use crate::common::config::AnalyticsFormatLimits;
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::format::page::{VerifiedFooter, VerifiedPage};
use crate::format::{PackRef, format_error};
use crate::query::error;
use crate::query::objects::QueryReads;
use crate::resources::Retained;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};

struct Footer {
    pack: Arc<PackRef>,
    verified: VerifiedFooter,
    _lease: Retained,
}

#[derive(Default)]
pub(in crate::query) struct ScanPages {
    last: Mutex<Option<Arc<Footer>>>,
}

impl ScanPages {
    pub(super) fn try_clone(&self) -> Result<Self, EngineError> {
        let last = self
            .last
            .lock()
            .map_err(|_| error::poisoned("scan footer"))?
            .clone();
        Ok(Self {
            last: Mutex::new(last),
        })
    }
}

pub(in crate::query) struct PageReader<'a> {
    pub pages: &'a ScanPages,
    pub cache: &'a crate::query::cache::ReadCache,
    pub reads: &'a QueryReads,
    pub limits: &'a AnalyticsFormatLimits,
    pub key_bytes: usize,
}

impl PageReader<'_> {
    async fn footer(
        &self,
        pack: &Arc<PackRef>,
        request: &PageRequest,
    ) -> Result<Arc<Footer>, EngineError> {
        if let Some(footer) = self
            .pages
            .last
            .lock()
            .map_err(|_| error::poisoned("scan footer"))?
            .as_ref()
            .filter(|f| f.pack == *pack)
            .cloned()
        {
            return Ok(footer);
        }
        let range = pack.footer();
        if range.end().checked_add(10) != Some(pack.object().length())
            || range.length() > self.limits.pack_footer.encoded
        {
            return Err(corrupt("directory pack footer range"));
        }
        let charge =
            MemoryConsumer::new("scan pack footer").register(self.reads.registration.memory());
        charge
            .try_grow((range.length() as usize).saturating_mul(3))
            .map_err(error::from_datafusion)?;
        let verified = self
            .reads
            .retry
            .verified(
                &self.reads.registration,
                "scan directory footer",
                request.deadline,
                || self.reads.once(pack.object(), range, request.deadline),
                |bytes| VerifiedFooter::decode(&bytes, pack, request.binding.clone(), self.limits),
            )
            .await?;
        let footer = Arc::new(Footer {
            pack: pack.clone(),
            verified,
            _lease: Retained::new(charge),
        });
        let old = self
            .pages
            .last
            .lock()
            .map_err(|_| error::poisoned("scan footer"))?
            .replace(footer.clone());
        drop(old);
        Ok(footer)
    }
}

impl PageSource for PageReader<'_> {
    fn load(&self, request: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async move {
            let mut result = Vec::with_capacity(request.references.len());
            let mut remaining = request.decoded_bytes;
            for reference in &request.references {
                if request.cancellation.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                remaining = remaining
                    .checked_sub(reference.decoded_bytes())
                    .ok_or_else(|| corrupt("directory page size"))?;
                if let Some(page) = self.cache.directory_page(reference) {
                    result.push(page);
                    continue;
                }
                let footer = self.footer(reference.pack(), &request).await?;
                let range = reference.range();
                if range.length() > self.limits.directory_page.encoded
                    || !footer
                        .verified
                        .blocks
                        .contains(&(range.offset(), range.length()))
                {
                    return Err(corrupt("directory pack page association"));
                }
                let binding = &footer.verified.binding;
                let page = self
                    .reads
                    .retry
                    .verified(
                        &self.reads.registration,
                        "scan directory page",
                        request.deadline,
                        || {
                            self.reads
                                .once(reference.pack().object(), range, request.deadline)
                        },
                        |bytes| {
                            VerifiedPage::decode(
                                reference.clone(),
                                bytes,
                                binding.clone(),
                                binding.key_cap(self.key_bytes),
                                self.limits.directory_page,
                            )
                            .map_err(format_error)
                        },
                    )
                    .await?;
                page.page().map_err(format_error)?;
                self.cache.admit_directory_page(&page);
                result.push(page);
            }
            Ok(result)
        })
    }
}

#[test]
fn m9_poisoned_footer_fails() {
    let pages = ScanPages::default();
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _lock = pages.last.lock().unwrap();
                    panic!("poison");
                })
                .join()
                .is_err()
        );
    });
    assert!(matches!(
        pages.try_clone(),
        Err(EngineError::ComponentFailed { .. })
    ));
}
