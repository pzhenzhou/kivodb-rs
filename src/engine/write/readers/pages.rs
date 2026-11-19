use super::*;
use crate::format::page::{Entries, LeafValue, VerifiedPage};
use crate::format::{DirectoryKind, PageRef, PageSchema, ipc_schema, page_schema};
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};

impl<S: MetadataObjects> Reader<S> {
    pub(super) async fn page(
        &self,
        kind: DirectoryKind,
        reference: Arc<PageRef>,
        deadline: Instant,
        lease: Retained,
    ) -> Result<VerifiedPage, EngineError> {
        let limits = self.format.limits();
        let pack = reference.pack();
        if pack.footer().end().checked_add(10) != Some(pack.object().length()) {
            return Err(corrupt("directory pack footer range"));
        }
        let bytes = self
            .range(
                pack.object(),
                pack.footer(),
                limits.pack_footer.encoded,
                deadline,
            )
            .await?;
        if digest(&bytes) != *pack.footer_digest() {
            return Err(corrupt("directory pack footer digest"));
        }
        let footer = arrow_ipc::root_as_footer(&bytes).map_err(corrupt)?;
        let wire = footer
            .schema()
            .ok_or_else(|| corrupt("directory pack schema"))?;
        let level = wire
            .custom_metadata()
            .and_then(|entries| {
                entries
                    .iter()
                    .find(|entry| entry.key() == Some("kivodb.level"))
                    .and_then(|entry| entry.value())
            })
            .ok_or_else(|| corrupt("directory pack level"))?
            .parse::<u8>()
            .map_err(corrupt)?;
        let binding = PageSchema {
            table: self.schema.identity().table_id.clone(),
            history: self.schema.identity().history_epoch.clone(),
            directory: kind,
            level,
            comparator: match kind {
                DirectoryKind::Operation => digest(b"kivodb.operation-utf8/1"),
                DirectoryKind::Revision => digest(b"kivodb.revision-u64/1"),
                _ => return Err(corrupt("unexpected directory kind")),
            },
        };
        ipc_schema::check_schema(wire, page_schema(&binding).map_err(format_error)?.as_ref())?;
        let records = footer
            .recordBatches()
            .ok_or_else(|| corrupt("directory pack blocks"))?;
        let range = reference.range();
        if level >= 32
            || footer.version() != arrow_ipc::MetadataVersion::V5
            || footer.dictionaries().is_some_and(|d| !d.is_empty())
            || records.len() > limits.pack_pages as usize
            || !records.iter().any(|block| {
                u64::try_from(block.offset()) == Ok(range.offset())
                    && block.bodyLength() >= 0
                    && block.metaDataLength() > 0
                    && block
                        .bodyLength()
                        .checked_add(i64::from(block.metaDataLength()))
                        .and_then(|n| u64::try_from(n).ok())
                        == Some(range.length())
            })
        {
            return Err(corrupt("directory pack page association"));
        }
        let bytes = self
            .range(
                pack.object(),
                range,
                limits.directory_page.encoded,
                deadline,
            )
            .await?;
        VerifiedPage::decode(
            reference,
            Bytes::from_owner(LeasedBytes(bytes, lease)),
            binding,
            self.schema.limits().max_key_bytes,
            limits.directory_page,
        )
        .map_err(format_error)
    }

    pub(super) async fn find(
        &self,
        kind: DirectoryKind,
        mut root: Option<Arc<PageRef>>,
        key: &[u8],
        deadline: Instant,
        lease: &Retained,
    ) -> Result<Option<LeafValue>, EngineError> {
        let mut expected_level = None;
        let (mut lower, mut upper) = (None, None);
        while let Some(reference) = root {
            let page = self.page(kind, reference, deadline, lease.clone()).await?;
            let level = page.binding().level;
            if expected_level.is_some_and(|n| n != level) {
                return Err(corrupt("directory child level"));
            }
            crate::storage::analytics::tree::check_page_interval(
                &page,
                lower.as_deref(),
                upper.as_deref(),
            )
            .map_err(format_error)?;
            let page = page.page().map_err(format_error)?;
            match page.entries() {
                Entries::Leaf(rows) => {
                    return Ok(rows
                        .binary_search_by(|row| row.key.as_slice().cmp(key))
                        .ok()
                        .map(|i| rows[i].value.clone()));
                }
                Entries::Internal(children) => {
                    expected_level = Some(
                        level
                            .checked_sub(1)
                            .ok_or_else(|| corrupt("directory height"))?,
                    );
                    let i = children.partition_point(|child| {
                        child.lower.as_deref().is_none_or(|lower| lower <= key)
                    });
                    let index = i
                        .checked_sub(1)
                        .ok_or_else(|| corrupt("directory lower bound"))?;
                    let child = &children[index];
                    lower = child.lower.clone();
                    if let Some(next) = children.get(i) {
                        upper = next.lower.clone();
                    }
                    root = Some(child.page.clone());
                }
            }
        }
        Ok(None)
    }
}
impl<S: MetadataObjects> PageSource for Reader<S> {
    fn load(&self, request: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async move {
            let mut pages = Vec::new();
            let mut remaining = request.decoded_bytes;
            for reference in request.references {
                if request.cancellation.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                remaining = remaining.checked_sub(reference.decoded_bytes()).ok_or(
                    EngineError::ResourceExhausted {
                        resource: "directory pages",
                    },
                )?;
                pages.push(
                    self.page(
                        request.binding.directory,
                        reference,
                        request.deadline,
                        request.lease.clone(),
                    )
                    .await?,
                );
            }
            Ok(pages)
        })
    }
}

#[cfg(test)]
mod tests;
