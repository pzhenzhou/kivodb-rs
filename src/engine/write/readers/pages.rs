use std::collections::HashSet;

use futures_util::future::try_join_all;

use super::*;
use crate::format::page::{Entries, LeafValue, VerifiedPage};
use crate::format::{DirectoryKind, PackRef, PageRef, PageSchema, ipc_schema, page_schema};
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};

struct VerifiedFooter {
    binding: PageSchema,
    blocks: HashSet<(u64, u64)>,
}

impl<S: MetadataObjects> Reader<S> {
    async fn load_footer(
        &self,
        kind: DirectoryKind,
        pack: &PackRef,
        deadline: Instant,
    ) -> Result<VerifiedFooter, EngineError> {
        let limits = self.format.limits();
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
            history: self.schema.identity().history_id.clone(),
            directory: kind,
            level,
            comparator: match kind {
                DirectoryKind::Files | DirectoryKind::Deletions => {
                    crate::object_store::digest(b"kivodb.file-key/1")
                }
                DirectoryKind::Operation => digest(b"kivodb.operation-utf8/1"),
                DirectoryKind::Revision => digest(b"kivodb.revision-u64/1"),
                _ => return Err(corrupt("unexpected directory kind")),
            },
        };
        ipc_schema::check_schema(wire, page_schema(&binding).map_err(format_error)?.as_ref())?;
        let records = footer
            .recordBatches()
            .ok_or_else(|| corrupt("directory pack blocks"))?;
        if level >= 32
            || footer.version() != arrow_ipc::MetadataVersion::V5
            || footer.dictionaries().is_some_and(|d| !d.is_empty())
            || records.len() > limits.pack_pages as usize
        {
            return Err(corrupt("directory pack page association"));
        }
        let mut blocks = HashSet::with_capacity(records.len());
        for block in records.iter() {
            if let (Ok(offset), Some(length)) = (
                u64::try_from(block.offset()),
                (block.bodyLength() >= 0 && block.metaDataLength() > 0)
                    .then(|| {
                        block
                            .bodyLength()
                            .checked_add(i64::from(block.metaDataLength()))
                            .and_then(|n| u64::try_from(n).ok())
                    })
                    .flatten(),
            ) {
                blocks.insert((offset, length));
            }
        }
        Ok(VerifiedFooter { binding, blocks })
    }

    async fn page_with_footer(
        &self,
        footer: &VerifiedFooter,
        reference: Arc<PageRef>,
        deadline: Instant,
        lease: Retained,
    ) -> Result<VerifiedPage, EngineError> {
        let limits = self.format.limits();
        let range = reference.range();
        if !footer.blocks.contains(&(range.offset(), range.length())) {
            return Err(corrupt("directory pack page association"));
        }
        let bytes = self
            .range(
                reference.pack().object(),
                range,
                limits.directory_page.encoded,
                deadline,
            )
            .await?;
        VerifiedPage::decode(
            reference,
            Bytes::from_owner(LeasedBytes(bytes, lease)),
            footer.binding.clone(),
            footer.binding.key_cap(self.schema.limits().max_key_bytes),
            limits.directory_page,
        )
        .map_err(format_error)
    }

    pub(super) async fn page(
        &self,
        kind: DirectoryKind,
        reference: Arc<PageRef>,
        deadline: Instant,
        lease: Retained,
    ) -> Result<VerifiedPage, EngineError> {
        let footer = self.load_footer(kind, reference.pack(), deadline).await?;
        self.page_with_footer(&footer, reference, deadline, lease)
            .await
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
            if request.cancellation.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let mut remaining = request.decoded_bytes;
            let mut packs: Vec<Arc<PackRef>> = Vec::new();
            let mut pack_indices = Vec::with_capacity(request.references.len());
            for reference in &request.references {
                remaining = remaining.checked_sub(reference.decoded_bytes()).ok_or(
                    EngineError::ResourceExhausted {
                        resource: "directory pages",
                    },
                )?;
                let index = match packs.iter().position(|pack| pack == reference.pack()) {
                    Some(index) => index,
                    None => {
                        packs.push(reference.pack().clone());
                        packs.len() - 1
                    }
                };
                pack_indices.push(index);
            }
            let footers =
                try_join_all(packs.iter().map(|pack| {
                    self.load_footer(request.binding.directory, pack, request.deadline)
                }))
                .await?;
            if request.cancellation.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            try_join_all(request.references.into_iter().zip(pack_indices).map(
                |(reference, pack_index)| {
                    let footer = &footers[pack_index];
                    let lease = request.lease.clone();
                    let deadline = request.deadline;
                    async move {
                        self.page_with_footer(footer, reference, deadline, lease)
                            .await
                    }
                },
            ))
            .await
        })
    }
}

#[cfg(test)]
mod tests;
