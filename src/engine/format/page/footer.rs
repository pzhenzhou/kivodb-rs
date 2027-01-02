//! Authenticate the IPC footer and its page associations once per open pack.
use std::collections::HashSet;

use crate::common::config::AnalyticsFormatLimits;
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::format::{PackRef, PageSchema, format_error, ipc_schema, page_schema};
use crate::object_store::digest;

pub(crate) struct VerifiedFooter {
    pub(crate) binding: PageSchema,
    pub(crate) blocks: HashSet<(u64, u64)>,
}

impl VerifiedFooter {
    pub(crate) fn decode(
        bytes: &[u8],
        pack: &PackRef,
        mut binding: PageSchema,
        limits: &AnalyticsFormatLimits,
    ) -> Result<Self, EngineError> {
        if digest(bytes) != *pack.footer_digest() {
            return Err(corrupt("directory pack footer digest"));
        }
        let footer = arrow_ipc::root_as_footer(bytes).map_err(corrupt)?;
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
        binding.level = level;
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
}
