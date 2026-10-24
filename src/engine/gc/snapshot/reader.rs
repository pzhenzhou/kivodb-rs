//! Bounded reads of GC directory packs, independent of the data-file reader.
//! Each request groups pages by pack. Returned page bytes retain the caller's
//! decode lease; temporary whole-pack buffers are released after decoding.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use futures_util::future::BoxFuture;

use super::format;
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
use crate::object_store::{self, ObjectBytes};
use crate::storage::analytics::file_write::{DataObjects, FileWriter, Registry};
use crate::storage::analytics::page::VerifiedPage;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::{self, DirectoryKind, GC_PACK_KEY_PREFIX, PageRef};

/// Reader for the GC metadata namespace. Close joins admitted reads and CPU
/// decode jobs. It does not close the shared object-store adapter or writer.
pub struct PageReader<S: DataObjects> {
    writer: Arc<FileWriter<S>>,
    database: String,
    limits: AnalyticsFormatLimits,
    config: GcPersistenceConfig,
    registry: Arc<Registry>,
}
impl<S: DataObjects> PageReader<S> {
    pub(super) fn new(
        writer: Arc<FileWriter<S>>,
        database: String,
        limits: AnalyticsFormatLimits,
        config: GcPersistenceConfig,
    ) -> Result<Self, EngineError> {
        config.validate().map_err(checkpoint::corrupt)?;
        limits.validate().map_err(checkpoint::corrupt)?;
        Ok(Self {
            writer,
            database,
            limits,
            config,
            registry: Arc::new(Registry::default()),
        })
    }

    pub async fn close(&self) -> Result<(), EngineError> {
        self.registry.close().await
    }
}
impl<S: DataObjects> PageSource for PageReader<S> {
    fn load(&self, request: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async move {
            let active = self.registry.enter()?;
            if request.references.len() > 128
                || request.binding
                    != format::index_binding(
                        &self.database,
                        request.binding.directory,
                        request.binding.level,
                    )?
            {
                return Err(checkpoint::corrupt("GC page request binding or count"));
            }
            let writer = self.writer.clone();
            let database = self.database.clone();
            let limits = self.limits.clone();
            let config = self.config.clone();
            // Cancellation drops observation only. Close retains this owner
            // through remote completion and the blocking decoder join.
            tokio::spawn(async move {
                let _active = active;
                let required = request
                    .references
                    .iter()
                    .try_fold(0u64, |sum, page| sum.checked_add(page.decoded_bytes()))
                    .ok_or_else(|| checkpoint::corrupt("GC page byte overflow"))?;
                checkpoint::bound("GC decoded pages", required, request.decoded_bytes)?;
                let mut groups = BTreeMap::<String, Vec<(usize, Arc<PageRef>)>>::new();
                for (index, reference) in request.references.into_iter().enumerate() {
                    groups
                        .entry(reference.pack().object().key().into())
                        .or_default()
                        .push((index, reference));
                }
                let count = groups.values().map(Vec::len).sum();
                let mut output = vec![None; count];
                for group in groups.into_values() {
                    if request.cancellation.is_cancelled() {
                        return Err(EngineError::Closed);
                    }
                    let reference = &group[0].1;
                    let object = reference.pack().object();
                    if !object.key().starts_with(GC_PACK_KEY_PREFIX)
                        || object.length() > limits.pack_bytes
                        || group
                            .iter()
                            .any(|(_, page)| page.pack() != reference.pack())
                    {
                        return Err(checkpoint::corrupt("GC pack scope or identity"));
                    }
                    let bytes = object
                        .length()
                        .checked_add(limits.pack_footer.decoded)
                        .ok_or_else(|| checkpoint::corrupt("GC pack allocation overflow"))?;
                    checkpoint::bound("GC pack read", bytes, config.pack_read_bytes)?;
                    let input_lease = writer.reserve_artifact_metadata(bytes)?;
                    let contents = writer
                        .read_metadata_before(
                            format::identity(object)?,
                            limits.pack_bytes as usize,
                            request.deadline,
                        )
                        .await?;
                    let owned_database = database.clone();
                    let owned_limits = limits.clone();
                    let lease = request.lease.clone();
                    let directory = request.binding.directory;
                    let decoded = tokio::task::spawn_blocking(move || {
                        let _input = input_lease;
                        decode_group(
                            contents,
                            &group,
                            &owned_database,
                            directory,
                            &owned_limits,
                            lease,
                        )
                    })
                    .await
                    .map_err(checkpoint::worker_error)??;
                    for (index, page) in decoded {
                        output[index] = Some(page);
                    }
                }
                output
                    .into_iter()
                    .map(|page| page.ok_or_else(|| checkpoint::corrupt("missing GC decoded page")))
                    .collect()
            })
            .await
            .map_err(checkpoint::worker_error)?
        })
    }
}
struct PageBytes {
    bytes: Vec<u8>,
    _lease: Arc<dyn Send + Sync>,
}
impl AsRef<[u8]> for PageBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
fn decode_group(
    contents: ObjectBytes,
    group: &[(usize, Arc<PageRef>)],
    database: &str,
    expected_directory: DirectoryKind,
    limits: &AnalyticsFormatLimits,
    lease: Arc<dyn Send + Sync>,
) -> Result<Vec<(usize, VerifiedPage)>, EngineError> {
    let reference = &group[0].1;
    let bytes = contents.as_slice();
    let range = reference.pack().footer();
    if bytes.len() < 10
        || !bytes.starts_with(b"ARROW1")
        || !bytes.ends_with(b"ARROW1")
        || range.length() > limits.pack_footer.encoded
        || range.end() != (bytes.len() - 10) as u64
    {
        return Err(checkpoint::corrupt("GC pack framing or footer bound"));
    }
    let footer_length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(checkpoint::corrupt)?,
    );
    if u64::from(footer_length) != range.length() {
        return Err(checkpoint::corrupt("GC footer length"));
    }
    let footer_bytes = bytes
        .get(range.offset() as usize..range.end() as usize)
        .ok_or_else(|| checkpoint::corrupt("GC footer range"))?;
    if object_store::digest(footer_bytes) != *reference.pack().footer_digest() {
        return Err(checkpoint::corrupt("GC footer digest"));
    }
    let footer = arrow_ipc::root_as_footer(footer_bytes).map_err(checkpoint::corrupt)?;
    if footer.version() != arrow_ipc::MetadataVersion::V5
        || footer
            .dictionaries()
            .is_some_and(|dictionaries| !dictionaries.is_empty())
    {
        return Err(checkpoint::corrupt("GC IPC version or dictionaries"));
    }
    let schema = footer
        .schema()
        .ok_or_else(|| checkpoint::corrupt("GC footer schema"))?;
    let metadata = schema
        .custom_metadata()
        .ok_or_else(|| checkpoint::corrupt("GC schema metadata"))?;
    let level_text = metadata
        .iter()
        .find(|item| item.key() == Some("kivodb.level"))
        .and_then(|item| item.value())
        .ok_or_else(|| checkpoint::corrupt("GC schema level"))?;
    let level: u8 = level_text.parse().map_err(checkpoint::corrupt)?;
    let directory = match metadata
        .iter()
        .find(|item| item.key() == Some("kivodb.directory"))
        .and_then(|item| item.value())
    {
        Some("6") => DirectoryKind::GcWork,
        Some("7") => DirectoryKind::GcSource,
        Some("8") => DirectoryKind::GcGraph,
        Some("9") => DirectoryKind::GcGraphJob,
        Some("10") => DirectoryKind::GcSweep,
        _ => return Err(checkpoint::corrupt("GC schema directory")),
    };
    let binding = format::index_binding(database, directory, level)?;
    if directory != expected_directory {
        return Err(checkpoint::corrupt(
            "GC requested index does not match pack",
        ));
    }
    let expected = analytics::page_schema(&binding).map_err(checkpoint::corrupt)?;
    check_schema(schema, &expected)?;
    let records = footer
        .recordBatches()
        .ok_or_else(|| checkpoint::corrupt("GC pack blocks"))?;
    if records.is_empty() || records.len() > limits.pack_pages as usize {
        return Err(checkpoint::corrupt("GC pack block count"));
    }
    let mut blocks = BTreeSet::new();
    let mut last_end = 8;
    for block in records {
        let offset = u64::try_from(block.offset()).map_err(checkpoint::corrupt)?;
        let length = u64::try_from(block.bodyLength())
            .ok()
            .and_then(|body| {
                u64::try_from(block.metaDataLength())
                    .ok()
                    .and_then(|meta| body.checked_add(meta))
            })
            .ok_or_else(|| checkpoint::corrupt("GC block length"))?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| checkpoint::corrupt("GC block overflow"))?;
        if offset < last_end
            || length == 0
            || end > range.offset()
            || length > limits.directory_page.encoded
        {
            return Err(checkpoint::corrupt("GC block range"));
        }
        blocks.insert((offset, length));
        last_end = end;
    }
    let key_cap = analytics::derive_schema_limits(limits)
        .map_err(checkpoint::corrupt)?
        .max_key_bytes;
    group
        .iter()
        .map(|(index, reference)| {
            let range = reference.range();
            if !blocks.contains(&(range.offset(), range.length())) {
                return Err(checkpoint::corrupt("GC page is not a footer block"));
            }
            let bytes = bytes
                .get(range.offset() as usize..range.end() as usize)
                .ok_or_else(|| checkpoint::corrupt("GC page range"))?
                .to_vec();
            let bytes = bytes::Bytes::from_owner(PageBytes {
                bytes,
                _lease: lease.clone(),
            });
            let page = VerifiedPage::decode(
                reference.clone(),
                bytes,
                binding.clone(),
                key_cap,
                limits.directory_page,
            )
            .map_err(checkpoint::corrupt)?;
            Ok((*index, page))
        })
        .collect()
}
// Compare against the fixed expected schema before Arrow converts any fields.
// Recursion follows the trusted schema, so a hostile footer cannot add depth.
fn check_schema(actual: arrow_ipc::Schema<'_>, expected: &Schema) -> Result<(), EngineError> {
    if actual.endianness() != arrow_ipc::Endianness::Little {
        return Err(checkpoint::corrupt("GC schema endianness"));
    }
    let fields = actual
        .fields()
        .ok_or_else(|| checkpoint::corrupt("GC schema fields"))?;
    if fields.len() != expected.fields().len() {
        return Err(checkpoint::corrupt("GC schema field count"));
    }
    for (actual, expected) in fields.iter().zip(expected.fields()) {
        check_field(actual, expected)?;
    }
    let metadata = actual
        .custom_metadata()
        .ok_or_else(|| checkpoint::corrupt("GC schema metadata"))?;
    if metadata.len() != expected.metadata().len() {
        return Err(checkpoint::corrupt("GC schema metadata count"));
    }
    let mut seen = BTreeSet::new();
    for item in metadata {
        let key = item
            .key()
            .ok_or_else(|| checkpoint::corrupt("GC schema metadata key"))?;
        if !seen.insert(key) || expected.metadata().get(key).map(String::as_str) != item.value() {
            return Err(checkpoint::corrupt("GC schema metadata binding"));
        }
    }
    Ok(())
}
fn check_field(actual: arrow_ipc::Field<'_>, expected: &Field) -> Result<(), EngineError> {
    let bad = || checkpoint::corrupt("GC schema field binding");
    if actual.name() != Some(expected.name().as_str())
        || actual.nullable() != expected.is_nullable()
        || actual.dictionary().is_some()
        || actual
            .custom_metadata()
            .is_some_and(|metadata| !metadata.is_empty())
    {
        return Err(bad());
    }
    let children = match expected.data_type() {
        DataType::Struct(fields) if actual.type_type() == arrow_ipc::Type::Struct_ => Some(fields),
        DataType::Binary if actual.type_type() == arrow_ipc::Type::Binary => None,
        DataType::Utf8 if actual.type_type() == arrow_ipc::Type::Utf8 => None,
        DataType::FixedSizeBinary(width)
            if actual
                .type_as_fixed_size_binary()
                .is_some_and(|value| value.byteWidth() == *width) =>
        {
            None
        }
        DataType::UInt8 | DataType::UInt32 | DataType::UInt64 => {
            let width = match expected.data_type() {
                DataType::UInt8 => 8,
                DataType::UInt32 => 32,
                _ => 64,
            };
            if !actual
                .type_as_int()
                .is_some_and(|value| !value.is_signed() && value.bitWidth() == width)
            {
                return Err(bad());
            }
            None
        }
        _ => return Err(bad()),
    };
    let count = children.map_or(0, |fields| fields.len());
    if actual.children().map_or(0, |fields| fields.len()) != count {
        return Err(bad());
    }
    if let (Some(actual), Some(expected)) = (actual.children(), children) {
        for (actual, expected) in actual.iter().zip(expected) {
            check_field(actual, expected)?;
        }
    }
    Ok(())
}
