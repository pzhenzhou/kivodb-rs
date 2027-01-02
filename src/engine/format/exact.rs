//! PK checkpoint schemas shared by writers and graph validation.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::schema;

pub(crate) const INDEX_FORMAT: &str = "analytics-pk-index/2";
pub(crate) const INDEX_PAGE_ROWS: usize = 1024;

pub(crate) fn fingerprint(
    batch: &arrow_array::RecordBatch,
) -> Result<[u8; 32], super::FormatError> {
    Ok(crate::object_store::digest(&super::page::encode_batch(
        batch,
    )?))
}

pub(crate) const MAX_PK_IPC_ROWS: usize = 1 << 24;

/// A row is either a shard reference or a numbered file dictionary entry.
/// Dictionary numbering survives selective rewrites of older immutable shards.
pub(crate) fn snapshot_schema(metadata: HashMap<String, String>) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("shard", schema::object(), true),
            Field::new("lower", DataType::Binary, true),
            Field::new("layout", DataType::UInt64, true),
            Field::new("file_number", DataType::UInt64, true),
            Field::new("cluster_min", DataType::Binary, true),
            Field::new("file_id", DataType::Utf8, true),
        ],
        metadata,
    ))
}
