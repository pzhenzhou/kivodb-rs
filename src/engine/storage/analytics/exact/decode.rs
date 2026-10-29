//! Bounded IPC decoding binds every run to one published history and generation.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, StringArray, StructArray, UInt64Array,
};
use bytes::Bytes;

use super::persist;
use super::shard::KeyLayout;
use super::value::Files;
use crate::api::{EngineError, LogIdentity};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::common::identity::VersionStamp;
use crate::index::EncodedKey;
use crate::index::exact::{ExactLocation, ExactMutation};
use crate::storage::analytics::page::{FileKey, values};
use crate::storage::analytics::zonemap::codec;
use crate::storage::analytics::{ObjectKind, ObjectRef};

pub(super) struct ShardSpec {
    pub object: Arc<ObjectRef>,
    pub lower: Vec<u8>,
    pub layout: KeyLayout,
}
pub(super) struct Snapshot {
    pub shards: Vec<ShardSpec>,
    pub files: Files,
}

enum Artifact {
    Snapshot,
    Delta,
}

fn batch(
    bytes: Bytes,
    identity: &LogIdentity,
    generation: u64,
    checkpoint: u64,
    artifact: Artifact,
    caps: ArtifactCaps,
) -> Result<RecordBatch, EngineError> {
    checkpoint::bound("PK IPC bytes", bytes.len() as u64, caps.encoded)?;
    if bytes.len() < 18 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err(bad());
    }
    let footer_length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(|_| bad())?,
    ) as usize;
    let start = bytes
        .len()
        .checked_sub(10 + footer_length)
        .ok_or_else(bad)?;
    let footer = arrow_ipc::root_as_footer(&bytes[start..bytes.len() - 10]).map_err(|_| bad())?;
    let schema = footer.schema().ok_or_else(bad)?;
    let metadata = schema.custom_metadata().ok_or_else(bad)?;
    if metadata.len() > 16 {
        return Err(bad());
    }
    let mut fields = HashMap::new();
    for field in metadata {
        let key = field.key().ok_or_else(bad)?;
        let value = field.value().ok_or_else(bad)?;
        if key.len() > 128
            || value.len() > 4096
            || fields.insert(key.to_owned(), value.to_owned()).is_some()
        {
            return Err(bad());
        }
    }
    let snapshot = matches!(artifact, Artifact::Snapshot);
    let format = if snapshot {
        "analytics-pk-index/1"
    } else {
        "analytics-pk-delta/1"
    };
    let get = |key: &str| fields.get(key).map(String::as_str).ok_or_else(bad);
    let number = |key: &str| get(key)?.parse::<u64>().map_err(|_| bad());
    if get("kivodb.format")? != format
        || get("kivodb.table")? != identity.table_id
        || get("kivodb.history")? != identity.history_epoch
        || number("kivodb.generation")? != generation
        || number("kivodb.checkpoint")? > checkpoint
        || (!snapshot && number("kivodb.parent_generation")?.checked_add(1) != Some(generation))
    {
        return Err(bad());
    }
    let expected = if snapshot {
        persist::snapshot_schema(fields)
    } else {
        persist::delta_schema(fields)
    };
    codec::decode_authenticated(bytes, expected, caps, 16_777_216).map_err(checkpoint::corrupt)
}
fn column<T: Array + 'static>(batch: &RecordBatch, index: usize) -> Result<&T, EngineError> {
    batch.column(index).as_any().downcast_ref().ok_or_else(bad)
}
pub(super) fn snapshot(
    bytes: Bytes,
    identity: &LogIdentity,
    generation: u64,
    checkpoint: u64,
    caps: ArtifactCaps,
) -> Result<Snapshot, EngineError> {
    let batch = batch(
        bytes,
        identity,
        generation,
        checkpoint,
        Artifact::Snapshot,
        caps,
    )?;
    let object_column: &StructArray = column(&batch, 0)?;
    let objects = values::Objects::new(object_column).map_err(checkpoint::corrupt)?;
    let lower: &BinaryArray = column(&batch, 1)?;
    let layout: &UInt64Array = column(&batch, 2)?;
    let number: &UInt64Array = column(&batch, 3)?;
    let cluster: &BinaryArray = column(&batch, 4)?;
    let file: &StringArray = column(&batch, 5)?;
    let mut shards: Vec<ShardSpec> = Vec::new();
    let mut files = Vec::new();
    for row in 0..batch.num_rows() {
        if object_column.is_valid(row) {
            if !files.is_empty()
                || lower.is_null(row)
                || layout.is_null(row)
                || number.is_valid(row)
                || cluster.is_valid(row)
                || file.is_valid(row)
            {
                return Err(bad());
            }
            let object = objects.get(row).map_err(checkpoint::corrupt)?;
            if object.kind() != ObjectKind::PkShard
                || shards
                    .last()
                    .is_some_and(|old| old.lower.as_slice() >= lower.value(row))
            {
                return Err(bad());
            }
            shards.push(ShardSpec {
                object,
                lower: lower.value(row).to_vec(),
                layout: match layout.value(row) {
                    1 => KeyLayout::Fixed16,
                    2 => KeyLayout::Variable,
                    _ => return Err(bad()),
                },
            });
        } else {
            if lower.is_valid(row)
                || layout.is_valid(row)
                || number.is_null(row)
                || number.value(row) != files.len() as u64
                || cluster.is_null(row)
                || file.is_null(row)
            {
                return Err(bad());
            }
            files.push(
                FileKey::new(cluster.value(row).to_vec(), file.value(row).to_owned())
                    .map_err(checkpoint::corrupt)?,
            );
        }
    }
    Ok(Snapshot {
        shards,
        files: Files::restore(files)?,
    })
}
pub(super) fn delta(
    bytes: Bytes,
    identity: &LogIdentity,
    generation: u64,
    checkpoint: u64,
    caps: ArtifactCaps,
) -> Result<Vec<ExactMutation>, EngineError> {
    let batch = batch(
        bytes,
        identity,
        generation,
        checkpoint,
        Artifact::Delta,
        caps,
    )?;
    let key: &BinaryArray = column(&batch, 0)?;
    let deleted: &BooleanArray = column(&batch, 1)?;
    let revision: &UInt64Array = column(&batch, 2)?;
    let mutation: &UInt64Array = column(&batch, 3)?;
    let cluster: &BinaryArray = column(&batch, 4)?;
    let file: &StringArray = column(&batch, 5)?;
    let ordinal: &UInt64Array = column(&batch, 6)?;
    let mut entries = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        if key.is_null(row)
            || deleted.is_null(row)
            || (row > 0 && key.value(row - 1) >= key.value(row))
        {
            return Err(bad());
        }
        let nullable = [
            revision.is_null(row),
            mutation.is_null(row),
            cluster.is_null(row),
            file.is_null(row),
            ordinal.is_null(row),
        ];
        if nullable.iter().any(|null| *null != deleted.value(row)) {
            return Err(bad());
        }
        let value = if deleted.value(row) {
            None
        } else {
            if revision.value(row) > checkpoint {
                return Err(bad());
            }
            Some(ExactLocation {
                stamp: VersionStamp {
                    revision: revision.value(row),
                    mutation_ordinal: mutation.value(row),
                },
                file: FileKey::new(cluster.value(row).to_vec(), file.value(row).to_owned())
                    .map_err(checkpoint::corrupt)?,
                ordinal: ordinal.value(row),
            })
        };
        entries.push(ExactMutation {
            key: EncodedKey::from_record(key.value(row))?,
            value,
        });
    }
    Ok(entries)
}
fn bad() -> EngineError {
    checkpoint::corrupt("PK recovery binding or row encoding")
}
