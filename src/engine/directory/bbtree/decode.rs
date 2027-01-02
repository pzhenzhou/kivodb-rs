//! Bounded IPC decoding binds every run to one published history and generation.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, StringArray, StructArray, UInt64Array,
};
use bytes::Bytes;

use super::persist;
use super::shard::ShardLayout;
use crate::common::config::ArtifactCaps;
use crate::common::identity::{MutationStamp, TableHistory};
use crate::directory::{ExactLocation, ExactMutation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::key::EncodedKey;
use crate::format::page::{FileKey, values};
use crate::format::zonemap::codec;
use crate::format::{ObjectKind, ObjectRef};
use crate::resources::Retained;

pub(super) struct ShardSpec {
    pub object: Arc<ObjectRef>,
    pub lower: Vec<u8>,
    pub layout: ShardLayout,
}
pub(super) struct Snapshot {
    pub shards: Vec<ShardSpec>,
    pub files: Vec<(u64, FileKey)>,
    pub children: Vec<Arc<ObjectRef>>,
    pub level: u8,
    pub digest: [u8; 32],
}

enum Artifact {
    Snapshot,
    Delta,
}

fn batch(
    bytes: Bytes,
    identity: &TableHistory,
    generation: crate::common::identity::ManifestGeneration,
    checkpoint: u64,
    artifact: Artifact,
    caps: ArtifactCaps,
    reserve: impl FnOnce(u64) -> Result<Retained, EngineError>,
) -> Result<(RecordBatch, Retained, u64), EngineError> {
    failure::bound("PK IPC bytes", bytes.len() as u64, caps.encoded)?;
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
        crate::format::exact::INDEX_FORMAT
    } else {
        "analytics-pk-delta/1"
    };
    let get = |key: &str| fields.get(key).map(String::as_str).ok_or_else(bad);
    let number = |key: &str| get(key)?.parse::<u64>().map_err(|_| bad());
    if snapshot && get("kivodb.format")? == "analytics-pk-index/1" {
        return Err(EngineError::Unsupported {
            operation: "legacy PK snapshot",
        });
    }
    if get("kivodb.format")? != format
        || get("kivodb.table")? != identity.table_id
        || get("kivodb.history")? != identity.history_id
        || number("kivodb.generation")? != generation
        || number("kivodb.checkpoint")? > checkpoint
        || (!snapshot && number("kivodb.parent_generation")?.checked_add(1) != Some(generation))
    {
        return Err(bad());
    }
    let expected = if snapshot {
        crate::format::exact::snapshot_schema(fields)
    } else {
        persist::delta_schema(fields)
    };
    let page = codec::stored_page(
        &bytes,
        &expected,
        caps,
        if snapshot {
            crate::format::exact::INDEX_PAGE_ROWS
        } else {
            crate::format::exact::MAX_PK_IPC_ROWS
        },
    )
    .map_err(persist::ipc_error)?;
    let reservation = page.reservation();
    let workspace = reserve(reservation)?;
    let batch = page.decode(bytes, expected).map_err(persist::ipc_error)?;
    Ok((batch, workspace, reservation))
}
fn column<T: Array + 'static>(batch: &RecordBatch, index: usize) -> Result<&T, EngineError> {
    batch.column(index).as_any().downcast_ref().ok_or_else(bad)
}
pub(super) fn snapshot(
    bytes: Bytes,
    identity: &TableHistory,
    generation: crate::common::identity::ManifestGeneration,
    checkpoint: u64,
    caps: ArtifactCaps,
    reserve: impl FnOnce(u64) -> Result<Retained, EngineError>,
) -> Result<Snapshot, EngineError> {
    let (batch, _workspace, _) = batch(
        bytes,
        identity,
        generation,
        checkpoint,
        Artifact::Snapshot,
        caps,
        reserve,
    )?;
    let level = batch
        .schema_ref()
        .metadata()
        .get("kivodb.level")
        .map(|s| s.parse::<u8>())
        .transpose()
        .map_err(|_| bad())?
        .unwrap_or(0);
    if level > 63 || ((level != 0 || generation == 0) && batch.num_rows() == 0) {
        return Err(bad());
    }
    let digest = crate::format::exact::fingerprint(&batch).map_err(persist::ipc_error)?;
    let mut children = Vec::new();
    let object_column: &StructArray = column(&batch, 0)?;
    let objects = values::Objects::new(object_column).map_err(failure::corrupt)?;
    let lower: &BinaryArray = column(&batch, 1)?;
    let layout: &UInt64Array = column(&batch, 2)?;
    let number: &UInt64Array = column(&batch, 3)?;
    let cluster: &BinaryArray = column(&batch, 4)?;
    let file: &StringArray = column(&batch, 5)?;
    let mut shards: Vec<ShardSpec> = Vec::new();
    let mut files = Vec::new();
    for row in 0..batch.num_rows() {
        if level > 0 {
            if object_column.is_null(row) || batch.columns()[1..].iter().any(|a| a.is_valid(row)) {
                return Err(bad());
            }
            let child = objects.get(row).map_err(failure::corrupt)?;
            if child.kind() != ObjectKind::PkIndex {
                return Err(bad());
            }
            children.push(child);
        } else if object_column.is_valid(row) {
            if !files.is_empty()
                || lower.is_null(row)
                || layout.is_null(row)
                || number.is_valid(row)
                || cluster.is_valid(row)
                || file.is_valid(row)
            {
                return Err(bad());
            }
            let object = objects.get(row).map_err(failure::corrupt)?;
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
                    1 => ShardLayout::Fixed16,
                    2 => ShardLayout::Variable,
                    3 => ShardLayout::Inline15,
                    _ => return Err(bad()),
                },
            });
        } else {
            if lower.is_valid(row)
                || layout.is_valid(row)
                || number.is_null(row)
                || cluster.is_null(row)
                || file.is_null(row)
            {
                return Err(bad());
            }
            files.push((
                number.value(row),
                FileKey::new(cluster.value(row).to_vec(), file.value(row).to_owned())
                    .map_err(failure::corrupt)?,
            ));
        }
    }
    Ok(Snapshot {
        shards,
        files,
        children,
        level,
        digest,
    })
}
pub(super) fn delta(
    bytes: Bytes,
    identity: &TableHistory,
    generation: crate::common::identity::ManifestGeneration,
    checkpoint: u64,
    caps: ArtifactCaps,
    reserve: impl FnOnce(u64) -> Result<Retained, EngineError>,
) -> Result<(Vec<ExactMutation>, Retained), EngineError> {
    let (batch, workspace, reservation) = batch(
        bytes,
        identity,
        generation,
        checkpoint,
        Artifact::Delta,
        caps,
        reserve,
    )?;
    let key: &BinaryArray = column(&batch, 0)?;
    let deleted: &BooleanArray = column(&batch, 1)?;
    let csn: &UInt64Array = column(&batch, 2)?;
    let mutation: &UInt64Array = column(&batch, 3)?;
    let cluster: &BinaryArray = column(&batch, 4)?;
    let file: &StringArray = column(&batch, 5)?;
    let ordinal: &UInt64Array = column(&batch, 6)?;
    // IpcBounds includes three copies. Keep one for Arrow and check that
    // the other two cover the owned mutations and updated()'s BTreeMap.
    // Each key Arc needs a header. A winner stores a borrowed slice and
    // 32-byte value, with room for partially occupied nodes and child links.
    let per_row = size_of::<ExactMutation>() as u64 + 16 + 160;
    let owned = (batch.num_rows() as u64)
        .saturating_mul(per_row)
        .saturating_add(key.value_data().len() as u64)
        .saturating_add(cluster.value_data().len() as u64)
        .saturating_add(file.value_data().len() as u64);
    if owned > reservation - reservation / 3 {
        return Err(EngineError::ResourceExhausted {
            resource: "PK recovery mutations",
        });
    }
    let mut entries = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        if key.is_null(row)
            || deleted.is_null(row)
            || (row > 0 && key.value(row - 1) >= key.value(row))
        {
            return Err(bad());
        }
        let nullable = [
            csn.is_null(row),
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
            if csn.value(row) > checkpoint {
                return Err(bad());
            }
            Some(ExactLocation {
                stamp: MutationStamp {
                    csn: csn.value(row),
                    mutation_ordinal: mutation.value(row),
                },
                file: FileKey::new(cluster.value(row).to_vec(), file.value(row).to_owned())
                    .map_err(failure::corrupt)?,
                ordinal: ordinal.value(row),
            })
        };
        entries.push(ExactMutation {
            key: EncodedKey::from_record(key.value(row))?,
            value,
        });
    }
    Ok((entries, workspace))
}
fn bad() -> EngineError {
    failure::corrupt("PK recovery binding or row encoding")
}
