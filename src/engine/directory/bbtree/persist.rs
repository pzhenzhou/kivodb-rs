//! Binary checkpoint artifacts and the remote identities retained by a local view.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, BooleanBuilder, StringBuilder, UInt64Builder};
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, UInt64Array};
#[cfg(test)]
use arrow_array::{BooleanArray, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::shard::Shard;
use super::value::Files;
use crate::common::config::ArtifactCaps;
use crate::common::identity::TableHistory;
use crate::directory::{ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::{arrays, values};
use crate::format::zonemap::codec;
use crate::format::{FormatError, ObjectRef};

/// Bound the active delta chain between snapshots, independent of snapshot size.
pub(in crate::directory) const MAX_REPLAY_BYTES: u64 = 775_926_618;

/// Estimate the next index from observed identities. Encoding checks actual sizes.
#[derive(Clone, Copy)]
pub(crate) struct IndexBudget {
    pub caps: ArtifactCaps,
    pub object_bytes: usize,
    /// Upper bound on distinct Base files addressed by surviving PKs.
    pub live_files: usize,
}

impl IndexBudget {
    pub(super) fn needs_compaction(
        self,
        files: &Files,
        shards: usize,
        lower_bytes: usize,
    ) -> Result<bool, EngineError> {
        use crate::format::{IpcBounds, PageShape};

        let count = files.len();
        let dead = count.saturating_sub(self.live_files);
        if dead == 0 {
            return Ok(false);
        }
        let shape = PageShape {
            rows: (count + shards) as u64,
            key_bytes: files.max_cluster_min_bytes().max(lower_bytes) as u64,
            object_bytes: self.object_bytes as u64,
            file_keys: 0,
            selection_items: 0,
        };
        let schema = snapshot_schema(HashMap::new());
        let bound = IpcBounds::for_schema(&schema, shape).map_err(ipc_error)?;
        // Spend the headroom on renumbering only for substantial reclamation.
        // At the hard limit even a single retired ID can make the index fit.
        let caps = self.caps;
        Ok(!bound.fits(caps.encoded, caps.decoded)
            || (dead >= count / 4 && !bound.fits(caps.encoded / 4 * 3, caps.decoded / 4 * 3)))
    }
}

/// Only object descriptors occur in the JSON manifest. Keys and locations are IPC.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Remote {
    pub snapshot: Option<Arc<ObjectRef>>,
    pub snapshot_generation: crate::common::identity::ManifestGeneration,
    pub deltas: Vec<Arc<ObjectRef>>,
    /// Inclusive runs of unchanged exact state after the snapshot.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub carried_generations: Vec<(u64, u64)>,
    /// Publication evidence already included in the snapshot; recovery does not replay it.
    pub covered_delta: Option<Arc<ObjectRef>>,
    #[serde(skip)]
    pub shards: Vec<StoredShard>,
}
#[derive(Clone)]
pub(crate) struct StoredShard {
    pub(super) local: Arc<Shard>,
    pub object: Arc<ObjectRef>,
}
impl Remote {
    pub(crate) fn references(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.snapshot
            .iter()
            .chain(&self.deltas)
            .chain(&self.covered_delta)
            .chain(self.shards.iter().map(|shard| &shard.object))
    }

    /// A snapshot already incorporates its covered delta.
    pub(in crate::directory) fn replay_bytes(&self) -> u64 {
        self.deltas
            .iter()
            .fold(0, |bytes, object| bytes.saturating_add(object.length()))
    }

    /// Total cold download, including locally reusable shards.
    pub fn recovery_bytes(&self) -> u64 {
        self.snapshot
            .iter()
            .chain(&self.deltas)
            .chain(self.shards.iter().map(|shard| &shard.object))
            .fold(0u64, |bytes, object| bytes.saturating_add(object.length()))
    }
}

fn metadata(
    identity: &TableHistory,
    format: &str,
    generation: Generation,
    checkpoint: u64,
) -> HashMap<String, String> {
    HashMap::from([
        ("kivodb.format".into(), format.into()),
        ("kivodb.table".into(), identity.table_id.clone()),
        ("kivodb.history".into(), identity.history_id.clone()),
        ("kivodb.generation".into(), generation.0.to_string()),
        ("kivodb.checkpoint".into(), checkpoint.to_string()),
    ])
}

pub(super) fn ipc_error(error: FormatError) -> EngineError {
    match error {
        FormatError::ResourceExhausted(resource) => EngineError::ResourceExhausted { resource },
        other => failure::corrupt(other),
    }
}

#[cfg(test)]
pub(crate) fn delta(
    identity: &TableHistory,
    parent: Generation,
    generation: Generation,
    checkpoint: u64,
    entries: &[ExactMutation],
    caps: ArtifactCaps,
) -> Result<Vec<u8>, EngineError> {
    if parent.0.checked_add(1) != Some(generation.0)
        || entries.windows(2).any(|pair| pair[0].key >= pair[1].key)
    {
        return Err(failure::corrupt("PK delta generation or ordering"));
    }
    let mut metadata = metadata(identity, "analytics-pk-delta/1", generation, checkpoint);
    metadata.insert("kivodb.parent_generation".into(), parent.0.to_string());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_iter_values(
            entries.iter().map(|entry| entry.key.as_bytes()),
        )),
        Arc::new(BooleanArray::from_iter(
            entries.iter().map(|entry| Some(entry.value.is_none())),
        )),
        Arc::new(UInt64Array::from_iter(
            entries
                .iter()
                .map(|entry| entry.value.as_ref().map(|value| value.stamp.csn)),
        )),
        Arc::new(UInt64Array::from_iter(entries.iter().map(|entry| {
            entry
                .value
                .as_ref()
                .map(|value| value.stamp.mutation_ordinal)
        }))),
        Arc::new(BinaryArray::from_iter(entries.iter().map(|entry| {
            entry.value.as_ref().map(|value| value.file.cluster_min())
        }))),
        Arc::new(StringArray::from_iter(entries.iter().map(|entry| {
            entry.value.as_ref().map(|value| value.file.file_id())
        }))),
        Arc::new(UInt64Array::from_iter(
            entries
                .iter()
                .map(|entry| entry.value.as_ref().map(|value| value.ordinal)),
        )),
    ];
    let batch = RecordBatch::try_new(delta_schema(metadata), columns).map_err(failure::corrupt)?;
    codec::encode(&batch, caps).map_err(ipc_error)
}

/// Stream a strictly ordered, duplicate-free mutation iterator into one PK delta
/// IPC object without materializing an intermediate `Vec<ExactMutation>`.
pub(crate) fn delta_stream(
    identity: &TableHistory,
    parent: Generation,
    generation: Generation,
    checkpoint: u64,
    entries: impl Iterator<Item = Result<ExactMutation, EngineError>>,
    caps: ArtifactCaps,
) -> Result<Vec<u8>, EngineError> {
    if parent.0.checked_add(1) != Some(generation.0) {
        return Err(failure::corrupt("PK delta generation"));
    }
    let mut metadata = metadata(identity, "analytics-pk-delta/1", generation, checkpoint);
    metadata.insert("kivodb.parent_generation".into(), parent.0.to_string());
    let mut keys = BinaryBuilder::new();
    let mut deleted = BooleanBuilder::new();
    let mut revisions = UInt64Builder::new();
    let mut ordinals = UInt64Builder::new();
    let mut cluster_mins = BinaryBuilder::new();
    let mut file_ids = StringBuilder::new();
    let mut row_ordinals = UInt64Builder::new();
    let mut previous_key: Option<Vec<u8>> = None;
    let mut decoded_bytes = 0u64;
    for entry in entries {
        let entry = entry?;
        let key_bytes = entry.key.as_bytes();
        if let Some(prev) = &previous_key
            && prev.as_slice() >= key_bytes
        {
            return Err(failure::corrupt("PK delta ordering"));
        }
        previous_key = Some(key_bytes.to_vec());
        let row_bytes = (key_bytes.len() as u64).saturating_add(48).saturating_add(
            entry.value.as_ref().map_or(0, |v| {
                (v.file.cluster_min().len() + v.file.file_id().len()) as u64
            }),
        );
        decoded_bytes = decoded_bytes.saturating_add(row_bytes);
        failure::bound("PK delta decoded", decoded_bytes, caps.decoded)?;
        keys.append_value(key_bytes);
        match &entry.value {
            None => {
                deleted.append_value(true);
                revisions.append_null();
                ordinals.append_null();
                cluster_mins.append_null();
                file_ids.append_null();
                row_ordinals.append_null();
            }
            Some(value) => {
                deleted.append_value(false);
                revisions.append_value(value.stamp.csn);
                ordinals.append_value(value.stamp.mutation_ordinal);
                cluster_mins.append_value(value.file.cluster_min());
                file_ids.append_value(value.file.file_id());
                row_ordinals.append_value(value.ordinal);
            }
        }
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys.finish()),
        Arc::new(deleted.finish()),
        Arc::new(revisions.finish()),
        Arc::new(ordinals.finish()),
        Arc::new(cluster_mins.finish()),
        Arc::new(file_ids.finish()),
        Arc::new(row_ordinals.finish()),
    ];
    let batch = RecordBatch::try_new(delta_schema(metadata), columns).map_err(failure::corrupt)?;
    codec::encode(&batch, caps).map_err(ipc_error)
}

pub(crate) use crate::format::exact::snapshot_schema;

pub(super) fn snapshot_bytes(
    identity: &TableHistory,
    generation: Generation,
    checkpoint: u64,
    shards: &[StoredShard],
    files: &Files,
    caps: ArtifactCaps,
) -> Result<Vec<u8>, EngineError> {
    let schema = snapshot_schema(metadata(
        identity,
        "analytics-pk-index/1",
        generation,
        checkpoint,
    ));
    let (file_count, numbers, cluster_mins, file_ids) = files.snapshot_columns(shards.len());
    let objects = shards
        .iter()
        .map(|shard| values::object(&shard.object))
        .chain((0..file_count).map(|_| arrays::Cell::Null))
        .collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![
        arrays::array(schema.field(0), &objects).map_err(failure::corrupt)?,
        Arc::new(BinaryArray::from_iter(
            shards
                .iter()
                .map(|shard| Some(shard.local.lower.as_slice()))
                .chain((0..file_count).map(|_| None)),
        )),
        Arc::new(UInt64Array::from_iter(
            shards
                .iter()
                .map(|shard| {
                    Some(match shard.local.layout {
                        super::shard::ShardLayout::Fixed16 => 1,
                        super::shard::ShardLayout::Variable => 2,
                        super::shard::ShardLayout::Inline15 => 3,
                    })
                })
                .chain((0..file_count).map(|_| None)),
        )),
        numbers,
        cluster_mins,
        file_ids,
    ];
    let batch = RecordBatch::try_new(schema, columns).map_err(failure::corrupt)?;
    codec::encode(&batch, caps).map_err(ipc_error)
}

/// Limit a rewrite at the selected head to one recoverable PK delta.
/// This only excludes impossible shapes. Longer keys still require the
/// full IPC check at publication. A later delete can reduce the next plan.
pub(crate) fn relocation_limit(max_rows: u64, caps: ArtifactCaps) -> Result<u64, EngineError> {
    let schema = delta_schema(HashMap::new());
    let mut low = 0;
    let mut high = max_rows.min(i32::MAX as u64);
    while low < high {
        let rows = low + (high - low).div_ceil(2);
        // All PKs share their version byte. Fewer than 256^n distinct
        // keys fit in at most n bytes, including shorter keys. IPC
        // charges the longest key for each row.
        let shape = crate::format::PageShape {
            rows,
            key_bytes: 1 + u64::from(rows.ilog(256)),
            file_keys: 0,
            object_bytes: 0,
            selection_items: 0,
        };
        let bound = crate::format::IpcBounds::for_schema(&schema, shape).map_err(ipc_error)?;
        if bound.fits(caps.encoded, caps.decoded) {
            low = rows;
        } else {
            high = rows - 1;
        }
    }
    Ok(low)
}

#[cfg(test)]
#[test]
fn compaction_pk_delta_must_fit_one_recoverable_object() {
    let caps = ArtifactCaps {
        encoded: 64 << 20,
        decoded: 192 << 20,
    };
    let limit = relocation_limit(500_000, caps).unwrap();
    let small = ArtifactCaps {
        encoded: 32 << 20,
        decoded: 96 << 20,
    };
    assert!(relocation_limit(500_000, small).unwrap() < limit);
    assert!((181_800..225_900).contains(&limit));
    assert_eq!(relocation_limit(8192, caps).unwrap(), 8192);
    assert_eq!(
        relocation_limit(100, ArtifactCaps { decoded: 1, ..caps }).unwrap(),
        0
    );
}

pub(super) fn delta_schema(metadata: HashMap<String, String>) -> SchemaRef {
    let fields = vec![
        Field::new("key", DataType::Binary, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("revision", DataType::UInt64, true),
        Field::new("mutation_ordinal", DataType::UInt64, true),
        Field::new("cluster_min", DataType::Binary, true),
        Field::new("file_id", DataType::Utf8, true),
        Field::new("ordinal", DataType::UInt64, true),
    ];
    Arc::new(Schema::new_with_metadata(fields, metadata))
}
