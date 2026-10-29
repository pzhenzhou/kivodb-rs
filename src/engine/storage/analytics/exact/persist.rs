//! Binary checkpoint artifacts and the remote identities retained by a local view.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::directory::BbtreeDirectory;
use super::shard::Shard;
use crate::api::{EngineError, LogIdentity};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::index::exact::{ExactMutation, Generation};
use crate::storage::analytics::page::{arrays, values};
use crate::storage::analytics::zonemap::codec;
use crate::storage::analytics::{ObjectRef, schema};

pub(crate) const RECOVERY_BYTES: u64 = 775_926_618;

/// Only object descriptors occur in the JSON manifest. Keys and locations are IPC.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Remote {
    pub snapshot: Option<Arc<ObjectRef>>,
    pub snapshot_generation: u64,
    pub deltas: Vec<Arc<ObjectRef>>,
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

    pub fn recovery_bytes(&self) -> u64 {
        self.snapshot
            .iter()
            .chain(&self.deltas)
            .chain(self.shards.iter().map(|shard| &shard.object))
            .fold(0u64, |bytes, object| bytes.saturating_add(object.length()))
    }
}

fn metadata(
    identity: &LogIdentity,
    format: &str,
    generation: Generation,
    checkpoint: u64,
) -> HashMap<String, String> {
    HashMap::from([
        ("kivodb.format".into(), format.into()),
        ("kivodb.table".into(), identity.table_id.clone()),
        ("kivodb.history".into(), identity.history_epoch.clone()),
        ("kivodb.generation".into(), generation.0.to_string()),
        ("kivodb.checkpoint".into(), checkpoint.to_string()),
    ])
}

pub(crate) fn delta(
    identity: &LogIdentity,
    parent: Generation,
    generation: Generation,
    checkpoint: u64,
    entries: &[ExactMutation],
    caps: ArtifactCaps,
) -> Result<Vec<u8>, EngineError> {
    if parent.0.checked_add(1) != Some(generation.0)
        || entries.windows(2).any(|pair| pair[0].key >= pair[1].key)
    {
        return Err(checkpoint::corrupt("PK delta generation or ordering"));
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
        Arc::new(UInt64Array::from_iter(entries.iter().map(|entry| {
            entry.value.as_ref().map(|value| value.stamp.revision)
        }))),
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
    let batch =
        RecordBatch::try_new(delta_schema(metadata), columns).map_err(checkpoint::corrupt)?;
    codec::encode(&batch, caps).map_err(checkpoint::corrupt)
}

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
impl BbtreeDirectory {
    pub(crate) fn snapshot_bytes(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, EngineError> {
        let schema = snapshot_schema(metadata(
            &self.identity,
            "analytics-pk-index/1",
            self.generation,
            checkpoint,
        ));
        let shards = &self.remote.shards;
        let files = &self.files.keys;
        let objects = shards
            .iter()
            .map(|shard| values::object(&shard.object))
            .chain(files.iter().map(|_| arrays::Cell::Null))
            .collect::<Vec<_>>();
        let columns: Vec<ArrayRef> = vec![
            arrays::array(schema.field(0), &objects).map_err(checkpoint::corrupt)?,
            Arc::new(BinaryArray::from_iter(
                shards
                    .iter()
                    .map(|shard| Some(shard.local.lower.as_slice()))
                    .chain(files.iter().map(|_| None)),
            )),
            Arc::new(UInt64Array::from_iter(
                shards
                    .iter()
                    .map(|shard| {
                        Some(match shard.local.layout {
                            super::shard::KeyLayout::Fixed16 => 1,
                            super::shard::KeyLayout::Variable => 2,
                        })
                    })
                    .chain(files.iter().map(|_| None)),
            )),
            Arc::new(UInt64Array::from_iter(
                shards.iter().map(|_| None).chain(
                    files
                        .iter()
                        .enumerate()
                        .map(|(number, _)| Some(number as u64)),
                ),
            )),
            Arc::new(BinaryArray::from_iter(
                shards
                    .iter()
                    .map(|_| None)
                    .chain(files.iter().map(|file| Some(file.cluster_min()))),
            )),
            Arc::new(StringArray::from_iter(
                shards
                    .iter()
                    .map(|_| None)
                    .chain(files.iter().map(|file| Some(file.file_id()))),
            )),
        ];
        let batch = RecordBatch::try_new(schema, columns).map_err(checkpoint::corrupt)?;
        codec::encode(&batch, caps).map_err(checkpoint::corrupt)
    }

    pub(crate) fn shard_payload(&self, index: usize) -> &[u8] {
        self.shards[index].bytes()
    }

    pub(crate) fn shard_objects(&self) -> impl Iterator<Item = (usize, Option<Arc<ObjectRef>>)> {
        let known: HashMap<_, _> = self
            .remote
            .shards
            .iter()
            .map(|old| (Arc::as_ptr(&old.local) as usize, old.object.clone()))
            .collect();
        self.shards
            .iter()
            .enumerate()
            .map(move |(index, shard)| (index, known.get(&(Arc::as_ptr(shard) as usize)).cloned()))
    }

    pub(crate) fn bind_shards(&mut self, objects: Vec<Arc<ObjectRef>>) -> Result<(), EngineError> {
        if objects.len() != self.shards.len() {
            return Err(checkpoint::corrupt("PK uploaded shard count"));
        }
        self.remote.shards = self
            .shards
            .iter()
            .cloned()
            .zip(objects)
            .map(|(local, object)| StoredShard { local, object })
            .collect();
        Ok(())
    }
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
