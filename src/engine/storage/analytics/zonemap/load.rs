//! Bounded cold loading from manifest-pinned metadata references.
use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::try_join_all;

use super::{Index, Layout, Shard, Snapshot};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure::{bound, corrupt};
use crate::object_store::{MetadataObjects, Object, ReadTarget};
use crate::resources::Retained;
use crate::storage::analytics::{ObjectRef, references};

/// Scheduling waves and dependency layers are different: independent shard
/// requests can need several waves under the fixed concurrency bound.
#[derive(Debug, Default)]
pub struct LoadMetrics {
    pub dependency_layers: usize,
    pub gets: usize,
    pub bytes: u64,
    pub waves: usize,
}

pub struct LoadRequest {
    pub index: Arc<ObjectRef>,
    pub deletions: Arc<ObjectRef>,
    pub layout: Layout,
    pub caps: ArtifactCaps,
    pub budget: u64,
    pub retention: Retained,
}

async fn read<S: MetadataObjects>(
    objects: &S,
    reference: &ObjectRef,
    caps: ArtifactCaps,
) -> Result<Object, EngineError> {
    bound("file metadata object", reference.length(), caps.encoded)?;
    let identity = references::identity(reference)?;
    let object = objects
        .read(ReadTarget::Pinned(identity.clone()), caps.encoded as usize)
        .await?;
    if object.identity != identity {
        return Err(corrupt("file metadata identity"));
    }
    Ok(object)
}

pub async fn load<S: MetadataObjects>(
    objects: &S,
    request: LoadRequest,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let retention = request.retention.clone();
    load_charged(
        objects,
        request,
        |_| Ok(retention.clone()),
        |_| Ok(retention.clone()),
    )
    .await
}

pub(crate) async fn load_charged<S: MetadataObjects>(
    objects: &S,
    request: LoadRequest,
    charge: impl Fn(u64) -> Result<Retained, EngineError>,
    scratch: impl Fn(u64) -> Result<Retained, EngineError>,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let mut metrics = LoadMetrics::default();
    let initial_caps = ArtifactCaps {
        encoded: request.caps.encoded.min(request.budget / 2),
        decoded: request.caps.decoded.min(request.budget / 2),
    };
    // Each read can hold a transport body, an IPC copy, and decoded arrays.
    let workspace = |object: &ObjectRef, caps: ArtifactCaps| {
        object
            .length()
            .saturating_mul(2)
            .saturating_add(caps.decoded)
    };
    let _index_workspace = scratch(workspace(&request.index, initial_caps))?;
    let deletion_workspace = scratch(workspace(&request.deletions, initial_caps))?;
    let (index_bytes, deletion_bytes) = tokio::try_join!(
        read(objects, &request.index, initial_caps),
        read(objects, &request.deletions, initial_caps)
    )?;
    metrics.gets += 2;
    metrics.bytes += index_bytes.identity.length + deletion_bytes.identity.length;
    metrics.waves += 1;
    metrics.dependency_layers += 1;
    let index = Index::decode(
        Bytes::copy_from_slice(index_bytes.bytes.as_slice()),
        &request.index,
        &request.layout,
        initial_caps,
        65536,
    )
    .map_err(crate::checkpoint::analytics::format_error)?;
    let roots = super::read_deletions(
        Bytes::copy_from_slice(deletion_bytes.bytes.as_slice()),
        &request.deletions,
        &request.layout,
        initial_caps,
        1 << 24,
    )
    .map_err(crate::checkpoint::analytics::format_error)?;
    let mut memory = roots
        .iter()
        .map(|root| {
            let (table, history, id, _) = root.domain();
            let object_bytes = match root.mode() {
                crate::storage::analytics::SelectionMode::Flat(object) => {
                    object.object_bytes() + 128
                }
                _ => 0,
            };
            (512 + table.len() + history.len() + 2 * id.len() + object_bytes) as u64
        })
        .sum::<u64>();
    bound("file metadata memory", memory, request.budget)?;
    let root_charge = charge(memory)?;
    drop((index_bytes, deletion_bytes, deletion_workspace));
    let mut shards = Vec::new();
    if !index.entries().is_empty() {
        metrics.dependency_layers += 1;
    }
    for wave in index.entries().chunks(4) {
        let wave_caps = ArtifactCaps {
            encoded: request
                .caps
                .encoded
                .min(request.budget.saturating_sub(memory) / wave.len() as u64),
            decoded: request
                .caps
                .decoded
                .min(request.budget.saturating_sub(memory) / wave.len() as u64),
        };
        let _wave_workspace = scratch(wave.iter().fold(0u64, |bytes, entry| {
            bytes.saturating_add(workspace(&entry.object, wave_caps))
        }))?;
        let loaded = try_join_all(wave.iter().map(|entry| async {
            let object = read(objects, &entry.object, wave_caps).await?;
            Shard::decode(
                Bytes::copy_from_slice(object.bytes.as_slice()),
                &entry.object,
                &request.layout,
                wave_caps,
                65536,
            )
            .map_err(crate::checkpoint::analytics::format_error)
        }))
        .await?;
        metrics.waves += 1;
        metrics.gets += loaded.len();
        metrics.bytes += wave.iter().map(|entry| entry.object.length()).sum::<u64>();
        for shard in loaded {
            memory += shard.memory_bytes() as u64;
            bound("file metadata memory", memory, request.budget)?;
            let retained = charge(shard.memory_bytes() as u64)?;
            shards.push(Arc::new(shard.retain(retained)));
        }
    }
    let directory = index.assemble(shards).map_err(corrupt)?;
    bound(
        "loaded file metadata",
        memory + directory.lookup_bytes() as u64,
        request.budget,
    )?;
    let lookup_charge = charge(directory.lookup_bytes() as u64)?;
    let snapshot = Arc::new(Snapshot {
        index: request.index,
        deletions: request.deletions,
        directory,
        layout: request.layout,
        roots: roots
            .into_iter()
            .map(|root| (root.domain().2.to_owned(), root))
            .collect(),
        retention: Retained::new((root_charge, lookup_charge, request.retention)),
    });
    if snapshot.directory.len() != snapshot.roots.len() {
        return Err(corrupt("file and deletion directory count"));
    }
    for stored in &snapshot.directory.shards {
        for row in 0..stored.shard.len() {
            let file = stored
                .shard
                .entry(&snapshot.layout, row, usize::MAX)
                .map_err(corrupt)?
                .file;
            let root = snapshot
                .roots
                .get(file.file_id())
                .ok_or_else(|| corrupt("missing file deletion root"))?;
            if root.domain().3 != file.row_count() {
                return Err(corrupt("file deletion row count"));
            }
        }
    }
    Ok((snapshot, metrics))
}
