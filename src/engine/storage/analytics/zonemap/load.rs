//! Bounded cold loading from manifest-pinned metadata references.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures_util::future::try_join_all;

use super::{Index, Layout, Shard, Snapshot};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure::{bound, corrupt};
use crate::format::format_error;
use crate::format::zonemap::codec;
use crate::object_store::{MetadataObjects, ReadTarget, digest};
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

/// Admit transport buffers before scheduling a wave. A wide wave also needs
/// room for the largest permitted decodes. Under pressure read one object
/// and reserve only the bound derived from its authenticated IPC message.
struct BatchRead<'a> {
    object: &'a ObjectRef,
    schema: &'a SchemaRef,
    max_rows: usize,
}

async fn read_wave(
    objects: &impl MetadataObjects,
    requests: &[BatchRead<'_>],
    caps: ArtifactCaps,
    scratch: &impl Fn(u64) -> Result<Retained, EngineError>,
    metrics: &mut LoadMetrics,
) -> Result<Vec<(RecordBatch, Retained)>, EngineError> {
    let mut count = requests.len();
    let transport =
        loop {
            let bytes = requests[..count].iter().try_fold(0u64, |sum, r| {
                bound("file metadata object", r.object.length(), caps.encoded)?;
                Ok::<_, EngineError>(sum.saturating_add(r.object.length().saturating_mul(2)))
            })?;
            let reservation = scratch(bytes).and_then(|transport| {
                if count > 1 {
                    // Check headroom before starting I/O. Each decoder charges
                    // its observed shape below, including across concurrent opens.
                    drop(scratch(caps.decoded.saturating_mul(count as u64))?);
                }
                Ok(transport)
            });
            match reservation {
                Ok(lease) => break lease,
                Err(
                    EngineError::ReservationRejected(_) | EngineError::ResourceExhausted { .. },
                ) if count > 1 => count = count.div_ceil(2),
                Err(error) => return Err(error),
            }
        };
    let wave = &requests[..count];
    let batches = try_join_all(wave.iter().map(|r| async {
        let identity = references::identity(r.object)?;
        let object = objects
            .read(
                ReadTarget::Pinned(identity.clone()),
                usize::try_from(identity.length).map_err(|_| corrupt("metadata length"))?,
            )
            .await?;
        let bytes = object.bytes.as_slice();
        if object.identity != identity
            || bytes.len() as u64 != identity.length
            || digest(bytes) != identity.sha256
        {
            return Err(corrupt("file metadata identity"));
        }
        let page = codec::stored_page(bytes, r.schema, caps, r.max_rows).map_err(format_error)?;
        let retained = scratch(page.reservation())?;
        let batch = page
            .decode(Bytes::copy_from_slice(bytes), r.schema.clone())
            .map_err(format_error)?;
        Ok((batch, retained))
    }))
    .await?;
    drop(transport);
    metrics.gets += count;
    metrics.bytes += wave.iter().map(|r| r.object.length()).sum::<u64>();
    metrics.waves += 1;
    Ok(batches)
}

pub async fn load<S: MetadataObjects>(
    objects: &S,
    request: LoadRequest,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let ledger = Arc::new(crate::resources::Ledger::default());
    let budget = request.budget;
    let scratch = |bytes| {
        let claim = crate::resources::Claim::global("file metadata workspace", bytes, budget);
        ledger
            .reserve(&mut ledger.lock(), vec![claim], "file metadata load")
            .map(Retained::new)
    };
    load_charged(objects, request, || {}, scratch, scratch).await
}

pub(crate) async fn load_charged<S: MetadataObjects>(
    objects: &S,
    request: LoadRequest,
    progress: impl Fn(),
    charge: impl Fn(u64) -> Result<Retained, EngineError>,
    scratch: impl Fn(u64) -> Result<Retained, EngineError>,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let mut metrics = LoadMetrics::default();
    let roots_to_read = [
        BatchRead {
            object: &request.index,
            schema: &request.layout.index,
            max_rows: 65536,
        },
        BatchRead {
            object: &request.deletions,
            schema: &request.layout.deletions,
            max_rows: 1 << 24,
        },
    ];
    let mut batches = read_wave(
        objects,
        &roots_to_read,
        request.caps,
        &scratch,
        &mut metrics,
    )
    .await?
    .into_iter();
    progress();
    let (batch, _index_workspace) = batches
        .next()
        .ok_or_else(|| corrupt("missing zonemap index"))?;
    let index = Index::from_batch(&batch).map_err(format_error)?;
    drop(batch);
    let (batch, deletion_workspace) = match batches.next() {
        Some(deletions) => deletions,
        None => read_wave(
            objects,
            &roots_to_read[1..],
            request.caps,
            &scratch,
            &mut metrics,
        )
        .await?
        .pop()
        .ok_or_else(|| corrupt("missing deletion directory"))?,
    };
    progress();
    let roots = super::deletions_from_batch(&batch, &request.layout).map_err(format_error)?;
    drop(batch);
    metrics.dependency_layers += 1;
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
    drop(deletion_workspace);
    let mut shards = Vec::new();
    if !index.entries().is_empty() {
        metrics.dependency_layers += 1;
    }
    while shards.len() < index.entries().len() {
        let reads = index.entries()[shards.len()..]
            .iter()
            .take(4)
            .map(|entry| BatchRead {
                object: &entry.object,
                schema: &request.layout.shard,
                max_rows: 65536,
            })
            .collect::<Vec<_>>();
        for (batch, _workspace) in
            read_wave(objects, &reads, request.caps, &scratch, &mut metrics).await?
        {
            let shard = Shard::from_batch(batch, &request.layout).map_err(format_error)?;
            let bytes = shard.memory_bytes() as u64;
            memory = memory.saturating_add(bytes);
            bound("file metadata memory", memory, request.budget)?;
            shards.push(Arc::new(shard.retain(charge(bytes)?)));
            progress();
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
