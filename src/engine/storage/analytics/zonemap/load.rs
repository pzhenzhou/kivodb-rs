//! Bounded cold loading from manifest-pinned metadata references.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures_util::future::try_join_all;
use tokio::time::Instant;

use super::{Directory, DirectoryCursor, Layout, Roots, Shard, Snapshot, StoredShard};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure::{bound, corrupt};
use crate::format::page::LeafValue;
use crate::format::zonemap::codec;
use crate::format::{DirectoryKind, SelectionMode, format_error};
use crate::object_store::{MetadataObjects, ReadTarget, digest};
use crate::resources::Retained;
use crate::storage::analytics::tree::scheduler::PageSource;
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

type Projection<'a> =
    dyn Fn() -> Result<crate::resources::projection::Writer, EngineError> + Send + Sync + 'a;
pub struct LoadRequest<'a> {
    pub pages: &'a dyn PageSource,
    pub generation: u64,
    pub schema: [u8; 32],
    pub(crate) project: Option<&'a Projection<'a>>,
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
) -> Result<Vec<(RecordBatch, Retained, Bytes)>, EngineError> {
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
        let bytes = object.bytes.into_bytes();
        let batch = page
            .decode(bytes.clone(), r.schema.clone())
            .map_err(format_error)?;
        Ok((batch, retained, bytes))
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
    request: LoadRequest<'_>,
    timeout: std::time::Duration,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let ledger = Arc::new(crate::resources::Ledger::default());
    let budget = request.budget;
    let scratch = |bytes| {
        let claim = crate::resources::Claim::global("file metadata workspace", bytes, budget);
        ledger
            .reserve(&mut ledger.lock(), vec![claim], "file metadata load")
            .map(Retained::new)
    };
    load_charged(
        objects,
        request,
        || {},
        || Instant::now() + timeout,
        scratch,
        scratch,
    )
    .await
}

pub(crate) async fn load_charged<S: MetadataObjects>(
    objects: &S,
    request: LoadRequest<'_>,
    progress: impl Fn(),
    deadline: impl Fn() -> Instant,
    charge: impl Fn(u64) -> Result<Retained, EngineError>,
    scratch: impl Fn(u64) -> Result<Retained, EngineError>,
) -> Result<(Arc<Snapshot>, LoadMetrics), EngineError> {
    let mut metrics = LoadMetrics::default();
    let index_schema = request.layout.marker(true);
    let deletion_schema = request.layout.marker(false);
    let markers = [
        BatchRead {
            object: &request.index,
            schema: &index_schema,
            max_rows: 1,
        },
        BatchRead {
            object: &request.deletions,
            schema: &deletion_schema,
            max_rows: 1,
        },
    ];
    let mut batches = Vec::new();
    while batches.len() < markers.len() {
        batches.extend(
            read_wave(
                objects,
                &markers[batches.len()..],
                request.caps,
                &scratch,
                &mut metrics,
            )
            .await?,
        );
        progress();
    }
    let trees = Roots::read(
        &batches[0].0,
        &batches[1].0,
        &request.deletions,
        request.generation,
        request.schema,
    )
    .map_err(format_error)?;
    drop(batches);
    let mut files = DirectoryCursor::new(&request.layout, &trees, DirectoryKind::Files)?;
    let mut deletions = DirectoryCursor::new(&request.layout, &trees, DirectoryKind::Deletions)?;
    let mut overrides = deletions
        .next(request.pages, None, &scratch, &deadline, &progress)
        .await?;
    let mut roots = imbl::OrdMap::new();
    let mut stats = super::Overrides::default();
    let mut directory = Directory::default();
    let mut projection = request
        .project
        .map(|create| super::projection::Builder::new(create))
        .transpose()?;
    let mut memory = 0u64;
    let mut charges = Vec::new();
    metrics.dependency_layers = 1 + usize::from(trees.files.is_some()) * 2;
    while let Some(slice) = files
        .next(request.pages, None, &scratch, &deadline, &progress)
        .await?
    {
        let entries = slice.entries.as_slice();
        let mut start = 0;
        while start < entries.len() {
            let reads = entries[start..]
                .iter()
                .take(4)
                .map(|e| {
                    let LeafValue::FileShard { object, .. } = &e.value else {
                        return Err(corrupt("file directory leaf"));
                    };
                    Ok(BatchRead {
                        object,
                        schema: &request.layout.shard,
                        max_rows: 65536,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            for (batch, _workspace, raw) in
                read_wave(objects, &reads, request.caps, &scratch, &mut metrics).await?
            {
                let entry = &entries[start];
                let LeafValue::FileShard { object, summary } = &entry.value else {
                    return Err(corrupt("file shard entry"));
                };
                let shard = Shard::from_batch(batch, &request.layout).map_err(format_error)?;
                if shard.key(0).map_err(format_error)?.directory_key() != entry.key {
                    return Err(corrupt("file shard key or summary"));
                }
                let shard = Arc::new(shard);
                let before = stats.bytes;
                for i in 0..shard.len() {
                    let Some(slice) = overrides.as_mut() else {
                        break;
                    };
                    let e = slice
                        .entries
                        .as_slice()
                        .first()
                        .ok_or_else(|| corrupt("empty deletion leaf"))?;
                    let key = shard.key(i).map_err(format_error)?;
                    match key.directory_key().cmp(&e.key) {
                        std::cmp::Ordering::Less => continue,
                        std::cmp::Ordering::Greater => return Err(corrupt("orphan deletion")),
                        std::cmp::Ordering::Equal => {}
                    }
                    let LeafValue::Deletion {
                        rows,
                        deleted,
                        object,
                    } = &e.value
                    else {
                        return Err(corrupt("deletion entry"));
                    };
                    if *rows != shard.row_count(i).map_err(format_error)? {
                        return Err(corrupt("deletion domain"));
                    }
                    let mode = object
                        .clone()
                        .map_or(SelectionMode::All, SelectionMode::Flat);
                    let root = request
                        .layout
                        .selection(key.file_id(), *rows, *deleted, mode)
                        .map_err(format_error)?;
                    if projection.is_none() {
                        stats.change(None, Some(&root)).map_err(format_error)?;
                    }
                    roots.insert(key.file_id().to_owned(), root);
                    slice.entries.next();
                    if slice.entries.len() == 0 {
                        overrides = deletions
                            .next(request.pages, None, &scratch, &deadline, &progress)
                            .await?;
                    }
                }
                let actual = if let Some(builder) = &mut projection {
                    let stored = StoredShard {
                        object: object.clone(),
                        shard,
                    };
                    let summary = builder.append(&stored, &raw, |id| Ok(roots.remove(id)))?;
                    if !roots.is_empty() {
                        return Err(corrupt("unmatched local deletion"));
                    }
                    summary
                } else {
                    let prior = directory.lookup_bytes();
                    let bytes = shard.memory_bytes() as u64;
                    let summary = directory
                        .append(
                            StoredShard {
                                object: object.clone(),
                                shard,
                            },
                            None,
                        )
                        .map_err(format_error)?;
                    let cost = (stats.bytes - before)
                        .saturating_add((directory.lookup_bytes() - prior) as u64)
                        .saturating_add(bytes);
                    memory = memory.saturating_add(cost);
                    bound("file metadata memory", memory, request.budget)?;
                    charges.push(charge(cost)?);
                    summary
                };
                if actual != *summary {
                    return Err(corrupt("file shard summary"));
                }
                start += 1;
                progress();
            }
        }
    }
    if overrides.is_some() {
        return Err(corrupt("unused deletion overrides"));
    }
    if let Some(builder) = projection {
        directory = builder.finish(trees, &request.layout, request.caps)?;
        let bytes = directory.lookup_bytes() as u64;
        bound("file metadata memory", bytes, request.budget)?;
        charges.push(charge(bytes)?);
    } else {
        directory.trees = trees;
        directory.overrides = stats;
        directory.verify(roots.len()).map_err(format_error)?;
    }
    Ok((
        Arc::new(Snapshot {
            index: request.index,
            deletions: request.deletions,
            directory,
            layout: request.layout,
            roots,
            retention: Retained::new((charges, request.retention)),
        }),
        metrics,
    ))
}
