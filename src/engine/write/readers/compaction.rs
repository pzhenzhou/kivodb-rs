use arrow_array::{Array, RecordBatch, StructArray, UInt64Array};
use arrow_schema::{DataType, Field};
use futures_util::StreamExt;
use vortex::array::VortexSessionExecute;
use vortex::array::buffer::BufferHandle;
use vortex::array::stream::SendableArrayStream;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexError, VortexResult};
use vortex::file::OpenOptionsSessionExt;
use vortex::io::VortexReadAt;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::layout::scan::split_by::SplitBy;
use vortex::session::VortexSession;

use super::*;
use crate::checkpoint::analytics::data;
use crate::checkpoint::compaction::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::common::identity::VersionStamp;
use crate::format::row_selection::RowSelection;
use crate::format::{FileState, SELECTION_PAGE_ROWS};
use crate::index::base::{
    DeletionRequest, DeletionSource, DescriptorBatch, DescriptorRequest, DescriptorSource,
    DescriptorStream,
};
use crate::storage::{relation, segment_checksum, shredding};

struct Files {
    request: DescriptorRequest,
    shard: usize,
    row: usize,
}
impl<S: MetadataObjects> DescriptorSource for Reader<S> {
    fn open(
        &self,
        r: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            r.snapshot.validate(&self.schema)?;
            if r.max_files == 0 {
                return Err(EngineError::ResourceExhausted {
                    resource: "compaction descriptors",
                });
            }
            Ok(Box::new(Files {
                request: r,
                shard: 0,
                row: 0,
            }) as Box<dyn DescriptorStream>)
        })
    }
}
impl DescriptorStream for Files {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<DescriptorBatch>, EngineError>> {
        Box::pin(async move {
            let r = &self.request;
            let Some(directory) = &r.snapshot.files else {
                return if r.snapshot.checkpoint == 0 {
                    Ok(None)
                } else {
                    Err(corrupt("missing file directory"))
                };
            };
            let Some(stored) = directory.directory.shards.get(self.shard) else {
                return Ok(None);
            };
            let mut files = Vec::new();
            let mut bytes = 0;
            while self.row < stored.shard.len() && files.len() < r.max_files {
                if Instant::now() >= r.deadline {
                    return Err(expired());
                }
                let data = stored
                    .shard
                    .entry(&directory.layout, self.row, usize::MAX)
                    .map_err(format_error)?
                    .file;
                let (lo, hi) = data.cluster_bounds();
                let charge = (512
                    + data.file_id().len()
                    + lo.len()
                    + hi.len()
                    + 2 * (data.data().object_bytes() + data.metadata().object_bytes()))
                    as u64;
                if bytes + charge > r.output_bytes && !files.is_empty() {
                    break;
                }
                bytes += charge;
                bound("compaction descriptors", bytes, r.output_bytes)?;
                let root = directory
                    .roots
                    .get(data.file_id())
                    .ok_or_else(|| corrupt("missing file deletion root"))?;
                files.push(
                    FileState::new(
                        &r.snapshot.identity.table_id,
                        &r.snapshot.identity.history_epoch,
                        data,
                        root.clone(),
                    )
                    .map_err(format_error)?,
                );
                self.row += 1;
            }
            if self.row == stored.shard.len() {
                self.row = 0;
                self.shard += 1;
            }
            Ok(Some(DescriptorBatch {
                snapshot: r.snapshot.clone(),
                files,
                lease: r.lease.clone(),
            }))
        })
    }
}

struct Positioned<S> {
    reader: Arc<Reader<S>>,
    object: Arc<ObjectRef>,
    budget: u64,
    deadline: Instant,
    lease: Retained,
}
impl<S: MetadataObjects> VortexReadAt for Positioned<S> {
    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let n = self.object.length();
        Box::pin(async move { Ok(n) })
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let reader = self.reader.clone();
        let object = self.object.clone();
        let lease = self.lease.clone();
        let (budget, deadline) = (self.budget, self.deadline);
        Box::pin(async move {
            let read = async {
                let range =
                    ByteRange::new(offset, length as u64, object.length()).map_err(format_error)?;
                reader.range(&object, range, budget, deadline).await
            }
            .await
            .map_err(|e| {
                VortexError::External(Box::new(e), Box::new(std::backtrace::Backtrace::capture()))
            })?;
            let bytes = Bytes::from_owner(LeasedBytes(read, lease));
            let buffer = if alignment.is_ptr_aligned(bytes.as_ptr()) {
                ByteBuffer::from_bytes_aligned(bytes, alignment)
            } else {
                ByteBuffer::copy_from_aligned(&bytes, alignment)
            };
            Ok(BufferHandle::new_host(buffer))
        })
    }
}
struct Rows<S> {
    reader: Arc<Reader<S>>,
    request: CompactionRequest,
    session: VortexSession,
    stream: SendableArrayStream,
    target: Field,
    physical: u64,
    live: u64,
    deleted: Option<(u64, RowSelection)>,
}
impl<S: MetadataObjects> CompactionSource for Reader<S> {
    fn open(
        &self,
        r: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            let reader = Arc::new(Reader {
                objects: self.objects.clone(),
                schema: self.schema.clone(),
                format: self.format.clone(),
            });
            let object = r.file.data().data().clone();
            let session = segment_checksum::vortex_session(TokioRuntime::current());
            let file = session
                .open_options()
                .with_file_size(object.length())
                .open_read(Arc::new(Positioned {
                    reader: reader.clone(),
                    object,
                    deadline: r.deadline,
                    budget: r.output_bytes,
                    lease: r.lease.clone(),
                }))
                .await
                .map_err(scan_error)?;
            segment_checksum::require_checksums(&file).map_err(scan_error)?;
            if file.row_count() != r.file.data().row_count() {
                return Err(corrupt("compaction physical row count"));
            }
            let empty = RecordBatch::new_empty(relation::table_schema(&r.schema));
            let stamps = UInt64Array::from(Vec::<u64>::new());
            let physical = data::physical(&r.schema, &empty, stamps.clone(), stamps)?.schema();
            let storage = Arc::new(crate::storage::storage_schema(&physical));
            let inferred = session
                .arrow()
                .to_arrow_schema(file.dtype())
                .map_err(scan_error)?;
            let stored = shredding::file_schema(&storage, &inferred);
            if session
                .arrow()
                .from_arrow_schema(&stored)
                .map_err(scan_error)?
                != *file.dtype()
            {
                return Err(corrupt("compaction file schema"));
            }
            let stream = file
                .scan()
                .map_err(scan_error)?
                .with_split_by(SplitBy::LayoutSubSplitting {
                    max_rows: (r.output_bytes / crate::checkpoint::compaction::HEAD_ROW_BYTES)
                        .clamp(1, SELECTION_PAGE_ROWS as u64),
                })
                .with_concurrency(1)
                .into_array_stream()
                .map_err(scan_error)?;
            Ok(Box::new(Rows {
                reader,
                request: r,
                session,
                stream: Box::pin(stream),
                target: Field::new("", DataType::Struct(stored.fields().clone()), false),
                physical: 0,
                live: 0,
                deleted: None,
            }) as Box<dyn CompactionInput>)
        })
    }
}

fn scan_error(error: VortexError) -> EngineError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(current) = cause {
        if let Some(engine) = current.downcast_ref::<EngineError>() {
            return engine.clone();
        }
        cause = current.source();
    }
    corrupt(error)
}

impl<S: MetadataObjects> CompactionInput for Rows<S> {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            let r = &self.request;
            let rows = r.file.data().row_count();
            while let Some(batch) = self.stream.next().await {
                let array = self
                    .session
                    .arrow()
                    .execute_arrow(
                        batch.map_err(scan_error)?,
                        Some(&self.target),
                        &mut self.session.create_execution_ctx(),
                    )
                    .map_err(scan_error)?;
                let root = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| corrupt("compaction root"))?;
                let end = self
                    .physical
                    .checked_add(root.len() as u64)
                    .filter(|n| *n <= rows)
                    .ok_or_else(|| corrupt("compaction row domain"))?;
                bound(
                    "compaction decoded rows",
                    root.get_array_memory_size() as u64 + root.len() as u64 * 32,
                    r.output_bytes,
                )?;
                if root.null_count() != 0 {
                    return Err(corrupt("compaction null row"));
                }
                let mut ordinals = Vec::new();
                let mut indices = Vec::new();
                for ordinal in self.physical..end {
                    let number = ordinal / SELECTION_PAGE_ROWS as u64;
                    if self.deleted.as_ref().is_none_or(|(n, _)| *n != number) {
                        let selection = DeletionSource::page(
                            self.reader.as_ref(),
                            DeletionRequest {
                                snapshot: r.snapshot.clone(),
                                file: r.file.clone(),
                                number,
                                output_bytes: r.output_bytes,
                                deadline: r.deadline,
                                lease: r.lease.clone(),
                            },
                        )
                        .await?;
                        self.deleted = Some((number, selection));
                    }
                    if !self
                        .deleted
                        .as_ref()
                        .ok_or_else(|| corrupt("missing selection"))?
                        .1
                        .contains(ordinal)
                        .map_err(format_error)?
                    {
                        ordinals.push(ordinal);
                        indices.push(ordinal - self.physical);
                    }
                }
                self.physical = end;
                if ordinals.is_empty() {
                    continue;
                }
                let schema = relation::table_schema(&r.schema);
                let stamp = |index| {
                    root.columns()
                        .get(index)
                        .and_then(|column: &arrow_array::ArrayRef| {
                            column.as_any().downcast_ref::<UInt64Array>()
                        })
                        .filter(|a| a.null_count() == 0)
                        .ok_or_else(|| corrupt("compaction stamp type"))
                };
                let revisions = stamp(schema.fields().len())?;
                let mutations = stamp(schema.fields().len() + 1)?;
                let stamps = indices
                    .iter()
                    .map(|&i| VersionStamp {
                        revision: revisions.value(i as usize),
                        mutation_ordinal: mutations.value(i as usize),
                    })
                    .collect();
                let indices = UInt64Array::from(indices);
                let mut columns = Vec::new();
                for (column, field) in root.columns().iter().zip(schema.fields()) {
                    let taken =
                        arrow_select::take::take(column, &indices, None).map_err(corrupt)?;
                    columns.push(shredding::decode(taken, field).map_err(corrupt)?);
                }
                self.live += ordinals.len() as u64;
                return Ok(CompactionItem::Batch(CompactionBatch {
                    rows: RecordBatch::try_new(schema, columns).map_err(corrupt)?,
                    ordinals,
                    stamps,
                    lease: r.lease.clone(),
                }));
            }
            if self.physical != rows || self.live != rows - r.file.deleted().cardinality() {
                return Err(corrupt("compaction EOF coverage"));
            }
            Ok(CompactionItem::End {
                physical_rows: self.physical,
                live_rows: self.live,
            })
        })
    }
}
