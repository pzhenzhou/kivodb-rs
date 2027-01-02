use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field};
use futures_util::StreamExt;
use vortex::array::VortexSessionExecute;
use vortex::array::buffer::BufferHandle;
use vortex::array::stream::SendableArrayStream;
use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexError, VortexResult};
use vortex::file::{OpenOptionsSessionExt, SegmentSpec, VortexFile};
use vortex::io::VortexReadAt;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::layout::scan::split_by::SplitBy;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex::session::VortexSession;

use super::*;
use crate::checkpoint::analytics::data;
use crate::checkpoint::compaction::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::common::identity::MutationStamp;
use crate::format::row_selection::RowSelection;
use crate::format::{FileState, SELECTION_PAGE_ROWS};
use crate::index::base::{
    DeletionRequest, DeletionSource, DescriptorBatch, DescriptorRequest, DescriptorSource,
    DescriptorStream,
};
use crate::storage::analytics::columns::{self, scan_error};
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
            if self.shard >= directory.directory.shard_count() {
                return Ok(None);
            }
            let stored = directory
                .directory
                .stored(self.shard)
                .map_err(format_error)?;
            let mut files = Vec::new();
            let mut bytes = 0;
            while self.row < stored.shard.len() && files.len() < r.max_files {
                if Instant::now() >= r.deadline {
                    return Err(expired());
                }
                let entry = stored
                    .shard
                    .entry(&directory.layout, self.row, usize::MAX)
                    .map_err(format_error)?;
                let data = entry.file;
                let (lo, hi) = data.cluster_bounds();
                let charge = (512
                    + entry.patches.directory_bytes()
                    + entry
                        .patches
                        .objects()
                        .map(|o| std::mem::size_of::<ObjectRef>() + 2 * o.object_bytes())
                        .sum::<usize>()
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
                    .root(data.file_id(), data.row_count())
                    .map_err(format_error)?;
                files.push(
                    FileState::new(
                        &r.snapshot.identity.table_id,
                        &r.snapshot.identity.history_id,
                        data,
                        root.clone(),
                    )
                    .map_err(format_error)?
                    .with_patches(entry.patches),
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
    reader: Arc<ObjectReader<S>>,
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
            .map_err(VortexError::external)?;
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
impl<S: MetadataObjects> Positioned<S> {
    // The default Vortex open reads up to 65535 trailing bytes. That range
    // can include omitted document segments even on a Fixed-only projection.
    async fn projection_footer(
        &self,
        session: &VortexSession,
    ) -> Result<vortex::file::Footer, EngineError> {
        use vortex::file::{DeserializeStep, EOF_SIZE, Footer};
        let len = self.object.length();
        let suffix = len
            .checked_sub(EOF_SIZE as u64)
            .ok_or_else(|| corrupt("short Vortex EOF"))?;
        let read = async |offset: u64, size: u64| {
            let range = ByteRange::new(offset, size, len).map_err(format_error)?;
            self.reader
                .range(&self.object, range, self.budget, self.deadline)
                .await
        };
        let eof = read(suffix, EOF_SIZE as u64).await?;
        let postscript = u64::from(u16::from_le_bytes([eof[2], eof[3]]));
        let start = suffix
            .checked_sub(postscript)
            .ok_or_else(|| corrupt("Vortex postscript range"))?;
        let mut decoder =
            Footer::deserializer(ByteBuffer::from(eof), session.clone()).with_size(len);
        decoder.prefix_data(ByteBuffer::from(read(start, postscript).await?));
        loop {
            match decoder.deserialize().map_err(scan_error)? {
                DeserializeStep::Done(footer) => return Ok(footer),
                DeserializeStep::NeedMoreData { offset, len } => {
                    decoder.prefix_data(ByteBuffer::from(read(offset, len as u64).await?))
                }
                DeserializeStep::NeedFileSize => return Err(corrupt("missing Vortex file length")),
            }
        }
    }
}

struct ProjectionSegments {
    budget: u64,
    cache: Arc<crate::query::ReadCache>,
    object: Arc<ObjectRef>,
    specs: Arc<[SegmentSpec]>,
    origin: Arc<dyn SegmentSource>,
}

impl SegmentSource for ProjectionSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        if let Some(spec) = self.specs.get(*id as usize)
            && u64::from(spec.length) <= self.budget
            && let Some(bytes) = self
                .cache
                .peek_verified_segment(&self.object, id, spec.alignment)
        {
            return Box::pin(async move { Ok(BufferHandle::new_host(bytes)) });
        }
        self.origin.request(id)
    }
}

pub(in crate::write) async fn project_columns<S: MetadataObjects>(
    reader: &Arc<ObjectReader<S>>,
    object: &Arc<ObjectRef>,
    schema: arrow_schema::Schema,
    rows: Option<u64>,
    range: Option<std::ops::Range<u64>>,
    budget: u64,
    deadline: Instant,
) -> Result<RecordBatch, EngineError> {
    let (file, session) = open_projection(
        reader,
        object,
        budget,
        deadline,
        reader.selection_cache.as_ref(),
    )
    .await?;
    if rows.is_some_and(|n| n != file.row_count()) {
        return Err(corrupt("override file domain"));
    }
    crate::storage::analytics::columns::project(
        &file,
        &session,
        schema,
        range.unwrap_or(0..file.row_count()),
        None,
        budget,
    )
    .await
}

pub(in crate::write) async fn project_block<S: MetadataObjects>(
    reader: &Arc<ObjectReader<S>>,
    pack: &crate::format::PatchPack,
    block: u64,
    budget: u64,
    deadline: Instant,
) -> Result<RecordBatch, EngineError> {
    let (source, packed_rows) = pack.source();
    let range = pack
        .span(block)
        .ok_or_else(|| corrupt("missing block span"))?;
    let schema = if pack.stream().selector == crate::format::Selector::Fixed {
        columns::block_schema(&reader.schema, pack.field(), pack.dense())?
    } else {
        pack.member_schema()
    };
    project_columns(
        reader,
        source,
        schema,
        Some(packed_rows),
        Some(range),
        budget,
        deadline,
    )
    .await
}

async fn open_projection<S: MetadataObjects>(
    reader: &Arc<ObjectReader<S>>,
    object: &Arc<ObjectRef>,
    budget: u64,
    deadline: Instant,
    cache: Option<&Arc<crate::query::ReadCache>>,
) -> Result<(VortexFile, VortexSession), EngineError> {
    let input = Arc::new(Positioned {
        reader: reader.clone(),
        object: object.clone(),
        deadline,
        budget,
        lease: Retained::from_arc(object.clone()),
    });
    let cached = cache.and_then(|cache| cache.peek_footer(object).map(|footer| (cache, footer)));
    let runtime = TokioRuntime::current();
    let (session, footer, resident) = match cached {
        Some((cache, (footer, checksums))) => (
            segment_checksum::vortex_session_preverified(runtime),
            footer,
            Some((cache, checksums)),
        ),
        None => {
            let session = segment_checksum::vortex_session(runtime);
            let footer = input.projection_footer(&session).await?;
            (session, footer, None)
        }
    };
    let file = session
        .open_options()
        .with_file_size(object.length())
        .with_footer(footer)
        .open_read(input)
        .await
        .map_err(scan_error)?;
    let file = if let Some((cache, checksums)) = resident {
        // Footer and segments evict independently. Only origin bytes need a CRC pass.
        let source = ProjectionSegments {
            budget,
            cache: cache.clone(),
            object: object.clone(),
            specs: file.footer().segment_map().clone(),
            origin: segment_checksum::verifying_source(file.segment_source(), checksums),
        };
        file.with_segment_source(Arc::new(source))
    } else {
        segment_checksum::require_checksums(&file).map_err(scan_error)?;
        file
    };
    Ok((file, session))
}

/// The sparse ordinal domain is the original Base file, including masked rows.
pub(in crate::write) struct SparseCursor {
    session: VortexSession,
    stream: SendableArrayStream,
    target: Field,
    rows: u64,
    remaining: u64,
    last: Option<u64>,
    current: Option<columns::SparseValues>,
}

impl SparseCursor {
    pub(in crate::write) async fn open<S: MetadataObjects>(
        reader: &Arc<ObjectReader<S>>,
        object: &Arc<ObjectRef>,
        rows: u64,
        page_rows: u64,
        budget: u64,
        deadline: Instant,
    ) -> Result<Self, EngineError> {
        let (file, session) = open_projection(
            reader,
            object,
            budget,
            deadline,
            reader.selection_cache.as_ref(),
        )
        .await?;
        let schema = columns::sparse_schema(&reader.schema)?;
        let stream = file
            .scan()
            .map_err(scan_error)?
            .with_split_by(SplitBy::LayoutSubSplitting {
                max_rows: page_rows,
            })
            .with_ordered(true)
            .with_concurrency(1)
            .into_array_stream()
            .map_err(scan_error)?;
        Ok(Self {
            session,
            stream: Box::pin(stream),
            target: Field::new("", DataType::Struct(schema.fields().clone()), false),
            rows,
            remaining: file.row_count(),
            last: None,
            current: None,
        })
    }

    pub(in crate::write) async fn next(&mut self) -> Result<Option<RecordBatch>, EngineError> {
        let Some(batch) = self.stream.next().await else {
            if self.remaining != 0 || self.last.is_none() {
                return Err(corrupt("sparse EOF coverage"));
            }
            return Ok(None);
        };
        use arrow_array::cast::AsArray;
        let array = batch
            .map_err(scan_error)?
            .execute_arrow(Some(&self.target), &mut self.session.create_execution_ctx())
            .map_err(scan_error)?;
        let batch = RecordBatch::from(array.as_struct());
        let ords = batch
            .column(0)
            .as_primitive::<arrow_array::types::UInt64Type>();
        self.remaining = self
            .remaining
            .checked_sub(batch.num_rows() as u64)
            .ok_or_else(|| corrupt("sparse coverage"))?;
        let sparse = columns::SparseValues::decode(&batch, self.rows)?;
        if self.last.is_some_and(|n| n >= ords.value(0)) {
            return Err(corrupt("sparse stream order"));
        }
        self.last = ords.values().last().copied();
        self.current = Some(sparse);
        Ok(Some(batch))
    }

    async fn apply(
        &mut self,
        mut base: arrow_array::ArrayRef,
        ids: &[u64],
        end: u64,
    ) -> Result<arrow_array::ArrayRef, EngineError> {
        while self.current.is_some() || self.remaining != 0 {
            if self.current.is_none() {
                self.next().await?;
            }
            base = self
                .current
                .as_ref()
                .expect("decoded sparse page")
                .apply(base, ids)?;
            if self.last.is_some_and(|n| n >= end) {
                break;
            }
            self.current = None;
        }
        Ok(base)
    }

    async fn finish(&mut self) -> Result<(), EngineError> {
        while self.next().await?.is_some() {}
        Ok(())
    }
}

/// Keep the layout reader alive across output slices so sub-splits share
/// segment verification and decoding. Each object has its own boundaries.
struct Projection {
    session: VortexSession,
    schema: arrow_schema::Schema,
    stream: SendableArrayStream,
    current: Option<RecordBatch>,
}

impl Projection {
    fn new(
        file: VortexFile,
        session: VortexSession,
        schema: arrow_schema::Schema,
        width: u64,
    ) -> Result<Self, EngineError> {
        let stream = columns::scan(&file, &schema)?
            .with_split_by(SplitBy::LayoutSubSplitting { max_rows: width })
            .with_ordered(true)
            .with_concurrency(1)
            .into_array_stream()
            .map_err(scan_error)?;
        Ok(Self {
            session,
            schema,
            stream: Box::pin(stream),
            current: None,
        })
    }

    async fn page(&mut self) -> Result<(usize, u64), EngineError> {
        use arrow_array::cast::AsArray;
        if self.current.is_none() {
            let chunk = self
                .stream
                .next()
                .await
                .ok_or_else(|| corrupt("short compaction column"))?
                .map_err(scan_error)?;
            let target = Field::new("", DataType::Struct(self.schema.fields().clone()), false);
            let array = chunk
                .execute_arrow(Some(&target), &mut self.session.create_execution_ctx())
                .map_err(scan_error)?;
            if array.is_empty() {
                return Err(corrupt("empty compaction column"));
            }
            self.current = Some(RecordBatch::from(array.as_struct()));
        }
        let page = self.current.as_ref().expect("loaded column page");
        Ok((page.num_rows(), page.get_array_memory_size() as u64))
    }

    fn take(&mut self, n: usize) -> RecordBatch {
        let page = self.current.take().expect("loaded column page");
        if n == page.num_rows() {
            return page;
        }
        self.current = Some(page.slice(n, page.num_rows() - n));
        page.slice(0, n)
    }
}

// Multiple physical pages can intersect one logical block. Keep at most the
// current block of each patched field under the input workspace lease.
#[derive(Default)]
struct PatchWindow {
    members: std::collections::BTreeMap<u64, crate::storage::analytics::member_stream::Rows>,
    block: Option<u64>,
    bytes: u64,
    columns: Vec<(u64, columns::SparseValues)>,
}
impl PatchWindow {
    fn apply(
        &self,
        field: u64,
        base: arrow_array::ArrayRef,
        ordinals: &[u64],
    ) -> Result<arrow_array::ArrayRef, EngineError> {
        if let Some(rows) = self.members.get(&field) {
            return rows.apply(base, ordinals);
        }
        match self.columns.iter().find(|(id, _)| *id == field) {
            Some((_, patch)) => patch.apply(base, ordinals),
            None => Ok(base),
        }
    }

    async fn advance<S: MetadataObjects>(
        &mut self,
        reader: &Arc<ObjectReader<S>>,
        r: &CompactionRequest,
        block: u64,
        budget: u64,
    ) -> Result<(), EngineError> {
        if self.block == Some(block) {
            return bound("override projection", self.bytes, budget);
        }
        self.members.clear();
        self.columns.clear();
        self.bytes = 0;
        self.block = Some(block);
        for pack in r.file.patches().packs().filter(|p| p.span(block).is_some()) {
            let saved = project_block(reader, pack, block, budget - self.bytes, r.deadline).await?;
            self.bytes = self
                .bytes
                .saturating_add(saved.get_array_memory_size() as u64)
                .saturating_add(saved.num_rows() as u64 * 8 + 512);
            bound("override projection", self.bytes, budget)?;
            if pack.stream().selector != crate::format::Selector::Fixed {
                pack.decode_members(
                    self.members.entry(pack.field()).or_default(),
                    &saved,
                    block,
                    r.file.data().row_count(),
                    r.snapshot.checkpoint,
                    r.file.patches().residual_validator(),
                )?;
                continue;
            }
            self.columns.push((
                pack.field(),
                columns::block_values(&saved, block, r.file.data().row_count(), pack.dense())?,
            ));
        }
        Ok(())
    }
}

struct Rows<S> {
    patches: PatchWindow,
    base: Projection,
    dense: Option<Projection>,
    sparse: Option<SparseCursor>,
    reader: Arc<ObjectReader<S>>,
    request: CompactionRequest,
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
            let reader = self.object_reader();
            let object = r.file.data().data().clone();
            // Compaction replaces the Base object. Read its pinned origin
            // so a warm query cache cannot hide physical loss or truncation.
            let (file, session) =
                open_projection(&reader, &object, r.workspace_bytes, r.deadline, None).await?;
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
            let refs = r.file.patches();
            let width = (r.output_bytes / crate::checkpoint::compaction::HEAD_ROW_BYTES)
                .clamp(1, SELECTION_PAGE_ROWS as u64);
            let dense = if let Some(o) = refs.legacy(crate::format::LegacyPatch::Fixed) {
                let (fixed, session) = open_projection(
                    &reader,
                    o,
                    r.workspace_bytes,
                    r.deadline,
                    reader.selection_cache.as_ref(),
                )
                .await?;
                if fixed.row_count() != file.row_count() {
                    return Err(corrupt("dense override domain"));
                }
                Some(Projection::new(
                    fixed,
                    session,
                    columns::fixed_schema(&r.schema, refs.fields())?,
                    width,
                )?)
            } else {
                None
            };
            let sparse = if let Some(o) = refs.legacy(crate::format::LegacyPatch::Dynamic) {
                Some(
                    SparseCursor::open(
                        &reader,
                        o,
                        file.row_count(),
                        width,
                        r.workspace_bytes,
                        r.deadline,
                    )
                    .await?,
                )
            } else {
                None
            };
            let keep: Vec<_> = stored
                .fields()
                .iter()
                .enumerate()
                .filter(|(i, _)| {
                    r.schema
                        .fields()
                        .get(*i)
                        .is_none_or(|f| !refs.fields().contains(&f.id))
                })
                .map(|(_, field)| field.clone())
                .collect();
            Ok(Box::new(Rows {
                patches: PatchWindow::default(),
                dense,
                sparse,
                reader,
                base: Projection::new(file, session, arrow_schema::Schema::new(keep), width)?,
                request: r,
                physical: 0,
                live: 0,
                deleted: None,
            }) as Box<dyn CompactionInput>)
        })
    }
}

impl<S: MetadataObjects> CompactionInput for Rows<S> {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            let r = &self.request;
            let rows = r.file.data().row_count();
            while self.physical < rows {
                let (n, base_bytes) = self.base.page().await?;
                let (m, dense_bytes) = match &mut self.dense {
                    Some(dense) => dense.page().await?,
                    None => (n, 0),
                };
                let bytes = base_bytes.saturating_add(dense_bytes);
                // The physical page may own shared segment buffers. Only
                // compact logical heads compete for the output allowance.
                bound("override projection", bytes, r.workspace_bytes)?;
                let mut count = n.min(m);
                if r.file.patches().packs().next().is_some() {
                    count = count.min(
                        (crate::format::PATCH_ROWS - self.physical % crate::format::PATCH_ROWS)
                            as usize,
                    );
                }
                let root = self.base.take(count);
                let dense = self.dense.as_mut().map(|d| d.take(count));
                let end = self.physical + count as u64;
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
                                // The output batch can be smaller than its file's deletion object.
                                output_bytes: r.workspace_bytes,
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
                self.patches
                    .advance(
                        &self.reader,
                        r,
                        ordinals[0] / crate::format::PATCH_ROWS,
                        r.workspace_bytes - bytes,
                    )
                    .await?;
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
                let revisions = stamp(root.num_columns() - 2)?;
                let mutations = stamp(root.num_columns() - 1)?;
                let stamps = indices
                    .iter()
                    .map(|&i| MutationStamp {
                        csn: revisions.value(i as usize),
                        mutation_ordinal: mutations.value(i as usize),
                    })
                    .collect();
                let indices = UInt64Array::from(indices);
                let mut columns = Vec::new();
                let mut base = root.columns().iter();
                for field in schema.fields() {
                    let declared = &r.schema.fields()[columns.len()];
                    let over = dense
                        .as_ref()
                        .and_then(|b| b.column_by_name(&format!("f_{}", declared.id)));
                    let column = match over {
                        Some(a) => a,
                        None => base
                            .next()
                            .ok_or_else(|| corrupt("missing compaction field"))?,
                    };
                    let taken =
                        arrow_select::take::take(column, &indices, None).map_err(corrupt)?;
                    let mut decoded = shredding::decode(taken, field).map_err(corrupt)?;
                    if matches!(
                        declared.logical_type,
                        crate::common::schema::LogicalType::Dynamic
                    ) && let Some(sparse) = &mut self.sparse
                    {
                        decoded = sparse.apply(decoded, &ordinals, end).await?;
                    }
                    columns.push(self.patches.apply(declared.id, decoded, &ordinals)?);
                }
                self.live += ordinals.len() as u64;
                return Ok(CompactionItem::Batch(CompactionBatch {
                    rows: RecordBatch::try_new(schema, columns).map_err(corrupt)?,
                    ordinals,
                    stamps,
                    lease: r.lease.clone(),
                }));
            }
            if let Some(sparse) = &mut self.sparse {
                sparse.finish().await?;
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
