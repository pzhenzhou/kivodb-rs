//! One base task: the visible rows of one data file through Vortex.
//!
//! The task computes the visible-row selection before the projected scan.
//! A nonempty increment requires a PK pre-read through the same `FileReader`
//! and read cache. The task reuses the vortex-datafusion v2 adapter for the scan
//! and the Arrow conversion. `VisibleFileSource` is the only place that sets
//! the row selection, so projection, filter and limit cannot drop it.
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::datasource::source::{DataSource as DataFusionSource, OpenArgs};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use tokio::sync::{OnceCell, oneshot};
use vortex::VortexSessionDefault;
use vortex::aggregate_fn::session::AggregateFnSession;
use vortex::array::memory::MemorySession;
use vortex::array::optimizer::kernels::KernelSession;
use vortex::array::session::ArraySession;
use vortex::array::stats::StatsSet;
use vortex::arrow::{ArrowSession, ArrowSessionExt};
use vortex::buffer::Buffer;
use vortex::dtype::session::DTypeSession;
use vortex::dtype::{DType, FieldPath, Nullability};
use vortex::error::VortexResult;
use vortex::expr::stats::session::StatsSession;
use vortex::expr::transform::replace;
use vortex::expr::{Expression, col, get_item, pack, root};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::session::RuntimeSessionExt;
use vortex::scalar_fn::session::ScalarFnSession;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::scan::{DataSource, DataSourceRef, DataSourceScanRef, ScanRequest};
use vortex::session::VortexSession;
use vortex_datafusion::v2::VortexDataSource;

mod patches;
use patches::columns;
pub(super) mod conform;
#[cfg(test)]
mod conform_tests;
#[cfg(test)]
pub(crate) use covered::{reset_test_calls as reset_covered_calls, test_calls as covered_calls};
mod covered;
mod decoded;
pub(in crate::query) mod filter;
pub(in crate::query) mod predicate;
#[cfg(test)]
mod predicate_tests;
mod pushdown;
#[path = "decoded/sizing.rs"]
mod sizing;
pub(super) use pushdown::Pushdown;

use super::access::{FileProjection, ProjectionSlot};
use super::cache::{CachedFooter, FileDeletions, FileSegments, InitialSegments, ReadCache};
use super::dynamic::extract::{self as dynamic_extract, ColumnExtraction, VirtualDynamicColumn};
use super::error::{from_datafusion, from_vortex, to_datafusion};
mod executor;
pub(super) use self::executor::QueryExecutor;
use super::objects::{FileReader, QueryReads};
use super::sample::ScanInput;
use super::snapshot::{BlockVisibility, DeltaCoverage, FileVisibility, Visible, VisibleSelection};
use crate::common::schema::LogicalType;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage::relation::arrow_type;
use crate::storage::segment_checksum;

/// One file task can advance two 8192-row splits. Exact PK reads must
/// preserve file order. Fetch-limited scans also expose just one output.
const TASK_SPLITS: usize = 2;

fn open_adapter(
    source: &dyn DataFusionSource,
    context: Arc<TaskContext>,
    ordered: bool,
) -> Result<SendableRecordBatchStream, EngineError> {
    let partitions = if ordered { 1 } else { TASK_SPLITS };
    let adapter = source
        .repartitioned(partitions, 0, None)
        .map_err(from_datafusion)?
        .ok_or_else(|| EngineError::ComponentFailed {
            component: "query file scan",
            reason: "the Vortex adapter rejected its split bound".into(),
        })?;
    let count = adapter.output_partitioning().partition_count();
    if count == 1 {
        return adapter.open(0, context).map_err(from_datafusion);
    }
    // Vortex distributes one lazy scan across the sibling outputs.
    let state = adapter.create_sibling_state(context.session_config().options());
    let mut batches = stream::SelectAll::new();
    for index in 0..count {
        let args = OpenArgs::new(index, context.clone()).with_shared_state(state.clone());
        batches.push(adapter.open_with_args(args).map_err(from_datafusion)?);
    }
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        adapter.eq_properties().schema().clone(),
        batches,
    )))
}

/// The metadata reader needs array kernels and codecs only. It cannot spawn
/// work, open files or retain a query's executor across requests.
pub(super) struct SchemaInference {
    arrow: ArrowSession,
    metadata: VortexSession,
}

impl Default for SchemaInference {
    fn default() -> Self {
        let defaults = VortexSession::default();
        let metadata = VortexSession::empty()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<DTypeSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>();
        vortex::expr::initialize(&metadata);
        vortex::functions::initialize(&metadata);
        vortex::file::register_default_encodings(&metadata);
        Self {
            arrow: defaults.arrow().clone(),
            metadata,
        }
    }
}

/// What every base task of one query shares.
#[derive(Clone)]
pub(super) struct BaseScan {
    pub reads: QueryReads,
    pub cache: Arc<ReadCache>,
    pub executor: Arc<QueryExecutor>,
    pub schemas: Arc<SchemaInference>,
}

/// Adapter inputs for one base range, including the current remaining fetch.
pub(super) struct ScanOptions<'a> {
    pub projection: &'a FileProjection,
    pub stored: &'a SchemaRef,
    pub output: &'a SchemaRef,
    pub pushdown: &'a Pushdown,
    pub fetch: Option<usize>,
}

/// Only the decoded cursor bounds full documents one block at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RangeWidth {
    Ordinary(u64),
    DecodedOnly(u64),
}

pub(super) struct OpenedRange {
    pub stream: SendableRecordBatchStream,
    pub end: u64,
}

/// Shared immutable inputs of all row-range tasks of one file.
#[derive(Clone)]
pub(super) struct FileScan {
    pub(super) visibility: FileVisibility,
    visible: Arc<OnceCell<Arc<VisibleSelection>>>,
    blocks: Arc<OnceCell<Arc<BlockVisibility>>>,
    footers: Arc<FileFooters>,
}

#[derive(Default)]
struct ObjectInput {
    cached: OnceCell<Arc<CachedFooter>>,
    opened: OnceLock<()>,
}

#[derive(Default)]
struct PatchInput {
    footer: ObjectInput,
    input: OnceCell<VortexFile>,
}

#[derive(Default)]
struct FileFooters {
    zones: OnceLock<Option<decoded::zones::Zones>>,
    executed: OnceLock<()>,
    packs: std::sync::OnceLock<Box<[PatchInput]>>,
    base: ObjectInput,
    fixed: ObjectInput,
    fixed_input: OnceCell<VortexFile>,
    base_input: Arc<OnceCell<VortexFile>>,
    _descriptor: Option<MemoryReservation>,
    dynamic: ObjectInput,
    sparse: OnceCell<Arc<columns::SparseInput>>,
}

struct PreparedRows {
    ordered: bool,
    opened: VortexFile,
    selection: Selection,
    rows: Range<u64>,
    charge: Arc<MemoryReservation>,
}

impl FileScan {
    pub(super) fn admitted(
        visibility: FileVisibility,
        reads: &QueryReads,
    ) -> Result<Self, EngineError> {
        let charge = MemoryConsumer::new("active scan file").register(reads.registration.memory());
        let state = visibility.file();
        let data = state.data();
        let (lower, upper) = data.cluster_bounds();
        let objects = state
            .patches()
            .objects()
            .chain([data.data(), data.metadata()])
            .map(|o| size_of::<crate::format::ObjectRef>() + o.key().len() + o.version().len() + 32)
            .sum::<usize>();
        let bytes = objects
            + state.patches().directory_bytes()
            + state.patches().packs().count() * size_of::<PatchInput>()
            + size_of::<FileFooters>()
            + size_of::<Self>()
            + size_of::<FileVisibility>()
            + data.file_id().len() * 4
            + lower.len() * 3
            + upper.len()
            + visibility.dynamic.as_ref().map_or(0, |d| d.len());
        charge.try_grow(bytes).map_err(from_datafusion)?;
        let mut file = Self::new(visibility);
        Arc::get_mut(&mut file.footers)
            .expect("new scan file")
            ._descriptor = Some(charge);
        Ok(file)
    }

    /// The estimate only sizes future work. Decoder and cache reservations
    /// still admit actual inputs, masks and output independently.
    pub(super) fn range_width(
        &self,
        projection: &FileProjection,
        filter: &filter::ScanFilter,
        target: usize,
    ) -> RangeWidth {
        use crate::format::{PATCH_ROWS, SELECTION_PAGE_ROWS};
        let rows = PATCH_ROWS as usize;
        let fields = self.visibility.schema.fields();
        let slots = projection
            .with_inputs(&filter.inputs(), fields.len())
            .slots_or_all(fields.len());
        let mut bytes = filter.mask_bytes(rows) + rows / 2 + 512;
        let mut decoded_only = false;
        for slot in slots {
            let index = match &slot {
                ProjectionSlot::Virtual(v) => v.source_index,
                ProjectionSlot::Real(i) => *i,
            };
            let field = &fields[index];
            let patched = self.visibility.field_patched(field.id);
            if self.visibility.file().data().row_count() > 2 * PATCH_ROWS
                && field.logical_type == LogicalType::Dynamic
            {
                if patched {
                    return RangeWidth::Ordinary(PATCH_ROWS);
                }
                match &slot {
                    ProjectionSlot::Real(_) => decoded_only = true,
                    ProjectionSlot::Virtual(v) if v.json_root() => decoded_only = true,
                    ProjectionSlot::Virtual(v)
                        if v.typed_leaf(self.visibility.dynamic.as_deref()) => {}
                    _ => return RangeWidth::Ordinary(PATCH_ROWS),
                }
            }
            let ty = match slot {
                ProjectionSlot::Virtual(v) => v.target_type,
                ProjectionSlot::Real(_) => arrow_type(&field.logical_type),
            };
            let Some(space) = sizing::conversion_space(&ty, rows) else {
                return RangeWidth::Ordinary(PATCH_ROWS);
            };
            bytes = bytes
                .saturating_add(space)
                .saturating_add(sizing::metadata_space(&ty, rows));
            if patched {
                bytes = bytes.saturating_add(rows * size_of::<u64>())
            }
        }
        let width =
            (target / bytes.max(1)).clamp(1, SELECTION_PAGE_ROWS / rows) as u64 * PATCH_ROWS;
        if decoded_only && width > PATCH_ROWS {
            RangeWidth::DecodedOnly(width)
        } else {
            RangeWidth::Ordinary(width)
        }
    }

    /// A projection has a single physical schema. Split a mixed scan lazily
    /// so that a root dependency in one block cannot widen an adjacent leaf.
    pub(super) fn mixed_windows(
        &self,
        projection: &FileProjection,
        filter: Option<&filter::ScanFilter>,
        rows: &Range<u64>,
    ) -> bool {
        use crate::format::PATCH_ROWS;
        if rows.is_empty() || rows.start / PATCH_ROWS == (rows.end - 1) / PATCH_ROWS {
            return false;
        }
        let mut slots = projection.slots_or_all(0);
        if let Some(filter) = filter {
            slots.extend(filter.inputs());
        }
        slots.iter().any(|slot| {
            slot.member_path().is_some()
                && patches::needs_document(&self.visibility, slot, rows)
                && (rows.start / PATCH_ROWS..rows.end.div_ceil(PATCH_ROWS)).any(|block| {
                    let start = block * PATCH_ROWS;
                    !patches::needs_document(
                        &self.visibility,
                        slot,
                        &(start..start.saturating_add(PATCH_ROWS)),
                    )
                })
        })
    }

    pub(super) fn start(&self, reads: &QueryReads) {
        reads
            .registration
            .record_base_task(self.footers.executed.set(()).is_ok());
    }

    pub(super) fn new(visibility: FileVisibility) -> Self {
        Self {
            visibility,
            visible: Arc::new(OnceCell::new()),
            blocks: Arc::default(),
            footers: Arc::default(),
        }
    }
}

impl BaseScan {
    /// Each range owns its segment reservation until its stream ends.
    pub(super) async fn range(
        &self,
        file: &FileScan,
        rows: Range<u64>,
        decoded_end: Option<u64>,
        options: ScanOptions<'_>,
        filter: &Arc<filter::ScanFilter>,
        context: Arc<TaskContext>,
    ) -> Result<OpenedRange, EngineError> {
        let options = ScanOptions {
            fetch: options.fetch.filter(|_| !filter.has_residual),
            ..options
        };
        let output = options.output;
        if options.fetch == Some(0) {
            return Ok(OpenedRange {
                stream: empty(output),
                end: rows.end,
            });
        }
        let candidate = rows.start..decoded_end.unwrap_or(rows.end);
        if let Some(cache) = self.cache.decoded_for(output)
            && let Some(stream) = self
                .decoded(cache, file, &candidate, &options, filter, None)
                .await?
        {
            return Ok(OpenedRange {
                stream,
                end: candidate.end,
            });
        }
        #[cfg(test)]
        crate::query::dynamic::probe::fallback_range(
            file.visibility.schema.identity(),
            rows.clone(),
            decoded_end,
        );
        let pool = self.reads.registration.memory();
        let charge = Arc::new(MemoryConsumer::new("scan segments").register(pool));
        let split = rows.start != 0 || rows.end != file.visibility.file().data().row_count();
        let selection = if split {
            self.block_visibility(file)
                .await?
                .range_selection(&rows, &charge)?
        } else {
            match self.visible(file).await?.as_ref().as_ref() {
                Visible::Nothing => Visible::Nothing,
                Visible::Rows(s) => Visible::Rows(s.clone()),
            }
        };
        let Visible::Rows(selection) = selection else {
            return Ok(OpenedRange {
                stream: empty(output),
                end: rows.end,
            });
        };
        let opened = if split {
            self.block_input(file, &file.footers.base_input, false)
                .await?
                .clone()
        } else {
            self.open(file, charge.clone()).await?
        };
        let end = rows.end;
        let stream = self
            .project(
                file,
                PreparedRows {
                    ordered: false,
                    opened,
                    selection,
                    rows,
                    charge,
                },
                options,
                context,
            )
            .await?;
        Ok(OpenedRange { stream, end })
    }

    async fn block_visibility(&self, file: &FileScan) -> Result<Arc<BlockVisibility>, EngineError> {
        file.blocks
            .get_or_try_init(|| async {
                let pool = self.reads.registration.memory();
                let charge = MemoryConsumer::new("captured visibility").register(pool);
                let covered = match &file.visibility.delta {
                    DeltaCoverage::None => Arc::default(),
                    DeltaCoverage::Ordinals(rows) => rows.clone(),
                    DeltaCoverage::Scan(hidden) => {
                        let segments = Arc::new(MemoryConsumer::new("PK segments").register(pool));
                        let opened = self.open(file, segments).await?;
                        covered::ordinals(
                            &opened,
                            self.executor.session(),
                            &file.visibility,
                            hidden,
                            &self.reads.registration,
                            &charge,
                        )
                        .await?
                        .into()
                    }
                };
                let deletions = FileDeletions::new(self.cache.clone(), self.reads.clone());
                file.visibility
                    .block_visibility(&deletions, covered, charge, self.reads.deadline())
                    .await
                    .map(Arc::new)
            })
            .await
            .cloned()
    }

    async fn visible(&self, file: &FileScan) -> Result<Arc<VisibleSelection>, EngineError> {
        file.visible
            .get_or_try_init(|| async {
                file.visibility
                    .ordinary_selection(
                        &self.cache,
                        &self.reads.registration,
                        self.block_visibility(file),
                    )
                    .await
                    .map(Arc::new)
            })
            .await
            .cloned()
    }

    /// Validate exact hits, then read only their ordinals and projected columns.
    pub(super) async fn rows(
        &self,
        file: &FileScan,
        ordinals: &[u64],
        options: ScanOptions<'_>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let Some(&first) = ordinals.first() else {
            return Ok(empty(options.output));
        };
        let end = ordinals
            .last()
            .and_then(|row| row.checked_add(1))
            .ok_or_else(|| failure::corrupt("exact PK ordinal overflow"))?;
        if end > file.visibility.file().data().row_count() {
            return Err(failure::corrupt("exact PK ordinal outside file"));
        }
        let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
        let charge = Arc::new(MemoryConsumer::new("PK file rows").register(&pool));
        charge
            .try_grow(std::mem::size_of_val(ordinals))
            .map_err(from_datafusion)?;
        let sorted = StrictSortedBuffer::try_new(Buffer::from(ordinals.to_vec()))
            .map_err(failure::corrupt)?;
        if let Some(cache) = self.cache.decoded_for(options.output) {
            let filter = Arc::new(filter::ScanFilter::default());
            if let Some(stream) = self
                .decoded(
                    cache,
                    file,
                    &(first..end),
                    &options,
                    &filter,
                    Some((sorted.clone(), charge.clone())),
                )
                .await?
            {
                return Ok(stream);
            }
        }
        // Each accepted preparation owns the registration and pinned file until
        // it completes, even if try_join returns the other preparation's error.
        let visible = {
            let base = self.clone();
            let file = file.clone();
            self.prepare(async move { base.visible(&file).await })
        };
        let opened = {
            let base = self.clone();
            let file = file.clone();
            let charge = charge.clone();
            self.prepare(async move { base.open(&file, charge).await })
        };
        let task_error = |error: oneshot::error::RecvError| EngineError::ComponentFailed {
            component: "PK file preparation",
            reason: error.to_string(),
        };
        let (visible, opened) =
            futures_util::try_join!(async { visible.await.map_err(task_error)? }, async {
                opened.await.map_err(task_error)?
            },)?;
        if ordinals.iter().any(|&row| match visible.as_ref().as_ref() {
            Visible::Nothing => true,
            Visible::Rows(selection) => selection.row_count_in_range(&(row..row + 1)) != 1,
        }) {
            return Err(failure::corrupt("exact PK references an invisible row"));
        }
        let pushdown = Pushdown::default();
        let options = ScanOptions {
            pushdown: &pushdown,
            fetch: None,
            ..options
        };
        self.project(
            file,
            PreparedRows {
                ordered: true,
                opened,
                selection: Selection::IncludeByIndex(sorted),
                rows: first..end,
                charge,
            },
            options,
            context,
        )
        .await
    }

    /// Detached preparation retains the query executor until its accepted I/O
    /// completes. Dropping the result receiver does not revoke that ownership.
    fn prepare<T: Send + 'static>(
        &self,
        future: impl Future<Output = Result<T, EngineError>> + Send + 'static,
    ) -> oneshot::Receiver<Result<T, EngineError>> {
        let (send, receive) = oneshot::channel();
        self.executor
            .session()
            .handle()
            .spawn(async move {
                let _ = send.send(future.await);
            })
            .detach();
        receive
    }

    async fn project(
        &self,
        file: &FileScan,
        prepared: PreparedRows,
        options: ScanOptions<'_>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let original = options
            .projection
            .slots_or_all(options.stored.fields().len());
        let inputs = options.pushdown.inputs();
        let projection = options
            .projection
            .with_inputs(&inputs, options.stored.fields().len());
        let slots = projection.slots_or_all(options.stored.fields().len());
        let mut fields = options.output.fields().to_vec();
        for slot in &slots[original.len()..] {
            fields.push(match slot {
                ProjectionSlot::Real(index) => options.pushdown.field(*index).clone(),
                ProjectionSlot::Virtual(spec) => Arc::new(spec.field()),
            });
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            options.output.metadata().clone(),
        ));
        let output = options.output.clone();
        let stream = self
            .project_inner(
                file,
                prepared,
                ScanOptions {
                    projection: &projection,
                    output: &schema,
                    ..options
                },
                context,
            )
            .await?;
        if original.len() == slots.len() {
            return Ok(stream);
        }
        let columns = (0..original.len()).collect::<Vec<_>>();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output,
            stream.map(move |batch| batch?.project(&columns).map_err(Into::into)),
        )))
    }

    /// Share the footer, checksums and charged segment source with PK pre-reads.
    pub(super) async fn open(
        &self,
        file: &FileScan,
        charge: Arc<MemoryReservation>,
    ) -> Result<VortexFile, EngineError> {
        self.open_object(
            ScanInput::Base,
            file.visibility.file().data().data(),
            &file.footers.base,
            charge,
        )
        .await
    }

    // Predicate, output and exact fallback can all request the same dense object.
    // Its segment charge must outlive each individual projection.
    async fn open_fixed<'a>(&self, file: &'a FileScan) -> Result<&'a VortexFile, EngineError> {
        file.footers
            .fixed_input
            .get_or_try_init(|| async {
                let state = file.visibility.file();
                let pool = self.reads.registration.memory();
                let charge = MemoryConsumer::new("Fixed input segments").register(pool);
                let opened = self
                    .open_object(
                        ScanInput::Patch,
                        state
                            .patches()
                            .legacy(crate::format::LegacyPatch::Fixed)
                            .expect("dense projection"),
                        &file.footers.fixed,
                        Arc::new(charge),
                    )
                    .await?;
                if opened.row_count() != state.data().row_count() {
                    return Err(failure::corrupt("dense row count"));
                }
                Ok(opened)
            })
            .await
    }

    async fn open_object(
        &self,
        kind: ScanInput,
        object: &Arc<crate::format::ObjectRef>,
        input: &ObjectInput,
        charge: Arc<MemoryReservation>,
    ) -> Result<VortexFile, EngineError> {
        let dynamic = matches!(kind, ScanInput::DynamicPatch);
        let mut suffix = None;
        self.reads.registration.record_scan_open(kind);
        let footer = input
            .cached
            .get_or_try_init(|| async {
                let cached = self
                    .cache
                    .open_footer(object, &self.reads.registration, || async {
                        let initial = Arc::new(InitialSegments::new(charge.new_empty(), dynamic));
                        let opened = self
                            .executor
                            .session()
                            .open_options()
                            .with_file_size(object.length())
                            .with_segment_cache(initial.clone())
                            .open_read(FileReader::new(object.clone(), self.reads.clone()))
                            .await
                            .map_err(from_vortex)?;
                        let checksums = segment_checksum::checksums(&opened).map_err(|error| {
                            failure::corrupt(format!("data object {}: {error}", object.key()))
                        })?;
                        if dynamic {
                            // Keep the opening read local to this handle. Only demanded
                            // segments go through CRC verification and cache admission.
                            suffix = Some(initial);
                        } else {
                            self.cache
                                .admit_initial(
                                    &initial,
                                    object,
                                    opened.footer(),
                                    &checksums,
                                    &self.reads,
                                )
                                .map_err(from_vortex)?;
                        }
                        Ok(CachedFooter {
                            bytes: 0,
                            pins: None,
                            _pin: None,
                            footer: opened.footer().clone(),
                            checksums,
                        })
                    })
                    .await?;
                self.reads.registration.record_footer_init();
                Ok::<_, EngineError>(Arc::new(cached))
            })
            .await?;
        let direct = FileReader::segment(object.clone(), self.reads.clone(), dynamic);
        let opened = self
            .executor
            .session()
            .open_options()
            .with_file_size(object.length())
            .with_footer(footer.footer.clone())
            .open_read(direct.clone())
            .await
            .map_err(from_vortex)?;
        if input.opened.set(()).is_ok() {
            self.reads.registration.record_scan_file(object)?;
        }
        let segments = FileSegments::for_footer(
            self.cache.file(object.clone()),
            opened.segment_source(),
            direct,
            self.reads.clone(),
            footer.clone(),
            charge.clone(),
            suffix,
        );
        Ok(opened.with_segment_source(Arc::new(segments)))
    }
}

fn empty(schema: &SchemaRef) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        schema.clone(),
        stream::empty(),
    ))
}

/// One file's Vortex source with its visible-row selection.
struct VisibleFileSource {
    ordered: bool,
    #[cfg(test)]
    history: Option<crate::common::identity::TableHistory>,
    path_filter: Option<Expression>,
    projection: Option<Expression>,
    dtype: Option<DType>,
    inner: DataSourceRef,
    selection: Selection,
    row_range: Range<u64>,
}

type Boxed<'a, T> = Pin<Box<dyn Future<Output = VortexResult<T>> + Send + 'a>>;

impl DataSource for VisibleFileSource {
    fn dtype(&self) -> &DType {
        self.dtype.as_ref().unwrap_or_else(|| self.inner.dtype())
    }

    // `row_count` and `byte_size` keep the default `Absent`: the physical
    // file size does not describe the visible rows.

    // Expanded form of the `#[async_trait]` signature declared by Vortex.
    fn scan<'life0, 'async_trait>(
        &'life0 self,
        mut request: ScanRequest,
    ) -> Boxed<'async_trait, DataSourceScanRef>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        if let Some(projected) = &self.projection {
            request.projection = replace(request.projection, &root(), projected.clone());
            request.filter = request
                .filter
                .map(|f| replace(f, &root(), projected.clone()));
        }
        if let Some(f) = &self.path_filter {
            request.filter = Some(match request.filter {
                Some(other) => vortex::expr::and(other, f.clone()),
                None => f.clone(),
            });
        }
        #[cfg(test)]
        if let Some(history) = &self.history {
            super::dynamic::probe::physical_projection(history, &request.projection);
        }
        // Exact fetch consumes slots in file order. LayoutReaderDataSource has
        // one outer partition and can execute its internal splits concurrently.
        self.inner.scan(ScanRequest {
            ordered: self.ordered || request.ordered,
            selection: self.selection.clone(),
            row_range: Some(self.row_range.clone()),
            ..request
        })
    }

    // The scan operator reports no statistics, so the adapter needs
    // none, and reading them would cost I/O.
    fn field_statistics<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _field_path: &'life1 FieldPath,
    ) -> Boxed<'async_trait, StatsSet>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(StatsSet::default()) })
    }
}

enum OutputBuild {
    Dense(u64, Option<VirtualDynamicColumn>),
    Sparse(usize, Option<VirtualDynamicColumn>, Arc<Field>),
    Direct(usize),
    Widen {
        pos: usize,
        target: arrow_schema::DataType,
    },
    Partial {
        meta_pos: usize,
        leaf_pos: usize,
        spec: VirtualDynamicColumn,
    },
    Unshredded {
        raw_pos: usize,
        source_field: Arc<Field>,
        spec: VirtualDynamicColumn,
    },
}

struct VirtualVortexPlan {
    ordinal: Option<usize>,
    pack_expr: Expression,
    vortex_projection: Vec<usize>,
    appended_arrow_overrides: Vec<(usize, Arc<Field>)>,
    output_builds: Vec<OutputBuild>,
}

fn select_vortex_column(vortex_projection: &mut Vec<usize>, index: usize) -> usize {
    if let Some(pos) = vortex_projection.iter().position(|&item| item == index) {
        return pos;
    }
    let pos = vortex_projection.len();
    vortex_projection.push(index);
    pos
}

fn build_virtual_vortex_plan(
    slots: &[ProjectionSlot],
    stored: &SchemaRef,
    inferred: &Schema,
    visibility: &FileVisibility,
) -> Result<VirtualVortexPlan, EngineError> {
    let mut pack_fields: Vec<(String, Expression)> = inferred
        .fields()
        .iter()
        .map(|field| (field.name().clone(), col(field.name().as_str())))
        .collect();
    let mut vortex_projection = Vec::new();
    let mut appended_arrow_overrides = Vec::new();
    let mut output_builds = Vec::with_capacity(slots.len());
    let mut metadata_positions: Vec<(usize, usize)> = Vec::new();

    for (slot_index, slot) in slots.iter().enumerate() {
        let (src, path) = match slot {
            ProjectionSlot::Real(i) => (*i, None),
            ProjectionSlot::Virtual(v) => (v.source_index, Some(v)),
        };
        let f = &visibility.schema.fields()[src];
        let refs = visibility.file().patches();
        if refs.fields().contains(&f.id) {
            output_builds.push(OutputBuild::Dense(f.id, path.cloned()));
            continue;
        }
        if refs.legacy(crate::format::LegacyPatch::Dynamic).is_some()
            && matches!(f.logical_type, crate::common::schema::LogicalType::Dynamic)
        {
            let pos = select_vortex_column(&mut vortex_projection, src);
            output_builds.push(OutputBuild::Sparse(
                pos,
                path.cloned(),
                stored.fields()[src].clone(),
            ));
            continue;
        }
        match slot {
            ProjectionSlot::Real(real_index) => {
                let pos = select_vortex_column(&mut vortex_projection, *real_index);
                output_builds.push(OutputBuild::Direct(pos));
            }
            ProjectionSlot::Virtual(spec) => {
                let dyn_stored = stored
                    .fields()
                    .get(spec.source_index)
                    .ok_or_else(|| failure::corrupt("virtual Dynamic source outside file"))?;
                let dyn_inferred = inferred
                    .field_with_name(dyn_stored.name())
                    .map_err(failure::corrupt)?;
                match dynamic_extract::classify_for_file(spec, dyn_inferred, visibility) {
                    ColumnExtraction::CompleteShredded { physical } => {
                        let v_idx = pack_fields.len();
                        pack_fields
                            .push((spec.name.clone(), spec.typed_projection(dyn_stored.name())));
                        appended_arrow_overrides.push((
                            v_idx,
                            Arc::new(Field::new(&spec.name, physical.clone(), true)),
                        ));
                        let pos = select_vortex_column(&mut vortex_projection, v_idx);
                        if physical == spec.target_type {
                            output_builds.push(OutputBuild::Direct(pos));
                        } else {
                            output_builds.push(OutputBuild::Widen {
                                pos,
                                target: spec.target_type.clone(),
                            });
                        }
                    }
                    ColumnExtraction::PartialShredded => {
                        let meta_pos = if let Some(&(_, pos)) = metadata_positions
                            .iter()
                            .find(|&&(src, _)| src == spec.source_index)
                        {
                            pos
                        } else {
                            let meta_idx = pack_fields.len();
                            pack_fields.push((
                                format!("__kivo_dyn_meta_{}", spec.source_index),
                                get_item("metadata", col(dyn_stored.name().as_str())),
                            ));
                            let pos = select_vortex_column(&mut vortex_projection, meta_idx);
                            metadata_positions.push((spec.source_index, pos));
                            pos
                        };
                        let leaf_idx = pack_fields.len();
                        pack_fields.push((
                            format!("__kivo_dyn_leaf_{slot_index}"),
                            dynamic_extract::vortex_leaf_expr(dyn_stored.name(), &spec.field_names),
                        ));
                        let leaf_pos = select_vortex_column(&mut vortex_projection, leaf_idx);
                        output_builds.push(OutputBuild::Partial {
                            meta_pos,
                            leaf_pos,
                            spec: spec.clone(),
                        });
                    }
                    ColumnExtraction::Unshredded => {
                        let index = if let Some(expr) =
                            super::dynamic::projection::Paths::residual(dyn_inferred, [spec])
                        {
                            pack_fields.push((spec.name.clone(), expr));
                            pack_fields.len() - 1
                        } else {
                            spec.source_index
                        };
                        let raw_pos = select_vortex_column(&mut vortex_projection, index);
                        output_builds.push(OutputBuild::Unshredded {
                            raw_pos,
                            source_field: dyn_stored.clone(),
                            spec: spec.clone(),
                        });
                    }
                }
            }
        }
    }

    let ordinal = slots.iter().any(|s| visibility.patched(s)).then(|| {
        let index = pack_fields.len();
        pack_fields.push((
            "__kivo_ordinal".into(),
            vortex::layout::layouts::row_idx::row_idx(),
        ));
        select_vortex_column(&mut vortex_projection, index)
    });
    let pack_expr = pack(
        pack_fields
            .iter()
            .map(|(name, expr)| (name.as_str(), expr.clone())),
        Nullability::NonNullable,
    );
    Ok(VirtualVortexPlan {
        ordinal,
        pack_expr,
        vortex_projection,
        appended_arrow_overrides,
        output_builds,
    })
}

fn build_virtual_arrow_schema(
    stored: &SchemaRef,
    projected_inferred: &Schema,
    overrides: &[(usize, Arc<Field>)],
) -> SchemaRef {
    let base_schema = crate::storage::shredding::file_schema(stored, projected_inferred);
    let mut fields: Vec<Arc<Field>> = base_schema.fields().to_vec();
    for index in fields.len()..projected_inferred.fields().len() {
        let field = overrides
            .iter()
            .find_map(|(target_idx, override_field)| {
                (*target_idx == index).then(|| override_field.clone())
            })
            .unwrap_or_else(|| projected_inferred.fields()[index].clone());
        fields.push(field);
    }
    Arc::new(Schema::new_with_metadata(fields, stored.metadata().clone()))
}

fn materialize_virtual_batch(
    batch: &RecordBatch,
    output_builds: &[OutputBuild],
    persisted: &columns::Persisted,
    ordinals: Option<&ArrayRef>,
    schema: &SchemaRef,
    #[cfg(test)] history: &crate::common::identity::TableHistory,
) -> Result<RecordBatch, EngineError> {
    let mut decoded_roots: Vec<(usize, ArrayRef)> = Vec::new();
    let mut columns = Vec::with_capacity(output_builds.len());
    for build in output_builds {
        match build {
            OutputBuild::Dense(id, path) => {
                columns.push(persisted.dense(
                    *id,
                    path.as_ref(),
                    ordinals,
                    schema.field(columns.len()),
                )?);
            }
            OutputBuild::Sparse(pos, path, field) => {
                columns.push(persisted.sparse(
                    batch.column(*pos),
                    field,
                    path.as_ref(),
                    ordinals,
                    schema.field(columns.len()),
                )?);
            }
            OutputBuild::Direct(pos) => {
                let column = batch
                    .columns()
                    .get(*pos)
                    .ok_or_else(|| failure::corrupt("virtual Vortex column out of bounds"))?;
                #[cfg(test)]
                if let Some(field) = schema.fields().get(columns.len())
                    && crate::storage::shredding::is_shredded(field, column.data_type())
                {
                    super::dynamic::probe::record_unshred(history);
                }
                columns.push(column.clone());
            }
            OutputBuild::Widen { pos, target } => {
                let column = batch
                    .columns()
                    .get(*pos)
                    .ok_or_else(|| failure::corrupt("virtual Vortex column out of bounds"))?;
                columns.push(dynamic_extract::widen_typed_array(column, target)?);
            }
            OutputBuild::Partial {
                meta_pos,
                leaf_pos,
                spec,
            } => {
                let metadata = batch
                    .columns()
                    .get(*meta_pos)
                    .ok_or_else(|| failure::corrupt("virtual metadata column out of bounds"))?;
                let leaf = batch
                    .columns()
                    .get(*leaf_pos)
                    .ok_or_else(|| failure::corrupt("virtual leaf column out of bounds"))?;
                let (extracted, used_unshred) =
                    dynamic_extract::extract_from_partial_shredded(metadata, leaf, spec)?;
                #[cfg(test)]
                if used_unshred {
                    super::dynamic::probe::record_unshred(history);
                }
                let _ = used_unshred;
                columns.push(extracted);
            }
            OutputBuild::Unshredded {
                raw_pos,
                source_field,
                spec,
            } => {
                let decoded = if let Some((_, cached)) =
                    decoded_roots.iter().find(|(pos, _)| pos == raw_pos)
                {
                    cached.clone()
                } else {
                    let raw = batch
                        .columns()
                        .get(*raw_pos)
                        .ok_or_else(|| failure::corrupt("virtual raw column out of bounds"))?;
                    let unshredded =
                        if crate::storage::shredding::is_shredded(source_field, raw.data_type()) {
                            crate::storage::shredding::variant_view(raw)
                                .map_err(failure::corrupt)?
                        } else {
                            raw.clone()
                        };
                    decoded_roots.push((*raw_pos, unshredded.clone()));
                    unshredded
                };
                columns.push(dynamic_extract::extract_from_unshredded(&decoded, spec)?);
            }
        }
    }
    conform::conform(columns, schema)
}
