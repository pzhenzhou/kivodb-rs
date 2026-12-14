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
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use tokio::sync::{OnceCell, oneshot};
use vortex::VortexSessionDefault;
use vortex::array::expr::transform::replace;
use vortex::array::expr::{Expression, col, get_item, pack, root};
use vortex::array::stats::StatsSet;
use vortex::arrow::{ArrowSession, ArrowSessionExt};
use vortex::buffer::Buffer;
use vortex::dtype::{DType, FieldPath, Nullability};
use vortex::error::VortexResult;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::session::RuntimeSessionExt;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::scan::{DataSource, DataSourceRef, DataSourceScanRef, ScanRequest};
use vortex::session::VortexSession;
use vortex_datafusion::v2::VortexDataSource;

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
pub(super) use pushdown::Pushdown;

use super::access::{FileProjection, ProjectionSlot};
use super::cache::{CachedFooter, FileDeletions, FileSegments, ReadCache};
use super::dynamic::extract::{self as dynamic_extract, ColumnExtraction, VirtualDynamicColumn};
use super::error::{from_datafusion, from_vortex, to_datafusion};
mod executor;
pub(super) use self::executor::QueryExecutor;
use super::objects::{FileReader, QueryReads};
use super::snapshot::{BlockVisibility, DeltaCoverage, FileVisibility, Visible, VisibleSelection};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage::segment_checksum;

/// Vortex splits that one base task advances at a time. Vortex cuts splits
/// at multiples of 8192 rows, and a default file has at most 16384 rows.
const TASK_SPLITS: usize = 2;

/// Schema inference retains only the default Arrow plugins. The temporary
/// Vortex session, including its runtime, never escapes initialization.
pub(super) struct SchemaInference {
    arrow: ArrowSession,
}

impl Default for SchemaInference {
    fn default() -> Self {
        let defaults = VortexSession::default();
        Self {
            arrow: defaults.arrow().clone(),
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

/// Shared immutable inputs of all row-range tasks of one file.
#[derive(Clone)]
pub(super) struct FileScan {
    pub(super) visibility: FileVisibility,
    visible: Arc<OnceCell<Arc<VisibleSelection>>>,
    blocks: Arc<OnceCell<Arc<BlockVisibility>>>,
    footer: Arc<OnceCell<Arc<CachedFooter>>>,
}

struct PreparedRows {
    opened: VortexFile,
    selection: Selection,
    rows: Range<u64>,
    charge: Arc<MemoryReservation>,
}

impl FileScan {
    pub(super) fn new(visibility: FileVisibility) -> Self {
        Self {
            visibility,
            visible: Arc::new(OnceCell::new()),
            blocks: Arc::default(),
            footer: Arc::new(OnceCell::new()),
        }
    }
}

impl BaseScan {
    /// Each range owns its segment reservation until its stream ends.
    pub(super) async fn range(
        &self,
        file: &FileScan,
        rows: Range<u64>,
        options: ScanOptions<'_>,
        filter: &Arc<filter::ScanFilter>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let output = options.output;
        if options.fetch == Some(0) {
            return Ok(empty(output));
        }
        if let Some(cache) = self.cache.decoded_for(output)
            && let Some(stream) = self
                .decoded(cache, file, &rows, &options, filter, None)
                .await?
        {
            return Ok(stream);
        }
        let visible = self.visible(file).await?;
        let selection = match visible.as_ref().as_ref() {
            Visible::Nothing => return Ok(empty(output)),
            Visible::Rows(selection) if selection.row_count_in_range(&rows) == 0 => {
                return Ok(empty(output));
            }
            Visible::Rows(selection) => selection.clone(),
        };
        let pool = self.reads.registration.memory();
        let charge = Arc::new(MemoryConsumer::new("scan segments").register(pool));
        let opened = self.open(file, charge.clone()).await?;
        self.project(
            file,
            PreparedRows {
                opened,
                selection,
                rows,
                charge,
            },
            options,
            context,
        )
        .await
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
                .decoded(cache, file, &(first..end), &options, &filter, Some(&sorted))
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
        let inputs = options
            .pushdown
            .inputs()
            .into_iter()
            .map(ProjectionSlot::Real)
            .collect::<Vec<_>>();
        let projection = options
            .projection
            .with_inputs(&inputs, options.stored.fields().len());
        let slots = projection.slots_or_all(options.stored.fields().len());
        let mut fields = options.output.fields().to_vec();
        for slot in &slots[original.len()..] {
            let ProjectionSlot::Real(index) = slot else {
                unreachable!("exact inputs are real columns")
            };
            fields.push(options.pushdown.field(*index).clone());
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

    async fn project_inner(
        &self,
        file: &FileScan,
        prepared: PreparedRows,
        options: ScanOptions<'_>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let PreparedRows {
            opened,
            selection,
            rows,
            charge,
        } = prepared;
        let inferred = self
            .executor
            .session()
            .arrow()
            .to_arrow_schema(opened.dtype())
            .map_err(from_vortex)?;
        let path_filter = options.pushdown.path_filter(&file.visibility);
        if !options.projection.has_virtuals() {
            let projection =
                options
                    .projection
                    .path_projection(options.stored, &inferred, &file.visibility);
            let dtype = projection
                .as_ref()
                .map(|p| p.return_dtype(opened.dtype()))
                .transpose()
                .map_err(from_vortex)?;
            let inferred = match &dtype {
                Some(dtype) => self
                    .executor
                    .session()
                    .arrow()
                    .to_arrow_schema(dtype)
                    .map_err(from_vortex)?,
                None => inferred,
            };
            let stored = crate::storage::shredding::file_schema(options.stored, &inferred);
            let output = options.output;
            #[cfg(test)]
            super::dynamic::probe::record(
                file.visibility.schema.identity(),
                file.visibility.file().data().file_id(),
                projection.as_ref(),
                path_filter.is_some(),
            );
            let source = Arc::new(VisibleFileSource {
                #[cfg(test)]
                history: Some(file.visibility.schema.identity().clone()),
                path_filter,
                projection,
                dtype,
                inner: opened.data_source().map_err(from_vortex)?,
                selection,
                row_range: rows,
            });
            let adapter = VortexDataSource::builder(source, self.executor.session().clone())
                .with_arrow_schema(stored)
                .with_some_projection(options.projection.for_file(file.visibility.file()))
                .build()
                .await
                .map_err(from_vortex)?;
            let applied = options
                .pushdown
                .apply(Arc::new(adapter), context.session_config().options())
                .map_err(from_datafusion)?;
            let residual = applied.residual_for(output).map_err(from_datafusion)?;
            let adapter = applied.source;
            let adapter =
                match options.fetch {
                    Some(fetch) => adapter.with_fetch(Some(fetch)).ok_or_else(|| {
                        EngineError::ComponentFailed {
                            component: "query file scan",
                            reason: "the Vortex adapter rejected its fetch bound".into(),
                        }
                    })?,
                    None => adapter,
                };
            let adapter = adapter
                .repartitioned(TASK_SPLITS, 0, None)
                .map_err(from_datafusion)?
                .ok_or_else(|| EngineError::ComponentFailed {
                    component: "query file scan",
                    reason: "the Vortex adapter rejected its split bound".into(),
                })?;
            let batches = adapter.open(0, context).map_err(from_datafusion)?;
            let schema = output.clone();
            #[cfg(test)]
            let history = file.visibility.schema.identity().clone();
            let batches = batches.map(move |batch| {
                let _charge = &charge;
                // Classify file errors before the PK or scan stream reaches SQL evaluation.
                let batch = batch.map_err(|error| to_datafusion(from_datafusion(error)))?;
                if schema.fields().is_empty() {
                    return RecordBatch::try_new_with_options(
                        schema.clone(),
                        Vec::new(),
                        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                    )
                    .map_err(Into::into);
                }
                #[cfg(test)]
                for (column, field) in batch.columns().iter().zip(schema.fields()) {
                    if crate::storage::shredding::is_shredded(field, column.data_type()) {
                        super::dynamic::probe::record_unshred(&history);
                    }
                }
                let batch =
                    conform::conform(batch.columns().to_vec(), &schema).map_err(to_datafusion)?;
                match &residual {
                    Some(predicate) => batch_filter(&batch, predicate),
                    None => Ok(batch),
                }
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                output.clone(),
                batches,
            )));
        }

        // Virtual Dynamic projection: emit complete-shredded paths directly from Vortex
        // as native typed Arrow columns without calling `unshred_variant`.
        let slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        let plan = build_virtual_vortex_plan(&slots, options.stored, &inferred, &file.visibility)?;
        let projection = Some(plan.pack_expr);
        let dtype = projection
            .as_ref()
            .map(|p| p.return_dtype(opened.dtype()))
            .transpose()
            .map_err(from_vortex)?;
        let projected_inferred = match &dtype {
            Some(dtype) => self
                .executor
                .session()
                .arrow()
                .to_arrow_schema(dtype)
                .map_err(from_vortex)?,
            None => inferred,
        };
        let stored = build_virtual_arrow_schema(
            options.stored,
            &projected_inferred,
            &plan.appended_arrow_overrides,
        );
        let output = options.output;
        #[cfg(test)]
        super::dynamic::probe::record(
            file.visibility.schema.identity(),
            file.visibility.file().data().file_id(),
            projection.as_ref(),
            path_filter.is_some(),
        );
        let source = Arc::new(VisibleFileSource {
            #[cfg(test)]
            history: Some(file.visibility.schema.identity().clone()),
            path_filter,
            projection,
            dtype,
            inner: opened.data_source().map_err(from_vortex)?,
            selection,
            row_range: rows,
        });
        let adapter = VortexDataSource::builder(source, self.executor.session().clone())
            .with_arrow_schema(stored)
            .with_some_projection(Some(plan.vortex_projection))
            .build()
            .await
            .map_err(from_vortex)?;
        let applied = options
            .pushdown
            .apply(Arc::new(adapter), context.session_config().options())
            .map_err(from_datafusion)?;
        let residual = applied.residual_for(output).map_err(from_datafusion)?;
        let adapter = applied.source;
        let adapter = match options.fetch {
            Some(fetch) => {
                adapter
                    .with_fetch(Some(fetch))
                    .ok_or_else(|| EngineError::ComponentFailed {
                        component: "query file scan",
                        reason: "the Vortex adapter rejected its fetch bound".into(),
                    })?
            }
            None => adapter,
        };
        let adapter = adapter
            .repartitioned(TASK_SPLITS, 0, None)
            .map_err(from_datafusion)?
            .ok_or_else(|| EngineError::ComponentFailed {
                component: "query file scan",
                reason: "the Vortex adapter rejected its split bound".into(),
            })?;
        let batches = adapter.open(0, context).map_err(from_datafusion)?;
        let schema = output.clone();
        let output_builds = plan.output_builds;
        #[cfg(test)]
        let history = file.visibility.schema.identity().clone();
        let batches = batches.map(move |batch| {
            let _charge = &charge;
            let batch = batch.map_err(|error| to_datafusion(from_datafusion(error)))?;
            if schema.fields().is_empty() {
                return RecordBatch::try_new_with_options(
                    schema.clone(),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                )
                .map_err(Into::into);
            }
            let batch = materialize_virtual_batch(
                &batch,
                &output_builds,
                &schema,
                #[cfg(test)]
                &history,
            )
            .map_err(to_datafusion)?;
            match &residual {
                Some(predicate) => batch_filter(&batch, predicate),
                None => Ok(batch),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output.clone(),
            batches,
        )))
    }

    /// Share the footer, checksums and charged segment source with PK pre-reads.
    pub(super) async fn open(
        &self,
        file: &FileScan,
        charge: Arc<MemoryReservation>,
    ) -> Result<VortexFile, EngineError> {
        self.reads.registration.record_scan_open();
        let object = file.visibility.file().data().data();
        let footer = file
            .footer
            .get_or_try_init(|| async {
                let cached = self
                    .cache
                    .open_footer(object, &self.reads.registration, || async {
                        let opened = self
                            .executor
                            .session()
                            .open_options()
                            .with_file_size(object.length())
                            .open_read(FileReader::new(object.clone(), self.reads.clone()))
                            .await
                            .map_err(from_vortex)?;
                        let checksums = segment_checksum::checksums(&opened).map_err(|error| {
                            failure::corrupt(format!("data object {}: {error}", object.key()))
                        })?;
                        Ok(CachedFooter {
                            bytes: 0,
                            pins: None,
                            _pin: None,
                            footer: opened.footer().clone(),
                            checksums,
                        })
                    })
                    .await?;
                self.reads.registration.record_scan_file();
                Ok::<_, EngineError>(Arc::new(cached))
            })
            .await?;
        let direct = FileReader::segment(object.clone(), self.reads.clone());
        let opened = self
            .executor
            .session()
            .open_options()
            .with_file_size(object.length())
            .with_footer(footer.footer.clone())
            .open_read(direct.clone())
            .await
            .map_err(from_vortex)?;
        let segments = FileSegments::for_footer(
            self.cache.file(object.clone()),
            opened.segment_source(),
            direct,
            self.reads.clone(),
            footer.clone(),
            charge.clone(),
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
    #[cfg(test)]
    history: Option<crate::common::identity::LogIdentity>,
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
                Some(other) => vortex::array::expr::and(other, f.clone()),
                None => f.clone(),
            });
        }
        #[cfg(test)]
        if let Some(history) = &self.history {
            super::dynamic::probe::physical_projection(history, &request.projection);
        }
        self.inner.scan(ScanRequest {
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
                        let raw_pos =
                            select_vortex_column(&mut vortex_projection, spec.source_index);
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

    let pack_expr = pack(
        pack_fields
            .iter()
            .map(|(name, expr)| (name.as_str(), expr.clone())),
        Nullability::NonNullable,
    );
    Ok(VirtualVortexPlan {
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
    schema: &SchemaRef,
    #[cfg(test)] history: &crate::common::identity::LogIdentity,
) -> Result<RecordBatch, EngineError> {
    let mut decoded_roots: Vec<(usize, ArrayRef)> = Vec::new();
    let mut columns = Vec::with_capacity(output_builds.len());
    for build in output_builds {
        match build {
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
                    #[cfg(test)]
                    if crate::storage::shredding::is_shredded(source_field, raw.data_type()) {
                        super::dynamic::probe::record_unshred(history);
                    }
                    let unshredded = crate::storage::shredding::decode(raw.clone(), source_field)
                        .map_err(failure::corrupt)?;
                    decoded_roots.push((*raw_pos, unshredded.clone()));
                    unshredded
                };
                columns.push(dynamic_extract::extract_from_unshredded(&decoded, spec)?);
            }
        }
    }
    conform::conform(columns, schema)
}
