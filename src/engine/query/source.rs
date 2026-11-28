//! One base task: the visible rows of one data file through Vortex (HLD 1.5,
//! M4, E7, 6.2).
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

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use tokio::sync::{OnceCell, oneshot};
use vortex::array::expr::transform::replace;
use vortex::array::expr::{Expression, root};
use vortex::array::stats::StatsSet;
use vortex::buffer::Buffer;
use vortex::dtype::{DType, FieldPath};
use vortex::error::VortexResult;
use vortex::file::{Footer, OpenOptionsSessionExt, VortexFile};
use vortex::io::session::RuntimeSessionExt;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::scan::{DataSource, DataSourceRef, DataSourceScanRef, ScanRequest};
use vortex::session::VortexSession;
use vortex_datafusion::v2::VortexDataSource;

#[path = "pushdown.rs"]
mod pushdown;
pub(super) use pushdown::Pushdown;

use super::access::FileProjection;
use super::cache::{FileDeletions, FileSegments, ReadCache};
use super::conform;
use super::error::{from_datafusion, from_vortex, to_datafusion};
use super::objects::{FileReader, QueryReads};
use super::snapshot::{FileVisibility, Visible};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage::segment_checksum;

/// Vortex splits that one base task advances at a time. Vortex cuts splits
/// at multiples of 8192 rows, and a default file has at most 16384 rows (K3).
const TASK_SPLITS: usize = 2;

/// What every base task of one query shares.
#[derive(Clone)]
pub(super) struct BaseScan {
    pub reads: QueryReads,
    pub cache: Arc<ReadCache>,
    /// Bound to the query's `QueryExecutor`, which the scan context keeps.
    pub session: VortexSession,
}

/// Adapter inputs for one base range, including the current remaining fetch.
pub(super) struct ScanOptions<'a> {
    pub projection: &'a FileProjection,
    pub stored: &'a SchemaRef,
    pub output: &'a SchemaRef,
    pub pushdown: &'a Pushdown,
    pub fetch: Option<usize>,
}

/// Two Vortex splits per task (K2, K3).
pub(super) const BASE_TASK_ROWS: u64 = 16_384;

/// Shared immutable inputs of all row-range tasks of one file.
#[derive(Clone)]
pub(super) struct FileScan {
    pub(super) visibility: FileVisibility,
    visible: Arc<OnceCell<Arc<VisibleSelection>>>,
    footer: Arc<OnceCell<Arc<FileFooter>>>,
}

#[must_use]
struct VisibleSelection {
    selection: Visible,
    _charge: MemoryReservation,
}

struct PreparedRows {
    opened: VortexFile,
    selection: Selection,
    rows: Range<u64>,
    charge: Arc<MemoryReservation>,
}

struct FileFooter {
    footer: Footer,
    checksums: Arc<[u32]>,
}

impl FileScan {
    pub(super) fn new(visibility: FileVisibility) -> Self {
        Self {
            visibility,
            visible: Arc::new(OnceCell::new()),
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
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let output = options.output;
        if options.fetch == Some(0) {
            return Ok(empty(output));
        }
        let visible = self.visible(file).await?;
        let selection = match &visible.selection {
            Visible::Nothing => return Ok(empty(output)),
            Visible::Rows(selection) if selection.row_count_in_range(&rows) == 0 => {
                return Ok(empty(output));
            }
            Visible::Rows(selection) => selection.clone(),
        };
        let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
        let charge = Arc::new(MemoryConsumer::new("scan segments").register(&pool));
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

    async fn visible(&self, file: &FileScan) -> Result<Arc<VisibleSelection>, EngineError> {
        file.visible
            .get_or_try_init(|| async {
                let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
                let charge = MemoryConsumer::new("file visibility").register(&pool);
                let covered = match &file.visibility.hidden {
                    Some(hidden) => {
                        if self.reads.registration.is_cancelled() {
                            return Err(EngineError::Cancelled);
                        }
                        let segments = Arc::new(MemoryConsumer::new("PK segments").register(&pool));
                        let opened = self.open(file, segments).await?;
                        super::covered::ordinals(
                            &opened,
                            &self.session,
                            &file.visibility,
                            hidden,
                            &self.reads.registration,
                            &charge,
                        )
                        .await?
                    }
                    None => Vec::new(),
                };
                let deletions = FileDeletions::new(self.cache.clone(), self.reads.clone());
                let selection = file
                    .visibility
                    .selection(&deletions, &covered, &charge, self.reads.deadline())
                    .await?;
                let covered_bytes = covered.capacity() * size_of::<u64>();
                drop(covered);
                charge.shrink(covered_bytes);
                Ok::<_, EngineError>(Arc::new(VisibleSelection {
                    selection,
                    _charge: charge,
                }))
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
        let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
        let charge = Arc::new(MemoryConsumer::new("PK file rows").register(&pool));
        charge
            .try_grow(std::mem::size_of_val(ordinals))
            .map_err(from_datafusion)?;
        let selection = Selection::IncludeByIndex(
            StrictSortedBuffer::try_new(Buffer::from(ordinals.to_vec()))
                .map_err(failure::corrupt)?,
        );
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
        if ordinals.iter().any(|&row| match &visible.selection {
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
                selection,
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
        self.session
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
        let PreparedRows {
            opened,
            selection,
            rows,
            charge,
        } = prepared;
        use vortex::arrow::ArrowSessionExt;
        let inferred = self
            .session
            .arrow()
            .to_arrow_schema(opened.dtype())
            .map_err(from_vortex)?;
        let projection = options
            .projection
            .paths
            .as_ref()
            .and_then(|paths| paths.projection(options.stored, &inferred, &file.visibility));
        let dtype = projection
            .as_ref()
            .map(|p| p.return_dtype(opened.dtype()))
            .transpose()
            .map_err(from_vortex)?;
        let inferred = match &dtype {
            Some(dtype) => self
                .session
                .arrow()
                .to_arrow_schema(dtype)
                .map_err(from_vortex)?,
            None => inferred,
        };
        let stored = crate::storage::shredding::file_schema(options.stored, &inferred);
        let output = options.output;
        let path_filter = options
            .pushdown
            .1
            .as_ref()
            .and_then(|p| super::path_filter::for_file(p, &file.visibility));
        #[cfg(test)]
        super::path_probe::record(
            file.visibility.schema.identity(),
            file.visibility.file().data().file_id(),
            projection.as_ref(),
            path_filter.is_some(),
        );
        let source = Arc::new(VisibleFileSource {
            path_filter,
            projection,
            dtype,
            inner: opened.data_source().map_err(from_vortex)?,
            selection,
            row_range: rows,
        });
        let adapter = VortexDataSource::builder(source, self.session.clone())
            .with_arrow_schema(stored)
            .with_some_projection(options.projection.for_file(file.visibility.file()))
            .build()
            .await
            .map_err(from_vortex)?;
        let adapter = options
            .pushdown
            .apply(Arc::new(adapter), context.session_config().options())
            .map_err(from_datafusion)?;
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
            conform::conform(batch.columns().to_vec(), &schema).map_err(to_datafusion)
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
        let object = file.visibility.file().data().data();
        let footer = file
            .footer
            .get_or_try_init(|| async {
                let footer = self
                    .cache
                    .open_footer(object, &self.reads.registration, || async {
                        let opened = self
                            .session
                            .open_options()
                            .with_file_size(object.length())
                            .open_read(FileReader::new(object.clone(), self.reads.clone()))
                            .await
                            .map_err(from_vortex)?;
                        segment_checksum::checksums(&opened).map_err(|error| {
                            failure::corrupt(format!("data object {}: {error}", object.key()))
                        })?;
                        Ok(opened.footer().clone())
                    })
                    .await?;
                let opened = self
                    .session
                    .open_options()
                    .with_file_size(object.length())
                    .with_footer(footer)
                    .open_read(FileReader::new(object.clone(), self.reads.clone()))
                    .await
                    .map_err(from_vortex)?;
                let checksums = segment_checksum::checksums(&opened).map_err(|error| {
                    failure::corrupt(format!("data object {}: {error}", object.key()))
                })?;
                self.reads.registration.record_scan_file();
                Ok::<_, EngineError>(Arc::new(FileFooter {
                    footer: opened.footer().clone(),
                    checksums,
                }))
            })
            .await?;
        let direct = FileReader::segment(object.clone(), self.reads.clone());
        let opened = self
            .session
            .open_options()
            .with_file_size(object.length())
            .with_footer(footer.footer.clone())
            .open_read(direct.clone())
            .await
            .map_err(from_vortex)?;
        let segments = FileSegments::new(
            self.cache.file(object.clone()),
            opened.segment_source(),
            direct,
            self.reads.clone(),
            footer.footer.segment_map().clone(),
            footer.checksums.clone(),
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
    // file size does not describe the visible rows (T3).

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
        self.inner.scan(ScanRequest {
            selection: self.selection.clone(),
            row_range: Some(self.row_range.clone()),
            ..request
        })
    }

    // The scan operator reports no statistics (T3), so the adapter needs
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
