//! One base task: the visible rows of one data file through Vortex (HLD 1.5,
//! M4, E7, 6.2).
//!
//! The task computes the visible-row selection first, so a file without
//! visible rows needs no I/O. It then opens the file through `FileReader` and
//! the read cache, and reuses the vortex-datafusion v2 adapter for the scan
//! and the Arrow conversion. `VisibleFileSource` is the only place that sets
//! the row selection, so projection, filter and limit cannot drop it.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::datasource::source::DataSource as DataFusionSource;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use vortex::array::stats::StatsSet;
use vortex::dtype::{DType, FieldPath};
use vortex::error::VortexResult;
use vortex::file::OpenOptionsSessionExt;
use vortex::scan::selection::Selection;
use vortex::scan::{DataSource, DataSourceRef, DataSourceScanRef, ScanRequest};
use vortex::session::VortexSession;
use vortex_datafusion::v2::VortexDataSource;

use super::access::FileProjection;
use super::cache::{FileSegments, ReadCache};
use super::error::{from_datafusion, from_vortex};
use super::objects::{FileReader, ObjectDeletionSource, QueryReads};
use super::snapshot::{FileVisibility, Visible};
use crate::domain::error::EngineError;
use crate::storage::segment_checksum;

/// Vortex splits that one base task advances at a time. Vortex cuts splits
/// at multiples of 8192 rows, and a default file has at most 16384 rows (K3).
const TASK_SPLITS: usize = 2;

/// What every base task of one query shares.
pub(super) struct BaseScan {
    pub reads: QueryReads,
    pub cache: Arc<ReadCache>,
    /// Bound to the query's `QueryExecutor`, which the scan context keeps.
    pub session: VortexSession,
}

impl BaseScan {
    /// Scan the visible rows of one file. `table` is the table schema;
    /// `output` is its projection, with the Variant extension.
    pub(super) async fn file(
        &self,
        visibility: &FileVisibility,
        projection: &FileProjection,
        table: &SchemaRef,
        output: &SchemaRef,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, EngineError> {
        let deletions = ObjectDeletionSource::new(self.cache.clone(), self.reads.clone());
        let selection = match visibility
            .selection(
                &deletions,
                self.reads.registration.memory(),
                self.reads.deadline(),
            )
            .await?
        {
            Visible::Nothing => {
                return Ok(Box::pin(RecordBatchStreamAdapter::new(
                    output.clone(),
                    stream::empty(),
                )));
            }
            Visible::Rows(selection) => selection,
        };
        let file = self.open(visibility).await?;
        let source = Arc::new(VisibleFileSource {
            inner: file.data_source().map_err(from_vortex)?,
            selection,
        });
        let adapter = VortexDataSource::builder(source, self.session.clone())
            .with_arrow_schema(Arc::new(crate::storage::storage_schema(table)))
            .with_some_projection(projection.for_file(visibility.file()))
            .build()
            .await
            .map_err(from_vortex)?;
        let adapter = adapter
            .repartitioned(TASK_SPLITS, 0, None)
            .map_err(from_datafusion)?
            .ok_or_else(|| EngineError::ComponentFailed {
                component: "query file scan",
                reason: "the Vortex adapter rejected its split bound".into(),
            })?;
        let batches = adapter.open(0, context).map_err(from_datafusion)?;
        // Vortex stores Dynamic as a plain struct. The table schema attaches
        // the Variant extension again without a copy.
        let schema = output.clone();
        let batches = batches.map(move |batch| {
            batch.and_then(|batch| {
                RecordBatch::try_new(schema.clone(), batch.columns().to_vec()).map_err(Into::into)
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output.clone(),
            batches,
        )))
    }

    /// Open the pinned data object. A cached footer saves the footer reads.
    async fn open(
        &self,
        visibility: &FileVisibility,
    ) -> Result<vortex::file::VortexFile, EngineError> {
        let object = visibility.file().data().data();
        let mut options = self.session.open_options().with_file_size(object.length());
        if let Some(footer) = self.cache.footer(object) {
            options = options.with_footer(footer);
        }
        let file = options
            .open_read(FileReader::new(object.clone(), self.reads.clone()))
            .await
            .map_err(from_vortex)?;
        segment_checksum::require_checksums(&file).map_err(|error| EngineError::Corruption {
            reason: format!("data object {}: {error}", object.key()),
        })?;
        self.cache.put_footer(object, file.footer().clone());
        let segments = FileSegments::new(self.cache.file(object.clone()), file.segment_source());
        Ok(file.with_segment_source(Arc::new(segments)))
    }
}

/// One file's Vortex source with its visible-row selection.
struct VisibleFileSource {
    inner: DataSourceRef,
    selection: Selection,
}

type Boxed<'a, T> = Pin<Box<dyn Future<Output = VortexResult<T>> + Send + 'a>>;

impl DataSource for VisibleFileSource {
    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    // `row_count` and `byte_size` keep the default `Absent`: the physical
    // file size does not describe the visible rows (T3).

    // Expanded form of the `#[async_trait]` signature declared by Vortex.
    fn scan<'life0, 'async_trait>(
        &'life0 self,
        request: ScanRequest,
    ) -> Boxed<'async_trait, DataSourceScanRef>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.scan(ScanRequest {
            selection: self.selection.clone(),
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
