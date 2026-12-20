//! Readers for a single history. Every operation supplies its immutable capture.
use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::time::{Instant, timeout_at};

use crate::checkpoint::analytics::format_error;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::failure::{bound, corrupt};
use crate::format::{ByteRange, HistoryFormat, ObjectRef, references};
use crate::object_store::{MetadataObjects, ObjectError, ReadTarget, digest};
use crate::resources::Retained;

mod compaction;
pub(super) use compaction::{SparseCursor, project_block, project_columns};
mod pages;
mod results;
mod roots;
mod selections;

pub(super) struct ObjectReader<S> {
    pub(super) objects: Arc<S>,
    pub(super) schema: Arc<TableDef>,
    pub(super) format: Arc<HistoryFormat>,
    pub(super) selection_cache: Option<Arc<crate::query::ReadCache>>,
}

pub(crate) struct Reader<S> {
    pub objects: Arc<S>,
    pub schema: Arc<TableDef>,
    pub format: Arc<HistoryFormat>,
    pub selection_cache: Option<Arc<crate::query::ReadCache>>,
}

impl<S> Reader<S> {
    pub(super) fn object_reader(&self) -> Arc<ObjectReader<S>> {
        Arc::new(ObjectReader {
            objects: self.objects.clone(),
            schema: self.schema.clone(),
            format: self.format.clone(),
            selection_cache: self.selection_cache.clone(),
        })
    }
}

fn missing(error: ObjectError) -> EngineError {
    match error {
        ObjectError::NotFound | ObjectError::PreconditionFailed => {
            corrupt("referenced object missing or replaced")
        }
        error => error.into(),
    }
}

fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "analytics reader",
    }
}

struct LeasedBytes(Bytes, Retained);
impl AsRef<[u8]> for LeasedBytes {
    fn as_ref(&self) -> &[u8] {
        let _lease = &self.1;
        &self.0
    }
}

impl<S: MetadataObjects> ObjectReader<S> {
    pub(super) async fn object(
        &self,
        reference: &ObjectRef,
        cap: u64,
        deadline: Instant,
    ) -> Result<Bytes, EngineError> {
        bound("analytics object", reference.length(), cap)?;
        let pin = references::identity(reference)?;
        let limit = usize::try_from(reference.length()).map_err(corrupt)?;
        let object = timeout_at(
            deadline,
            self.objects.read(ReadTarget::Pinned(pin.clone()), limit),
        )
        .await
        .map_err(|_| expired())?
        .map_err(missing)?;
        if object.identity != pin
            || object.bytes.len() != limit
            || digest(object.bytes.as_slice()) != pin.sha256
        {
            return Err(corrupt("analytics object identity"));
        }
        Ok(Bytes::copy_from_slice(object.bytes.as_slice()))
    }

    pub(super) async fn range(
        &self,
        reference: &ObjectRef,
        range: ByteRange,
        cap: u64,
        deadline: Instant,
    ) -> Result<Bytes, EngineError> {
        bound("analytics range", range.length(), cap)?;
        let pin = references::identity(reference)?;
        let limit = usize::try_from(range.length()).map_err(corrupt)?;
        let bytes = timeout_at(
            deadline,
            self.objects
                .read_range(&pin, range.offset(), range.end(), limit),
        )
        .await
        .map_err(|_| expired())?
        .map_err(missing)?;
        if bytes.len() != limit {
            return Err(corrupt("short analytics range"));
        }
        Ok(bytes)
    }
}

impl<S: MetadataObjects> Reader<S> {
    async fn object(
        &self,
        reference: &ObjectRef,
        cap: u64,
        deadline: Instant,
    ) -> Result<Bytes, EngineError> {
        self.object_reader().object(reference, cap, deadline).await
    }

    async fn range(
        &self,
        reference: &ObjectRef,
        range: ByteRange,
        cap: u64,
        deadline: Instant,
    ) -> Result<Bytes, EngineError> {
        self.object_reader()
            .range(reference, range, cap, deadline)
            .await
    }
}
pub(crate) use roots::Recovery;

use crate::index::base::{PkRequest, PkResults, PkSnapshot};

// The initial history has no persisted PK entries. After the first checkpoint
// Binding dispatches to the pinned exact directory.
pub(super) struct InitialPrimary;
impl PkSnapshot for InitialPrimary {
    fn lookup_batch(&self, r: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            if r.snapshot.checkpoint != 0 || r.snapshot.files.is_some() {
                return Err(corrupt("missing exact directory"));
            }
            Ok(r.keys.into_iter().map(|key| (key, None)).collect())
        })
    }
}
