//! Fixed-C compaction inputs. Ordinals always refer to the original file domain.
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures_util::future::BoxFuture;

use crate::common::identity::MutationStamp;
use crate::common::schema::TableDef;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::resources::Retained;
use crate::storage::analytics::FileState;

/// Fixed per-row workspace for compaction key conversion and merge records.
pub(crate) const HEAD_ROW_BYTES: u64 = 256;

pub struct CompactionRequest {
    pub snapshot: Arc<DirectorySnapshot>,
    pub file: FileState,
    pub schema: Arc<TableDef>,
    pub output_bytes: u64,
    pub workspace_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
/// Full logical fields with original position and stamp, after only C's deletes.
/// The allocation lease and source pin must follow every escaped batch.
pub struct CompactionBatch {
    pub rows: RecordBatch,
    pub ordinals: Vec<u64>,
    pub stamps: Vec<MutationStamp>,
    pub lease: Retained,
}
pub enum CompactionItem {
    Batch(CompactionBatch),
    End { physical_rows: u64, live_rows: u64 },
}
pub trait CompactionInput: Send {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>>;
}
pub trait CompactionSource: Send + Sync {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>>;
}
pub struct UnavailableCompactionSource;
impl CompactionSource for UnavailableCompactionSource {
    fn open(
        &self,
        _: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics compaction input",
            })
        })
    }
}

/// Explicit reader bundle. Composition never substitutes a test implementation.
#[derive(Clone)]
pub struct Readers {
    pub files: Arc<dyn crate::index::base::DescriptorSource>,
    pub rows: Arc<dyn CompactionSource>,
}

mod build;
pub(crate) mod catalog;
pub(crate) mod commit;
mod cursor;
pub(crate) mod fanout;
pub(crate) mod mapping;
pub(crate) mod ordinal;
pub mod plan;
pub(crate) mod select;
#[cfg(test)]
pub(crate) mod sim;
pub(crate) use build::build;

/// Stage reached by the owner of an attempt. This does not affect retry policy.
#[derive(Clone, Copy)]
pub(crate) enum AttemptStage {
    Admission,
    Merge,
    Allowance,
    Encode,
    Verify,
    Upload,
    Commit,
    Publication,
}

#[cfg(test)]
pub(crate) use cursor::Cursor;
#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
pub(crate) async fn select(
    readers: &Readers,
    snapshot: Arc<DirectorySnapshot>,
    config: &crate::common::config::CompactionConfig,
    deadline: tokio::time::Instant,
    lease: Retained,
) -> Result<Vec<FileState>, EngineError> {
    let catalog = catalog::Catalog::load(
        readers.files.as_ref(),
        snapshot,
        config,
        config.target_rows,
        deadline,
        lease,
        None,
    )
    .await?;
    let selected = select::choose(
        &catalog,
        config,
        config.fan_in,
        false,
        u64::MAX,
        deadline,
        |_| false,
    )?;
    Ok(selected.candidate.map_or_else(Vec::new, |c| {
        c.inputs.iter().map(|e| e.state.clone()).collect()
    }))
}

pub(crate) use build::Input as BuildInput;
