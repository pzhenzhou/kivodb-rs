//! Pure local checkpoint and compaction proposal contracts shared across layers.
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use crate::checkpoint::LocalReady;
use crate::checkpoint::build::{BuildExit, Directory, Failure, Input};
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::compaction::commit::Commit;
use crate::checkpoint::compaction::mapping::Mapping;
use crate::checkpoint::compaction::{AttemptStage, Readers};
use crate::common::config::CheckpointConfig;
use crate::domain::error::EngineError;
use crate::index::base::DirectorySnapshot;
use crate::object_store::ObjectBytes;
use crate::protection::provenance::Construction;
use crate::resources::WorkLimit;
use crate::storage::analytics::{FileState, file_write};
use crate::visibility::ReadView;

pub(crate) trait Backend: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn compact<'a>(
        &'a self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        readers: Option<Readers>,
        stage: &'a mut AttemptStage,
    ) -> BoxFuture<'a, Result<Bundle, Failure>>;
    fn build(
        &self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Bundle, Failure<BuildExit>>>;
}

/// Missing composition dependencies fail explicitly; there is no legacy fallback.
pub(crate) struct UnavailableBackend;
impl Backend for UnavailableBackend {
    fn available(&self) -> bool {
        false
    }

    fn compact<'a>(
        &'a self,
        _: Input,
        _: Directory,
        _: CheckpointConfig,
        _: Option<Readers>,
        _: &'a mut AttemptStage,
    ) -> BoxFuture<'a, Result<Bundle, Failure>> {
        Box::pin(async { Err(unavailable()) })
    }

    fn build(
        &self,
        _: Input,
        _: Directory,
        _: CheckpointConfig,
        _: Instant,
    ) -> BoxFuture<'_, Result<Bundle, Failure<BuildExit>>> {
        Box::pin(async { Err(unavailable()) })
    }
}

fn unavailable<E: From<EngineError>>() -> Failure<E> {
    Failure {
        error: EngineError::Unsupported {
            operation: "analytics checkpoint dependencies",
        }
        .into(),
        debt: None,
        cleanup_failure: None,
        utilization: Default::default(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProposalMode {
    Checkpoint,
    DirectRetirement,
    PhysicalRewrite,
    OrdinalMaintenance,
}

pub(crate) const PHYSICAL_LANE: std::time::Duration = std::time::Duration::from_secs(5);

pub(crate) trait Proposal: Send + Sync {
    fn mode(&self) -> ProposalMode;
    fn compacting(&self) -> bool {
        self.mode() != ProposalMode::Checkpoint
    }
    #[cfg(test)]
    fn stage_ordinal_fixture(&mut self);
    fn view(&self) -> &Arc<ReadView>;
    fn stats(&self) -> file_write::UploadStats;
    fn catch_up(&self, head: Option<Arc<ReadView>>) -> BoxFuture<'_, Result<(), EngineError>>;
    fn freeze(
        &self,
        head: Arc<ReadView>,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Frozen, EngineError>>;
}

#[derive(Clone)]
pub(crate) struct Frozen {
    pub construction: Arc<Construction>,
    pub upload_work: Option<Arc<WorkLimit>>,
    pub relocation: Option<Relocation>,
    pub snapshot: DirectorySnapshot,
    pub catalog: Option<Result<Arc<Catalog>, EngineError>>,
    pub bytes: ObjectBytes,
}

#[derive(Clone)]
pub(crate) struct Relocation {
    /// Sealed maps and head-relative deletion evidence survive suffix retries.
    pub verified: Arc<Commit>,
    pub mapping: Arc<Mapping>,
    pub outputs: Vec<FileState>,
}

pub(crate) struct Bundle {
    pub waiter: Option<
        tokio::sync::watch::Sender<
            Option<Result<crate::common::identity::CommitPoint, EngineError>>,
        >,
    >,
    pub proposal: Arc<dyn Proposal>,
    pub directory: Directory,
    pub report: LocalReady,
}
