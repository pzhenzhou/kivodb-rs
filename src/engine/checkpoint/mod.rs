//! Local, bounded checkpoint artifacts. LocalReady is not durable table authority.
pub(crate) mod analytics;
pub(crate) mod build;
pub mod compaction;
mod floor;
pub(crate) mod scratch;

use crate::domain::error::EngineError;
pub(crate) use crate::domain::failure::{bound, capacity, corrupt, io, worker_error};

/// Utilization of the fixed input and owned local output. These are logical
/// accounting bounds and measured file sizes, not an allocator/RSS meter.
#[derive(Clone, Debug, Default)]
pub struct Utilization {
    pub input_bytes: u64,
    pub workspace_bytes: u64,
    pub winners: u64,
    pub result_records: u64,
    pub result_bytes: u64,
    pub artifact_bytes: u64,
    pub artifact_count: usize,
    pub build_time: std::time::Duration,
}
/// Observation of service-owned local work. Files remain owned by the runtime.
#[derive(Clone, Debug)]
pub struct LocalReady {
    pub target: crate::api::CommitPoint,
    /// None denotes the empty C=Q=0 no-op.
    pub publication: Option<String>,
    pub utilization: Utilization,
    pub compaction: Option<compaction::plan::Evidence>,
}

/// A bounded codec refusal is capacity exhaustion, not corrupt input.
pub(crate) fn key_error(error: crate::index::KeyError) -> EngineError {
    match error {
        crate::index::KeyError::ResourceExhausted { limit } => capacity(
            "checkpoint row-key workspace",
            limit as u64 + 1,
            limit as u64,
        ),
        error => corrupt(error),
    }
}
