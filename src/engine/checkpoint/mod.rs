//! Local, bounded checkpoint artifacts. LocalReady is not durable table authority.
pub(crate) mod analytics;
pub(crate) mod build;
pub mod compaction;
mod format;
mod physical;
pub use build::validate;
pub(crate) use build::{Bundle, build};
pub use format::{Artifact, ArtifactKind, KeyRange, Manifest, ResultRecord, ResultSegment};

use crate::api::EngineError;
pub(crate) fn corrupt(e: impl std::fmt::Display) -> EngineError {
    EngineError::Corruption {
        reason: e.to_string(),
    }
}
pub(crate) fn capacity(resource: &'static str, required: u64, limit: u64) -> EngineError {
    EngineError::CheckpointCapacity {
        resource,
        required,
        limit,
    }
}
pub(crate) fn bound(resource: &'static str, required: u64, limit: u64) -> Result<(), EngineError> {
    if required > limit {
        Err(capacity(resource, required, limit))
    } else {
        Ok(())
    }
}
pub(crate) fn io(e: std::io::Error) -> EngineError {
    EngineError::LocalIo(std::sync::Arc::new(e))
}
pub(crate) fn worker_error(e: impl std::fmt::Display) -> EngineError {
    EngineError::ComponentFailed {
        component: "checkpoint worker",
        reason: e.to_string(),
    }
}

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
    pub target: crate::api::RevisionToken,
    /// None denotes the empty C=Q=0 no-op.
    pub publication: Option<String>,
    pub utilization: Utilization,
    pub compaction: Option<compaction::plan::Evidence>,
}

#[cfg(test)]
mod tests;

mod resident;
pub(crate) use build::read as read_local;
pub(crate) use resident::load_resident;
pub use resident::{BaseState, FileRow};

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
