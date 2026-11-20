//! Error constructors that preserve existing failure categories.
use super::error::EngineError;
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
