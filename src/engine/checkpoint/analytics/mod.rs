//! Incremental analytics checkpoint construction on one captured ReadView.
pub(crate) mod data;
pub(crate) mod metadata;
pub(crate) mod pk_run;
pub(crate) mod sort;

pub(crate) use crate::format::format_error;
pub(crate) fn schedule_error(
    error: crate::storage::analytics::tree::scheduler::ScheduleError,
) -> crate::domain::error::EngineError {
    use crate::storage::analytics::tree::BuildError;
    use crate::storage::analytics::tree::scheduler::ScheduleError;
    match error {
        ScheduleError::Engine(e) | ScheduleError::Build(BuildError::Resource(e)) => e,
        ScheduleError::Build(BuildError::Format(e)) => format_error(e),
        ScheduleError::Build(BuildError::NeedPages(_)) => {
            super::corrupt("scheduler returned missing pages")
        }
        ScheduleError::Deadline => crate::domain::error::EngineError::MaintenanceDeadline {
            phase: "checkpoint directories",
        },
        ScheduleError::Cancelled => crate::domain::error::EngineError::Closed,
    }
}
