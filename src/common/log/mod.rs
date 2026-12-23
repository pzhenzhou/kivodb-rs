//! Report failures at the operation owner. The embedding application owns the logger.

use std::backtrace::Backtrace;
use std::fmt::Display;
use std::panic::Location;

use crate::common::identity::TableHistory;

/// The logical path survives a task handoff. The optional native stack only
/// describes the reporting task. RUST_LIB_BACKTRACE controls its capture.
#[cold]
#[track_caller]
pub(crate) fn failure(
    target: &'static str,
    path: &'static str,
    table: &TableHistory,
    work: impl Display,
    error: &impl Display,
) {
    if log::log_enabled!(target: target, log::Level::Error) {
        log::error!(target: target, path, table:debug = table, work:display = work,
            error:display = error, location:display = Location::caller(),
            backtrace:display = Backtrace::capture(); "{path} failed: {error}");
    }
}
