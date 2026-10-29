//! Immutable analytics format contracts. These types do not publish roots.
//! IPC producers and readers must share the schemas and limits in this module.

mod coverage;
pub mod file_write;
pub mod integrity;
pub mod read;
mod refs;
mod schema;

pub use coverage::Coverage;
pub use refs::*;
pub use schema::{
    DirectoryKind, PageSchema, page_schema, result_schema, schema_identity, schema_nodes,
    selection_schema,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    #[error("analytics authority conflict: {0}")]
    Conflict(&'static str),
    #[error("unsupported analytics format: {0}")]
    Unsupported(&'static str),
    #[error("invalid analytics format: {0}")]
    Corruption(&'static str),
    #[error("analytics resource limit: {0}")]
    ResourceExhausted(&'static str),
}

pub(crate) fn checked_sum(a: u64, b: u64) -> Result<u64, FormatError> {
    a.checked_add(b)
        .ok_or(FormatError::Corruption("integer overflow"))
}

mod bounds;
pub use bounds::{IpcBounds, PageShape, derive_schema_limits};

#[cfg(test)]
mod fixtures;

mod format_gate;
pub use format_gate::{
    CheckedFormat, StoreRole, check_marker, encode_marker, initialization_marker,
};

mod preflight;
pub use preflight::{PageExpectation, preflight_page};

pub(crate) mod records;
pub use records::{OriginalResult, ResultKind, RevisionRecord, status_from_tag, status_tag};

mod history;
pub use history::HistoryFormat;

mod selection;
pub use selection::{
    SELECTION_BITMAP_BYTES, SELECTION_PAGE_ROWS, SelectionPayload, selection_span,
};

pub mod page;

pub mod tree;

pub mod row_selection;

pub mod pack;

pub(crate) mod graph;

pub(crate) mod ipc_schema;
pub(crate) mod references;

pub mod zonemap;

pub mod exact;
