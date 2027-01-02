//! Immutable analytics format contracts. These types do not publish roots.
//! IPC producers and readers must share the schemas and limits in this module.

pub(crate) mod schema;

pub use schema::{
    DirectoryKind, PageSchema, ResultKind, page_schema, result_schema, schema_identity,
    schema_nodes, selection_schema,
};

pub(crate) use crate::domain::layout::checked_sum;
pub use crate::domain::layout::refs::*;
pub use crate::domain::layout::{Coverage, FormatError};

pub(crate) fn format_error(error: FormatError) -> crate::domain::error::EngineError {
    use crate::domain::error::EngineError;
    match error {
        FormatError::ComponentFailed(component) => EngineError::ComponentFailed {
            component,
            reason: "lock poisoned".into(),
        },
        FormatError::ResourceExhausted(resource) => EngineError::ResourceExhausted { resource },
        FormatError::Unsupported(operation) => EngineError::Unsupported { operation },
        FormatError::Conflict(reason) => EngineError::Conflict {
            reason: reason.into(),
        },
        FormatError::Corruption(reason) => crate::domain::failure::corrupt(reason),
    }
}

mod bounds;
pub use bounds::{IpcBounds, PageShape, derive_schema_limits};

#[cfg(test)]
pub(crate) mod fixtures;

mod format_gate;
pub use format_gate::{
    CheckedFormat, StoreRole, check_marker, encode_marker, initialization_marker,
};

pub(crate) mod preflight;
pub use preflight::{PageExpectation, preflight_page};

pub(crate) mod records;
pub use records::{OriginalResult, RevisionRecord, status_from_tag, status_tag};

mod history;
pub use history::HistoryFormat;

mod selection;
pub use selection::{
    SELECTION_BITMAP_BYTES, SELECTION_PAGE_ROWS, SelectionPayload, selection_span,
};

pub mod page;

pub mod row_selection;

pub(crate) mod graph;

pub(crate) mod ipc_schema;
pub(crate) mod references;

pub mod zonemap;

pub(crate) mod exact;
