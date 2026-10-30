//! Immutable analytics format contracts. These types do not publish roots.
//! IPC producers and readers must share the schemas and limits in this module.

pub mod integrity;

pub(crate) mod schema;

pub use schema::{
    DirectoryKind, PageSchema, page_schema, result_schema, schema_identity, schema_nodes,
    selection_schema,
};

pub(crate) use crate::domain::layout::checked_sum;
pub use crate::domain::layout::refs::*;
pub use crate::domain::layout::{Coverage, FormatError};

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
pub use records::{OriginalResult, ResultKind, RevisionRecord, status_from_tag, status_tag};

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
