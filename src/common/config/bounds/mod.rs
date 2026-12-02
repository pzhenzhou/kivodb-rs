//! Persistent format, codec, and I/O bounds independent of process TOML sections.

mod analytics;
mod analytics_io;
mod decimal;
mod pack_budget;
mod posting;
mod schema;
mod storage;
mod tuple_budget;

pub(crate) use analytics::{
    ANALYTICS_BLOOM_BITS_PER_ROW, ANALYTICS_BLOOM_HASHES, ANALYTICS_SPARSE_ROWS,
};
pub use analytics::{AnalyticsFormatLimits, ArtifactCaps, MAX_ANALYTICS_DATA_DEPTH};
pub use analytics_io::{
    ANALYTICS_DATA_MAX_BYTES, AnalyticsIoLimits, index_node_charge, validate_analytics_handoff,
};
pub use pack_budget::PackBudget;
pub use posting::PostingLimits;
pub use schema::SchemaLimits;
pub use storage::StorageLimits;
pub use tuple_budget::TuplePageBudget;
