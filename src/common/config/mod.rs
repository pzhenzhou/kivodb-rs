//! Process configuration: defaults < optional TOML file < `KIVODB_` environment.
//!
//! Nested settings use double underscores, for example `KIVODB_S3__BUCKET`.
//! Loading validates settings but does not create directories or contact storage.

mod analytics;
mod analytics_io;
pub use analytics::{AnalyticsFormatLimits, ArtifactCaps, MAX_ANALYTICS_DATA_DEPTH};
pub use analytics_io::{
    ANALYTICS_DATA_MAX_BYTES, AnalyticsIoLimits, INTEGRITY_BLOCK_BYTES, validate_analytics_handoff,
};

mod objects;
mod wal_execution;
pub use objects::ObjectLimits;
pub use wal_execution::WalExecutionLimits;
mod dynamic;
mod kivo_config;
mod maintenance;
mod posting;
mod schema;
mod storage;

pub use dynamic::DynamicLimits;
pub use kivo_config::{
    CatalogConfig, CheckpointConfig, ConfigError, FORMAT_VERSION, KivoConfig, S3Config, WalConfig,
    WriteConfig,
};
pub use maintenance::MaintenanceLimits;
pub use posting::PostingLimits;
pub use schema::SchemaLimits;
pub use storage::StorageLimits;

mod backlog;
pub use backlog::BacklogConfig;

mod tuple_budget;
pub use tuple_budget::TuplePageBudget;

#[cfg(test)]
mod flat_encoding;
#[cfg(test)]
pub(crate) use flat_encoding::{FlatEncodingBound, FlatWriteLimits};

mod pack_budget;
pub use pack_budget::PackBudget;

mod decimal;
