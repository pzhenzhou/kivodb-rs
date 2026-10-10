//! Process configuration: defaults < optional TOML file < `KIVODB_` environment.
//!
//! Nested settings use double underscores, for example `KIVODB_S3__BUCKET`.
//! Loading validates settings but does not create directories or contact storage.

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
