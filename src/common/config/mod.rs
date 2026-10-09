//! Process configuration: defaults < optional TOML file < `KIVODB_` environment.
//!
//! Nested settings use double underscores, for example `KIVODB_S3__BUCKET`.
//! Loading validates settings but does not create directories or contact storage.

mod kivo_config;

pub use kivo_config::{
    CatalogConfig, CheckpointConfig, ConfigError, FORMAT_VERSION, KivoConfig, S3Config, WalConfig,
    WriteConfig,
};
