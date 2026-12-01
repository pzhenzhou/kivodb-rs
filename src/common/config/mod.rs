//! Process configuration: defaults < optional TOML file < `KIVODB_` environment.
//!
//! Nested settings use double underscores, for example `KIVODB_S3__BUCKET`.
//! Loading validates settings but does not create directories or contact storage.

mod analytics;
mod analytics_io;
pub(crate) use analytics::{
    ANALYTICS_BLOOM_BITS_PER_ROW, ANALYTICS_BLOOM_HASHES, ANALYTICS_SPARSE_ROWS,
};
pub use analytics::{AnalyticsFormatLimits, ArtifactCaps, MAX_ANALYTICS_DATA_DEPTH};
pub use analytics_io::{
    ANALYTICS_DATA_MAX_BYTES, AnalyticsIoLimits, index_node_charge, validate_analytics_handoff,
};

mod objects;
mod wal_execution;
pub use objects::{CURRENT_POINTER_BYTES, ObjectLimits};
pub use wal_execution::WalExecutionLimits;
pub(crate) use wal_execution::encoded_wal_bytes;
mod dynamic;
mod kivo_config;
mod maintenance;
mod posting;
mod resources;
mod schema;
mod sections;
mod storage;

pub use config::ConfigError;
pub use dynamic::DynamicLimits;
pub use kivo_config::KivoConfig;
pub use maintenance::MaintenanceLimits;
pub use posting::PostingLimits;
pub use resources::{
    CapacityProfile, DEFAULT_FALLBACK_MEMORY_BYTES, DEFAULT_LOCAL_DISK_SPACE_BYTES,
    MIN_LOCAL_DISK_SPACE_BYTES, MIN_MEMORY_LIMIT_BYTES, ResolvedBudgets, ResourceConfig,
    detect_available_memory_bytes,
};
pub use schema::SchemaLimits;
pub use sections::{
    CatalogConfig, CheckpointConfig, FORMAT_VERSION, S3Config, WalConfig, WriteConfig,
};
pub use storage::StorageLimits;

mod backlog;
pub use backlog::BacklogConfig;
mod query;
pub use query::{CacheConfig, QueryConfig, ReadRetryConfig};

mod tuple_budget;
pub use tuple_budget::TuplePageBudget;

mod file_write;
pub use file_write::FileWriteConfig;

mod pack_budget;
pub use pack_budget::PackBudget;

mod decimal;

mod write_reservation;
pub(crate) use write_reservation::{WriteShape, index_revision_cost};

mod tree_build;
pub use tree_build::TreeBuildConfig;

mod compaction;
pub use compaction::{CompactionConfig, GcConfig, GcPersistenceConfig};

/// Maximum simultaneous artifact uploads for one compaction build.
pub(crate) const COMPACTION_UPLOADS: usize = 4;

mod exact;
pub use exact::{
    EXACT_L0_BATCH_ENTRIES, EXACT_L0_LAYERS, EXACT_MIN_MEMORY_BYTES, EXACT_SHARD_ENTRIES,
    ExactConfig,
};

mod threads;
pub use threads::{ThreadConfig, ThreadGroups};
