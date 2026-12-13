//! Process configuration: defaults < optional TOML file < `KIVODB_` environment.
//!
//! Nested settings use double underscores, for example `KIVODB_S3__BUCKET`.
//! Loading validates settings but does not create directories or contact storage.

mod backlog;
mod bounds;
mod compaction;
mod derived;
mod dynamic;
mod exact;
mod file_write;
mod kivo_config;
mod objects;
mod query;
mod resources;
mod sections;
mod threads;
mod tree_build;

pub use backlog::BacklogConfig;
pub use bounds::{
    ANALYTICS_DATA_MAX_BYTES, AnalyticsFormatLimits, AnalyticsIoLimits, ArtifactCaps,
    MAX_ANALYTICS_DATA_DEPTH, PackBudget, PostingLimits, SchemaLimits, StorageLimits,
    TuplePageBudget, index_node_charge, validate_analytics_handoff,
};
pub use compaction::{CompactionConfig, GcConfig, GcPersistenceConfig};
pub use config::ConfigError;
pub use derived::{MaintenanceLimits, WalExecutionLimits};
pub(crate) use derived::{WriteShape, handoff_bytes, index_revision_cost};
pub use dynamic::DynamicLimits;
pub use exact::{
    EXACT_L0_BATCH_ENTRIES, EXACT_L0_LAYERS, EXACT_MIN_MEMORY_BYTES, EXACT_SHARD_ENTRIES,
    ExactConfig,
};
pub use file_write::FileWriteConfig;
pub use kivo_config::KivoConfig;
pub use objects::{CURRENT_POINTER_BYTES, ObjectLimits};
pub use query::{CacheConfig, QueryConfig, ReadRetryConfig};
pub use resources::{
    CapacityProfile, DEFAULT_FALLBACK_MEMORY_BYTES, DEFAULT_LOCAL_DISK_SPACE_BYTES,
    FLOOR_CACHE_BYTES, MIN_LOCAL_DISK_SPACE_BYTES, MIN_MEMORY_LIMIT_BYTES, ResolvedBudgets,
    ResourceConfig, detect_available_memory_bytes,
};
pub use sections::{
    CatalogConfig, CheckpointConfig, FORMAT_VERSION, S3Config, WalConfig, WriteConfig,
};
pub(crate) use threads::{
    CHECKPOINT_BLOCKING_THREADS, INDEX_BLOCKING_THREADS, MAINTENANCE_BLOCKING_THREADS,
};
pub use threads::{ThreadConfig, ThreadGroups};
pub use tree_build::TreeBuildConfig;

/// Maximum simultaneous artifact uploads for one compaction build.
pub(crate) const COMPACTION_UPLOADS: usize = 4;
