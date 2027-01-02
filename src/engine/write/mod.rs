//! Service-owned Put-to-I execution, independent immutable Q publication,
//! and background maintenance orchestration.
//!
//! Subsystem layout:
//! - [`state/`]: Core table/service state, proposal contracts, checkpoint/compaction/
//!   maintenance state machines, and three independent lane schedulers.
//! - [`foreground/`]: Put/Update/Delete admission, backpressure, WAL commit worker,
//!   immutable tail/Q indexing, progress tracking, service composition, and table facade.
//! - [`maintenance_coord/`]: Checkpoint build/upload/install, compaction policy &
//!   scheduling, WAL reclaim, exact PK rewrite, GC turns, and analytics recovery.
//! - [`readers/`]: Authenticated object/page/result/compaction readers.
//! - [`lock_order`]: Centralized cross-subsystem lock hierarchy and N6/E1 invariants.

// --- Centralized cross-subsystem lock-ordering contract ---
mod lock_order;

// --- Shared state core & three independent lane schedulers (Layer 1) ---
#[path = "state/checkpoint/dispatch.rs"]
mod checkpoint_dispatch;
#[path = "state/checkpoint/local.rs"]
mod checkpoint_local;
#[path = "state/checkpoint/remote.rs"]
mod checkpoint_remote;
#[path = "state/checkpoint/publication.rs"]
mod checkpoint_round;
#[path = "state/checkpoint.rs"]
mod checkpoint_state;
#[path = "state/checkpoint/stats.rs"]
mod checkpoint_stats;
#[path = "state/compaction.rs"]
mod compaction_state;
#[path = "state/lanes.rs"]
mod lanes;
#[path = "state/maintenance.rs"]
mod maintenance_state;
#[path = "state/proposal.rs"]
mod proposal;
#[path = "state/table_core.rs"]
mod table_core;

// --- Foreground write path (admission / commit / tail & Q publication / facade) ---
#[path = "foreground/admission.rs"]
mod admission;
#[path = "foreground/backlog.rs"]
mod backlog;
#[path = "foreground/indexing.rs"]
mod indexing;
#[path = "foreground/input.rs"]
mod input;
#[path = "foreground/input_shape.rs"]
mod input_shape;
#[path = "foreground/lifecycle.rs"]
mod lifecycle;
#[path = "foreground/mutation.rs"]
mod mutation;
#[path = "foreground/operation_id.rs"]
pub(crate) mod operation_id;
#[path = "foreground/progress.rs"]
mod progress;
#[path = "foreground/registry.rs"]
mod registry;
#[path = "foreground/runs.rs"]
mod runs;
#[path = "foreground/service.rs"]
mod service;
#[path = "foreground/table.rs"]
mod table;
#[path = "foreground/worker.rs"]
mod worker;

// --- Background maintenance orchestration (checkpoint / compaction / GC / recovery) ---
#[path = "maintenance_coord/analytics.rs"]
mod analytics;
#[path = "maintenance_coord/checkpoint_build/mod.rs"]
pub(crate) mod checkpoint_build;
#[path = "maintenance_coord/checkpointing.rs"]
mod checkpointing;
#[path = "maintenance_coord/compaction/mod.rs"]
pub(crate) mod compaction;
#[path = "maintenance_coord/credit.rs"]
mod credit;
#[path = "maintenance_coord/exact.rs"]
mod exact;
#[path = "maintenance_coord/garbage.rs"]
mod garbage;
#[path = "maintenance_coord/maintenance.rs"]
mod maintenance;
#[path = "maintenance_coord/publication/mod.rs"]
mod publication;
#[path = "maintenance_coord/recovery.rs"]
pub mod recovery;
#[path = "maintenance_coord/recovery_coverage.rs"]
mod recovery_coverage;
#[path = "maintenance_coord/retry.rs"]
mod retry;

// --- Authenticated analytics readers ---
pub(crate) mod readers;

// --- Stable public and crate-internal API re-exports (unchanged contract) ---
#[cfg(test)]
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;
#[cfg(test)]
use std::time::{Duration, Instant};

pub use backlog::BacklogSample;
pub(crate) use checkpoint_state::RemoteBounds;
pub use checkpoint_state::{CheckpointSample, PendingCheckpointBuild, PublicationWaiter};
pub use compaction_state::{PauseReason as CompactionPauseReason, Sample as CompactionSample};
pub use indexing::ReadView;
pub use lanes::IndexSample;
pub use maintenance::WalRetention;
pub use maintenance_state::MaintenanceSample;
pub use retry::RetrySample;
use runs::RunStore;
pub use runs::{RawRecord, RunPin};
pub(crate) use service::WriteService;
pub use table::WriteTable;
use table_core::check_available;
pub use table_core::{WriteSample, WriteTotals};

use crate::domain::error::EngineError;

fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "write",
        reason: "service requires recovery".into(),
    }
}
#[cfg(test)]
use tokio::sync::Notify;

use crate::common::schema::TableDef;

// --- Domain-grouped test suites ---
#[cfg(test)]
#[path = "test_suites/write_path/admission_type_tests.rs"]
mod admission_type_tests;
#[cfg(test)]
#[path = "test_suites/write_path/core_path_tests.rs"]
mod core_path_tests;
#[cfg(test)]
#[path = "test_suites/write_path/delivery_tests.rs"]
mod delivery_tests;
#[cfg(test)]
#[path = "test_suites/write_path/index_tests.rs"]
mod index_tests;
#[cfg(test)]
#[path = "test_suites/write_path/mutation_tests.rs"]
mod mutation_tests;
#[cfg(test)]
#[path = "test_suites/write_path/replay_reservation_tests.rs"]
mod replay_reservation_tests;
#[cfg(test)]
#[path = "test_suites/write_path/resource_tests.rs"]
mod resource_tests;
#[cfg(test)]
#[path = "test_suites/write_path/tests/mod.rs"]
mod tests;
#[cfg(test)]
#[path = "test_suites/write_path/wal_concurrency_tests.rs"]
mod wal_concurrency_tests;

#[cfg(test)]
#[path = "test_suites/query_path/base_query_tests.rs"]
mod base_query_tests;
#[cfg(test)]
#[path = "test_suites/analytics_measure/query_open_profile_tests.rs"]
mod query_open_profile_tests;
#[cfg(test)]
#[path = "test_suites/query_path/query_plan_tests.rs"]
mod query_plan_tests;
#[cfg(test)]
#[path = "test_suites/query_path/query_tests.rs"]
mod query_tests;
#[cfg(test)]
#[path = "test_suites/query_path/tail_query_tests.rs"]
mod tail_query_tests;

#[cfg(test)]
#[path = "test_suites/maintenance/analytics_tests.rs"]
mod analytics_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/checkpoint_tests.rs"]
mod checkpoint_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/compaction_layout_tests.rs"]
mod compaction_layout_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/encoding_contention_tests.rs"]
pub(crate) mod encoding_contention_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/handoff_tests.rs"]
mod handoff_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/install_window.rs"]
mod install_window;
#[cfg(test)]
#[path = "test_suites/maintenance/maintenance_competition_tests.rs"]
mod maintenance_competition_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/maintenance_tests.rs"]
mod maintenance_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/publication_range_tests.rs"]
mod publication_range_tests;
#[cfg(test)]
#[path = "test_suites/maintenance/publication_tests.rs"]
pub(crate) mod publication_tests;

#[cfg(test)]
#[path = "test_suites/recovery/recovery_tests/mod.rs"]
pub(crate) mod recovery_tests;
#[cfg(test)]
pub(crate) use crate::common::test_support::recovery_crashpoint;

#[cfg(test)]
#[path = "test_suites/analytics_checkpoint/mod.rs"]
mod analytics_checkpoint_tests;

#[cfg(test)]
pub(crate) use tests::allocation as allocation_probe;

#[cfg(test)]
#[path = "test_suites/write_path/digest_tests.rs"]
mod digest_tests;

#[cfg(test)]
#[path = "test_suites/write_path/preparation_tests.rs"]
mod preparation_tests;

#[cfg(test)]
#[path = "test_suites/write_path/group_commit/hooks.rs"]
mod group_commit_hooks;

#[cfg(test)]
#[path = "test_suites/maintenance/credit_progress_tests.rs"]
mod credit_progress_tests;
