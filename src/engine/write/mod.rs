//! Service-owned Put-to-I execution and independent immutable Q publication.
mod analytics;
mod backlog;
mod checkpointing;
pub(crate) mod compaction;
mod exact;
pub use compaction::{PauseReason as CompactionPauseReason, Sample as CompactionSample};
mod garbage;
pub(crate) mod readers;
pub mod recovery;
mod recovery_coverage;
pub use backlog::BacklogSample;
mod maintenance;
mod retry;
pub use maintenance::{MaintenanceSample, WalRetention};
pub use retry::RetrySample;
mod publication;
pub use publication::PublicationTicket;
pub(crate) use publication::RemoteBounds;
mod indexing;
pub use checkpointing::{CheckpointSample, CheckpointTicket};
mod input;
mod input_shape;
pub(crate) mod operation_id;
pub use indexing::{IndexSample, ReadView};
mod runs;
mod table;
mod worker;
use table::{Accepted, Gate, PublicationState, WriteClock, check_available, failed, wal_rejected};
pub(crate) use table::{Table, WriteService};
pub use table::{WriteSample, WriteTable};
#[path = "table/admission.rs"]
mod admission;
#[path = "table/lifecycle.rs"]
mod lifecycle;
#[path = "table/progress.rs"]
mod progress;
#[path = "table/service.rs"]
mod service;
#[cfg(test)]
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use runs::RunStore;
pub use runs::{RawRecord, RunPin};
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::mpsc;

use crate::common::schema::TableDef;

#[cfg(test)]
mod admission_type_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod index_tests;
#[cfg(test)]
mod replay_reservation_tests;
#[cfg(test)]
mod resource_tests;

#[cfg(test)]
mod checkpoint_tests;

#[cfg(test)]
mod publication_range_tests;
#[cfg(test)]
pub(crate) mod publication_tests;

#[cfg(test)]
pub(crate) mod encoding_contention_tests;
#[cfg(test)]
mod handoff_tests;
#[cfg(test)]
mod install_window;
#[cfg(test)]
mod maintenance_competition_tests;
#[cfg(test)]
mod maintenance_tests;

#[cfg(test)]
mod query_plan_tests;
#[cfg(test)]
mod query_tests;
#[cfg(test)]
mod tail_query_tests;

#[cfg(test)]
pub(crate) mod recovery_tests;
#[cfg(test)]
pub(crate) use crate::common::test_support::recovery_crashpoint;

#[cfg(test)]
mod delivery_tests;

#[cfg(test)]
mod wal_concurrency_tests;

#[cfg(test)]
mod analytics_tests;

#[cfg(test)]
mod analytics_checkpoint_tests;

#[cfg(test)]
mod compaction_layout_tests;

pub(crate) mod checkpoint_build;

#[cfg(test)]
mod base_query_tests;

mod mutation;

#[cfg(test)]
mod mutation_tests;

#[cfg(test)]
mod core_path_tests;
