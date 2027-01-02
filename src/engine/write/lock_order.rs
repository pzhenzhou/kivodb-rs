//! Centralized cross-subsystem lock-ordering contract and invariants for `write`.
//!
//! Every mutex in `src/engine/write` is a short-lived `std::sync::Mutex` and is
//! never held across an `.await`, object-store I/O, or blocking file I/O.
//!
//! # Lock Acquisition Hierarchy (Strict Partial-to-Total Order)
//!
//! When a code path holds more than one mutex concurrently, it MUST acquire
//! locks strictly in ascending [`LockRank`] order (lower rank outer, higher
//! rank inner). Releasing a lock before acquiring a lower-ranked lock is valid
//! and preferred whenever atomicity across both locks is unnecessary.
//!
//! ```text
//! Rank  0: ResourcesLedger    WriteService::resources (crate::resources::Ledger)
//! Rank  1: SchedulerQueue     WriteService::{index_lane, checkpoint_lane, maintenance_lane}
//! Rank  2: TableGate          Table::gate (foreground admission & close gate)
//! Rank  3: TablePublication   Table::publication (RunStore, last_write, ReadView/index)
//! Rank  4: TableCheckpoint    Table::checkpoint (checkpoint lane Round & pending CAS)
//! Rank  5: CompactionPolicy   Table::compaction (COW Arc<compaction_state::State> pointer swap)
//! Rank  6: CompactionWork     compaction_state::Work (per-history compaction build stage)
//! Rank  7: CompactionQueue    WriteService::compaction_queue (service-wide ready queue)
//! Rank  8: TableMaintenance   Table::maintenance (reclaim, retries, consumers, retired debt)
//! Rank  9: TableBacklog       Table::backlog (admission backpressure & WAL byte sample)
//! Rank 10: TableGarbage       Table::garbage (optional GC turn state)
//! Rank 11: ExactMaintenance   WriteService::exact_maintenance (exact PK rewrite requests)
//! Rank 12: TableLeaf          Leaf mutexes that NEVER acquire another write mutex:
//!                             query registries, protection registry state, TableRegistry::tables, Table::{pk_source, operation_source,
//!                             file_writers, checkpoint_writers},
//!                             checkpoint_state::PendingPublication::fence, checkpoint_build::Ready::state,
//!                             operation_id::State, Lease::claims
//! ```
//!
//! Suffix credit moves use only the claim lists. Merge drains its owned
//! input. Drop nonempty leases and shrink reservations after releasing
//! TablePublication and TableCheckpoint. Both operations take ResourcesLedger.
//!
//! # Cross-Subsystem Resource-Wait Invariants
//!
//! - **N6 (No Handoff / Q Workspace Wait Cycle)**:
//!   - Foreground indexing (`Q`) borrows workspace strictly from `WriteService::q_workspace`.
//!   - Background analytics publication rebase borrows workspace strictly from
//!     `WriteService::handoff_workspace` (a separate pre-reserved pool).
//!   - Checkpoint directory tree lookups and builds borrow workspace strictly from
//!     `WriteService::directory_workspace` (a separate pre-reserved pool), so remote
//!     directory I/O never blocks foreground `Q` indexing.
//!   - Both paths drop `Table::publication` and `Table::checkpoint` before awaiting
//!     a pause, rebase, or workspace reservation.
//! - **E1 (No Encoding Slot Contention Under Table Locks)**:
//!   - Checkpoint and compaction builders acquire encoding slots via
//!     `crate::resources::encoding::admit` strictly outside all `Table::*` and
//!     `WriteService::*` mutexes.
//! - **Producer Notification Discipline**:
//!   - Producers (`worker`, `backlog`, `publication::install`, `maintenance`) always
//!     drop `Table::publication`, `Table::checkpoint`, `Table::maintenance`, and
//!     `Table::backlog` before calling `{index,checkpoint,maintenance}_lane.request` (`Rank 1`).

/// Strict total lock-acquisition rank across foreground write and background
/// maintenance subsystems. Lower rank MUST be acquired before higher rank.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
#[allow(dead_code)]
pub(super) enum LockRank {
    ResourcesLedger = 0,
    SchedulerQueue = 1,
    TableGate = 2,
    TablePublication = 3,
    TableCheckpoint = 4,
    CompactionPolicy = 5,
    CompactionWork = 6,
    CompactionQueue = 7,
    TableMaintenance = 8,
    TableBacklog = 9,
    TableGarbage = 10,
    ExactMaintenance = 11,
    TableLeaf = 12,
}

/// Every documented nested lock acquisition `(outer, inner, site)` across
/// `src/engine/write`. Adding a new nested lock pair requires validating its
/// rank here first.
#[cfg(test)]
const DOCUMENTED_NESTINGS: &[(LockRank, LockRank, &str)] = &[
    (
        LockRank::TableGate,
        LockRank::TableLeaf,
        "WriteTable::begin_drop -> stop_table_queries",
    ),
    (
        LockRank::TableMaintenance,
        LockRank::TableLeaf,
        "publication::install authority swap",
    ),
    (
        LockRank::ResourcesLedger,
        LockRank::TableLeaf,
        "Lease::resize, resize_retained and Lease::shrink",
    ),
    (
        LockRank::ResourcesLedger,
        LockRank::TableGate,
        "admission & analytics::reserve_index_nodes",
    ),
    (
        LockRank::SchedulerQueue,
        LockRank::TablePublication,
        "IndexLane::run re-check",
    ),
    (
        LockRank::SchedulerQueue,
        LockRank::TableCheckpoint,
        "CheckpointLane::kick dispatch",
    ),
    (
        LockRank::SchedulerQueue,
        LockRank::TableMaintenance,
        "MaintenanceLane::request dispatch",
    ),
    (
        LockRank::TableGate,
        LockRank::TablePublication,
        "table::pin / progress::resolve_operation / compaction::schedule::request",
    ),
    (
        LockRank::TableGate,
        LockRank::CompactionWork,
        "compaction::schedule::request",
    ),
    (
        LockRank::TableGate,
        LockRank::TableMaintenance,
        "compaction::schedule::request",
    ),
    (
        LockRank::TableGate,
        LockRank::TableBacklog,
        "backlog::backlog_sample / admission::submit",
    ),
    (
        LockRank::TableGate,
        LockRank::TableGarbage,
        "garbage::start_gc",
    ),
    (
        LockRank::TableGate,
        LockRank::TableLeaf,
        "analytics::file_writer / analytics::tree_scheduler",
    ),
    (
        LockRank::TablePublication,
        LockRank::TableCheckpoint,
        "publication::install / progress::progress / progress::await_checkpoint",
    ),
    (
        LockRank::TablePublication,
        LockRank::TableMaintenance,
        "maintenance::admission_sample / maintenance::retain_wal / publication::install",
    ),
    (
        LockRank::TablePublication,
        LockRank::TableLeaf,
        "progress::resolve_operation / indexing::resume / indexing::publish / recovery",
    ),
    (
        LockRank::TableCheckpoint,
        LockRank::TableLeaf,
        "publication::install splits suffix credit",
    ),
    (
        LockRank::TableCheckpoint,
        LockRank::CompactionPolicy,
        "compaction::work::handoff",
    ),
    (
        LockRank::TableCheckpoint,
        LockRank::CompactionWork,
        "compaction::work::handoff",
    ),
    (
        LockRank::CompactionPolicy,
        LockRank::CompactionWork,
        "compaction::work::handoff",
    ),
    (
        LockRank::CompactionWork,
        LockRank::TableMaintenance,
        "compaction::schedule::request",
    ),
];

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    struct OrderTracker {
        held: Vec<LockRank>,
    }

    impl OrderTracker {
        fn new() -> Self {
            Self { held: Vec::new() }
        }

        fn acquire(&mut self, next: LockRank) -> Result<(), String> {
            if let Some(&top) = self.held.last()
                && next <= top
            {
                return Err(format!(
                    "lock-order inversion: attempted to acquire {next:?} while holding {top:?}"
                ));
            }
            self.held.push(next);
            Ok(())
        }

        fn release(&mut self, rank: LockRank) {
            let popped = self.held.pop();
            assert_eq!(popped, Some(rank), "locks must unwind in LIFO order");
        }
    }

    #[test]
    fn documented_nestings_follow_strict_rank_order() {
        for &(outer, inner, site) in DOCUMENTED_NESTINGS {
            assert!(
                outer < inner,
                "documented nesting at {site} violates lock order: {outer:?} -> {inner:?}"
            );
        }
    }

    #[test]
    fn lock_tracker_accepts_documented_chains_and_rejects_inversions() {
        // Valid multi-subsystem chains observed in production.
        let valid_chains: &[&[LockRank]] = &[
            &[LockRank::ResourcesLedger, LockRank::TableGate],
            &[LockRank::ResourcesLedger, LockRank::TableLeaf],
            &[
                LockRank::TablePublication,
                LockRank::TableCheckpoint,
                LockRank::TableMaintenance,
                LockRank::TableLeaf,
            ],
            &[LockRank::SchedulerQueue, LockRank::TablePublication],
            &[
                LockRank::TableGate,
                LockRank::TablePublication,
                LockRank::TableCheckpoint,
                LockRank::CompactionPolicy,
                LockRank::CompactionWork,
                LockRank::TableMaintenance,
            ],
            &[
                LockRank::TableGate,
                LockRank::TablePublication,
                LockRank::TableLeaf,
            ],
            &[LockRank::TableGate, LockRank::TableBacklog],
            &[LockRank::TableGate, LockRank::TableGarbage],
        ];
        for chain in valid_chains {
            let mut tracker = OrderTracker::new();
            for &rank in *chain {
                tracker
                    .acquire(rank)
                    .expect("documented chain must succeed");
            }
            for &rank in chain.iter().rev() {
                tracker.release(rank);
            }
        }

        // Forbidden inversions and same-rank re-entrancy.
        let invalid_pairs = [
            (LockRank::TablePublication, LockRank::SchedulerQueue),
            (LockRank::TableCheckpoint, LockRank::TablePublication),
            (LockRank::TableMaintenance, LockRank::TablePublication),
            (LockRank::TableBacklog, LockRank::TableGate),
            (LockRank::TableGarbage, LockRank::TableGate),
            (LockRank::CompactionWork, LockRank::TableCheckpoint),
            (LockRank::TableLeaf, LockRank::TableGate),
            (LockRank::TableLeaf, LockRank::ResourcesLedger),
            (LockRank::TablePublication, LockRank::TablePublication),
            (LockRank::TableGate, LockRank::ResourcesLedger),
        ];
        for (outer, inner) in invalid_pairs {
            let mut tracker = OrderTracker::new();
            tracker.acquire(outer).unwrap();
            assert!(
                tracker.acquire(inner).is_err(),
                "inversion {outer:?} -> {inner:?} must be rejected"
            );
            tracker.release(outer);
        }
    }

    #[test]
    fn write_production_code_uses_no_async_mutex() {
        fn visit(dir: &Path, violations: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).expect("read write directory") {
                let path = entry.expect("dir entry").path();
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if path.is_dir() {
                    if name == "tests" || name == "test_suites" || name.ends_with("_tests") {
                        continue;
                    }
                    visit(&path, violations);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    if name.ends_with("_tests.rs")
                        || name == "tests.rs"
                        || name == "install_window.rs"
                        || name == "lock_order.rs"
                        || name.contains("_measure_")
                    {
                        continue;
                    }
                    let source = std::fs::read_to_string(&path).expect("read source file");
                    let prod = source.split("#[cfg(test)]").next().unwrap_or(&source);
                    if prod.contains("tokio::sync::Mutex") {
                        violations.push(path.display().to_string());
                    }
                }
            }
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine/write");
        let mut violations = Vec::new();
        visit(&root, &mut violations);
        assert!(
            violations.is_empty(),
            "production files in src/engine/write must not use tokio::sync::Mutex: {violations:?}"
        );
    }
}
