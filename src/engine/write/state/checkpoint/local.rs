//! Local state survives retry rounds and is private to the publication owner.
use std::sync::{Arc, Mutex};

use crate::authority::Head;
use crate::index::IndexSnapshot;
use crate::resources::Lease;
use crate::storage::runs::RunPin;
use crate::visibility::ReadView;

pub(in crate::write) struct ConfirmedLocal {
    pub head: Head,
    pub confirmed_at: tokio::time::Instant,
    pub continuation: Mutex<LocalProgress>,
}

/// The driving task owns these counters and the staging decision. Only a
/// suspended drive leaves progress in the confirmed owner's continuation.
#[derive(Default)]
pub(in crate::write) struct LocalProgress {
    pub physical_h: u64,
    pub slices: u64,
    pub switch_races: u64,
    pub lock_yields: u64,
    pub consecutive_io_failures: usize,
    pub zero_progress_rounds: usize,
    pub directory_staged: bool,
}

impl LocalProgress {
    pub(in crate::write) fn sample(&self, state: Option<&CatchUp>) -> LocalSample {
        let completed_h = state.map_or(self.physical_h, |s| s.completed_h);
        let work = state.and_then(|s| s.work.as_ref());
        LocalSample {
            completed_h,
            pinned_source_q: work.map_or(completed_h, |w| w.source.indexed_csn()),
            completed_rev: work.map_or(completed_h, |w| w.cursor.completed_rev),
            mutation_offset: work.map_or(0, |w| w.cursor.in_rev_mutation_offset),
            slices: self.slices,
            switch_races: self.switch_races,
            lock_yields: self.lock_yields,
            consecutive_io_failures: self.consecutive_io_failures,
            zero_progress_rounds: self.zero_progress_rounds,
            directory_staged: self.directory_staged,
            advisory_failure: None,
        }
    }
}

/// Immutable observer projection at the last attempt or lookup boundary.
/// Only the driver's cursor advances work. Samples may lag during I/O.
/// The final snapshot remains available until the next publication starts.
#[derive(Clone, Debug, Default)]
pub struct LocalSample {
    pub completed_h: u64,
    pub pinned_source_q: u64,
    pub completed_rev: u64,
    pub mutation_offset: usize,
    pub slices: u64,
    pub switch_races: u64,
    pub lock_yields: u64,
    pub consecutive_io_failures: usize,
    pub zero_progress_rounds: usize,
    pub directory_staged: bool,
    pub advisory_failure: Option<crate::domain::error::EngineError>,
}

pub(in crate::write) struct CatchUp {
    pub completed_h: u64,
    pub roots: Arc<IndexSnapshot>,
    pub work: Option<InProgress>,
    pub handoff: Lease,
    pub mask_bytes: u64,
    pub _suffix: Option<Arc<crate::write::lanes::PhysicalSuffix>>,
}

pub(in crate::write) struct InProgress {
    pub source: Arc<ReadView>,
    pub delta: RunPin,
    pub cursor: CatchUpCursor,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::write) struct CatchUpCursor {
    pub completed_rev: u64,
    pub in_rev_mutation_offset: usize,
}
