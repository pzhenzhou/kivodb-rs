//! Per-history totals. One selection can reject many sets but admit at most one build.
use std::time::Duration;

use crate::checkpoint::LocalReady;
use crate::checkpoint::compaction::plan::{Rejection, Rejections};
use crate::checkpoint::compaction::{AttemptStage, select};
use crate::domain::error::EngineError;
use crate::object_store::ObjectError;

const STAGES: [(AttemptStage, &str); 8] = [
    (AttemptStage::Admission, "admission"),
    (AttemptStage::Merge, "merge"),
    (AttemptStage::Allowance, "allowance"),
    (AttemptStage::Encode, "encode"),
    (AttemptStage::Verify, "verify"),
    (AttemptStage::Upload, "upload"),
    (AttemptStage::Commit, "commit"),
    (AttemptStage::Publication, "publication"),
];

#[derive(Clone, Copy)]
enum Reason {
    NoBenefit,
    Capacity,
    Conflict,
    Deadline,
    Cancelled,
    Unsupported,
    Failure,
}

const REASONS: [(Reason, &str); 7] = [
    (Reason::NoBenefit, "no_benefit"),
    (Reason::Capacity, "capacity"),
    (Reason::Conflict, "conflict"),
    (Reason::Deadline, "deadline"),
    (Reason::Cancelled, "cancelled"),
    (Reason::Unsupported, "unsupported"),
    (Reason::Failure, "failure"),
];

/// Completed local builds. Publication augments the same record.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Job {
    pub publication: String,
    pub reason: &'static str,
    pub input_rows: u64,
    pub output_rows: u64,
    pub live_overlap: bool,
    pub read_gain: f64,
    pub queue_us: u64,
    pub remap_us: u64,
    pub cas_us: u64,
    pub switch_us: u64,
    /// Base, patch, PK delta, PK shard, metadata, manifest.
    pub upload_attempt_bytes: [u64; 6],
    pub installed: bool,
    #[serde(skip)]
    pub(super) start: [u64; 3],
}

/// Monotonic counters since the table opened. Physical work counts completed
/// local bundles even if the parent later changes before installation.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Lifecycle {
    jobs: imbl::Vector<std::sync::Arc<Job>>,
    jobs_evicted: u64,
    pub selected: u64,
    /// Selected plans by trigger, in overlap, dead rows and small files order.
    pub selected_by_reason: [u64; 3],
    pub no_candidate: u64,
    pub builds: u64,
    pub builds_completed: u64,
    pub publications: u64,
    /// Same-C descriptor jobs have separate totals. They move no rows.
    pub ordinal_builds_completed: u64,
    pub ordinal_publications: u64,
    pub ordinal_encoded_bytes: u64,
    pub input_files: u64,
    pub output_files: u64,
    pub moved_rows: u64,
    pub encoded_bytes: u64,
    /// Completed physical pauses, including releases after failed publication.
    pub index_pause_count: u64,
    pub index_pause_total_us: u64,
    pub index_pause_max_us: u64,
    selection: Rejections,
    canonical: u64,
    policy: u64,
    terminal: [[u64; REASONS.len()]; STAGES.len()],
}

impl Lifecycle {
    pub fn jobs(&self) -> impl DoubleEndedIterator<Item = &Job> + ExactSizeIterator {
        self.jobs.iter().map(|job| job.as_ref())
    }

    pub fn jobs_evicted(&self) -> u64 {
        self.jobs_evicted
    }

    pub(super) fn push(&mut self, job: Job) {
        if self.jobs.len() >= 64 {
            self.jobs.pop_front();
            self.jobs_evicted += 1;
        }
        self.jobs.push_back(std::sync::Arc::new(job));
    }

    pub(super) fn current(&mut self, id: &str) -> Option<&mut Job> {
        self.jobs
            .back_mut()
            .filter(|j| j.publication == id)
            .map(std::sync::Arc::make_mut)
    }

    /// The work owner tracks starts separately from the policy snapshot.
    pub(super) fn snapshot(&self, builds: u64) -> Self {
        Self {
            builds,
            ..self.clone()
        }
    }

    pub(super) fn ordinal_installed(&mut self) {
        self.ordinal_publications += 1;
    }

    pub(super) fn ordinal_built(&mut self, report: &LocalReady) {
        self.ordinal_builds_completed += 1;
        self.ordinal_encoded_bytes += report.utilization.artifact_bytes;
    }

    pub(super) fn installed(&mut self) {
        self.publications += 1;
    }

    pub(super) fn check(&mut self, pass: &select::Selection) {
        if let Some(candidate) = &pass.candidate {
            use crate::checkpoint::compaction::plan::Reason as Trigger;
            self.selected_by_reason[match candidate.reason {
                Trigger::Overlap => 0,
                Trigger::DeadRows => 1,
                Trigger::SmallFiles => 2,
            }] += 1;
            self.selected += 1;
        } else {
            self.no_candidate += 1;
        }
        self.selection.absorb(&pass.rejections);
        self.canonical += pass.canonical_rejections;
        self.policy += pass.policy_exclusions;
    }

    pub(super) fn built(&mut self, report: &LocalReady) {
        self.builds_completed += 1;
        if let Some(evidence) = &report.compaction {
            self.input_files += evidence.input_files as u64;
            self.output_files += evidence.output_files as u64;
        }
        self.moved_rows += report.utilization.winners;
        self.encoded_bytes += report.utilization.artifact_bytes;
    }

    pub(super) fn reject(&mut self, stage: AttemptStage, error: &EngineError) {
        let reason = match error {
            EngineError::CompactionNoBenefit => Reason::NoBenefit,
            EngineError::CheckpointCapacity { .. }
            | EngineError::ResourceExhausted { .. }
            | EngineError::ReservationRejected(_)
            | EngineError::Object(ObjectError::ResourceExhausted) => Reason::Capacity,
            EngineError::Conflict { .. } | EngineError::PublicationExcluded { .. } => {
                Reason::Conflict
            }
            EngineError::MaintenanceDeadline { .. } | EngineError::AdmissionTimeout { .. } => {
                Reason::Deadline
            }
            EngineError::Closed | EngineError::Cancelled | EngineError::Dropped => {
                Reason::Cancelled
            }
            EngineError::Unsupported { .. } => Reason::Unsupported,
            _ => Reason::Failure,
        };
        self.terminal[stage as usize][reason as usize] += 1;
    }

    pub(super) fn released(&mut self, elapsed: Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.index_pause_count += 1;
        self.index_pause_total_us = self.index_pause_total_us.saturating_add(us);
        self.index_pause_max_us = self.index_pause_max_us.max(us);
    }

    /// Nonzero terminal counts by stage and reason. Pending retries are excluded.
    pub fn terminal_rejections(&self) -> impl Iterator<Item = (&'static str, &'static str, u64)> {
        STAGES.into_iter().flat_map(move |(stage, name)| {
            REASONS.into_iter().filter_map(move |(reason, label)| {
                let n = self.terminal[stage as usize][reason as usize];
                (n != 0).then_some((name, label, n))
            })
        })
    }

    /// Disjoint causes, preserving the original last-pass aggregate counters.
    pub fn selection_rejections(&self) -> impl Iterator<Item = (&'static str, u64)> {
        use Rejection::*;
        Rejection::ALL
            .map(|reason| {
                let n = self.selection.count(reason);
                match reason {
                    Empty => ("empty", n),
                    Incompatible => ("incompatible", n),
                    InputBytes => ("input_bytes", n),
                    DeadRatio => ("dead_ratio", n),
                    Unbalanced => ("unbalanced", n),
                    Boundaries => ("boundaries", n),
                    OutputCapacity => ("output_capacity", n),
                    MoreOutputs => ("projected_outputs", n - self.canonical),
                    NoOverlap => ("no_overlap", n),
                    ReadGain => ("read_gain", n),
                    Excluded => ("failed_plan", n - self.policy),
                    MovedRows => ("moved_rows", n),
                }
            })
            .into_iter()
            .chain([("canonical_floor", self.canonical), ("policy", self.policy)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_lifecycle_preserves_disjoint_causes_and_high_water() {
        let mut rejections = Rejections::default();
        for reason in [
            Rejection::MoreOutputs,
            Rejection::MoreOutputs,
            Rejection::Excluded,
            Rejection::Excluded,
            Rejection::MovedRows,
        ] {
            rejections.add(reason);
        }
        let pass = select::Selection {
            quiet: false,
            candidate: None,
            max_fanout: 0,
            examined: 5,
            capacity_conflict: false,
            dead_waiting: false,
            rejections,
            canonical_rejections: 1,
            policy_exclusions: 1,
        };
        let mut totals = Lifecycle::default();
        for micros in [50, 10] {
            totals.check(&pass);
            totals.released(Duration::from_micros(micros));
        }
        let causes: std::collections::BTreeMap<_, _> = totals.selection_rejections().collect();
        for cause in [
            "canonical_floor",
            "projected_outputs",
            "failed_plan",
            "policy",
            "moved_rows",
        ] {
            assert_eq!(causes[cause], 2);
        }
        assert_eq!(causes.values().sum::<u64>(), 10);
        assert_eq!(
            (
                totals.index_pause_count,
                totals.index_pause_total_us,
                totals.index_pause_max_us
            ),
            (2, 60, 50)
        );
        totals.reject(AttemptStage::Allowance, &EngineError::CompactionNoBenefit);
        totals.reject(AttemptStage::Encode, &EngineError::CompactionNoBenefit);
        assert_eq!(
            totals.terminal_rejections().collect::<Vec<_>>(),
            [("allowance", "no_benefit", 1), ("encode", "no_benefit", 1)]
        );
    }
}
