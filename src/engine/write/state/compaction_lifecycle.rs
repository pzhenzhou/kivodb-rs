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
    EncoderReserve,
    Conflict,
    Deadline,
    Cancelled,
    Unsupported,
    Failure,
}

const REASONS: [(Reason, &str); 8] = [
    (Reason::NoBenefit, "no_benefit"),
    (Reason::Capacity, "capacity"),
    (Reason::EncoderReserve, "encoder_reserve"),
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
    /// Rolling charges settled over the lifetime of this history, including failures.
    pub settled_io_bytes: u64,
    /// Actual object PUT dispatches, including failed requests and manifest retries.
    pub upload_requests: u64,
    pub upload_attempt_bytes: u64,
    pub failed_build_upload_bytes: u64,
    // Writer snapshots are cumulative within one job.
    observed: [u64; 2],
    pub abandoned: u64,
    pub abandoned_rows: u64,
    pub abandoned_bytes: u64,
    pub rebased_rows: u64,
    pub rebased_bytes: u64,
    pub absorbed_rows: u64,
    pub absorbed_bytes: u64,
    pub lane_exits: u64,
    pub tail_limit: u64,
    pub catchup_budget: u64,
    pub pk_sorts: u64,
    pub catchup_time: Duration,
    pub lane_time: Duration,
    superseded_bytes: u64,
    pub retention_watchdog: u64,
    /// Block retries triggered by a checkpoint, including attempts that later abort.
    pub encoder_yields: u64,
    pub io_budget: u64,
    /// Subset of IO budget rejections that occurred during admission.
    pub admission_io_budget: u64,
    pub workspace_budget: u64,
    pub steps: u64,
    pub pauses: u64,
    pub changed_base: u64,
    pub changed_patch: u64,
    pub external_overlap: u64,
    pub lost_progress: u64,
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
    pub(super) fn sorted_pk(&mut self) {
        self.pk_sorts += 1;
    }

    pub(super) fn catchup_elapsed(&mut self, elapsed: Duration) {
        self.catchup_time += elapsed;
    }

    pub(super) fn lane_elapsed(&mut self, elapsed: Duration) {
        self.lane_time += elapsed;
    }

    pub(super) fn absorbed(&mut self, rows: u64, bytes: u64) {
        self.absorbed_rows += rows;
        self.absorbed_bytes += bytes;
        self.abandoned_rows += rows;
        self.abandoned_bytes += bytes;
        self.superseded_bytes += bytes;
    }

    pub(super) fn rebased(&mut self, rows: u64, bytes: u64) {
        self.rebased_rows += rows;
        self.rebased_bytes += bytes;
    }

    pub(super) fn lane_exit(&mut self, tail: bool) {
        self.lane_exits += 1;
        self.tail_limit += u64::from(tail);
    }

    pub(super) fn uploads(
        &mut self,
        stats: &crate::storage::analytics::file_write::UploadStats,
        failed_build: bool,
    ) {
        let [count, bytes] = self.observed;
        self.upload_requests += stats.requests.saturating_sub(count);
        self.upload_attempt_bytes += stats.attempt_bytes.saturating_sub(bytes);
        if failed_build {
            self.failed_build_upload_bytes += stats.attempt_bytes.saturating_sub(bytes);
        }
        self.observed = [stats.requests, stats.attempt_bytes];
    }

    pub(super) fn manifest(&mut self, id: &str, requests: u64, bytes: u64) {
        self.upload_requests += requests;
        self.upload_attempt_bytes += bytes;
        if let Some(job) = self.current(id) {
            job.upload_attempt_bytes[5] += bytes;
        }
    }

    pub(super) fn settle(&mut self, bytes: u64) {
        self.observed = [0; 2];
        self.settled_io_bytes = self.settled_io_bytes.saturating_add(bytes);
    }

    pub(super) fn rejected_head(
        &mut self,
        reason: crate::checkpoint::compaction::commit::Rejection,
    ) {
        use crate::checkpoint::compaction::commit::Rejection;
        match reason {
            Rejection::ChangedBase => self.changed_base += 1,
            Rejection::ChangedPatch => self.changed_patch += 1,
            Rejection::ExternalOverlap => self.external_overlap += 1,
            Rejection::LostProgress => self.lost_progress += 1,
        }
    }

    pub(super) fn record_steps(&mut self, (steps, pauses): (u64, u64), encoder_yields: u64) {
        self.encoder_yields += encoder_yields;
        self.steps += steps;
        self.pauses += pauses;
    }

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
        self.superseded_bytes = 0;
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
            EngineError::ResourceExhausted {
                resource: "checkpoint encoder reserve",
            } => Reason::EncoderReserve,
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
        if !matches!(stage, AttemptStage::Admission) {
            self.abandoned += 1;
            if let Some(job) = self.jobs.back().filter(|j| !j.installed)
                && matches!(stage, AttemptStage::Publication | AttemptStage::Commit)
            {
                self.abandoned_rows += job.output_rows;
                self.abandoned_bytes += job
                    .upload_attempt_bytes
                    .iter()
                    .sum::<u64>()
                    .saturating_sub(self.superseded_bytes);
            }
        }
        match error {
            EngineError::MaintenanceDeadline {
                phase: "compaction retention watchdog",
            } => self.retention_watchdog += 1,
            EngineError::ResourceExhausted {
                resource:
                    "compaction rolling IO budget"
                    | "compaction directory upload bytes"
                    | "compaction settlement before CAS",
            } => {
                self.io_budget += 1;
                self.admission_io_budget += u64::from(matches!(stage, AttemptStage::Admission));
            }
            EngineError::ResourceExhausted {
                resource: "physical catchup budget",
            } => self.catchup_budget += 1,
            _ if matches!(reason, Reason::Capacity) => self.workspace_budget += 1,
            _ => {}
        }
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
    fn compaction_lifecycle_distinguishes_encoder_and_budget_rejections() {
        use AttemptStage::{Admission, Encode, Upload};
        let mut totals = Lifecycle::default();
        for (stage, resource) in [
            (Admission, "compaction rolling IO budget"),
            (Admission, "compaction workspace"),
            (Encode, "checkpoint encoder reserve"),
            (Encode, "file scratch"),
            (Upload, "compaction directory upload bytes"),
        ] {
            totals.reject(stage, &EngineError::ResourceExhausted { resource });
        }
        assert_eq!(totals.encoder_yields, 0);
        assert_eq!(totals.io_budget, 2);
        assert_eq!(totals.admission_io_budget, 1);
        assert_eq!(totals.workspace_budget, 2);
        assert_eq!(
            totals.terminal_rejections().collect::<Vec<_>>(),
            [
                ("admission", "capacity", 2),
                ("encode", "capacity", 1),
                ("encode", "encoder_reserve", 1),
                ("upload", "capacity", 1),
            ]
        );
    }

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
            resume: None,
            deferred: false,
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
