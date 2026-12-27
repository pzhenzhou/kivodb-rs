//! Checkpoint measurements. Samples never authorize a transition.
use std::time::Duration;

use crate::common::identity::{CommitPoint, TableHistory};
use crate::domain::error::EngineError;
use crate::object_store::ObjectError;
use crate::storage::analytics::file_write::UploadStats;
use crate::write::checkpoint_round::{CheckpointSample, OrphanDiagnostic, OrphanSummary, Step};

/// Cumulative checkpoint counters and the last orphan diagnostic. Samples and
/// logs read them; no protocol decision does.
#[derive(Default)]
pub(in crate::write) struct Stats {
    upload_diagnostic: Option<OrphanDiagnostic>,
    builds: u64,
    local_read_bytes: u64,
    cleaned_bytes: u64,
    upload_attempt_bytes: u64,
    attempts_by_class: [u64; 6],
    data_files: u64,
    shredded_data_files: u64,
    shred_workspace_skips: u64,
    build_queue: Duration,
    upload_cpu_queue: Duration,
    upload_admission_wait: Duration,
    prepare_install_cpu_queue: Duration,
    orphan_rounds: u64,
    possible_orphan_bytes: u64,
    last_orphan: Option<OrphanDiagnostic>,
}

impl Stats {
    pub(in crate::write) fn record_freeze_stats(
        &mut self,
        stats: &UploadStats,
        history: &TableHistory,
        id: &str,
    ) {
        self.local_read_bytes += stats.read_bytes;
        self.upload_attempt_bytes += stats.attempt_bytes;
        for (total, bytes) in self
            .attempts_by_class
            .iter_mut()
            .zip(stats.attempts_by_class)
        {
            *total += bytes;
        }
        self.upload_admission_wait += Duration::from_micros(stats.admission_wait_us);
        self.data_files += stats.data_files;
        self.shredded_data_files += stats.shredded_data_files;
        self.shred_workspace_skips += stats.shred_workspace_skips;
        self.upload_diagnostic = Some(OrphanDiagnostic {
            identity: history.clone(),
            publication_id: id.into(),
            prefix: format!("rust-analytics-1/checkpoint/{id}"),
            attempted_objects: stats.objects,
            possible_bytes: stats.bytes,
            last_key: stats.last_key.clone(),
            outcome_unknown: false,
        });
    }

    pub(in crate::write) fn record_upload_object(&mut self, key: &str, bytes: u64) {
        if let Some(d) = &mut self.upload_diagnostic {
            d.attempted_objects += 1;
            d.possible_bytes = d.possible_bytes.saturating_add(bytes);
            d.last_key = key.into();
        }
    }

    pub(in crate::write) fn record_upload_attempt_bytes(&mut self, bytes: u64) {
        self.upload_attempt_bytes += bytes;
        self.attempts_by_class[5] += bytes;
    }

    pub(super) fn finish_upload(
        &mut self,
        dispatched: bool,
        result: &Result<CommitPoint, EngineError>,
    ) -> Option<(OrphanDiagnostic, bool)> {
        let mut diagnostic = None;
        if result.is_err() && !dispatched {
            if let Some(mut orphan) = self.upload_diagnostic.take() {
                orphan.outcome_unknown = matches!(
                    result,
                    Err(EngineError::RemotePublication {
                        source: ObjectError::OutcomeUnknown(_)
                            | ObjectError::Unclassified { writing: true, .. },
                        ..
                    })
                );
                self.orphan_rounds = self.orphan_rounds.saturating_add(1);
                self.possible_orphan_bytes = self
                    .possible_orphan_bytes
                    .saturating_add(orphan.possible_bytes);
                diagnostic = Some((orphan.clone(), self.last_orphan.is_some()));
                self.last_orphan = Some(orphan);
            }
        } else {
            self.upload_diagnostic = None;
        }
        diagnostic
    }

    /// Finalize a completed publication task and collect diagnostics / cleanup work.
    pub(in crate::write) fn orphan_summary(&self, compacting: bool) -> OrphanSummary {
        OrphanSummary {
            compacting,
            last_orphan: self.last_orphan.clone(),
            orphan_rounds: self.orphan_rounds,
            possible_orphan_bytes: self.possible_orphan_bytes,
        }
    }

    pub(super) fn build_started(&mut self, queued: Option<std::time::Instant>) {
        self.builds += 1;
        if let Some(at) = queued {
            self.build_queue += at.elapsed();
        }
    }

    pub(super) fn cleaned(&mut self, bytes: u64) {
        self.cleaned_bytes = self.cleaned_bytes.saturating_add(bytes);
    }

    pub(super) fn cpu_wait(&mut self, step: Step, elapsed: Duration) {
        match step {
            Step::Upload => self.upload_cpu_queue += elapsed,
            Step::PrepareInstall => self.prepare_install_cpu_queue += elapsed,
            _ => {}
        }
    }

    pub(super) fn totals(&self, phase: crate::api::CheckpointPhase) -> CheckpointSample {
        CheckpointSample {
            builds: self.builds,
            local_read_bytes: self.local_read_bytes,
            cleaned_bytes: self.cleaned_bytes,
            upload_attempt_bytes: self.upload_attempt_bytes,
            attempts_by_class: self.attempts_by_class,
            data_files: self.data_files,
            shredded_data_files: self.shredded_data_files,
            shred_workspace_skips: self.shred_workspace_skips,
            phase,
            build_queue: self.build_queue,
            upload_cpu_queue: self.upload_cpu_queue,
            upload_admission_wait: self.upload_admission_wait,
            prepare_install_cpu_queue: self.prepare_install_cpu_queue,
            cut_endpoint: Duration::ZERO,
            prepare_columns: Duration::ZERO,
            prepare_columns_files: 0,
            prepare_columns_blocks: 0,
            prepare_columns_new_rows: 0,
            prepare_columns_carried_rows: 0,
            prepare_columns_read_decode_us: 0,
            prepare_columns_encode_us: 0,
            prepare_columns_jobs_wait_us: 0,
            prepare_columns_rejected_files: 0,
            prepare_columns_rejected_us: 0,
            prepare_columns_dense_rejections: 0,
            prepare_columns_density_rejections: 0,
            sort_winners: Duration::ZERO,
            data_encode: Duration::ZERO,
            upload_files: Duration::ZERO,
            freeze: Duration::ZERO,
            compaction_queue: Duration::ZERO,
            physical_remap: Duration::ZERO,
            current_cas: Duration::ZERO,
            local_switch: Duration::ZERO,
            advancing_index_pause_count: 0,
            advancing_index_pause_total_us: 0,
            advancing_index_pause_max_us: 0,
            catch_up_switch_races: 0,
            priority_pool_pressure_count: 0,
            priority_delta_revisions_total: 0,
            priority_delta_revisions_max: 0,
            priority_lookup_us: 0,
            priority_rebind_us: 0,
            priority_cpu_queue_us: 0,
            priority_release_roots_us: 0,
            overlay_rebase: Duration::ZERO,
            exact_prepare: Duration::ZERO,
            exact_shard_upload: Duration::ZERO,
            exact_install: Duration::ZERO,
            exact_shards_rewritten: 0,
            exact_shard_max_upload: Duration::ZERO,
            exact_shard_max_bytes: 0,
            exact_shard_total_bytes: 0,
            local: Default::default(),
            last_remote_error: None,
            publication_id: None,
            publication_age: None,
            pause_age: None,
            attempts: 0,
            target: None,
            waiting_for_workspace: false,
            utilization: Default::default(),
            failure: None,
            local_directory: None,
            cleanup_failure: None,
            cleanup_debt_bytes: 0,
        }
    }
}
