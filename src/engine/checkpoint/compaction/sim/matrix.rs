//! The measurement matrix: every workload under compaction off and on.
use super::model::{Arm, JOBS_PER_FLUSH, Layout, Model, Phase, PolicyState, Workload, WriteCost};
use super::workloads::workloads;
use crate::common::config::CompactionConfig;

struct Report {
    workload: &'static str,
    arm: Arm,
    final_layout: Layout,
    average_layout: Layout,
    write: WriteCost,
    stop: Vec<(&'static str, String, f64)>,
}
impl Report {
    fn print(&self) {
        let rows = self
            .final_layout
            .fields()
            .into_iter()
            .map(|field| ("final", field))
            .chain(
                self.average_layout
                    .fields()
                    .into_iter()
                    .map(|field| ("average", field)),
            )
            .chain(
                self.write
                    .fields()
                    .into_iter()
                    .map(|field| ("write", field)),
            );
        for (scope, (metric, value)) in rows {
            println!(
                "MATRIX,{},{},{scope},{metric},{value:.6}",
                self.arm, self.workload
            );
        }
        for (scope, metric, value) in &self.stop {
            println!(
                "MATRIX,{},{},{scope},{metric},{value:.6}",
                self.arm, self.workload
            );
        }
    }
}

/// Model size and policy targets for one matrix.
#[derive(Clone, Copy)]
pub(super) struct Scale {
    pub(super) flushes: usize,
    pub(super) batch_rows: usize,
    pub(super) id_space: u64,
    pub(super) rows_per_file: usize,
    pub(super) target_rows: usize,
}

fn config(scale: Scale) -> CompactionConfig {
    policy(scale.target_rows)
}

/// The policy of every measured run, simulated or real. `CP_SIM_CONFIG`
/// overrides policy keys with TOML values separated by `;`, for example
/// `fan_in = 8; merge_base = 3`. Without an override, `target_rows` is the
/// given value.
pub(crate) fn policy(target_rows: usize) -> CompactionConfig {
    let overrides = std::env::var("CP_SIM_CONFIG").unwrap_or_default();
    let mut lines: Vec<_> = overrides
        .split(';')
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    let overridden = |key: &str| {
        lines.iter().any(|line| {
            line.split('=')
                .next()
                .is_some_and(|name| name.trim() == key)
        })
    };
    if !overridden("target_rows") {
        lines.push(format!("target_rows = {target_rows}"));
    }
    lines.push("enabled = true".into());
    ::config::Config::builder()
        .add_source(::config::File::from_str(
            &lines.join("\n"),
            ::config::FileFormat::Toml,
        ))
        .build()
        .and_then(|source| source.try_deserialize())
        .expect("CP_SIM_CONFIG holds valid compaction keys")
}

/// One simulated run: the final model and the layout averaged over flushes.
pub(super) struct Run {
    pub(super) model: Model,
    pub(super) average_layout: Layout,
}

pub(super) fn simulate(workload: &Workload, arm: Arm, scale: Scale) -> Run {
    let mut model = Model::new(config(scale), scale.rows_per_file);
    let mut policy = PolicyState::default();
    let mut sum = Layout::default();
    for batch in &workload.batches {
        model.flush(&batch.operations);
        if arm == Arm::Policy {
            if batch.pause_after {
                model.drain(&mut policy);
            } else {
                for _ in 0..JOBS_PER_FLUSH {
                    if !model.compact_once(Phase::Writing, &mut policy) {
                        break;
                    }
                }
            }
        }
        sum.add(&model.measure());
    }
    if arm == Arm::Policy {
        model.drain(&mut policy);
    }
    Run {
        model,
        average_layout: sum.divided(workload.batches.len()),
    }
}

fn run(workload: &Workload, arm: Arm, scale: Scale) -> Report {
    let run = simulate(workload, arm, scale);
    Report {
        workload: workload.name,
        arm,
        final_layout: run.model.measure(),
        average_layout: run.average_layout,
        write: run.model.write_cost(),
        stop: run.model.stop_fields(),
    }
}

fn matrix(scale: Scale, print: bool) -> Vec<Report> {
    let mut reports = Vec::new();
    for workload in workloads(scale) {
        for arm in [Arm::Off, Arm::Policy] {
            let report = run(&workload, arm, scale);
            if print {
                report.print();
            }
            reports.push(report);
        }
    }
    reports
}

#[test]
fn simulated_workloads_keep_compaction_invariants() {
    let reports = matrix(
        Scale {
            flushes: 24,
            batch_rows: 256,
            id_space: 3000,
            rows_per_file: 128,
            target_rows: 256,
        },
        false,
    );
    let published = |name: &str| {
        reports
            .iter()
            .find(|report| report.workload == name && report.arm == Arm::Policy)
            .expect("policy report")
            .write
            .published_jobs
    };
    // Overlapping and delete-heavy workloads must exercise publication.
    for name in ["late", "upsert", "delete", "partition"] {
        assert!(published(name) > 0.0, "{name} published no compaction job");
    }
}

/// The measurement matrix. Run with `--release --ignored --nocapture`.
#[test]
#[ignore]
fn compaction_matrix() {
    matrix(
        Scale {
            flushes: 200,
            batch_rows: 1024,
            id_space: 50_000,
            rows_per_file: 1024,
            target_rows: 2048,
        },
        true,
    );
}
