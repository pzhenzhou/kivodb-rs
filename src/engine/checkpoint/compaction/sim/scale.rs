//! Rewrite cost of random upsert as the table grows.
//!
//! Every size receives the same number of updates per key, so a change of the
//! rewrite counts with size is caused by the table size, not by more updates.
use super::matrix::{Scale, simulate};
use super::model::Arm;
use super::workloads::workloads;

/// Each key receives this many puts on average.
const UPDATES_PER_KEY: usize = 4;
const BATCH_ROWS: usize = 1024;
const DEFAULT_SIZES: &str = "12500,50000,200000";

/// The scale curve. Run with `--release --ignored --nocapture`.
/// `CP_SIM_ROWS` holds comma-separated key-space sizes.
#[test]
#[ignore]
fn compaction_simulation() {
    let sizes = std::env::var("CP_SIM_ROWS").unwrap_or_else(|_| DEFAULT_SIZES.into());
    for size in sizes.split(',') {
        let id_space: u64 = size.trim().parse().expect("CP_SIM_ROWS holds integers");
        let scale = Scale {
            flushes: (id_space as usize * UPDATES_PER_KEY).div_ceil(BATCH_ROWS),
            batch_rows: BATCH_ROWS,
            id_space,
            rows_per_file: 1024,
            target_rows: 2048,
        };
        let workload = workloads(scale)
            .into_iter()
            .find(|workload| workload.name == "upsert")
            .expect("upsert workload");
        let run = simulate(&workload, Arm::Policy, scale);
        let model = &run.model;
        let cost = model.write_cost();
        let mut rows = vec![
            ("flushes", scale.flushes as f64),
            ("updates_per_key", UPDATES_PER_KEY as f64),
            ("ingested_rows", model.ingested_rows() as f64),
            ("live_rows", model.live_rows() as f64),
            ("w1_amplification", cost.amplification),
            ("published_jobs", cost.published_jobs),
        ];
        rows.extend(model.measure().fields());
        for (metric, value) in rows {
            println!("SCALE,{id_space},{metric},{value:.6}");
        }
        for (name, per_version) in [("key", false), ("version", true)] {
            let distribution = model.rewrite_distribution(per_version);
            for (statistic, value) in ["mean", "p50", "p99", "max"].iter().zip(distribution) {
                println!("SCALE,{id_space},rewrites_{name}_{statistic},{value:.6}");
            }
        }
    }
}
