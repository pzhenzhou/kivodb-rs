//! Bounded deterministic enumeration. Scores are estimates, not latency claims.
use std::sync::Arc;

use tokio::time::Instant;

use super::catalog::{Catalog, Entry};
use super::fanout::{self, Segment};
use super::plan::{self, Candidate, Evaluation, PlanIdentity, Reason, Rejection, Rejections};
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;

pub(crate) struct Selection {
    pub quiet: bool,
    pub candidate: Option<Candidate>,
    pub max_fanout: usize,
    pub examined: usize,
    pub capacity_conflict: bool,
    pub dead_waiting: bool,
    pub rejections: Rejections,
    pub canonical_rejections: u64,
    pub policy_exclusions: u64,
}

/// Estimate encoded input and output, file metadata and the relocation IPC.
/// The cluster minimum approximates key width. Each live row also carries
/// three UInt64s, three variable offsets, the delete bit and the new address.
fn cost(
    inputs: &[Arc<Entry>],
    outputs: usize,
    exact: crate::directory::checkpoint::RelocationCost,
) -> (f64, u64, u64) {
    let mut base = 0.0;
    let mut metadata = 0.0;
    let mut delta = 0.0;
    for file in inputs {
        let data = file.state.data();
        base += file.bytes() as f64 + file.live_bytes();
        metadata += data.metadata().length() as f64;
        let width = 2 * file.bounds().0.len()
            + data.file_id().len()
            + 3 * size_of::<u64>()
            + 3 * size_of::<i32>();
        delta += file.live() as f64 * (width as f64 + 1.0 / u8::BITS as f64);
    }
    let relocation = exact.bytes(delta).ceil();
    let metadata = (metadata * (1.0 + outputs as f64 / inputs.len() as f64)).ceil();
    // Refill once for rewritten live data. Include the PK delta even when no
    // shard rolls over, and the previous snapshot when rollover is due.
    let refill = inputs.iter().map(|file| file.live_bytes()).sum::<f64>();
    (
        base + metadata + relocation + refill,
        relocation as u64,
        metadata as u64,
    )
}

#[derive(Clone, Copy)]
pub(crate) struct Limits<'a> {
    pub config: &'a CompactionConfig,
    pub quiet: bool,
    pub canonical_target: u64,
    pub exact: crate::directory::checkpoint::RelocationCost,
}

#[cfg(test)]
pub(crate) fn test_limits(config: &CompactionConfig, quiet: bool) -> Limits<'_> {
    Limits {
        config,
        quiet,
        canonical_target: config.target_bytes,
        exact: Default::default(),
    }
}

#[cfg(test)]
pub(crate) fn evaluate(
    inputs: Vec<Arc<Entry>>,
    files: &[Arc<Entry>],
    config: &CompactionConfig,
    threshold: usize,
    optional: bool,
) -> Result<Evaluation, EngineError> {
    evaluate_set(
        inputs,
        files,
        test_limits(config, false),
        threshold,
        optional,
        &fanout::scan(files, config.max_boundaries)?,
        &mut 0,
    )
}

fn evaluate_set(
    inputs: Vec<Arc<Entry>>,
    files: &[Arc<Entry>],
    limits: Limits<'_>,
    threshold: usize,
    optional: bool,
    catalog: &[Segment],
    canonical_rejections: &mut u64,
) -> Result<Evaluation, EngineError> {
    let Limits {
        config,
        canonical_target,
        ..
    } = limits;
    let rejected = |rejection| Ok(Evaluation::Rejected(rejection));
    if inputs.is_empty() {
        return rejected(Rejection::Empty);
    }
    let first = inputs[0].state.data();
    if inputs.iter().any(|entry| {
        let data = entry.state.data();
        data.schema() != first.schema()
            || data.layout_version() != first.layout_version()
            || data.comparator() != first.comparator()
    }) {
        return rejected(Rejection::Incompatible);
    }
    let input_bytes = inputs
        .iter()
        .try_fold(0u64, |sum, f| sum.checked_add(f.bytes()))
        .ok_or_else(|| checkpoint::corrupt("compaction input size overflow"))?;
    if input_bytes > config.input_bytes {
        return rejected(Rejection::InputBytes);
    }
    if inputs.len() == 1 {
        if !inputs[0].purge(config) {
            return rejected(Rejection::DeadRatio);
        }
    } else if inputs.iter().any(|f| f.live() == 0) || !plan::balanced(&inputs, config.merge_base) {
        return rejected(Rejection::Unbalanced);
    }
    if plan::exceeds_outputs(&inputs, canonical_target) {
        *canonical_rejections += 1;
        return rejected(Rejection::MoreOutputs);
    }
    let protected = fanout::gaps(&inputs, files);
    let mut cuts: Vec<_> = protected.iter().map(|gap| gap.max.clone()).collect();
    if optional {
        let min = inputs
            .iter()
            .filter(|f| f.live() > 0)
            .map(|f| f.bounds().0)
            .min();
        let max = inputs
            .iter()
            .filter(|f| f.live() > 0)
            .map(|f| f.bounds().1)
            .max();
        if let (Some(min), Some(max)) = (min, max) {
            for file in files
                .iter()
                .filter(|f| f.live() > 0 && !inputs.iter().any(|i| i.key == f.key))
            {
                for bound in [file.bounds().0, file.bounds().1] {
                    if min < bound && bound < max {
                        cuts.push(bound.to_vec());
                    }
                    if cuts.len() > config.max_boundaries {
                        return rejected(Rejection::Boundaries);
                    }
                }
            }
        }
    }
    cuts.sort();
    cuts.dedup();
    let estimated = match plan::estimate(&inputs, &cuts, config) {
        Ok(outputs) => outputs,
        Err(EngineError::ResourceExhausted {
            resource: "compaction estimated outputs",
        }) => return rejected(Rejection::OutputCapacity),
        Err(error) => return Err(error),
    };
    if estimated.len() > inputs.len() {
        return rejected(Rejection::MoreOutputs);
    }
    let horizon = config.reference_ranges as f64;
    let metadata = inputs
        .iter()
        .map(|file| file.state.data().metadata().length() as f64)
        .sum::<f64>();
    let mut urgent = false;
    let (reason, gain, saved) = if inputs.len() == 1 {
        let file = &inputs[0];
        let dead = (file.bytes() as f64 - file.live_bytes()).max(0.0);
        // Reclaim one copy. The descriptor survives a partial purge.
        let removed = if file.live() == 0 { metadata } else { 0.0 };
        (
            Reason::DeadRows,
            file.deleted() as f64 / file.rows() as f64,
            dead * (1.0 + horizon) + removed * horizon,
        )
    } else {
        if inputs.len() < threshold {
            return rejected(Rejection::NoOverlap);
        }
        urgent = fanout::relieves_warning(&inputs, catalog, config.warn_fanout);
        if !limits.quiet && !urgent && !plan::homogeneous(&inputs, config) {
            return rejected(Rejection::Incompatible);
        }
        let segments = fanout::scan(&inputs, config.max_boundaries)?;
        let mut mass = fanout::Mass::default();
        for cell in &segments {
            mass.add(cell.weight, cell.fanout);
        }
        // A narrow range reads the weighted fanout of input files, then
        // one output. Packing alone avoids only fixed descriptor work.
        let overlap = mass.gain(threshold, urgent, config).map(|gain| {
            let fanout = mass.excess() + 1.0;
            let fraction = (fanout / inputs.len() as f64 - 1.0 / estimated.len() as f64).max(0.0);
            let live = inputs.iter().map(|file| file.live_bytes()).sum::<f64>();
            (
                Reason::Overlap,
                gain,
                (fraction * live + gain * metadata) * horizon,
            )
        });
        let packing = plan::packing_gain(&inputs, estimated.len(), threshold, config)
            .map(|gain| (Reason::SmallFiles, gain, gain * metadata * horizon));
        // Use the stronger proof once. Prefer packing on ties because it
        // does not require a live overlap witness at commit.
        match (overlap, packing) {
            (Some(a), Some(b)) if a.2 > b.2 => a,
            (_, Some(b)) => b,
            (Some(a), None) => a,
            _ if segments.iter().any(|s| s.fanout >= threshold) => {
                return rejected(Rejection::ReadGain);
            }
            _ => return rejected(Rejection::NoOverlap),
        }
    };
    let (bytes, relocation_bytes, metadata_bytes) = cost(&inputs, estimated.len(), limits.exact);
    let benefit_bytes = saved - bytes;
    if benefit_bytes <= 0.0 {
        return rejected(Rejection::ReadGain);
    }
    // The shared queue still compares normalized gain per byte across histories.
    let score = gain / bytes;
    let identity = PlanIdentity {
        inputs: inputs.iter().map(|f| f.key.clone()).collect(),
        cuts: cuts.clone(),
        layout: plan::neighborhood(&inputs, files),
    };
    Ok(Evaluation::Candidate(Candidate {
        allocation: None,
        quiet: limits.quiet,
        benefit_bytes,
        roi: benefit_bytes / bytes,
        inputs,
        cuts,
        protected,
        gain,
        threshold,
        urgent,
        reason,
        identity: Arc::new(identity),
        estimated,
        score,
        input_bytes,
        relocation_bytes,
        metadata_bytes,
    }))
}

#[cfg(test)]
pub(crate) fn choose(
    catalog: &Catalog,
    config: &CompactionConfig,
    threshold: usize,
    serve_dead: bool,
    moved_rows: u64,
    deadline: Instant,
    excluded: impl FnMut(&Candidate) -> bool,
) -> Result<Selection, EngineError> {
    choose_for_rewrite(
        catalog,
        test_limits(config, false),
        threshold,
        serve_dead,
        moved_rows,
        deadline,
        excluded,
    )
}

fn rank(left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    left.roi
        .total_cmp(&right.roi)
        .then_with(|| left.benefit_bytes.total_cmp(&right.benefit_bytes))
}

fn windows(files: &[Arc<Entry>], limit: usize) -> impl Iterator<Item = &[Arc<Entry>]> {
    (0..files.len()).flat_map(move |start| {
        (start + 1..=files.len().min(start + limit)).map(move |end| &files[start..end])
    })
}

pub(crate) fn choose_for_rewrite(
    catalog: &Catalog,
    limits: Limits<'_>,
    threshold: usize,
    serve_dead: bool,
    moved_rows: u64,
    deadline: Instant,
    mut excluded: impl FnMut(&Candidate) -> bool,
) -> Result<Selection, EngineError> {
    let Limits {
        config,
        canonical_target,
        ..
    } = limits;
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    let segments = fanout::scan(&files, config.max_boundaries)?;
    let max_fanout = segments.iter().map(|s| s.fanout).max().unwrap_or(0);
    let warnings: Vec<_> = segments
        .into_iter()
        .filter(|s| s.point && s.fanout >= config.warn_fanout)
        .collect();
    let mut result = Selection {
        quiet: limits.quiet,
        candidate: None,
        max_fanout,
        examined: 0,
        capacity_conflict: false,
        dead_waiting: false,
        rejections: Rejections::default(),
        canonical_rejections: 0,
        policy_exclusions: 0,
    };
    let mut best_open: Option<Candidate> = None;
    let mut best_dead: Option<Candidate> = None;
    // Preserve FileKey order within both size classes. Only the search
    // windows are filtered. Gap and neighborhood proofs see the full catalog.
    let mut tiers = [Vec::new(), Vec::new()];
    if !limits.quiet {
        for file in &files {
            tiers[usize::from(file.small(config))].push(file.clone());
        }
    }
    let homogeneous = tiers
        .iter()
        .flat_map(|tier| windows(tier, config.max_inputs));
    let all = if limits.quiet || !warnings.is_empty() {
        files.as_slice()
    } else {
        &[]
    };
    let search = homogeneous
        .map(|w| (w, false))
        .chain(windows(all, config.max_inputs).map(|w| (w, !limits.quiet)));
    for (window, mixed_only) in search {
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "compaction selection",
            });
        }
        let largest = window
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.live_bytes().total_cmp(&b.live_bytes()))
            .map(|(i, _)| i)
            .expect("nonempty window");
        for omit in [false, true] {
            if omit && window.len() < 3 {
                continue;
            }
            let inputs: Vec<_> = window
                .iter()
                .enumerate()
                .filter(|(i, _)| !omit || *i != largest)
                .map(|(_, f)| f.clone())
                .collect();
            if mixed_only && plan::homogeneous(&inputs, config) {
                continue;
            }
            let live = inputs.iter().map(|f| f.live()).sum::<u64>();
            if live > moved_rows
                || super::catalog::commit_bytes(live, inputs.len()) > config.memory_bytes
            {
                result.examined += 1;
                result.rejections.add(Rejection::MovedRows);
                continue;
            }
            for optional in [false, true] {
                if optional && inputs.len() == 1 {
                    continue;
                }
                result.examined += 1;
                let evaluation = evaluate_set(
                    inputs.clone(),
                    &files,
                    limits,
                    threshold,
                    optional,
                    &warnings,
                    &mut result.canonical_rejections,
                )?;
                let candidate = match evaluation {
                    Evaluation::Candidate(candidate) => candidate,
                    Evaluation::Rejected(rejection) => {
                        result.rejections.add(rejection);
                        if inputs.len() == 1
                            && inputs[0].deleted() > 0
                            && (inputs[0].live() > config.target_rows as u64
                                || inputs[0].live_bytes() > config.target_bytes as f64 * 0.9
                                || inputs[0].canonical_bytes(canonical_target) > canonical_target)
                        {
                            result.capacity_conflict = true;
                        }
                        continue;
                    }
                };
                if excluded(&candidate) {
                    result.rejections.add(Rejection::Excluded);
                    continue;
                }
                let best = if candidate.reason == Reason::DeadRows {
                    result.dead_waiting = true;
                    &mut best_dead
                } else {
                    &mut best_open
                };
                if best
                    .as_ref()
                    .is_none_or(|old| rank(&candidate, old).is_gt())
                {
                    *best = Some(candidate);
                }
            }
        }
    }
    result.candidate = match (best_open, best_dead) {
        (Some(open), Some(dead)) if !serve_dead && !rank(&open, &dead).is_lt() => Some(open),
        (open, dead) => dead.or(open),
    };
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::super::select;
    use super::super::tests::{choose, config, example};
    #[test]
    fn m9_dead_rows_credit_space_and_scan_but_not_surviving_metadata() {
        use super::super::tests::entry;
        let mut cfg = super::CompactionConfig::default();
        let purge = |file, cfg: &super::CompactionConfig| {
            select::evaluate(vec![file], &[], cfg, cfg.fan_in, false)
                .unwrap()
                .candidate()
        };
        let file = entry("dead", 1, 100, 100, 30, 10000);
        let (cost, _, _) = select::cost(std::slice::from_ref(&file), 1, Default::default());
        let plan = purge(file, &cfg).unwrap();
        assert_eq!(plan.benefit_bytes, 3000.0 * 33.0 - cost);
        assert_eq!(plan.roi, plan.benefit_bytes / cost);
        cfg.deleted_percent = 1;
        assert!(purge(entry("tiny", 1, 65, 65, 1, 6500), &cfg).is_none());
        let file = entry("gone", 1, 100, 100, 100, 10000);
        let (cost, _, _) = select::cost(std::slice::from_ref(&file), 0, Default::default());
        assert_eq!(
            purge(file, &cfg).unwrap().benefit_bytes,
            10000.0 * 65.0 - cost
        );
    }

    #[test]
    fn m9_overlap_prices_fanout_per_output_and_pk_relocation() {
        use super::super::tests::{entry, with_patch};
        let cfg = super::CompactionConfig {
            target_rows: 160000,
            ..Default::default()
        };
        // A four-file overlap and two disjoint spans. Redistribute the same
        // 480k rows to vary weighted fanout without changing relocation cost.
        for (shared, fanout, eligible) in [(64000, 2.6, false), (88000, 3.2, true)] {
            let files: Vec<_> = (0..6)
                .map(|i| {
                    let rows = if i < 4 {
                        shared
                    } else {
                        (480000 - 4 * shared) / 2
                    };
                    let start = if i < 4 { 1 } else { i * 200000 };
                    with_patch(
                        &entry(&format!("f{i}"), start, start + rows - 1, rows, 0, 4096),
                        rows * 46 - 4096,
                    )
                })
                .collect();
            let (cost, pk, _) = select::cost(&files, 3, Default::default());
            let saved = ((fanout / 6.0 - 1.0 / 3.0) * 480000.0 * 46.0
                + (1.0 - 1.0 / fanout) * 6.0 * 4096.0)
                * 32.0;
            assert!(saved > cost - pk as f64);
            assert_eq!(saved > cost, eligible);
            let choice = select::evaluate_set(
                files.clone(),
                &files,
                select::test_limits(&cfg, true),
                cfg.fan_in,
                false,
                &[],
                &mut 0,
            )
            .unwrap();
            if eligible {
                let plan = choice.candidate().unwrap();
                assert_eq!(plan.estimated.len(), 3);
                assert!((plan.benefit_bytes - (saved - cost)).abs() < 0.01);
            } else {
                assert!(matches!(
                    choice,
                    super::Evaluation::Rejected(super::Rejection::ReadGain)
                ));
            }
        }
        let files: Vec<_> = (0..4)
            .map(|i| entry(&format!("f{i}"), 1, 80000, 80000, 0, 4000000))
            .collect();
        let plan = select::evaluate(files.clone(), &files, &cfg, 4, false)
            .unwrap()
            .candidate()
            .unwrap();
        assert_eq!(plan.estimated.len(), 2);
        assert_eq!(plan.reason, super::Reason::Overlap);
    }

    #[test]
    fn fixed_example_has_positive_repeatable_gain_and_bounded_enumeration() {
        let files = example();
        let inputs = vec![
            files[0].clone(),
            files[2].clone(),
            files[4].clone(),
            files[6].clone(),
        ];
        let settings = config(8);
        let first = select::evaluate(inputs.clone(), &files, &settings, 4, false)
            .unwrap()
            .candidate()
            .unwrap();
        let second = select::evaluate(inputs, &files, &settings, 4, false)
            .unwrap()
            .candidate()
            .unwrap();
        assert_eq!(first.score, second.score);
        assert!(first.score > 0.0);
        assert_eq!(first.estimated.len(), 2);
        assert!(
            select::evaluate(
                vec![files[3].clone(), files[7].clone()],
                &files,
                &settings,
                4,
                false
            )
            .unwrap()
            .candidate()
            .is_none()
        );
        assert!(choose(&files, &settings).examined <= files.len() * (4 * settings.max_inputs + 1));
    }
}

#[test]
fn m9_cross_tier_priority_stays_per_byte() {
    let cfg = super::tests::config(100);
    let files: Vec<_> = (0..4)
        .map(|i| super::tests::entry(&format!("f{i}"), 1, 100, 50, 0, 500))
        .collect();
    let plan = super::tests::choose(&files, &cfg).candidate.unwrap();
    // The stronger overlap proof drives selection. The shared queue
    // still compares normalized gain per byte with ordinal jobs.
    let (bytes, _, _) = cost(&files, 2, Default::default());
    assert_eq!(plan.score, 0.75 / bytes);
}
