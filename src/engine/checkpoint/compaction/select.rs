//! Bounded deterministic enumeration. Scores are estimates, not latency claims.
use std::sync::Arc;

use tokio::time::Instant;

use super::catalog::{Catalog, Entry};
use super::fanout::{self, Bounds};
use super::plan::{
    self, Candidate, Evaluation, PlanIdentity, Reason, ReferenceRange, Rejection, Rejections,
};
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;

pub(crate) struct Selection {
    pub candidate: Option<Candidate>,
    pub max_fanout: usize,
    pub examined: usize,
    pub capacity_conflict: bool,
    pub dead_waiting: bool,
    pub rejections: Rejections,
    pub canonical_rejections: u64,
    pub policy_exclusions: u64,
}

pub(crate) fn references(files: &[Arc<Entry>], limit: usize) -> Vec<ReferenceRange> {
    let mut endpoints: Vec<_> = files
        .iter()
        .filter(|f| f.live() > 0)
        .flat_map(|f| [f.bounds().0.to_vec(), f.bounds().1.to_vec()])
        .collect();
    endpoints.sort();
    endpoints.dedup();
    if endpoints.is_empty() {
        return Vec::new();
    }
    let last = endpoints.len() - 1;
    let mut ranges = vec![
        ReferenceRange {
            bounds: Bounds {
                min: endpoints[0].clone(),
                max: endpoints[last].clone(),
            },
            weight: 0.5,
            open: false,
        },
        ReferenceRange {
            bounds: Bounds {
                min: endpoints[last / 4].clone(),
                max: endpoints[last * 3 / 4].clone(),
            },
            weight: 0.25,
            open: false,
        },
    ];
    let samples = limit
        .saturating_sub(2)
        .max(1)
        .min(endpoints.len().saturating_mul(2));
    for index in 0..samples {
        let rank = (index / 2) * last / (samples / 2).max(1);
        let open = index % 2 == 1 && rank < last;
        ranges.push(ReferenceRange {
            bounds: Bounds {
                min: endpoints[rank].clone(),
                max: endpoints[rank + usize::from(open)].clone(),
            },
            weight: 0.25 / samples as f64,
            open,
        });
    }
    ranges
}

#[derive(Clone, Copy)]
pub(crate) struct Limits<'a> {
    pub config: &'a CompactionConfig,
    pub canonical_target: u64,
}

#[cfg(test)]
fn test_limits(config: &CompactionConfig) -> Limits<'_> {
    Limits {
        config,
        canonical_target: config.target_bytes,
    }
}

#[cfg(test)]
pub(crate) fn evaluate(
    inputs: Vec<Arc<Entry>>,
    files: &[Arc<Entry>],
    config: &CompactionConfig,
    threshold: usize,
    optional: bool,
    reference: &[ReferenceRange],
) -> Result<Evaluation, EngineError> {
    evaluate_set(
        inputs,
        files,
        test_limits(config),
        threshold,
        optional,
        reference,
        &mut 0,
    )
}

fn evaluate_set(
    inputs: Vec<Arc<Entry>>,
    files: &[Arc<Entry>],
    limits: Limits<'_>,
    threshold: usize,
    optional: bool,
    reference: &[ReferenceRange],
    canonical_rejections: &mut u64,
) -> Result<Evaluation, EngineError> {
    let Limits {
        config,
        canonical_target,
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
    let reason = if inputs.len() == 1 {
        let file = &inputs[0];
        if file.deleted() != 0
            && u128::from(file.deleted()) * 100
                >= u128::from(file.rows()) * u128::from(config.deleted_percent)
        {
            Reason::DeadRows
        } else if file.state.overrides().objects().next().is_some() {
            Reason::Overrides
        } else {
            return rejected(Rejection::DeadRatio);
        }
    } else {
        if !plan::balanced(&inputs, config.merge_base) {
            return rejected(Rejection::Unbalanced);
        }
        Reason::OpenFiles
    };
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
    let input_bounds: Vec<_> = inputs
        .iter()
        .filter(|f| f.live() > 0)
        .map(|f| Bounds::of(f))
        .collect();
    let input_fanout = fanout::scan(&inputs, config.max_boundaries)?
        .iter()
        .map(|s| s.fanout)
        .max()
        .unwrap_or(0);
    let gain = plan::gain(&input_bounds, &estimated, reference);
    if reason == Reason::OpenFiles {
        if input_fanout < threshold && estimated.len() >= inputs.len() {
            return rejected(Rejection::NoOverlap);
        }
        if gain < config.min_read_gain {
            return rejected(Rejection::ReadGain);
        }
    }
    let rows: f64 = inputs.iter().map(|f| f.live() as f64).sum();
    let pages = (files.iter().map(|f| f.live() as f64).sum::<f64>() / 128.0)
        .ceil()
        .max(1.0);
    let touched = pages * (1.0 - (1.0 - 1.0 / pages).powf(rows));
    let write_bytes: f64 = inputs.iter().map(|f| f.live_bytes()).sum();
    // Initial structural cost coefficients; measurements must calibrate them.
    let cost = input_bytes as f64
        + write_bytes
        + 262144.0 * touched
        + 65536.0 * (inputs.len() + estimated.len() * 5) as f64;
    let benefit = match reason {
        // Gain is weighted file opens saved per reference read. Use the
        // mean encoded input length as the byte proxy for one avoided open.
        Reason::OpenFiles => gain * (input_bytes as f64 / inputs.len() as f64),
        Reason::Overrides => (input_bytes - first.data().length()) as f64,
        Reason::DeadRows => input_bytes as f64 - write_bytes,
    };
    let identity = PlanIdentity {
        inputs: inputs.iter().map(|f| f.key.clone()).collect(),
        cuts: cuts.clone(),
        layout: plan::neighborhood(&inputs, files),
    };
    Ok(Evaluation::Candidate(Candidate {
        allocation: None,
        inputs,
        cuts,
        protected,
        reference: reference.to_vec(),
        reason,
        identity: Arc::new(identity),
        estimated,
        score: benefit / cost.max(1.0),
        high_fanout: input_fanout >= threshold,
        input_bytes,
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
        test_limits(config),
        threshold,
        serve_dead,
        moved_rows,
        deadline,
        excluded,
    )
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
    } = limits;
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    let segments = fanout::scan(&files, config.max_boundaries)?;
    let max_fanout = segments.iter().map(|s| s.fanout).max().unwrap_or(0);
    let reference = references(&files, config.reference_ranges);
    let mut result = Selection {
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
    let mut best_override: Option<Candidate> = None;
    let mut best_dead: Option<Candidate> = None;
    for start in 0..files.len() {
        for end in start + 1..=files.len().min(start + config.max_inputs) {
            if Instant::now() >= deadline {
                return Err(EngineError::MaintenanceDeadline {
                    phase: "compaction selection",
                });
            }
            let window = &files[start..end];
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
                        &reference,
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
                                    || inputs[0].canonical_bytes(canonical_target)
                                        > canonical_target)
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
                    match candidate.reason {
                        Reason::Overrides => {
                            if best_override
                                .as_ref()
                                .is_none_or(|best| candidate.score > best.score)
                            {
                                best_override = Some(candidate);
                            }
                        }
                        Reason::DeadRows => {
                            result.dead_waiting = true;
                            if best_dead
                                .as_ref()
                                .is_none_or(|best| candidate.score > best.score)
                            {
                                best_dead = Some(candidate);
                            }
                        }
                        Reason::OpenFiles => {
                            if best_open.as_ref().is_none_or(|best| {
                                (candidate.high_fanout && !best.high_fanout)
                                    || candidate.high_fanout == best.high_fanout
                                        && candidate.score > best.score
                            }) {
                                best_open = Some(candidate);
                            }
                        }
                    }
                }
            }
        }
    }
    result.candidate = if serve_dead && best_dead.is_some() {
        best_dead
    } else {
        best_open.or(best_dead).or(best_override)
    };
    Ok(result)
}

pub(crate) fn worth_rewrite(
    candidate: &Candidate,
    percent: u64,
    generation: super::catalog::Generation,
) -> bool {
    if candidate.reason != Reason::Overrides {
        return true;
    }
    let file = &candidate.inputs[0];
    let base = u128::from(file.state.data().data().length());
    let bytes = u128::from(file.bytes());
    // Once sidecars are at least as large as the Base, allow a rewrite
    // even if every advancing checkpoint refreshes the same source.
    if bytes - base >= base {
        return true;
    }
    if file.fresh_override(generation) {
        return false;
    }
    let rows = u128::from(file.rows());
    (base * u128::from(file.deleted()) + (bytes - base) * rows) * 100
        >= bytes * rows * u128::from(percent)
}

#[cfg(test)]
mod tests {
    use super::super::select;
    use super::super::tests::{choose, config, example};
    #[test]
    fn fixed_example_has_positive_repeatable_gain_and_bounded_enumeration() {
        let files = example();
        let inputs = vec![
            files[0].clone(),
            files[2].clone(),
            files[4].clone(),
            files[6].clone(),
        ];
        let refs = select::references(&files, 32);
        assert!((refs.iter().map(|r| r.weight).sum::<f64>() - 1.0).abs() < 1e-9);
        let settings = config(8);
        let first = select::evaluate(inputs.clone(), &files, &settings, 4, false, &refs)
            .unwrap()
            .candidate()
            .unwrap();
        let second = select::evaluate(inputs, &files, &settings, 4, false, &refs)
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
                false,
                &refs
            )
            .unwrap()
            .candidate()
            .is_none()
        );
        assert!(choose(&files, &settings).examined <= files.len() * (4 * settings.max_inputs + 1));
    }
}
