//! Bounded deterministic enumeration. Scores are estimates, not latency claims.
use std::sync::Arc;

use tokio::time::Instant;

use super::catalog::{Accounting, Catalog, Entry, Generation};
use super::fanout::{self, Bounds, Segment};
use super::plan::{self, Candidate, Evaluation, PlanIdentity, Reason, Rejection, Rejections};
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::format::zonemap::Directory;

pub(crate) struct Selection {
    pub resume: Option<Cursor>,
    pub deferred: bool,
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
    pub accounting: Option<&'a Accounting>,
    pub resume: Option<Cursor>,
    pub automatic: bool,
    pub windows: usize,
    /// Remaining rolling bytes and configured retries, when scheduling a real job.
    pub io: Option<(u64, usize)>,
    pub quiet: bool,
    pub canonical_target: u64,
    pub exact: crate::directory::checkpoint::RelocationCost,
}

#[cfg(test)]
pub(crate) fn test_limits(config: &CompactionConfig, quiet: bool) -> Limits<'_> {
    Limits {
        accounting: None,
        resume: None,
        io: None,
        automatic: false,
        windows: config.max_boundaries,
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
    _optional: bool,
) -> Result<Evaluation, EngineError> {
    evaluate_set(
        inputs,
        files,
        None,
        test_limits(config, false),
        config.target_rows,
        threshold,
        &fanout::scan(files, config.max_boundaries)?,
        &mut 0,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_set(
    inputs: Vec<Arc<Entry>>,
    files: &[Arc<Entry>],
    projection: Option<&Directory>,
    limits: Limits<'_>,
    pack_rows: usize,
    threshold: usize,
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
    let retirement = inputs.len() == 1 && inputs[0].live() == 0;
    let mut urgent = false;
    let mut witnesses = Vec::new();
    let mut separator = None;
    let (reason, gain) = if inputs.len() == 1 {
        let file = &inputs[0];
        let isolated = || -> Result<bool, EngineError> {
            if let Some(dir) = projection {
                return Ok(dir
                    .intersections(file.bounds().0, file.bounds().1)
                    .map_err(crate::format::format_error)?
                    .nth(1)
                    .is_none());
            }
            Ok(!files.iter().any(|other| {
                other.key != file.key
                    && other.live() > 0
                    && other.bounds().0 <= file.bounds().1
                    && file.bounds().0 <= other.bounds().1
            }))
        };
        if !(retirement || file.purge(config) || limits.quiet && file.deleted() > 0 && isolated()?)
        {
            return rejected(Rejection::DeadRatio);
        }
        (Reason::DeadRows, file.deleted() as f64 / file.rows() as f64)
    } else if inputs.iter().any(|f| f.live() == 0) {
        return rejected(Rejection::Incompatible);
    } else if let Some(common) = fanout::intersection(&inputs) {
        urgent = !limits.quiet && fanout::relieves_warning(&inputs, catalog, config.warn_fanout);
        let minimum = if limits.quiet {
            config.quiet_fan_in
        } else {
            threshold.max(config.merge_base)
        };
        if !urgent && inputs.len() < minimum {
            return rejected(Rejection::NoOverlap);
        }
        if !limits.quiet
            && !urgent
            && (!plan::balanced(&inputs, config.merge_base) || !plan::homogeneous(&inputs, config))
        {
            return rejected(Rejection::Unbalanced);
        }
        if let Some(directory) = projection {
            let total = fanout::visit_witnesses(directory, &inputs, &common, |_, _, _| {})?;
            if total >= 2 {
                fanout::visit_witnesses(directory, &inputs, &common, |index, min, _| {
                    if index == total / 2 {
                        separator = Some(min.to_vec());
                    }
                })?;
            }
        } else {
            witnesses = fanout::witnesses(&inputs, files, &common);
        }
        (Reason::Overlap, 1.0 - 1.0 / inputs.len() as f64)
    } else {
        if inputs.len()
            < if limits.quiet {
                2
            } else {
                threshold.max(config.merge_base)
            }
            || !inputs.iter().all(|f| f.packable(config, pack_rows))
            || inputs.windows(2).any(|pair| pair[0].key >= pair[1].key)
        {
            return rejected(Rejection::NoOverlap);
        }
        // The full catalog, including large files, owns adjacency.
        let first = &inputs[0].key;
        let last = &inputs[inputs.len() - 1].key;
        if files.iter().any(|f| {
            f.live() > 0
                && first < &f.key
                && &f.key < last
                && !inputs.iter().any(|i| i.key == f.key)
        }) {
            return rejected(Rejection::NoOverlap);
        }
        (Reason::SmallFiles, 0.0)
    };
    let input_bytes = if retirement {
        first.metadata().length()
    } else {
        inputs
            .iter()
            .try_fold(0u64, |sum, f| sum.checked_add(f.bytes()))
            .ok_or_else(|| checkpoint::corrupt("compaction input size overflow"))?
    };
    if input_bytes > config.input_bytes {
        return rejected(Rejection::InputBytes);
    }
    let limit = reason.limit(&inputs, limits.quiet, config);
    if !retirement && plan::exceeds_outputs(&inputs, canonical_target, limit) {
        *canonical_rejections += 1;
        return rejected(Rejection::MoreOutputs);
    }
    let protected = fanout::gaps(&inputs, files, projection)?;
    let mut cuts: Vec<_> = protected.iter().map(|gap| gap.max.clone()).collect();
    cuts.extend(separator);
    if witnesses.len() >= 2 {
        cuts.push(witnesses[witnesses.len() / 2].min.clone());
    }
    cuts.sort();
    cuts.dedup();
    if cuts.len() > config.max_boundaries {
        return rejected(Rejection::Boundaries);
    }
    let rows_per_output = if reason == Reason::SmallFiles {
        pack_rows
    } else {
        config.target_rows
    };
    let estimated =
        match plan::estimate_for_selection(&inputs, &cuts, config, rows_per_output, limit) {
            Ok(Some(outputs)) => outputs,
            Ok(None) => return rejected(Rejection::MoreOutputs),
            Err(EngineError::ResourceExhausted { .. }) => {
                return rejected(Rejection::OutputCapacity);
            }
            Err(error) => return Err(error),
        };
    let gain = if reason == Reason::SmallFiles {
        1.0 - estimated.len() as f64 / inputs.len() as f64
    } else {
        gain
    };
    let (bytes, relocation_bytes, metadata_bytes) = if retirement {
        (input_bytes as f64, 0, config.target_bytes)
    } else {
        cost(&inputs, estimated.len(), limits.exact)
    };
    let score = gain / bytes.max(1.0);
    let identity = PlanIdentity {
        inputs: inputs.iter().map(|f| f.key.clone()).collect(),
        cuts: cuts.clone(),
        layout: plan::neighborhood(&inputs, files),
    };
    Ok(Evaluation::Candidate(Candidate {
        allocation: None,
        quiet: limits.quiet,
        witnesses,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SearchKey {
    layout: Generation,
    generation: Generation,
    quiet: bool,
    automatic: bool,
    threshold: usize,
    moved_rows: u64,
    input: u64,
    memory: u64,
    io: Option<(u64, usize)>,
    pack_rows: usize,
    target: (usize, u64, usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Retirement,
    Overlap,
    Large,
    Small,
    Pairs,
    Packing,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Cursor {
    key: SearchKey,
    pub(crate) window: usize,
    phase: Phase,
    start: usize,
    width: usize,
    blocked: bool,
    deferred: bool,
}

impl Cursor {
    fn advance(&mut self, len: usize, max: usize) {
        self.width += 1;
        if self.width > max || self.start + self.width > len {
            self.start += 1;
            self.width = 1;
        }
    }
}

impl Selection {
    // A large, high-ranking plan must not hide a feasible smaller set.
    fn fits_window(&mut self, plan: &Candidate, limits: Limits<'_>) -> bool {
        let Some((remaining, retries)) = limits.io else {
            return true;
        };
        let charge = plan.reservation(limits.config, retries);
        if charge <= remaining {
            return true;
        }
        if charge > limits.config.io_budget_bytes_per_window {
            self.capacity_conflict = true;
        } else {
            self.deferred = true;
        }
        false
    }
}

// The catalog scan, fanout events, segments, witnesses and neighborhoods
// coexist for at most the best and current windows. The search does not
// retain one plan per examined boundary.
fn scratch_bytes(catalog: &Catalog, config: &CompactionConfig) -> u64 {
    let mut bytes = 0u64;
    let mut longest = 0;
    for file in catalog.entries.values() {
        let (min, max) = file.bounds();
        longest = longest.max(min.len()).max(max.len());
        let endpoints = (min.len() as u64).saturating_add(max.len() as u64);
        bytes = bytes
            .saturating_add(1024)
            .saturating_add(32u64.saturating_mul(endpoints));
        if bytes > config.memory_bytes {
            return bytes;
        }
    }
    if bytes == 0 {
        return 0;
    }
    // Both windows can repeat the longest endpoint in every projected
    // output. Allow two endpoints and spare vector capacity per output.
    let outputs = config.max_output_files.min(config.max_inputs + 1);
    let per_output = (longest as u64).saturating_add(size_of::<Bounds>() as u64);
    bytes.saturating_add(per_output.saturating_mul(4 * outputs as u64))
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
    let config = limits.config;
    let pack_rows = catalog.pack_rows(config);
    let projection = catalog.intervals();
    let key = SearchKey {
        pack_rows,
        layout: catalog.layout,
        generation: catalog.descriptors,
        quiet: limits.quiet,
        automatic: limits.automatic,
        threshold,
        moved_rows,
        input: config.input_bytes,
        memory: config.memory_bytes,
        io: limits.io,
        target: (
            config.target_rows,
            config.target_bytes,
            config.max_output_files,
        ),
    };
    let mut cursor = limits.resume.filter(|c| c.key == key).unwrap_or(Cursor {
        key,
        window: 0,
        phase: Phase::Retirement,
        start: 0,
        width: 1,
        blocked: false,
        deferred: false,
    });
    let window;
    let catalog = if projection.is_none() && catalog.entries.len() > Catalog::window_size(config) {
        window = catalog.window(cursor.window, config)?;
        &window
    } else {
        catalog
    };
    if cursor.window != catalog.window_start {
        cursor.window = catalog.window_start;
        cursor.phase = Phase::Retirement;
        cursor.start = 0;
        cursor.width = 1;
    }
    let mut result = Selection {
        quiet: limits.quiet,
        candidate: None,
        max_fanout: 0,
        examined: 0,
        dead_waiting: false,
        rejections: Rejections::default(),
        canonical_rejections: 0,
        policy_exclusions: 0,
        resume: None,
        capacity_conflict: cursor.blocked,
        deferred: cursor.deferred,
    };
    let scratch = scratch_bytes(catalog, config);
    if scratch > config.memory_bytes {
        result.capacity_conflict = true;
        return Ok(result);
    }
    // Selection can run while all build slots are occupied. The winner
    // carries this lease until the caller resizes it to the retained plan.
    let allocation = limits.accounting.map(|a| a.reserve(scratch)).transpose()?;
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    let live: Vec<_> = files.iter().filter(|f| f.live() > 0).cloned().collect();
    let mut warnings = Vec::new();
    if cursor.phase == Phase::Retirement {
        for file in files
            .iter()
            .filter(|file| file.live() == 0)
            .skip(cursor.start)
        {
            if result.examined >= limits.windows || Instant::now() >= deadline {
                result.resume = Some(cursor);
                return Ok(result);
            }
            result.examined += 1;
            cursor.start += 1;
            match evaluate_set(
                vec![file.clone()],
                &files,
                projection,
                limits,
                pack_rows,
                threshold,
                &[],
                &mut result.canonical_rejections,
            )? {
                Evaluation::Candidate(mut plan) if !excluded(&plan) => {
                    if !result.fits_window(&plan, limits) {
                        cursor.deferred = result.deferred;
                        cursor.blocked = result.capacity_conflict;
                        continue;
                    }
                    plan.allocation = allocation;
                    result.candidate = Some(plan);
                    return Ok(result);
                }
                _ => {
                    cursor.blocked = true;
                    result.capacity_conflict = true;
                }
            }
        }
        cursor.phase = Phase::Overlap;
        cursor.start = 0;
    }
    match fanout::scan(&live, config.max_boundaries) {
        Ok(segments) => {
            result.max_fanout = segments.iter().map(|s| s.fanout).max().unwrap_or(0);
            warnings.extend(
                segments
                    .into_iter()
                    .filter(|s| s.point && s.fanout >= config.warn_fanout),
            );
        }
        Err(EngineError::ResourceExhausted { .. }) => {
            result.capacity_conflict = true;
            return Ok(result);
        }
        Err(error) => return Err(error),
    }
    let mut tiers = [Vec::new(), Vec::new()];
    if !limits.quiet {
        for file in &live {
            tiers[usize::from(file.small(config))].push(file.clone());
        }
        if tiers.iter().any(Vec::is_empty) {
            tiers = Default::default();
        }
    }
    // Overlap windows first, then pairs beyond a contiguous window, then
    // adjacent packing and single-file purges. Never skip a live neighbor for packing.
    let mut best: Option<Candidate> = None;
    loop {
        let phase = cursor.phase;
        let source = match phase {
            Phase::Large => &tiers[0],
            Phase::Small => &tiers[1],
            _ => &live,
        };
        if cursor.start >= source.len() {
            cursor.phase = match phase {
                Phase::Retirement => unreachable!("handled before overlap scan"),
                Phase::Overlap => Phase::Large,
                Phase::Large => Phase::Small,
                Phase::Small => Phase::Pairs,
                Phase::Pairs if best.is_none() => Phase::Packing,
                Phase::Pairs | Phase::Packing => break,
            };
            cursor.start = 0;
            cursor.width = 1;
            continue;
        }
        if result.examined >= limits.windows || Instant::now() >= deadline {
            if best.is_none() {
                cursor.blocked = result.capacity_conflict;
                cursor.deferred = result.deferred;
                result.resume = Some(cursor);
            }
            break;
        }
        let start = cursor.start;
        let width = cursor.width;
        let window = &source[start..start + width];
        result.examined += 1;
        let pair = phase == Phase::Pairs;
        let last = &window[width - 1];
        let disjoint = window[0].bounds().1 < last.bounds().0;
        let max_width = if !pair {
            config.max_inputs
        } else if disjoint {
            1
        } else {
            source.len()
        };
        cursor.advance(source.len(), max_width);
        if phase != Phase::Packing && (width < 2 || disjoint || pair && width < 3) {
            continue;
        }
        // A partially overlapping window with no common intersection can
        // only pack in full catalog order. It gets no extra overlap output.
        if width > 1
            && !pair
            && !disjoint
            && (phase == Phase::Packing) == fanout::intersection(window).is_some()
        {
            continue;
        }
        let inputs = if pair {
            vec![window[0].clone(), last.clone()]
        } else {
            window.to_vec()
        };
        let rows = inputs.iter().map(|f| f.live()).sum::<u64>();
        let evaluation = evaluate_set(
            inputs,
            &files,
            projection,
            limits,
            pack_rows,
            threshold,
            &warnings,
            &mut result.canonical_rejections,
        )?;
        let candidate = match evaluation {
            Evaluation::Rejected(reason) => {
                result.rejections.add(reason);
                if matches!(
                    reason,
                    Rejection::InputBytes | Rejection::OutputCapacity | Rejection::Boundaries
                ) || reason == Rejection::MoreOutputs && (width == 1 || !disjoint)
                {
                    result.capacity_conflict = true;
                }
                continue;
            }
            Evaluation::Candidate(plan) => plan,
        };
        if rows > moved_rows
            || super::catalog::commit_bytes(rows, candidate.inputs.len()) > config.memory_bytes
        {
            result.rejections.add(Rejection::MovedRows);
            result.capacity_conflict = true;
            continue;
        }
        if limits.automatic
            && !limits.quiet
            && candidate.reason == Reason::Overlap
            && catalog.cooling_down(&candidate.inputs, config)
        {
            result.deferred = true;
            continue;
        }
        if !result.fits_window(&candidate, limits) {
            continue;
        }
        if excluded(&candidate) {
            result.rejections.add(Rejection::Excluded);
            result.capacity_conflict = true;
            continue;
        }
        result.dead_waiting |= candidate.reason == Reason::DeadRows;
        let rank = |plan: &Candidate| {
            (
                serve_dead && plan.reason == Reason::DeadRows,
                plan.urgent,
                plan.inputs.len(),
            )
        };
        if best.as_ref().is_none_or(|old| {
            rank(&candidate)
                .cmp(&rank(old))
                .then_with(|| candidate.gain.total_cmp(&old.gain))
                .then_with(|| candidate.score.total_cmp(&old.score))
                .is_gt()
        }) {
            best = Some(candidate);
        }
    }
    if let Some(plan) = &mut best {
        plan.allocation = allocation;
    }
    if best.is_none()
        && result.resume.is_none()
        && let Some(next) = catalog.next
    {
        result.resume = Some(Cursor {
            key,
            window: next,
            phase: Phase::Retirement,
            start: 0,
            width: 1,
            blocked: result.capacity_conflict,
            deferred: result.deferred,
        });
    }
    result.candidate = best;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::super::select;
    use super::super::tests::{choose, config, example};
    #[test]
    fn m9_dead_rows_do_not_need_forecast_profit() {
        use super::super::tests::entry;
        let cfg = super::CompactionConfig {
            deleted_percent: 1,
            ..Default::default()
        };
        for deleted in [1, 30, 100] {
            let file = entry("dead", 1, 100, 100, deleted, 10000);
            let plan = select::evaluate(vec![file], &[], &cfg, cfg.fan_in, false)
                .unwrap()
                .candidate()
                .unwrap();
            assert_eq!(plan.retirement(), deleted == 100);
            assert_eq!(plan.max_outputs(&cfg), usize::from(deleted != 100));
            assert_eq!(plan.gain, deleted as f64 / 100.0);
        }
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

#[test]
fn m9_adjacent_partial_overlap_requires_packing_reduction() {
    use super::tests::{choose, config, entry};
    let mut cfg = config(100);
    cfg.max_output_files = 2;
    // The first four intervals form a staircase. A wide first interval
    // can also span the last neighbor without a common intersection.
    for end in [2, 8] {
        let files = [(0, end), (1, 3), (1, 5), (4, 6), (7, 7)]
            .into_iter()
            .enumerate()
            .map(|(i, (a, b))| entry(&format!("f{i}"), a, b, 30, 0, 500))
            .collect::<Vec<_>>();
        let plan = choose(&files, &cfg).candidate.unwrap();
        assert_eq!(plan.reason, Reason::SmallFiles);
        assert_eq!(plan.inputs.len(), 5);
        assert_eq!(plan.max_outputs(&cfg), 2);
        assert_eq!(plan.estimated.len(), 2);
        let mut skipped = files.clone();
        skipped.remove(2);
        assert!(
            evaluate(skipped, &files, &cfg, 4, false)
                .unwrap()
                .candidate()
                .is_none()
        );
    }
}
