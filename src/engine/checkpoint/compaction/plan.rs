//! A fixed split plan and the checks that authorize a physical rewrite.
use std::sync::Arc;

use super::catalog::Entry;
use super::fanout::{self, Bounds};
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    Overlap,
    DeadRows,
    SmallFiles,
}
/// The first selection check that one evaluated input set failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    Empty,
    /// Inputs differ in schema, layout version or comparator.
    Incompatible,
    InputBytes,
    /// A single file is below the `deleted_percent` threshold.
    DeadRatio,
    /// The `merge_base` size ratio rejects the set.
    Unbalanced,
    Boundaries,
    /// The estimated outputs exceed the output capacity.
    OutputCapacity,
    MoreOutputs,
    /// No qualifying overlap or small-file reduction.
    NoOverlap,
    ReadGain,
    /// A failure record excludes this exact plan.
    Excluded,
    /// The live rows exceed the commit bound of the current adaptive budget.
    MovedRows,
}
impl Rejection {
    pub const ALL: [Rejection; 12] = [
        Self::Empty,
        Self::Incompatible,
        Self::InputBytes,
        Self::DeadRatio,
        Self::Unbalanced,
        Self::Boundaries,
        Self::OutputCapacity,
        Self::MoreOutputs,
        Self::NoOverlap,
        Self::ReadGain,
        Self::Excluded,
        Self::MovedRows,
    ];
}
/// Rejection counts of one selection pass, indexed in `Rejection::ALL` order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rejections {
    counts: [u64; Rejection::ALL.len()],
}
impl Rejections {
    pub(crate) fn add(&mut self, rejection: Rejection) {
        self.counts[rejection as usize] += 1;
    }

    pub(crate) fn absorb(&mut self, other: &Rejections) {
        for (sum, count) in self.counts.iter_mut().zip(other.counts) {
            *sum += count;
        }
    }

    pub fn count(&self, rejection: Rejection) -> u64 {
        self.counts[rejection as usize]
    }
}
/// Exact input, split and neighborhood identity of one attempt. The policy
/// configuration is fixed for the process, so it is not part of the identity.
#[derive(Clone, Debug)]
pub(crate) struct PlanIdentity {
    pub inputs: Vec<FileKey>,
    pub cuts: Vec<Vec<u8>>,
    pub(crate) layout: Vec<Arc<Entry>>,
}
impl PartialEq for PlanIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.inputs == other.inputs && self.cuts == other.cuts && self.matches(&other.layout)
    }
}
impl Eq for PlanIdentity {}

impl PlanIdentity {
    fn matches(&self, layout: &[Arc<Entry>]) -> bool {
        self.layout.len() == layout.len()
            && self.layout.iter().zip(layout).all(|(a, b)| {
                a.same_layout(b)
                    && (!self.inputs.contains(&a.key) || a.state.patches() == b.state.patches())
            })
    }

    pub(crate) fn bytes(&self) -> u64 {
        // Layout entries retain their existing catalog leases. Charge only
        // the plan-owned keys, pointers and record/map storage here.
        (256 + self
            .inputs
            .iter()
            .map(|key| key.encoded().len() + 64)
            .sum::<usize>()
            + self.cuts.iter().map(|key| key.len() + 24).sum::<usize>()
            + self.layout.len() * std::mem::size_of::<Arc<Entry>>()) as u64
    }
}

pub(crate) fn matches_layout(identity: &PlanIdentity, files: &[Arc<Entry>]) -> bool {
    let inputs: Vec<_> = files
        .iter()
        .filter(|f| identity.inputs.contains(&f.key))
        .cloned()
        .collect();
    inputs.len() == identity.inputs.len() && identity.matches(&neighborhood(&inputs, files))
}
pub(crate) enum Evaluation {
    Candidate(Candidate),
    Rejected(Rejection),
}
#[cfg(test)]
impl Evaluation {
    pub(crate) fn candidate(self) -> Option<Candidate> {
        match self {
            Self::Candidate(candidate) => Some(candidate),
            Self::Rejected(_) => None,
        }
    }
}
#[derive(Clone)]
pub(crate) struct Candidate {
    pub inputs: Vec<Arc<Entry>>,
    pub cuts: Vec<Vec<u8>>,
    pub protected: Vec<Bounds>,
    pub gain: f64,
    pub threshold: usize,
    pub quiet: bool,
    pub witnesses: Vec<Bounds>,
    pub urgent: bool,
    pub reason: Reason,
    pub identity: Arc<PlanIdentity>,
    pub estimated: Vec<Bounds>,
    pub score: f64,
    pub input_bytes: u64,
    pub relocation_bytes: u64,
    pub metadata_bytes: u64,
    pub allocation: Option<Arc<crate::resources::Lease>>,
}
/// An ordinal in the captured immutable input file.
#[derive(Clone, Debug)]
pub struct LiveWitness {
    pub cluster: Vec<u8>,
    pub file: FileKey,
    pub ordinal: u64,
}
/// Inclusive bounds of a verified output file.
#[derive(Clone, Debug)]
pub struct OutputBounds {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}
#[derive(Clone, Debug, Default)]
pub struct Evidence {
    pub input_files: usize,
    pub output_files: usize,
    pub removed_dead_rows: u64,
    /// One original file and ordinal with verified live input overlap.
    pub live_overlap: Option<LiveWitness>,
    pub output_bounds: Vec<OutputBounds>,
    pub read_gain: f64,
}

pub(crate) fn neighborhood(inputs: &[Arc<Entry>], files: &[Arc<Entry>]) -> Vec<Arc<Entry>> {
    let Some(min) = inputs.iter().map(|f| f.bounds().0).min() else {
        return Vec::new();
    };
    let max = inputs
        .iter()
        .map(|f| f.bounds().1)
        .max()
        .expect("nonempty inputs");
    let previous = files
        .iter()
        .filter(|f| f.bounds().1 < min)
        .max_by(|a, b| a.bounds().1.cmp(b.bounds().1));
    let next = files
        .iter()
        .filter(|f| f.bounds().0 > max)
        .min_by(|a, b| a.bounds().0.cmp(b.bounds().0));
    files
        .iter()
        .filter(|f| {
            (f.bounds().0 <= max && f.bounds().1 >= min)
                || previous.is_some_and(|p| p.key == f.key)
                || next.is_some_and(|n| n.key == f.key)
        })
        .cloned()
        .collect()
}

pub(crate) fn balanced(inputs: &[Arc<Entry>], base: usize) -> bool {
    let rows: u128 = inputs.iter().map(|f| u128::from(f.live())).sum();
    let bytes: u128 = inputs.iter().map(|f| u128::from(f.bytes())).sum();
    rows > 0
        && bytes > 0
        && inputs.iter().all(|f| {
            u128::from(f.live()) * base as u128 <= rows
                && u128::from(f.bytes()) * base as u128 <= bytes
        })
}

/// Across all split groups the aggregate is a necessary bound. Projected
/// group weights are estimates and cannot apportion a proof to individual cuts.
pub(super) fn exceeds_outputs(inputs: &[Arc<Entry>], target: u64, limit: usize) -> bool {
    let required: u128 = inputs
        .iter()
        .map(|f| u128::from(f.canonical_bytes(target)))
        .sum();
    required > limit as u128 * u128::from(target)
}

#[cfg(test)]
pub(crate) fn estimate(
    inputs: &[Arc<Entry>],
    cuts: &[Vec<u8>],
    config: &CompactionConfig,
    rows_per_output: usize,
) -> Result<Vec<Bounds>, EngineError> {
    Ok(estimate_for_selection(
        inputs,
        cuts,
        config,
        rows_per_output,
        config.max_output_files,
    )?
    .expect("configured output capacity checked before the plan limit"))
}

/// Count every projected output for the capacity check. Avoid copying
/// endpoints for a plan that already exceeds its reason-specific limit.
pub(super) fn estimate_for_selection(
    inputs: &[Arc<Entry>],
    cuts: &[Vec<u8>],
    config: &CompactionConfig,
    rows_per_output: usize,
    limit: usize,
) -> Result<Option<Vec<Bounds>>, EngineError> {
    let segments = fanout::scan_with(inputs, cuts, config.max_boundaries)?;
    let mut groups = vec![(0.0, 0.0, None::<Bounds>); cuts.len() + 1];
    for file in inputs.iter().filter(|f| f.live() > 0) {
        let bounds = Bounds::of(file);
        let covered: Vec<_> = segments
            .iter()
            .filter(|s| {
                if s.point {
                    bounds.contains(&s.bounds.min)
                } else {
                    bounds.min <= s.bounds.min && bounds.max >= s.bounds.max
                }
            })
            .collect();
        let mut counts = vec![0usize; groups.len()];
        for segment in &covered {
            let group = cuts.partition_point(|c| c.as_slice() <= segment.bounds.min.as_slice());
            let value = &mut groups[group];
            counts[group] += 1;
            match &mut value.2 {
                Some(bounds) => {
                    bounds.min = bounds.min.clone().min(segment.bounds.min.clone());
                    bounds.max = bounds.max.clone().max(segment.bounds.max.clone());
                }
                None => value.2 = Some(segment.bounds.clone()),
            }
        }
        for (group, count) in groups.iter_mut().zip(counts) {
            group.0 += file.live() as f64 * (count as f64 / covered.len() as f64);
            group.1 += file.live_bytes() * (count as f64 / covered.len() as f64);
        }
    }
    let mut outputs = Vec::new();
    let mut projected = 0usize;
    for (rows, bytes, bounds) in groups {
        if rows <= 0.0 {
            continue;
        }
        let count = (rows / rows_per_output as f64)
            .ceil()
            .max((bytes / (config.target_bytes as f64 * 0.9)).ceil()) as usize;
        projected = projected.saturating_add(count);
        if projected > config.max_output_files {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction estimated outputs",
            });
        }
        if projected <= limit
            && let Some(bounds) = bounds
        {
            outputs.extend(std::iter::repeat_n(bounds, count));
        }
    }
    Ok((projected <= limit).then_some(outputs))
}

pub(super) fn homogeneous(inputs: &[Arc<Entry>], config: &CompactionConfig) -> bool {
    let small = inputs[0].small(config);
    inputs.iter().all(|file| file.small(config) == small)
}

impl Reason {
    pub(super) fn limit(
        self,
        inputs: &[Arc<Entry>],
        quiet: bool,
        config: &CompactionConfig,
    ) -> usize {
        match self {
            Self::DeadRows => usize::from(inputs[0].live() != 0),
            Self::SmallFiles if quiet => inputs.len() - 1,
            Self::SmallFiles => inputs.len() / config.merge_base,
            Self::Overlap => inputs.len() + 1,
        }
        .min(config.max_output_files)
    }
}

impl Candidate {
    pub fn retirement(&self) -> bool {
        self.reason == Reason::DeadRows && self.inputs[0].live() == 0
    }

    pub fn validate_retirement(
        &self,
        current: &crate::format::FileState,
    ) -> Result<(), EngineError> {
        if !self.retirement()
            || self.inputs[0].state.data() != current.data()
            || !matches!(
                current.deleted().mode(),
                crate::storage::analytics::SelectionMode::All
            )
            || current.deleted().cardinality() != current.data().row_count()
        {
            return Err(EngineError::CompactionNoBenefit);
        }
        Ok(())
    }

    /// Reserve each possible output plus its uploads through the last retry.
    pub fn reservation(&self, config: &CompactionConfig, retries: usize) -> u64 {
        let output = config
            .target_bytes
            .saturating_mul(self.max_outputs(config) as u64);
        let uploads = output
            .saturating_add(self.relocation_bytes)
            .saturating_add(self.metadata_bytes);
        self.input_bytes
            .saturating_add(output)
            .saturating_add(uploads.saturating_mul((retries as u64).saturating_add(1)))
    }

    pub fn max_outputs(&self, config: &CompactionConfig) -> usize {
        self.reason.limit(&self.inputs, self.quiet, config)
    }

    pub fn verify(
        &self,
        outputs: &[Bounds],
        moved: &[u64],
        overlap: Option<LiveWitness>,
        config: &CompactionConfig,
    ) -> Result<Evidence, EngineError> {
        let reject = || EngineError::CompactionNoBenefit;
        if outputs.len() > self.max_outputs(config)
            || outputs.is_empty() != self.retirement()
            || moved.len() != self.inputs.len()
        {
            return Err(reject());
        }
        for (index, output) in outputs.iter().enumerate() {
            if output.min > output.max || index > 0 && outputs[index - 1].max >= output.min {
                return Err(reject());
            }
            if self
                .protected
                .iter()
                .any(|gap| output.min < gap.max && output.max > gap.min)
            {
                return Err(reject());
            }
        }
        if !moved
            .iter()
            .zip(&self.inputs)
            .all(|(count, f)| *count == f.live())
        {
            return Err(reject());
        }
        let dead = self.inputs.iter().map(|f| f.deleted()).sum();
        let read_gain = match self.reason {
            Reason::DeadRows if dead > 0 => self.gain,
            Reason::SmallFiles if self.quiet || self.inputs.len() >= self.threshold => {
                1.0 - outputs.len() as f64 / self.inputs.len() as f64
            }
            Reason::Overlap if overlap.is_some() && fanout::separated(outputs, &self.witnesses) => {
                self.gain
            }
            _ => return Err(reject()),
        };
        Ok(Evidence {
            input_files: self.inputs.len(),
            output_files: outputs.len(),
            removed_dead_rows: dead,
            live_overlap: overlap,
            output_bounds: outputs
                .iter()
                .map(|b| OutputBounds {
                    min: b.min.clone(),
                    max: b.max.clone(),
                })
                .collect(),
            read_gain,
        })
    }
}
