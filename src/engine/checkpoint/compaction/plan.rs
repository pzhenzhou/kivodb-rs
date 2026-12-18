//! A fixed split plan and the checks that authorize a physical rewrite.
use std::sync::Arc;

use super::catalog::Entry;
use super::fanout::{self, Bounds};
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    OpenFiles,
    DeadRows,
    Overrides,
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
    /// Input fanout is below the threshold and the file count does not drop.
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

    #[cfg(test)]
    pub(crate) fn absorb(&mut self, other: &Rejections) {
        for (sum, count) in self.counts.iter_mut().zip(other.counts) {
            *sum += count;
        }
    }

    pub fn count(&self, rejection: Rejection) -> u64 {
        self.counts[rejection as usize]
    }
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ReferenceRange {
    pub bounds: Bounds,
    pub weight: f64,
    pub open: bool,
}
/// Exact input, split and neighborhood identity of one attempt. The policy
/// configuration is fixed for the process, so it is not part of the identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlanIdentity {
    pub inputs: Vec<FileKey>,
    pub cuts: Vec<Vec<u8>>,
    pub(crate) layout: Vec<Arc<Entry>>,
}
impl PlanIdentity {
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
    inputs.len() == identity.inputs.len() && neighborhood(&inputs, files) == identity.layout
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
    pub reference: Vec<ReferenceRange>,
    pub reason: Reason,
    pub identity: Arc<PlanIdentity>,
    pub estimated: Vec<Bounds>,
    pub score: f64,
    pub high_fanout: bool,
    pub input_bytes: u64,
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
    let bytes: f64 = inputs.iter().map(|f| f.live_bytes()).sum();
    rows > 0
        && bytes > 0.0
        && inputs.iter().all(|f| {
            u128::from(f.live()) * base as u128 <= rows && f.live_bytes() * base as f64 <= bytes
        })
}

/// Across all split groups the aggregate is a necessary bound. Projected
/// group weights are estimates and cannot apportion a proof to individual cuts.
pub(super) fn exceeds_outputs(inputs: &[Arc<Entry>], target: u64) -> bool {
    let required: u128 = inputs
        .iter()
        .map(|f| u128::from(f.canonical_bytes(target)))
        .sum();
    required > inputs.len() as u128 * u128::from(target)
}

pub(crate) fn estimate(
    inputs: &[Arc<Entry>],
    cuts: &[Vec<u8>],
    config: &CompactionConfig,
) -> Result<Vec<Bounds>, EngineError> {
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
    for (rows, bytes, bounds) in groups {
        if rows <= 0.0 {
            continue;
        }
        let count = (rows / config.target_rows as f64)
            .ceil()
            .max((bytes / (config.target_bytes as f64 * 0.9)).ceil()) as usize;
        if outputs.len().saturating_add(count) > config.max_output_files {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction estimated outputs",
            });
        }
        if let Some(bounds) = bounds {
            outputs.extend(std::iter::repeat_n(bounds, count));
        }
    }
    Ok(outputs)
}

pub(crate) fn commit_bytes(rows: u64, inputs: usize) -> u64 {
    rows.saturating_mul(256)
        .saturating_add(inputs as u64 * 24 * 1024)
}

pub(crate) fn gain(inputs: &[Bounds], outputs: &[Bounds], reference: &[ReferenceRange]) -> f64 {
    reference
        .iter()
        .map(|r| {
            r.weight
                * (inputs
                    .iter()
                    .filter(|f| {
                        if r.open {
                            f.min < r.bounds.max && f.max > r.bounds.min
                        } else {
                            f.intersects(&r.bounds)
                        }
                    })
                    .count() as f64
                    - outputs
                        .iter()
                        .filter(|f| {
                            if r.open {
                                f.min < r.bounds.max && f.max > r.bounds.min
                            } else {
                                f.intersects(&r.bounds)
                            }
                        })
                        .count() as f64)
        })
        .sum()
}
impl Candidate {
    pub fn verify(
        &self,
        outputs: &[Bounds],
        moved: &[u64],
        overlap: Option<LiveWitness>,
        config: &CompactionConfig,
    ) -> Result<Evidence, EngineError> {
        let reject = || EngineError::CompactionNoBenefit;
        if outputs.len() > self.inputs.len() || moved.len() != self.inputs.len() {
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
        let sum: u128 = moved.iter().map(|n| u128::from(*n)).sum();
        if self.inputs.len() > 1
            && (sum == 0
                || moved
                    .iter()
                    .any(|n| u128::from(*n) * config.merge_base as u128 > sum))
        {
            return Err(reject());
        }
        let dead = self.inputs.iter().map(|f| f.deleted()).sum();
        if dead == 0
            && outputs.len() == self.inputs.len()
            && overlap.is_none()
            && !self
                .inputs
                .iter()
                .any(|i| i.state.overrides().objects().next().is_some())
        {
            return Err(reject());
        }
        let inputs: Vec<_> = self
            .inputs
            .iter()
            .filter(|f| f.live() > 0)
            .map(|f| Bounds::of(f))
            .collect();
        let read_gain = gain(&inputs, outputs, &self.reference);
        if self.reason == Reason::OpenFiles && read_gain < config.min_read_gain {
            return Err(reject());
        }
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
