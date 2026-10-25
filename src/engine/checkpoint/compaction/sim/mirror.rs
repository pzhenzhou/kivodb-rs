//! A model that follows the real write path for fidelity checks.
use std::sync::Arc;

use super::model::{File, FileId, Measured, Model, Operation, Phase, PolicyState, policy_step};
use crate::checkpoint::compaction::fanout;
use crate::checkpoint::compaction::plan::PlanIdentity;
use crate::common::config::CompactionConfig;

/// Integer shape of one data file, compared between the model and the real
/// write path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FileShape {
    pub min: u64,
    pub max: u64,
    pub rows: u64,
    pub deleted: u64,
}

/// The potential function in the tuple order of the real-path test helper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shape {
    pub dead_rows: u64,
    pub files: usize,
    pub live_fanout: u64,
    pub live_rows: usize,
}

/// A model that follows real flushes and real compaction inputs, so that a
/// test can compare its predicted layout with the real write path.
pub(crate) struct Mirror {
    model: Model,
    policy: PolicyState,
    predicted: Option<Arc<PlanIdentity>>,
}
impl Mirror {
    pub(crate) fn new(rows_per_file: usize, target_rows: usize) -> Self {
        let config = CompactionConfig {
            enabled: true,
            target_rows,
            ..CompactionConfig::default()
        };
        Self {
            model: Model::new(config, rows_per_file),
            policy: PolicyState::default(),
            predicted: None,
        }
    }

    pub(crate) fn flush(&mut self, keys: &[u64]) {
        let operations: Vec<_> = keys.iter().map(|key| Operation::Put(*key)).collect();
        self.model.flush(&operations);
    }

    pub(crate) fn files(&self) -> Vec<FileShape> {
        let mut shapes: Vec<_> = self.model.files.values().map(File::shape).collect();
        shapes.sort_unstable();
        shapes
    }

    /// Runs the simulator's own selection twice: with the real encoded sizes
    /// and file ids in `files`, which advances the failure records like the
    /// real check, and with the model's fixed bytes per row and its own names,
    /// which changes no state.
    pub(crate) fn predict(&mut self, files: &[RealFile]) -> Prediction {
        self.model.measured.clear();
        let mut policy = self.policy.clone();
        let model_bytes = select(&self.model, &mut policy).map(|(shapes, _)| shapes);
        let mut model: Vec<_> = self
            .model
            .files
            .iter()
            .map(|(id, file)| (file.shape(), *id))
            .collect();
        model.sort_unstable_by_key(|(shape, _)| *shape);
        let mut real = files.to_vec();
        real.sort_unstable_by_key(|file| file.shape);
        assert_eq!(model.len(), real.len(), "file counts differ");
        for ((shape, id), file) in model.into_iter().zip(real) {
            assert_eq!(shape, file.shape, "file shapes differ");
            self.model.measured.insert(
                id,
                Measured {
                    bytes: file.bytes,
                    name: file.name,
                },
            );
        }
        let real_bytes = select(&self.model, &mut self.policy).map(|(shapes, identity)| {
            self.predicted = Some(identity);
            shapes
        });
        Prediction {
            real_bytes,
            model_bytes,
        }
    }

    /// Records that the real publication gate rejected the predicted plan.
    pub(crate) fn reject_predicted(&mut self) {
        let identity = self.predicted.take().expect("a predicted plan");
        self.policy.rejected.push(identity);
    }

    /// The visible keys: one live row per key, in key order.
    pub(crate) fn live_keys(&self) -> Vec<u64> {
        let mut keys: Vec<_> = self.model.owners.keys().copied().collect();
        keys.sort_unstable();
        keys
    }

    pub(crate) fn shape(&self) -> Shape {
        let potential = self.model.potential();
        Shape {
            dead_rows: potential.dead_rows,
            files: potential.files,
            live_fanout: potential.live_fanout,
            live_rows: self.model.owners.len(),
        }
    }

    /// Rewrites the files with these input shapes and returns the split plan
    /// that reproduces the real layout `after`. The selector chooses between
    /// the protected-gap plan and the plan with non-input boundaries; the
    /// model must reproduce the real result with exactly one of them.
    pub(crate) fn rewrite(&mut self, inputs: &[FileShape], after: &[FileShape]) -> SplitPlan {
        let mut chosen = Vec::new();
        for input in inputs {
            let id = self
                .model
                .files
                .iter()
                .find(|(id, file)| file.shape() == *input && !chosen.contains(*id))
                .map(|(id, _)| *id)
                .expect("real input exists in the model");
            chosen.push(id);
        }
        let mut predictions = Vec::new();
        for plan in [SplitPlan::ProtectedGaps, SplitPlan::NonInputBoundaries] {
            let cuts = self.cuts(&chosen, plan);
            let mut model = self.model.clone();
            let merged = model.merge(&chosen);
            let split = model.split(&merged, &cuts, chosen.len());
            model.publish(&chosen, split.outputs);
            let mut shapes: Vec<_> = model.files.values().map(File::shape).collect();
            shapes.sort_unstable();
            if shapes == after {
                self.model = model;
                return plan;
            }
            predictions.push((plan, shapes));
        }
        panic!("no split plan reproduces the real layout {after:?}: {predictions:?}");
    }

    /// The cuts of `select::evaluate` for one plan, in key order.
    fn cuts(&self, chosen: &[FileId], plan: SplitPlan) -> Vec<Vec<u8>> {
        let catalog = self.model.catalog();
        let entries: Vec<_> = catalog.entries.values().cloned().collect();
        let input_entries: Vec<_> = entries
            .iter()
            .filter(|entry| chosen.contains(&self.model.file_of(entry.state.data().file_id())))
            .cloned()
            .collect();
        let mut cuts: Vec<_> = fanout::gaps(&input_entries, &entries)
            .into_iter()
            .map(|gap| gap.max)
            .collect();
        if plan == SplitPlan::NonInputBoundaries {
            let live = || {
                chosen
                    .iter()
                    .map(|id| &self.model.files[id])
                    .filter(|file| file.live > 0)
            };
            if let (Some(low), Some(high)) =
                (live().map(File::min).min(), live().map(File::max).max())
            {
                for (id, file) in &self.model.files {
                    if file.live == 0 || chosen.contains(id) {
                        continue;
                    }
                    for bound in [file.min(), file.max()] {
                        if low < bound && bound < high {
                            cuts.push(bound.to_be_bytes().to_vec());
                        }
                    }
                }
            }
        }
        cuts.sort();
        cuts.dedup();
        cuts
    }
}

/// One file of the real path: its shape, encoded data bytes and file id.
#[derive(Clone, Debug)]
pub(crate) struct RealFile {
    pub shape: FileShape,
    pub bytes: u64,
    pub name: String,
}

/// Sorted input shapes that the simulator's selector chooses.
pub(crate) struct Prediction {
    pub real_bytes: Option<Vec<FileShape>>,
    pub model_bytes: Option<Vec<FileShape>>,
}

fn select(model: &Model, policy: &mut PolicyState) -> Option<(Vec<FileShape>, Arc<PlanIdentity>)> {
    let step = policy_step(&model.catalog(), &model.config, policy, Phase::Writing);
    let candidate = step.candidate?;
    let mut shapes: Vec<_> = candidate
        .inputs
        .iter()
        .map(|entry| model.files[&model.file_of(entry.state.data().file_id())].shape())
        .collect();
    shapes.sort_unstable();
    Some((shapes, candidate.identity.clone()))
}

/// The two split plans that the selector evaluates for a candidate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitPlan {
    ProtectedGaps,
    NonInputBoundaries,
}
