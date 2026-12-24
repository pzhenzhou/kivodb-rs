//! A model that follows the real write path for fidelity checks.

use super::model::{File, Model, Operation, Phase, PolicyState, policy_step};
use crate::checkpoint::compaction::plan::Candidate;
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
    predicted: Option<Candidate>,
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

    /// Runs the simulator's own selection twice: with the real file descriptors
    /// (including metadata lengths) in `files`, which advances the failure records like the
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
            self.model.measured.insert(id, file.state);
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
        self.policy.rejected.push(identity.identity);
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
            live_fanout: potential.excess + self.model.live_rows() as u64,
            live_rows: self.model.owners.len(),
        }
    }

    /// Replay only the predicted cuts and check the actual published layout.
    pub(crate) fn rewrite(
        &mut self,
        inputs: &[FileShape],
        after: &[FileShape],
        decode: fn(&[u8]) -> u64,
    ) -> SplitPlan {
        let plan = self.predicted.take().expect("predicted job");
        let chosen: Vec<_> = plan
            .inputs
            .iter()
            .map(|f| self.model.file_of(f.state.data().file_id()))
            .collect();
        assert_eq!(inputs.len(), chosen.len());
        let merged = self.model.merge(&chosen);
        let cuts: Vec<_> = plan
            .cuts
            .iter()
            .map(|cut| decode(cut).to_be_bytes().to_vec())
            .collect();
        let split = self.model.split(&merged, &cuts, chosen.len());
        self.model
            .publish(&chosen, split.outputs, plan.max_outputs(&self.model.config));
        assert_eq!(self.files(), after);
        if plan.witnesses.len() >= 2 {
            SplitPlan::NonInputBoundaries
        } else {
            SplitPlan::ProtectedGaps
        }
    }
}

/// One file of the real path: its shape and persisted descriptor.
#[derive(Clone, Debug)]
pub(crate) struct RealFile {
    pub shape: FileShape,
    pub state: crate::format::FileState,
}

/// Sorted input shapes that the simulator's selector chooses.
pub(crate) struct Prediction {
    pub real_bytes: Option<Vec<FileShape>>,
    pub model_bytes: Option<Vec<FileShape>>,
}

fn select(model: &Model, policy: &mut PolicyState) -> Option<(Vec<FileShape>, Candidate)> {
    let step = policy_step(&model.catalog(), &model.config, policy, Phase::Writing);
    let candidate = step.candidate?;
    let mut shapes: Vec<_> = candidate
        .inputs
        .iter()
        .map(|entry| model.files[&model.file_of(entry.state.data().file_id())].shape())
        .collect();
    shapes.sort_unstable();
    Some((shapes, candidate))
}

/// Whether an external separator was required.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitPlan {
    ProtectedGaps,
    NonInputBoundaries,
}
