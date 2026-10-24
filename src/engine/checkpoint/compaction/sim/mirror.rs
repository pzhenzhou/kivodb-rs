//! A model that follows the real write path for fidelity checks.
use super::model::{File, FileId, Model, Operation};
use crate::checkpoint::compaction::fanout;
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
            .filter(|entry| chosen.contains(&FileId::parse(entry.state.data().file_id())))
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

/// The two split plans that the selector evaluates for a candidate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitPlan {
    ProtectedGaps,
    NonInputBoundaries,
}
