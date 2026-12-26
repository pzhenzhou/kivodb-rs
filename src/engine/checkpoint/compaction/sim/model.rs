//! The layout model, its counters and the selector adapter.
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::mirror::FileShape;
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::compaction::fanout::Bounds;
use crate::checkpoint::compaction::plan::{
    Candidate, LiveWitness, PlanIdentity, Reason, Rejection, Rejections,
};
use crate::checkpoint::compaction::{select, tests};
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::format::FileState;

/// Mirrors `write::compaction::DEAD_WAIT_ROUNDS`.
const DEAD_WAIT_ROUNDS: usize = 8;
/// Encoded bytes per row. Byte targets stay far above row targets.
const ROW_BYTES: u64 = 64;
/// Compaction jobs that may run after one flush before the next flush.
pub(super) const JOBS_PER_FLUSH: usize = 2;
const MAX_DRAIN_JOBS: usize = 100_000;
pub(super) const SPACING: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct FileId(u64);
impl FileId {
    pub(super) fn parse(text: &str) -> Self {
        Self(
            text.strip_prefix("sim")
                .and_then(|number| number.parse().ok())
                .expect("simulator file id"),
        )
    }
}
impl fmt::Display for FileId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "sim{}", self.0)
    }
}

/// One immutable data file: sorted physical keys and their deletion marks.
#[derive(Clone)]
pub(super) struct File {
    pub(super) keys: Vec<u64>,
    pub(super) dead: Vec<bool>,
    pub(super) live: usize,
    override_bytes: u64,
}
impl File {
    pub(super) fn new(keys: Vec<u64>) -> Self {
        let live = keys.len();
        Self {
            dead: vec![false; live],
            override_bytes: 0,
            keys,
            live,
        }
    }

    pub(super) fn min(&self) -> u64 {
        *self.keys.first().expect("nonempty file")
    }

    pub(super) fn max(&self) -> u64 {
        *self.keys.last().expect("nonempty file")
    }

    fn kill(&mut self, key: u64) {
        let position = self.keys.binary_search(&key).expect("owned key");
        assert!(!self.dead[position], "key {key} is already dead");
        self.dead[position] = true;
        self.live -= 1;
    }

    pub(super) fn shape(&self) -> FileShape {
        let rows = self.keys.len() as u64;
        FileShape {
            min: self.min(),
            max: self.max(),
            rows,
            deleted: rows - self.live as u64,
        }
    }

    fn live_keys(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.keys
            .iter()
            .enumerate()
            .filter(|(position, _)| !self.dead[*position])
            .map(|(position, key)| (position, *key))
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Operation {
    Put(u64),
    Delete(u64),
}

pub(super) struct Batch {
    pub(super) operations: Vec<Operation>,
    /// Writes stop after this batch until compaction has no candidate.
    pub(super) pause_after: bool,
}

pub(super) struct Workload {
    pub(super) name: &'static str,
    pub(super) batches: Vec<Batch>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Writing,
    Draining,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Arm {
    Off,
    Policy,
}
impl fmt::Display for Arm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Off => "off",
            Self::Policy => "policy",
        })
    }
}

/// The potential function (dead rows, excess fanout, files, override files, override bytes), compared lexicographically.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Potential {
    pub(super) dead_rows: u64,
    pub(super) excess: u64,
    pub(super) files: usize,
    pub(super) override_files: usize,
    pub(super) override_bytes: u64,
}

/// Process-local policy state that `write::compaction::State` keeps.
#[derive(Clone, Default)]
pub(super) struct PolicyState {
    dead_rounds: usize,
    pub(super) rejected: Vec<Arc<PlanIdentity>>,
}

pub(super) struct Step {
    pub(super) candidate: Option<Candidate>,
    examined: usize,
    check: Check,
}

/// The facts of one selection check that explain a stop.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Check {
    pub(super) rejections: Rejections,
    pub(super) max_fanout: usize,
    pub(super) threshold: usize,
    pub(super) capacity_conflict: bool,
}

/// The only adapter between the model and the selector API. The model has no
/// commit-window feedback, so the moved-row bound is unlimited.
pub(super) fn policy_step(
    catalog: &Catalog,
    config: &CompactionConfig,
    state: &mut PolicyState,
    phase: Phase,
) -> Step {
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    state
        .rejected
        .retain(|identity| crate::checkpoint::compaction::plan::matches_layout(identity, &files));
    let threshold = match phase {
        Phase::Writing => config.fan_in,
        Phase::Draining => config.quiet_fan_in,
    };
    let rejected = &state.rejected;
    let mut limits = select::test_limits(config, matches!(phase, Phase::Draining));
    let mut examined = 0;
    let selection = loop {
        let pass = select::choose_for_rewrite(
            catalog,
            limits,
            threshold,
            state.dead_rounds >= DEAD_WAIT_ROUNDS,
            u64::MAX,
            Instant::now() + Duration::from_secs(3600),
            |candidate| {
                let identity = &candidate.identity;
                rejected.iter().any(|old| {
                    old.inputs == identity.inputs
                        && old.cuts == identity.cuts
                        && old.layout == identity.layout
                })
            },
        )
        .expect("simulated selection");
        examined += pass.examined;
        if pass.resume.is_none() {
            break pass;
        }
        limits.resume = pass.resume;
    };
    state.dead_rounds = if selection.dead_waiting {
        state.dead_rounds + 1
    } else {
        0
    };
    if selection
        .candidate
        .as_ref()
        .is_some_and(|candidate| candidate.reason == Reason::DeadRows)
    {
        state.dead_rounds = 0;
    }
    Step {
        check: Check {
            rejections: selection.rejections,
            max_fanout: selection.max_fanout,
            threshold,
            capacity_conflict: selection.capacity_conflict,
        },
        candidate: selection.candidate,
        examined,
    }
}

pub(super) struct MergedRow {
    key: u64,
    input: usize,
    ordinal: usize,
}

pub(super) struct Split {
    pub(super) outputs: Vec<Vec<u64>>,
    pub(super) moved: Vec<u64>,
}

struct Built {
    outputs: Vec<Vec<u64>>,
    moved: Vec<u64>,
    witness: Option<LiveWitness>,
}

#[derive(Clone, Default)]
struct Counters {
    ingested_rows: u64,
    rewritten_rows: u64,
    published_jobs: u64,
    rejected_jobs: u64,
    checks: u64,
    examined: u64,
    examined_max: usize,
    /// Rewritten rows by job kind.
    merge_rows: u64,
    purge_rows: u64,
    reorder_rows: u64,
    /// Rejections summed over every check of the run.
    rejections: Rejections,
    /// The last check of the final drain, which returned no candidate.
    stop: Check,
    drain_jobs: u64,
}

#[derive(Clone)]
pub(super) struct Model {
    pub(super) config: CompactionConfig,
    pub(super) rows_per_file: usize,
    pub(super) files: BTreeMap<FileId, File>,
    pub(super) owners: HashMap<u64, FileId>,
    /// Rewrites per key, accumulated across versions.
    pub(super) rewrites: HashMap<u64, u32>,
    /// Rewrites of the current version of each key; a put starts at zero.
    pub(super) version_rewrites: HashMap<u64, u32>,
    pub(super) next_file: u64,
    /// Facts that the real path measured for a file. A file without an entry
    /// has `ROW_BYTES` per row and its simulator name.
    pub(super) measured: HashMap<FileId, FileState>,
    counters: Counters,
}
impl Model {
    pub(super) fn new(config: CompactionConfig, rows_per_file: usize) -> Self {
        Self {
            config,
            rows_per_file,
            files: BTreeMap::new(),
            owners: HashMap::new(),
            rewrites: HashMap::new(),
            version_rewrites: HashMap::new(),
            next_file: 0,
            measured: HashMap::new(),
            counters: Counters::default(),
        }
    }

    fn add_file(&mut self, keys: Vec<u64>) {
        let id = FileId(self.next_file);
        self.next_file += 1;
        for key in &keys {
            self.owners.insert(*key, id);
        }
        self.files.insert(id, File::new(keys));
    }

    /// Ordered batch semantics: the last operation for a key wins.
    pub(super) fn flush(&mut self, operations: &[Operation]) {
        let mut last = HashMap::new();
        for operation in operations {
            match operation {
                Operation::Put(key) => last.insert(*key, true),
                Operation::Delete(key) => last.insert(*key, false),
            };
        }
        let mut rows = Vec::new();
        for (key, put) in last {
            if let Some(owner) = self.owners.remove(&key) {
                self.files.get_mut(&owner).expect("owner file").kill(key);
            }
            self.version_rewrites.remove(&key);
            if put {
                rows.push(key);
            }
        }
        rows.sort_unstable();
        self.counters.ingested_rows += rows.len() as u64;
        for chunk in rows.chunks(self.rows_per_file) {
            self.add_file(chunk.to_vec());
        }
    }

    /// The model file behind a catalog entry name.
    pub(super) fn file_of(&self, name: &str) -> FileId {
        self.measured
            .iter()
            .find(|(_, file)| file.data().file_id() == name)
            .map_or_else(|| FileId::parse(name), |(id, _)| *id)
    }

    pub(super) fn catalog(&self) -> Catalog {
        let entries: Vec<_> = self
            .files
            .iter()
            .map(|(id, file)| {
                let rows = file.keys.len() as u64;
                if let Some(state) = self.measured.get(id) {
                    return crate::checkpoint::compaction::catalog::entry(state.clone(), None)
                        .unwrap();
                }
                let entry = tests::entry(
                    &id.to_string(),
                    file.min(),
                    file.max(),
                    rows,
                    rows - file.live as u64,
                    rows * ROW_BYTES,
                );
                if file.override_bytes == 0 {
                    entry
                } else {
                    tests::with_patch(&entry, file.override_bytes)
                }
            })
            .collect();
        tests::catalog_with_rows(&entries, self.rows_per_file)
    }

    /// Runs one selection and, when it returns a candidate, one job.
    pub(super) fn compact_once(&mut self, phase: Phase, policy: &mut PolicyState) -> bool {
        let catalog = self.catalog();
        let step = policy_step(&catalog, &self.config, policy, phase);
        self.counters.checks += 1;
        self.counters.examined += step.examined as u64;
        self.counters.examined_max = self.counters.examined_max.max(step.examined);
        self.counters.rejections.absorb(&step.check.rejections);
        let Some(candidate) = step.candidate else {
            self.counters.stop = step.check;
            return false;
        };
        let inputs: Vec<_> = candidate
            .inputs
            .iter()
            .map(|entry| self.file_of(entry.state.data().file_id()))
            .collect();
        let built = self.build(&candidate, &inputs);
        let bounds: Vec<_> = built
            .outputs
            .iter()
            .map(|keys| Bounds {
                min: keys[0].to_be_bytes().to_vec(),
                max: keys[keys.len() - 1].to_be_bytes().to_vec(),
            })
            .collect();
        match candidate.verify(&bounds, &built.moved, built.witness, &self.config) {
            Ok(_) => {
                self.publish(&inputs, built.outputs, candidate.max_outputs(&self.config));
                self.counters.published_jobs += 1;
            }
            Err(EngineError::CompactionNoBenefit) => {
                self.counters.rejected_jobs += 1;
                policy.rejected.push(candidate.identity.clone());
            }
            Err(error) => panic!("unexpected verification error: {error}"),
        }
        true
    }

    /// Runs jobs until the selector returns no candidate. Records the largest
    /// job count of any drain and the facts of the last stop.
    pub(super) fn drain(&mut self, policy: &mut PolicyState) {
        for jobs in 0..MAX_DRAIN_JOBS {
            if !self.compact_once(Phase::Draining, policy) {
                self.counters.drain_jobs = self.counters.drain_jobs.max(jobs as u64);
                return;
            }
        }
        panic!("compaction did not stop within {MAX_DRAIN_JOBS} jobs");
    }

    pub(super) fn merge(&self, inputs: &[FileId]) -> Vec<MergedRow> {
        let mut merged = Vec::new();
        for (input, id) in inputs.iter().enumerate() {
            for (ordinal, key) in self.files[id].live_keys() {
                merged.push(MergedRow {
                    key,
                    input,
                    ordinal,
                });
            }
        }
        merged.sort_unstable_by_key(|row| row.key);
        merged
    }

    /// Mirrors the output split of `build.rs`: a new file at each cut group
    /// change and at the row target.
    pub(super) fn split(&self, merged: &[MergedRow], cuts: &[Vec<u8>], inputs: usize) -> Split {
        let group =
            |key: u64| cuts.partition_point(|cut| cut.as_slice() <= key.to_be_bytes().as_slice());
        let mut outputs: Vec<Vec<u64>> = Vec::new();
        let mut moved = vec![0; inputs];
        for row in merged {
            let start = outputs.last().is_none_or(|last| {
                last.len() == self.config.target_rows
                    || group(*last.last().expect("nonempty output")) != group(row.key)
            });
            if start {
                outputs.push(Vec::new());
            }
            outputs.last_mut().expect("open output").push(row.key);
            moved[row.input] += 1;
        }
        Split { outputs, moved }
    }

    fn build(&self, candidate: &Candidate, inputs: &[FileId]) -> Built {
        let merged = self.merge(inputs);
        let Split { outputs, moved } = self.split(&merged, &candidate.cuts, inputs.len());
        let witness = merged
            .iter()
            .find(|row| {
                candidate
                    .inputs
                    .iter()
                    .filter(|input| {
                        let key = row.key.to_be_bytes();
                        input.live() > 0
                            && input.bounds().0 <= key.as_slice()
                            && key.as_slice() <= input.bounds().1
                    })
                    .count()
                    > 1
            })
            .map(|row| LiveWitness {
                cluster: row.key.to_be_bytes().to_vec(),
                file: candidate.inputs[row.input].key.clone(),
                ordinal: row.ordinal as u64,
            });
        Built {
            outputs,
            moved,
            witness,
        }
    }

    pub(super) fn publish(
        &mut self,
        inputs: &[FileId],
        outputs: Vec<Vec<u64>>,
        max_outputs: usize,
    ) {
        let before = self.potential();
        assert!(
            outputs.len() <= max_outputs,
            "{} outputs from {} inputs",
            outputs.len(),
            inputs.len()
        );
        for id in inputs {
            self.files.remove(id).expect("input file");
            self.measured.remove(id);
        }
        let moved: u64 = outputs.iter().map(|keys| keys.len() as u64).sum();
        // Merge removes files, purge rewrites one file, reorder only removes overlap.
        if outputs.len() < inputs.len() {
            self.counters.merge_rows += moved;
        } else if inputs.len() == 1 {
            self.counters.purge_rows += moved;
        } else {
            self.counters.reorder_rows += moved;
        }
        for keys in outputs {
            for key in &keys {
                *self.rewrites.entry(*key).or_default() += 1;
                *self.version_rewrites.entry(*key).or_default() += 1;
            }
            self.counters.rewritten_rows += keys.len() as u64;
            self.add_file(keys);
        }
        let after = self.potential();
        assert!(
            after < before,
            "potential did not drop: {before:?} -> {after:?}"
        );
        self.check_owners();
    }

    fn check_owners(&self) {
        let live: usize = self.files.values().map(|file| file.live).sum();
        assert_eq!(live, self.owners.len(), "live rows and owners differ");
        for (key, id) in &self.owners {
            let file = &self.files[id];
            let position = file.keys.binary_search(key).expect("owned key in file");
            assert!(!file.dead[position], "owner points to a dead row");
        }
    }

    fn live_intervals(&self) -> (Vec<u64>, Vec<u64>) {
        let mut minimums = Vec::new();
        let mut maximums = Vec::new();
        for file in self.files.values().filter(|file| file.live > 0) {
            minimums.push(file.min());
            maximums.push(file.max());
        }
        minimums.sort_unstable();
        maximums.sort_unstable();
        (minimums, maximums)
    }

    pub(super) fn potential(&self) -> Potential {
        let (minimums, maximums) = self.live_intervals();
        let excess: u64 = self
            .owners
            .keys()
            .map(|key| {
                (minimums.partition_point(|min| min <= key)
                    - maximums.partition_point(|max| max < key))
                .saturating_sub(1) as u64
            })
            .sum();
        Potential {
            dead_rows: self
                .files
                .values()
                .map(|file| (file.keys.len() - file.live) as u64)
                .sum(),
            files: self.files.len(),
            excess,
            override_files: self.files.values().filter(|f| f.override_bytes > 0).count(),
            override_bytes: self.files.values().map(|f| f.override_bytes).sum(),
        }
    }

    pub(super) fn measure(&self) -> Layout {
        let (minimums, maximums) = self.live_intervals();
        let mut max_fanout = 0;
        let mut open = 0usize;
        let mut end = 0;
        for min in &minimums {
            while end < maximums.len() && maximums[end] < *min {
                open -= 1;
                end += 1;
            }
            open += 1;
            max_fanout = max_fanout.max(open);
        }
        let potential = self.potential();
        Layout {
            files: self.files.len() as f64,
            small_files: self
                .files
                .values()
                .filter(|file| file.live < self.config.target_rows / 2)
                .count() as f64,
            dead_rows: potential.dead_rows as f64,
            average_fanout: (potential.excess + self.owners.len() as u64) as f64
                / self.owners.len().max(1) as f64,
            max_fanout: max_fanout as f64,
        }
    }

    /// Stop facts of the final drain, then the rejection totals of the run.
    pub(super) fn stop_fields(&self) -> Vec<(&'static str, String, f64)> {
        let stop = &self.counters.stop;
        let flag = |value: bool| f64::from(u8::from(value));
        let mut fields = vec![
            (
                "stop",
                "drain_jobs_max".to_string(),
                self.counters.drain_jobs as f64,
            ),
            ("stop", "max_fanout".to_string(), stop.max_fanout as f64),
            ("stop", "threshold".to_string(), stop.threshold as f64),
            (
                "stop",
                "capacity_conflict".to_string(),
                flag(stop.capacity_conflict),
            ),
            (
                "stop",
                "unserviceable".to_string(),
                flag(stop.max_fanout >= stop.threshold),
            ),
        ];
        for (scope, rejections) in [
            ("stop", stop.rejections),
            ("rejected", self.counters.rejections),
        ] {
            for rejection in Rejection::ALL {
                fields.push((scope, snake(rejection), rejections.count(rejection) as f64));
            }
        }
        fields
    }

    /// Mean, p50, p99 and maximum rewrites over the live rows, counted per
    /// key across versions (`per_version == false`) or for the live version.
    pub(super) fn rewrite_distribution(&self, per_version: bool) -> [f64; 4] {
        let counts = if per_version {
            &self.version_rewrites
        } else {
            &self.rewrites
        };
        let mut values: Vec<_> = self
            .owners
            .keys()
            .map(|key| counts.get(key).copied().unwrap_or(0))
            .collect();
        values.sort_unstable();
        if values.is_empty() {
            return [0.0; 4];
        }
        let at = |fraction: f64| {
            values[((values.len() as f64 * fraction).ceil() as usize).saturating_sub(1)] as f64
        };
        let mean = values.iter().map(|value| f64::from(*value)).sum::<f64>() / values.len() as f64;
        [mean, at(0.5), at(0.99), at(1.0)]
    }

    pub(super) fn live_rows(&self) -> usize {
        self.owners.len()
    }

    pub(super) fn ingested_rows(&self) -> u64 {
        self.counters.ingested_rows
    }

    pub(super) fn write_cost(&self) -> WriteCost {
        let percentiles = |counts: &HashMap<u64, u32>| {
            let mut values: Vec<_> = self
                .owners
                .keys()
                .map(|key| counts.get(key).copied().unwrap_or(0))
                .collect();
            values.sort_unstable();
            let at = |fraction: f64| {
                values
                    .get(((values.len() as f64 * fraction).ceil() as usize).saturating_sub(1))
                    .copied()
                    .unwrap_or(0) as f64
            };
            (at(0.99), at(1.0))
        };
        let (key_p99, key_max) = percentiles(&self.rewrites);
        let (version_p99, version_max) = percentiles(&self.version_rewrites);
        let jobs = self.counters.published_jobs + self.counters.rejected_jobs;
        let ingested = self.counters.ingested_rows.max(1) as f64;
        WriteCost {
            amplification: self.counters.rewritten_rows as f64 / ingested,
            merge_amplification: self.counters.merge_rows as f64 / ingested,
            purge_amplification: self.counters.purge_rows as f64 / ingested,
            reorder_amplification: self.counters.reorder_rows as f64 / ingested,
            rewrite_p99: key_p99,
            rewrite_max: key_max,
            version_rewrite_p99: version_p99,
            version_rewrite_max: version_max,
            rejected_ratio: self.counters.rejected_jobs as f64 / jobs.max(1) as f64,
            published_jobs: self.counters.published_jobs as f64,
            checks: self.counters.checks as f64,
            examined_mean: self.counters.examined as f64 / self.counters.checks.max(1) as f64,
            examined_max: self.counters.examined_max as f64,
        }
    }
}

/// `NoOverlap` becomes `no_overlap`.
fn snake(rejection: Rejection) -> String {
    let mut name = String::new();
    for (index, letter) in format!("{rejection:?}").chars().enumerate() {
        if letter.is_uppercase() && index > 0 {
            name.push('_');
        }
        name.push(letter.to_ascii_lowercase());
    }
    name
}

/// Layout that the write path leaves behind.
#[derive(Clone, Debug, Default)]
pub(super) struct Layout {
    files: f64,
    small_files: f64,
    dead_rows: f64,
    average_fanout: f64,
    max_fanout: f64,
}
impl Layout {
    pub(super) fn fields(&self) -> [(&'static str, f64); 5] {
        [
            ("files", self.files),
            ("small_files", self.small_files),
            ("dead_rows", self.dead_rows),
            ("average_fanout", self.average_fanout),
            ("max_fanout", self.max_fanout),
        ]
    }

    pub(super) fn add(&mut self, other: &Layout) {
        self.files += other.files;
        self.small_files += other.small_files;
        self.dead_rows += other.dead_rows;
        self.average_fanout += other.average_fanout;
        self.max_fanout += other.max_fanout;
    }

    pub(super) fn divided(&self, count: usize) -> Layout {
        let count = count.max(1) as f64;
        Layout {
            files: self.files / count,
            small_files: self.small_files / count,
            dead_rows: self.dead_rows / count,
            average_fanout: self.average_fanout / count,
            max_fanout: self.max_fanout / count,
        }
    }
}

/// Write-side counts of one run.
#[derive(Clone, Debug)]
pub(super) struct WriteCost {
    pub(super) amplification: f64,
    pub(super) merge_amplification: f64,
    pub(super) purge_amplification: f64,
    pub(super) reorder_amplification: f64,
    /// Rewrites per live key, accumulated across all versions of the key.
    pub(super) rewrite_p99: f64,
    pub(super) rewrite_max: f64,
    /// Rewrites of the live version of each key.
    pub(super) version_rewrite_p99: f64,
    pub(super) version_rewrite_max: f64,
    pub(super) rejected_ratio: f64,
    pub(super) published_jobs: f64,
    pub(super) checks: f64,
    pub(super) examined_mean: f64,
    pub(super) examined_max: f64,
}
impl WriteCost {
    pub(super) fn fields(&self) -> [(&'static str, f64); 13] {
        [
            ("w1_amplification", self.amplification),
            ("w1_merge", self.merge_amplification),
            ("w1_purge", self.purge_amplification),
            ("w1_reorder", self.reorder_amplification),
            ("w2_rewrite_p99", self.rewrite_p99),
            ("w2_rewrite_max", self.rewrite_max),
            ("w2_version_p99", self.version_rewrite_p99),
            ("w2_version_max", self.version_rewrite_max),
            ("w4_rejected_ratio", self.rejected_ratio),
            ("published_jobs", self.published_jobs),
            ("checks", self.checks),
            ("examined_mean", self.examined_mean),
            ("examined_max", self.examined_max),
        ]
    }
}

#[test]
fn compaction_override_only_drain_leaves_physical_layout_alone() {
    let mut model = Model::new(CompactionConfig::default(), 16);
    model.flush(&[Operation::Put(1), Operation::Put(2)]);
    model.files.values_mut().next().unwrap().override_bytes = 32;
    let before = model.potential();
    assert_eq!((before.override_files, before.override_bytes), (1, 32));
    let mut policy = PolicyState::default();
    let step = policy_step(
        &model.catalog(),
        &model.config,
        &mut policy,
        Phase::Draining,
    );
    assert!(step.candidate.is_none());
    assert_eq!(model.potential(), before);
    assert!(!model.compact_once(Phase::Draining, &mut policy));
}
