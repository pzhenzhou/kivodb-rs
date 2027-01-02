//! Revalidate a physical rewrite against the publication owner's current head.
use std::sync::Arc;

use tokio::time::Instant;

use super::catalog::{self, Catalog, Generation};
use super::fanout::{self, Bounds};
use super::mapping::{Mapping, Origins, Position, Positions};
use super::plan::Candidate;
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::index::base::{DeletionRequest, DeletionSource, DirectorySnapshot};
use crate::resources::Retained;
use crate::storage::analytics::{FileState, SelectionMode};

#[derive(Clone, Copy)]
pub(crate) enum Rejection {
    ChangedBase,
    ChangedPatch,
    ExternalOverlap,
    LostProgress,
}

pub(crate) struct Commit {
    pub origins: Origins,
    pub positions: Vec<Positions>,
    pub deleted: Vec<Vec<u64>>,
}
impl Commit {
    pub(crate) fn lookup(&self, input: usize, ordinal: u64) -> Option<Position> {
        let position = self.positions.get(input)?.lookup(ordinal)?;
        self.deleted
            .get(position.output)?
            .binary_search(&position.ordinal)
            .is_err()
            .then_some(position)
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare(
    mapping: Arc<Mapping>,
    candidate: &Candidate,
    rejection: &mut Rejection,
    capture: Arc<DirectorySnapshot>,
    head: Arc<DirectorySnapshot>,
    catalog: &Catalog,
    outputs: Vec<(Bounds, u64)>,
    source: &dyn DeletionSource,
    config: &CompactionConfig,
    deadline: Instant,
    lease: Retained,
    work: Arc<crate::resources::WorkLimit>,
) -> Result<Commit, EngineError> {
    if catalog.generation != Generation(head.generation)
        || catalog.identity != head.identity
        || capture.identity != head.identity
    {
        return Err(checkpoint::corrupt("compaction head catalog identity"));
    }
    if candidate.inputs.len() != mapping.inputs.len() {
        return Err(checkpoint::corrupt("compaction input count"));
    }
    let reject = || EngineError::CompactionNoBenefit;
    let mut inputs = Vec::new();
    let mut added = Vec::new();
    let mut capture_dead = 0u64;
    let mut old_deleted = Vec::new();
    let mut deletion_bytes = 0u64;
    for old in &mapping.inputs {
        let key = crate::format::page::FileKey::from_file(old.data());
        *rejection = Rejection::ChangedBase;
        let current = if catalog.paged() {
            let state = head
                .files
                .as_ref()
                .ok_or_else(reject)?
                .file(&key)
                .map_err(crate::format::format_error)?
                .ok_or_else(reject)?;
            catalog::entry(state, None)?
        } else {
            catalog
                .entries
                .get(&key.encoded())
                .cloned()
                .ok_or_else(reject)?
        };
        if current.state.data() != old.data() {
            return Err(reject());
        }
        // A dense selection now needs one u64 per deleted row. Check the
        // input vectors before materializing an All selection.
        deletion_bytes = deletion_bytes.saturating_add(
            old.deleted()
                .cardinality()
                .saturating_add(current.state.deleted().cardinality())
                .saturating_mul(size_of::<u64>() as u64),
        );
        checkpoint::bound(
            "compaction deletion positions",
            deletion_bytes,
            config.memory_bytes,
        )?;
        let before = deleted(
            source,
            capture.clone(),
            old.clone(),
            deadline,
            lease.clone(),
            &work,
        )
        .await?;
        let after = deleted(
            source,
            head.clone(),
            current.state.clone(),
            deadline,
            lease.clone(),
            &work,
        )
        .await?;
        capture_dead += before.len() as u64;
        added.push(added_deletions(&before, &after)?);
        old_deleted.push(before);
        inputs.push(current.clone());
    }
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    let old_mapping = mapping.clone();
    let output_rows: Vec<_> = outputs.iter().map(|(_, rows)| *rows).collect();
    let commit = crate::resources::pressure::blocking(move || {
        let _lease = lease;
        let origins = old_mapping.origins(&output_rows)?;
        let mut covered = 0;
        let mut positions = Vec::with_capacity(added.len());
        let mut output_deleted = vec![Vec::new(); output_rows.len()];
        for (index, new_deleted) in added.iter().enumerate() {
            let mut reader = old_mapping.open(index)?;
            reader.work = Some(work.clone());
            let input = &old_mapping.inputs[index];
            if reader.count != input.data().row_count() - input.deleted().cardinality() {
                return Err(checkpoint::corrupt("compaction mapping coverage"));
            }
            let forward = old_mapping.positions(index)?;
            let mut previous = None;
            let mut mapped_deletes = 0;
            for offset in 0..reader.count {
                let record = reader.record(offset)?;
                if old_deleted[index]
                    .binary_search(&record.old_ordinal)
                    .is_ok()
                    || record.old_ordinal >= input.data().row_count()
                    || previous.is_some_and(|old| old >= record.old_ordinal)
                    || output_rows
                        .get(record.position.output)
                        .is_none_or(|rows| record.position.ordinal >= *rows)
                {
                    return Err(checkpoint::corrupt("compaction mapping order or domain"));
                }
                previous = Some(record.old_ordinal);
                let is_deleted = new_deleted.binary_search(&record.old_ordinal).is_ok();
                if is_deleted {
                    mapped_deletes += 1;
                    output_deleted[record.position.output].push(record.position.ordinal);
                }
                // Each output slot names exactly one origin. Strict input
                // order and the reciprocal check establish injectivity.
                if origins.get(record.position.output, record.position.ordinal)?
                    != (index, record.old_ordinal)
                {
                    return Err(checkpoint::corrupt("non-reciprocal compaction mapping"));
                }
                covered += 1;
            }
            positions.push(forward);
            if mapped_deletes != new_deleted.len() {
                return Err(checkpoint::corrupt("compaction D_new mapping coverage"));
            }
        }
        // Inputs are traversed in old ordinal order. Relocation can reorder
        // output positions, so normalize each output once after mapping.
        for positions in &mut output_deleted {
            positions.sort_unstable();
        }
        if origins.len() != covered {
            return Err(checkpoint::corrupt("compaction output mapping coverage"));
        }
        Ok::<_, EngineError>(Commit {
            origins,
            positions,
            deleted: output_deleted,
        })
    })
    .await
    .map_err(checkpoint::worker_error)??;
    let live_outputs: Vec<_> = outputs
        .iter()
        .zip(&commit.deleted)
        .filter(|((_, rows), deleted)| *rows > deleted.len() as u64)
        .map(|((bounds, _), _)| bounds.clone())
        .collect();
    let live_inputs: Vec<_> = inputs
        .iter()
        .filter(|input| input.live() > 0)
        .map(|input| Bounds::of(input))
        .collect();
    *rejection = Rejection::LostProgress;
    let projection = catalog.intervals();
    let overlap = candidate.reason == super::plan::Reason::Overlap;
    if overlap {
        let common = fanout::intersection(&inputs).ok_or_else(reject)?;
        let emitted: Vec<_> = outputs.iter().map(|(bounds, _)| bounds.clone()).collect();
        let separated = if let Some(directory) = projection {
            let mut hits = vec![0; emitted.len()];
            let total = fanout::visit_witnesses(directory, &inputs, &common, |_, min, max| {
                for (out, count) in emitted.iter().zip(&mut hits) {
                    *count += usize::from(min <= out.max.as_slice() && out.min.as_slice() <= max);
                }
            })?;
            hits.into_iter().all(|count| count <= total.div_ceil(2))
        } else {
            let witnesses = fanout::witnesses(&inputs, &files, &common);
            fanout::separated(&emitted, &witnesses)
        };
        if !separated {
            return Err(reject());
        }
    }
    if outputs.len() > candidate.max_outputs(config)
        || outputs
            .windows(2)
            .any(|pair| pair[0].0.max >= pair[1].0.min)
    {
        return Err(reject());
    }
    let cuts: Vec<_> = live_outputs
        .iter()
        .flat_map(|b| [b.min.clone(), b.max.clone()])
        .collect();
    let mut cells = fanout::scan_with(&inputs, &cuts, config.max_boundaries)?;
    // Outputs are pairwise disjoint. Where a selected input covers the
    // cell, replacement cannot increase fanout. In a gap, any external
    // overlap makes a new covering output unsafe, even over part of a cell.
    // For strict improvement a single external witness also suffices.
    for cell in &mut cells {
        if cell.fanout > 1 {
            continue;
        }
        let min = cell.bounds.min.as_slice();
        let max = cell.bounds.max.as_slice();
        let intersects = |(a, b): (&[u8], &[u8])| {
            if cell.point {
                a <= min && b >= min
            } else {
                a < max && b > min
            }
        };
        let external = if let Some(directory) = projection {
            directory
                .intersections(min, max)
                .map_err(crate::format::format_error)?
                .filter(|range| intersects(*range))
                .nth(cell.fanout)
                .is_some()
        } else {
            files.iter().any(|file| {
                file.live() > 0
                    && !inputs.iter().any(|i| i.key == file.key)
                    && intersects(file.bounds())
            })
        };
        cell.fanout += usize::from(external);
    }
    // Every added tombstone is still present in the output, so only
    // deletions already omitted at capture count as physical purges.
    if let Err(reason) = certify(
        &cells,
        &live_inputs,
        &live_outputs,
        !overlap && (capture_dead > 0 || outputs.len() < inputs.len()),
    ) {
        *rejection = reason;
        return Err(reject());
    }
    if Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "compaction head validation",
        });
    }
    Ok(commit)
}

// The sweep cuts at every old and new endpoint. An interval covers an
// entire cell or none of its interior, even when the endpoints touch.
fn certify(
    cells: &[fanout::Segment],
    inputs: &[Bounds],
    outputs: &[Bounds],
    mut improved: bool,
) -> Result<(), Rejection> {
    for cell in cells {
        let count = |bounds: &[Bounds]| {
            bounds
                .iter()
                .filter(|b| b.min <= cell.bounds.min && b.max >= cell.bounds.max)
                .count()
        };
        let before = cell.fanout.saturating_sub(1);
        let after = (cell.fanout - count(inputs) + count(outputs)).saturating_sub(1);
        if after > before {
            return Err(Rejection::ExternalOverlap);
        }
        improved |= after < before;
    }
    improved.then_some(()).ok_or(Rejection::LostProgress)
}

/// Merge sorted, unique deletion positions. A missing captured deletion means
/// that the newer head violates the monotonic-deletion contract.
fn added_deletions(before: &[u64], after: &[u64]) -> Result<Vec<u64>, EngineError> {
    let mut captured = before.iter().peekable();
    let mut added = Vec::new();
    for &ordinal in after {
        match captured.peek() {
            Some(&&old) if old < ordinal => {
                return Err(checkpoint::corrupt("compaction deletions decreased"));
            }
            Some(&&old) if old == ordinal => {
                captured.next();
            }
            _ => added.push(ordinal),
        }
    }
    if captured.next().is_some() {
        return Err(checkpoint::corrupt("compaction deletions decreased"));
    }
    Ok(added)
}

pub(crate) async fn deleted(
    source: &dyn DeletionSource,
    snapshot: Arc<DirectorySnapshot>,
    file: FileState,
    deadline: Instant,
    lease: Retained,
    work: &crate::resources::WorkLimit,
) -> Result<Vec<u64>, EngineError> {
    let mut result = Vec::new();
    let rows = file.data().row_count();
    match file.deleted().mode() {
        SelectionMode::None => return Ok(result),
        SelectionMode::All => {
            result.extend(0..rows);
            return Ok(result);
        }
        SelectionMode::Flat(_) => {}
    }
    for number in 0..rows.div_ceil(65536) {
        work.charge(1)?;
        let page = source
            .page(DeletionRequest {
                snapshot: snapshot.clone(),
                file: file.clone(),
                number,
                output_bytes: snapshot.format.limits().zonemap.decoded,
                deadline,
                lease: lease.clone(),
            })
            .await?;
        let root = file.deleted();
        if root.domain()
            != (
                snapshot.identity.table_id.as_str(),
                snapshot.identity.history_id.as_str(),
                file.data().file_id(),
                rows,
            )
        {
            return Err(checkpoint::corrupt("compaction file domain"));
        }
        let domain = crate::format::row_selection::Domain::from_root(root);
        if !page.belongs_to(&domain) {
            return Err(checkpoint::corrupt("compaction deletion domain"));
        }
        for ordinal in number * 65536..((number + 1) * 65536).min(rows) {
            if page.contains(ordinal).map_err(checkpoint::corrupt)? {
                if result.len() as u64 == file.deleted().cardinality() {
                    return Err(checkpoint::corrupt("compaction deletion cardinality"));
                }
                result.push(ordinal);
            }
        }
    }
    if result.len() as u64 != file.deleted().cardinality() {
        return Err(checkpoint::corrupt("compaction deletion cardinality"));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deletion_merge_matches_set_difference_and_rejects_removed_positions() {
        use std::collections::BTreeSet;

        for seed in 0..20 {
            let before: Vec<u64> = (0..200).filter(|n| (n + seed) % 7 == 0).collect();
            let after: Vec<u64> = (0..200)
                .filter(|n| (n + seed) % 7 == 0 || (n + seed) % 11 == 0)
                .collect();
            let old: BTreeSet<_> = before.iter().copied().collect();
            let new: BTreeSet<_> = after.iter().copied().collect();
            assert_eq!(
                added_deletions(&before, &after).unwrap(),
                new.difference(&old).copied().collect::<Vec<_>>()
            );
            for removed in &before {
                let decreased: Vec<_> = after.iter().copied().filter(|n| n != removed).collect();
                assert!(matches!(
                    added_deletions(&before, &decreased),
                    Err(EngineError::Corruption { .. })
                ));
            }
        }
        assert!(added_deletions(&[], &[]).unwrap().is_empty());
        assert_eq!(added_deletions(&[], &[0, u64::MAX]).unwrap(), [0, u64::MAX]);
        assert!(added_deletions(&[u64::MAX], &[]).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn m9_s11_closed_endpoints_open_gaps_and_strict_progress() {
        use super::super::fanout::Segment;
        let range = |a, b| Bounds {
            min: vec![a],
            max: vec![b],
        };
        let inputs = [range(1, 2), range(4, 5)];
        let outputs = [range(1, 5)];
        let cell = |a, b, n| Segment {
            bounds: range(a, b),
            point: a == b,
            fanout: n,
            weight: 0.0,
        };
        assert!(certify(&[cell(2, 4, 0)], &inputs, &outputs, true).is_ok());
        for hidden in [cell(2, 4, 1), cell(3, 3, 1)] {
            assert!(matches!(
                certify(&[hidden], &inputs, &outputs, true),
                Err(Rejection::ExternalOverlap)
            ));
        }
        assert!(matches!(
            certify(&[cell(1, 1, 1)], &inputs, &inputs, false),
            Err(Rejection::LostProgress)
        ));
        assert!(
            certify(
                &[cell(2, 2, 2)],
                &[range(1, 2), range(2, 4)],
                &outputs,
                false
            )
            .is_ok()
        );
        assert!(super::super::fanout::scan_with(&[], &[vec![1], vec![2]], 1).is_err());
    }
}
