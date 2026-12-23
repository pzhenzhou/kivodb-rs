//! Revalidate a physical rewrite against the publication owner's current head.
use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::time::Instant;

use super::catalog::{Catalog, Generation};
use super::fanout::Bounds;
use super::mapping::Mapping;
use super::plan::{Candidate, Reason};
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;
use crate::index::base::{DeletionRequest, DeletionSource, DirectorySnapshot};
use crate::resources::Retained;
use crate::storage::analytics::{FileState, SelectionMode};

pub(crate) struct Commit {
    pub live_inputs: Vec<Bounds>,
    pub origins: BTreeMap<(usize, u64), Origin>,
    pub positions: Vec<Vec<super::mapping::Record>>,
    pub deleted: Vec<Vec<u64>>,
}
#[derive(Clone, Copy)]
pub(crate) struct Origin {
    pub input: usize,
    pub ordinal: u64,
    pub deleted: bool,
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare(
    mapping: Arc<Mapping>,
    candidate: &Candidate,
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
    checkpoint::bound(
        "compaction head boundaries",
        catalog.entries.len() as u64 * 2,
        config.max_boundaries as u64,
    )?;
    let reject = || EngineError::CompactionNoBenefit;
    let mut inputs = Vec::new();
    let mut added = Vec::new();
    let mut capture_dead = 0u64;
    let mut old_deleted = Vec::new();
    let mut deletion_bytes = 0u64;
    for old in &mapping.inputs {
        let key = crate::format::page::FileKey::from_file(old.data());
        let current = catalog.entries.get(&key.encoded()).ok_or_else(reject)?;
        if current.state.data() != old.data() || current.state.patches() != old.patches() {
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
    let mut commit = tokio::task::spawn_blocking(move || {
        let _lease = lease;
        let mut origins = BTreeMap::new();
        let mut positions = Vec::with_capacity(added.len());
        let mut output_deleted = vec![Vec::new(); output_rows.len()];
        for (index, new_deleted) in added.iter().enumerate() {
            let mut reader = old_mapping.open(index)?;
            reader.work = Some(work.clone());
            let input = &old_mapping.inputs[index];
            if reader.count != input.data().row_count() - input.deleted().cardinality() {
                return Err(checkpoint::corrupt("compaction mapping coverage"));
            }
            let mut resident = Vec::with_capacity(reader.count as usize);
            let mut previous = None;
            let mut mapped_deletes = Vec::new();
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
                    mapped_deletes.push(record.old_ordinal);
                    output_deleted[record.position.output].push(record.position.ordinal);
                } else {
                    resident.push(record);
                }
                if origins
                    .insert(
                        (record.position.output, record.position.ordinal),
                        Origin {
                            input: index,
                            ordinal: record.old_ordinal,
                            deleted: is_deleted,
                        },
                    )
                    .is_some()
                {
                    return Err(checkpoint::corrupt("duplicate compaction output mapping"));
                }
            }
            positions.push(resident);
            if mapped_deletes != *new_deleted {
                return Err(checkpoint::corrupt("compaction D_new mapping coverage"));
            }
        }
        // Inputs are traversed in old ordinal order. Relocation can reorder
        // output positions, so normalize each output once after mapping.
        for positions in &mut output_deleted {
            positions.sort_unstable();
        }
        if origins.len() as u64 != output_rows.iter().sum::<u64>() {
            return Err(checkpoint::corrupt("compaction output mapping coverage"));
        }
        Ok::<_, EngineError>(Commit {
            live_inputs: Vec::new(),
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
    for output in &live_outputs {
        for other in files
            .iter()
            .filter(|file| file.live() > 0 && !inputs.iter().any(|input| input.key == file.key))
        {
            let minimum = output.min.as_slice().max(other.bounds().0);
            let maximum = output.max.as_slice().min(other.bounds().1);
            if minimum <= maximum && !covered(minimum, maximum, &live_inputs) {
                return Err(reject());
            }
        }
    }
    if outputs.len() > inputs.len()
        || outputs
            .windows(2)
            .any(|pair| pair[0].0.max >= pair[1].0.min)
        || (inputs.len() > 1 && !super::plan::balanced(&inputs, config.merge_base))
    {
        return Err(reject());
    }
    // D_new stays physically present. It cannot supply a purge or improve
    // the packing ratio. Reject a disappearing input before using its span.
    match candidate.reason {
        Reason::DeadRows if capture_dead > 0 && candidate.inputs[0].purge(config) => {}
        Reason::SmallFiles
            if super::plan::packing_gain(&inputs, outputs.len(), candidate.threshold, config)
                .is_some() => {}
        Reason::Overlap if inputs.len() == live_inputs.len() => {
            let segments = super::fanout::scan(&files, config.max_boundaries)?;
            let urgent = super::fanout::relieves_warning(&inputs, &segments, config.warn_fanout);
            if !candidate.quiet && !urgent && !super::plan::homogeneous(&inputs, config) {
                return Err(reject());
            }
            // Output files partition the sorted merge. Discount new tombstones
            // from each coverage run without reading any row a second time.
            let mut mass = super::fanout::Mass::default();
            let mut runs = mapping.coverage.iter();
            let mut run = runs.next();
            let mut offset = 0;
            for ((_, rows), deleted) in outputs.iter().zip(&commit.deleted) {
                let mut pos = 0;
                while pos < *rows {
                    let &(end, count) = run.ok_or_else(reject)?;
                    if end <= offset + pos {
                        return Err(reject());
                    }
                    let stop = (end - offset).min(*rows);
                    let removed = deleted.partition_point(|&n| n < stop)
                        - deleted.partition_point(|&n| n < pos);
                    mass.add((stop - pos - removed as u64) as f64, count);
                    pos = stop;
                    if end == offset + pos {
                        run = runs.next();
                    }
                }
                offset += rows;
            }
            if run.is_some() || mass.gain(candidate.threshold, urgent, config).is_none() {
                return Err(reject());
            }
        }
        _ => return Err(reject()),
    }
    if Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline {
            phase: "compaction head validation",
        });
    }
    commit.live_inputs = live_inputs;
    Ok(commit)
}

fn covered(minimum: &[u8], maximum: &[u8], inputs: &[Bounds]) -> bool {
    let mut cursor = minimum;
    loop {
        let Some(end) = inputs
            .iter()
            .filter(|bounds| bounds.min.as_slice() <= cursor && bounds.max.as_slice() >= cursor)
            .map(|bounds| bounds.max.as_slice())
            .max()
        else {
            return false;
        };
        if end >= maximum {
            return true;
        }
        if end == cursor {
            return false;
        }
        cursor = end;
    }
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

async fn deleted(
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
                output_bytes: snapshot.format.limits().selection_page.decoded,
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

/// The original witness is useful only while multiple live head inputs cover it.
pub(crate) fn live_overlap(inputs: &[Bounds], cluster: &[u8]) -> bool {
    inputs
        .iter()
        .filter(|bounds| bounds.min.as_slice() <= cluster && cluster <= bounds.max.as_slice())
        .count()
        > 1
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

    #[test]
    fn live_overlap_requires_two_head_inputs_covering_the_witness() {
        let overlapping = Bounds {
            min: vec![1],
            max: vec![9],
        };
        let unrelated = Bounds {
            min: vec![10],
            max: vec![12],
        };
        assert!(live_overlap(
            &[overlapping.clone(), overlapping.clone()],
            &[5]
        ));
        assert!(!live_overlap(&[overlapping.clone(), unrelated], &[5]));
        assert!(!live_overlap(&[overlapping], &[5]));
    }
}
