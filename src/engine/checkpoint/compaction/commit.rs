//! Revalidate a physical rewrite against the publication owner's current head.
use std::collections::BTreeMap;
use std::sync::Arc;

use roaring::RoaringTreemap;
use tokio::time::Instant;

use super::catalog::{Catalog, Generation};
use super::fanout::Bounds;
use super::mapping::Mapping;
use super::plan::{Candidate, Reason};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::index::base::{DeletionRequest, DeletionSource, DirectorySnapshot};
use crate::storage::analytics::{FileState, SelectionMode};

pub(crate) struct Commit {
    pub live_inputs: Vec<Bounds>,
    pub origins: BTreeMap<(usize, u64), Origin>,
    pub deleted: Vec<RoaringTreemap>,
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
    lease: Arc<dyn Send + Sync>,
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
    let reject = || EngineError::CompactionNoBenefit {
        plan: candidate.identity.clone(),
    };
    let mut inputs = Vec::new();
    let mut added = Vec::new();
    let mut capture_dead = 0u64;
    let mut old_deleted = Vec::new();
    for old in &mapping.inputs {
        let key = crate::storage::analytics::page::FileKey::from_file(old.data());
        let current = catalog.entries.get(&key.encoded()).ok_or_else(reject)?;
        if current.state.data() != old.data() {
            return Err(reject());
        }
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
        if !before.is_subset(&after) {
            return Err(checkpoint::corrupt("compaction deletions decreased"));
        }
        capture_dead += before.len();
        added.push(after - &before);
        old_deleted.push(before);
        inputs.push(current.clone());
    }
    let files: Vec<_> = catalog.entries.values().cloned().collect();
    let old_mapping = mapping.clone();
    let output_rows: Vec<_> = outputs.iter().map(|(_, rows)| *rows).collect();
    let mut commit = tokio::task::spawn_blocking(move || {
        let mut origins = BTreeMap::new();
        let mut output_deleted = vec![RoaringTreemap::new(); output_rows.len()];
        for (index, new_deleted) in added.iter().enumerate() {
            let mut reader = old_mapping.open(index)?;
            reader.work = Some(work.clone());
            let input = &old_mapping.inputs[index];
            if reader.count != input.data().row_count() - input.deleted().cardinality() {
                return Err(checkpoint::corrupt("compaction mapping coverage"));
            }
            let mut previous = None;
            let mut mapped_deletes = RoaringTreemap::new();
            for offset in 0..reader.count {
                let record = reader.record(offset)?;
                if old_deleted[index].contains(record.old_ordinal)
                    || record.old_ordinal >= input.data().row_count()
                    || previous.is_some_and(|old| old >= record.old_ordinal)
                    || output_rows
                        .get(record.position.output)
                        .is_none_or(|rows| record.position.ordinal >= *rows)
                {
                    return Err(checkpoint::corrupt("compaction mapping order or domain"));
                }
                previous = Some(record.old_ordinal);
                let is_deleted = new_deleted.contains(record.old_ordinal);
                if is_deleted {
                    mapped_deletes.insert(record.old_ordinal);
                    output_deleted[record.position.output].insert(record.position.ordinal);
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
            if mapped_deletes != *new_deleted {
                return Err(checkpoint::corrupt("compaction D_new mapping coverage"));
            }
        }
        if origins.len() as u64 != output_rows.iter().sum::<u64>() {
            return Err(checkpoint::corrupt("compaction output mapping coverage"));
        }
        Ok::<_, EngineError>(Commit {
            live_inputs: Vec::new(),
            origins,
            deleted: output_deleted,
        })
    })
    .await
    .map_err(checkpoint::worker_error)??;
    let live_outputs: Vec<_> = outputs
        .iter()
        .zip(&commit.deleted)
        .filter(|((_, rows), deleted)| *rows > deleted.len())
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
    let live_counts: Vec<_> = inputs.iter().map(|input| input.live()).collect();
    let total: u128 = live_counts.iter().map(|count| u128::from(*count)).sum();
    if inputs.len() > 1
        && (total == 0
            || live_counts
                .iter()
                .any(|count| u128::from(*count) * config.merge_base as u128 > total))
    {
        return Err(reject());
    }
    if outputs.len() > inputs.len() {
        return Err(reject());
    }
    // New deletes remain physically present in the outputs. Only capture's dead
    // rows were removed, so D_new alone cannot supply strict progress.
    let witness = candidate.inputs.iter().enumerate().any(|(index, _)| {
        commit
            .origins
            .values()
            .any(|origin| origin.input == index && !origin.deleted)
            && inputs[index].live() > 0
    });
    // The caller verifies a specific live overlap witness below. This check
    // only establishes whether any captured live rows remain.
    if capture_dead == 0 && outputs.len() == inputs.len() && !witness {
        return Err(reject());
    }
    if candidate.reason == Reason::OpenFiles
        && super::plan::gain(&live_inputs, &live_outputs, &candidate.reference)
            < config.min_read_gain
    {
        return Err(reject());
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
async fn deleted(
    source: &dyn DeletionSource,
    snapshot: Arc<DirectorySnapshot>,
    file: FileState,
    deadline: Instant,
    lease: Arc<dyn Send + Sync>,
    work: &crate::resources::WorkLimit,
) -> Result<RoaringTreemap, EngineError> {
    let mut result = RoaringTreemap::new();
    let rows = file.data().row_count();
    match file.deleted().mode() {
        SelectionMode::None => return Ok(result),
        SelectionMode::All => {
            result.insert_range(0..rows);
            return Ok(result);
        }
        SelectionMode::Paged(_) => {}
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
        let domain = crate::storage::analytics::row_selection::Domain::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            crate::storage::analytics::row_selection::DomainKind::File(
                file.data().file_id().into(),
            ),
            rows,
        )
        .map_err(checkpoint::corrupt)?;
        if page.domain() != &domain {
            return Err(checkpoint::corrupt("compaction deletion domain"));
        }
        for ordinal in number * 65536..((number + 1) * 65536).min(rows) {
            if page.contains(ordinal).map_err(checkpoint::corrupt)? {
                result.insert(ordinal);
            }
        }
    }
    if result.len() != file.deleted().cardinality() {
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
