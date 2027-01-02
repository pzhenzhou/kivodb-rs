use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::catalog::{Catalog, Entry, Generation};
use super::fanout::{self, Bounds};
use super::plan::{self, Reason, Rejection};
use super::select;
use crate::api::TableHistory;
use crate::common::config::CompactionConfig;
use crate::storage::analytics::{
    DataFileRef, FileState, ObjectKind, ObjectRef, SelectionMode, SelectionRoot,
};

pub(crate) fn entry(
    id: &str,
    min: u64,
    max: u64,
    rows: u64,
    deleted: u64,
    bytes: u64,
) -> Arc<Entry> {
    let object = |kind| {
        Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/{id}/{kind:?}"),
                "v1".into(),
                bytes.max(1),
                [1; 32],
                kind,
            )
            .unwrap(),
        )
    };
    let data = Arc::new(
        DataFileRef::new(
            id.into(),
            object(ObjectKind::Data),
            rows,
            [0; 32],
            1,
            [0; 32],
            min.to_be_bytes().to_vec(),
            max.to_be_bytes().to_vec(),
            object(ObjectKind::FileMetadata),
            64,
        )
        .unwrap(),
    );
    // Partial selections have a stable page identity; the ordinal content is
    // supplied separately by model/stream fixtures.
    let mode = if deleted == 0 {
        SelectionMode::None
    } else if deleted == rows {
        SelectionMode::All
    } else {
        SelectionMode::Flat(object(ObjectKind::Selection))
    };
    let deleted = Arc::new(
        SelectionRoot::new("t".into(), "h".into(), id.into(), rows, deleted, mode).unwrap(),
    );
    let mut entry =
        super::catalog::entry(FileState::new("t", "h", data, deleted).unwrap(), None).unwrap();
    Arc::get_mut(&mut entry).unwrap().closing =
        crate::storage::analytics::file_write::ClosingReason::EarlyFlush.into();
    entry
}
pub(crate) fn catalog(files: &[Arc<Entry>]) -> Catalog {
    catalog_with_rows(files, usize::MAX)
}

pub(super) fn catalog_with_rows(files: &[Arc<Entry>], rows_per_file: usize) -> Catalog {
    let (table, history) = files.first().map_or(("t", "h"), |file| {
        let (table, history, _, _) = file.state.deleted().domain();
        (table, history)
    });
    let mut catalog = Catalog::empty(
        TableHistory {
            table_id: table.into(),
            history_id: history.into(),
        },
        Generation(1),
        rows_per_file,
        None,
    );
    for file in files {
        catalog
            .replace(
                file.state.clone(),
                u64::MAX,
                None,
                file.closing.get().copied(),
            )
            .unwrap();
    }
    catalog
}
pub(crate) fn config(rows: usize) -> CompactionConfig {
    CompactionConfig {
        target_rows: rows,
        target_bytes: 10000,
        ..Default::default()
    }
}
pub(crate) fn choose(files: &[Arc<Entry>], config: &CompactionConfig) -> select::Selection {
    select::choose(
        &catalog(files),
        config,
        config.fan_in,
        false,
        u64::MAX,
        Instant::now() + Duration::from_secs(10),
        |_| false,
    )
    .unwrap()
}

#[test]
fn fanout_scan_has_closed_endpoints_and_preserves_total_weight() {
    let files = vec![
        entry("f5", 1, 22, 4, 0, 100),
        entry("f7", 2, 12, 4, 0, 100),
        entry("f1", 3, 20, 4, 0, 100),
        entry("f3", 5, 27, 4, 0, 100),
    ];
    let scan = fanout::scan(&files, 100).unwrap();
    let intervals: Vec<_> = scan.iter().filter(|s| !s.point).map(|s| s.fanout).collect();
    assert_eq!(intervals, vec![1, 2, 3, 4, 3, 2, 1]);
    assert_eq!(
        scan.iter()
            .find(|s| s.point && s.bounds.min == 12u64.to_be_bytes())
            .unwrap()
            .fanout,
        4
    );
    assert!((scan.iter().map(|s| s.weight).sum::<f64>() - 16.0).abs() < 1e-9);
    let point = entry("point", 2, 2, 1, 0, 100);
    let touching = entry("touch", 2, 3, 1, 0, 100);
    assert_eq!(fanout::scan(&[point, touching], 10).unwrap()[0].fanout, 2);
}

#[test]
fn protected_open_gaps_ignore_deleted_files_and_endpoint_contact() {
    let a = entry("a", 1, 100, 100, 0, 1000);
    let c = entry("c", 201, 300, 100, 0, 1000);
    for (min, max, deleted, protected) in [
        (90, 150, 0, true),
        (100, 100, 0, false),
        (201, 201, 0, false),
        (90, 150, 1, false),
    ] {
        let n = entry("n", min, max, 1, deleted, 100);
        assert_eq!(
            !fanout::gaps(&[a.clone(), c.clone()], &[a.clone(), n, c.clone()], None)
                .unwrap()
                .is_empty(),
            protected
        );
    }
    let dead = entry("dead", 0, 400, 100, 100, 1000);
    let n = entry("n", 90, 150, 1, 0, 100);
    assert_eq!(
        fanout::gaps(
            &[a.clone(), dead.clone(), c.clone()],
            &[a, n, c, dead],
            None
        )
        .unwrap()
        .len(),
        1
    );
}

#[test]
fn full_files_and_unbalanced_inputs_have_no_open_files_candidate() {
    let files: Vec<_> = (0..8)
        .map(|i| entry(&format!("f{i}"), i * 10, i * 10 + 9, 8, 0, 100))
        .collect();
    assert!(choose(&files, &config(8)).candidate.is_none());
    let large = entry("large", 0, 1000, 1000, 0, 1000);
    let small = entry("small", 2, 3, 2, 0, 2);
    let files = [large, small];
    assert!(!plan::balanced(&files, 2));
    for threshold in [4, 2] {
        assert!(
            select::evaluate(files.to_vec(), &files, &config(8192), threshold, false)
                .unwrap()
                .candidate()
                .is_none()
        );
    }
}

/// The commit moves every live input row. Selection admits only input sets
/// whose live rows fit the moved-row bound of the current adaptive budget;
/// a larger set would build and upload, then stop before CAS.
#[test]
fn moved_row_bound_rejects_larger_input_sets() {
    let files = vec![
        entry("a", 1, 30, 10, 0, 100),
        entry("b", 2, 29, 10, 0, 100),
        entry("c", 3, 28, 10, 0, 100),
    ];
    let mut settings = config(30);
    settings.fan_in = 2;
    let select = |moved_rows| {
        select::choose(
            &catalog(&files),
            &settings,
            settings.fan_in,
            false,
            moved_rows,
            Instant::now() + Duration::from_secs(10),
            |candidate| candidate.inputs.len() < (moved_rows / 10).min(3) as usize,
        )
        .unwrap()
    };
    assert_eq!(select(u64::MAX).candidate.unwrap().inputs.len(), 3);
    let bounded = select(19);
    assert!(bounded.candidate.is_none());
    assert!(bounded.rejections.count(Rejection::MovedRows) > 0);
    let pair = select(20).candidate.expect("a two-file set fits");
    assert_eq!(pair.inputs.iter().map(|file| file.live()).sum::<u64>(), 20);
}

#[test]
fn estimator_respects_rows_bytes_and_crossable_gaps() {
    let count = |files: &[Arc<Entry>], cfg: &CompactionConfig| {
        plan::estimate(files, &[], cfg, cfg.target_rows)
            .unwrap()
            .len()
    };
    let files = [
        entry("a", 1, 100, 100, 0, 100),
        entry("b", 201, 300, 100, 0, 100),
    ];
    assert_eq!(count(&files, &config(200)), 1);
    assert_eq!(count(&files, &config(199)), 2);
    let files: Vec<_> = (0..4)
        .map(|i| entry(&format!("b{i}"), i * 10, i * 10 + 9, 2, 0, 8500))
        .collect();
    assert_eq!(count(&files, &config(100)), 4);
    let files = [
        entry("a", 0, 8191, 8192, 0, 8192),
        entry("b", 8192, 8291, 100, 0, 100),
        entry("c", 8292, 16483, 8192, 0, 8192),
    ];
    let mut settings = config(8192);
    settings.target_bytes = 100000;
    assert_eq!(count(&files, &settings), 3);
    settings.target_rows = 8242;
    assert_eq!(count(&files, &settings), 2);
    settings.target_bytes = 8000;
    assert_eq!(count(&files, &settings), 3);
}

pub(crate) fn example() -> Vec<Arc<Entry>> {
    [
        ("f1", 3, 20, 4, 2),
        ("f2", 25, 50, 4, 0),
        ("f3", 5, 27, 4, 0),
        ("f4", 33, 60, 4, 0),
        ("f5", 1, 22, 4, 0),
        ("f6", 29, 55, 4, 0),
        ("f7", 2, 12, 4, 0),
        ("f8", 57, 58, 2, 0),
    ]
    .into_iter()
    .map(|(id, min, max, rows, dead)| entry(id, min, max, rows, dead, rows * 100))
    .collect()
}

#[test]
fn protected_gap_prevents_a_synthetic_packing_gain() {
    let files = [
        entry("a", 1, 100, 10, 0, 100),
        entry("b", 201, 255, 10, 0, 100),
        entry("gap", 120, 150, 2, 0, 20),
    ];
    assert!(
        select::evaluate(files[..2].to_vec(), &files, &config(20), 2, false)
            .unwrap()
            .candidate()
            .is_none()
    );
}

#[test]
fn common_intersection_excludes_internal_witnesses_and_purge_cannot_expand() {
    let inputs: Vec<_> = (0..4)
        .map(|i| entry(&format!("s{i}"), 1 + i, 37 + i, 10, 0, 100))
        .collect();
    let mut files = inputs.clone();
    for (i, (min, max)) in [(5, 8), (13, 16), (21, 24), (29, 32)]
        .into_iter()
        .enumerate()
    {
        files.push(entry(&format!("n{i}"), min, max, 2, 0, 20));
    }
    let settings = config(100);
    let candidate = select::evaluate(inputs, &files, &settings, 4, false)
        .unwrap()
        .candidate()
        .unwrap();
    assert_eq!(candidate.reason, Reason::Overlap);
    assert!(candidate.witnesses.is_empty());
    let file = entry("purge", 1, 100, 100, 50, 1000);
    let files = [file];
    assert!(choose(&files, &config(10)).candidate.is_none());
    assert!(choose(&files, &config(10)).capacity_conflict);
    assert!(choose(&files, &config(50)).candidate.is_some());
}

#[test]
fn layout_fingerprint_tracks_neighbors_but_ignores_unrelated_generations() {
    let files = vec![
        entry("a", 1, 2, 2, 0, 200),
        entry("b", 5, 6, 2, 0, 200),
        entry("next", 10, 11, 2, 0, 200),
        entry("far", 100, 101, 2, 0, 200),
    ];
    let candidate = select::evaluate(files[..2].to_vec(), &files, &config(8), 2, false)
        .unwrap()
        .candidate()
        .unwrap();
    let mut appended = files.clone();
    appended.push(entry("farther", 200, 201, 2, 0, 200));
    assert!(plan::matches_layout(&candidate.identity, &appended));
    appended.push(entry("near", 7, 8, 2, 0, 200));
    assert!(!plan::matches_layout(&candidate.identity, &appended));
    let mut inside = files.clone();
    inside.push(entry("gap", 3, 4, 2, 0, 200));
    assert!(!plan::matches_layout(&candidate.identity, &inside));
}

#[test]
fn metadata_overlap_is_not_live_progress_evidence() {
    let files = vec![entry("a", 1, 10, 2, 0, 200), entry("b", 2, 9, 2, 0, 200)];
    let settings = config(8);
    let candidate = select::evaluate(files.clone(), &files, &settings, 2, false)
        .unwrap()
        .candidate()
        .unwrap();
    let outputs = vec![
        Bounds {
            min: 1u64.to_be_bytes().to_vec(),
            max: 2u64.to_be_bytes().to_vec(),
        },
        Bounds {
            min: 9u64.to_be_bytes().to_vec(),
            max: 10u64.to_be_bytes().to_vec(),
        },
    ];
    assert!(
        candidate
            .verify(&outputs, &[2, 2], None, &settings)
            .is_err()
    );
}

fn phi(files: &[(Vec<u64>, Vec<u64>)]) -> (usize, usize, usize) {
    let dead = files.iter().map(|(all, live)| all.len() - live.len()).sum();
    let mut overlap = 0;
    for (_, live) in files {
        for key in live {
            overlap += files
                .iter()
                .filter(|(all, live)| {
                    !live.is_empty() && all.first().unwrap() <= key && key <= all.last().unwrap()
                })
                .count();
        }
    }
    (dead, files.len(), overlap)
}

#[test]
fn exhaustive_small_rewrites_strictly_reduce_potential() {
    let settings = config(2);
    let mut accepted = 0;
    // Each key has one live owner at most; the other file may retain a dead copy.
    for state in 0usize..729 {
        let mut number = state;
        let mut rows = vec![(Vec::new(), Vec::new()), (Vec::new(), Vec::new())];
        let mut valid = true;
        for key in 1..=3 {
            let code = number % 9;
            number /= 9;
            let kinds = [code % 3, code / 3];
            if kinds == [2, 2] {
                valid = false;
                break;
            }
            for (index, kind) in kinds.into_iter().enumerate() {
                if kind > 0 {
                    rows[index].0.push(key);
                }
                if kind == 2 {
                    rows[index].1.push(key);
                }
            }
        }
        if !valid || rows.iter().any(|(all, _)| all.is_empty()) {
            continue;
        }
        let files: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(index, (all, live))| {
                entry(
                    &format!("f{index}"),
                    all[0],
                    *all.last().unwrap(),
                    all.len() as u64,
                    (all.len() - live.len()) as u64,
                    all.len() as u64 * 100,
                )
            })
            .collect();
        for indexes in [vec![0], vec![1], vec![0, 1]] {
            let inputs: Vec<_> = indexes.iter().map(|index| files[*index].clone()).collect();
            let Some(candidate) = select::evaluate(inputs, &files, &settings, 2, false)
                .unwrap()
                .candidate()
            else {
                continue;
            };
            let mut merged: Vec<_> = indexes
                .iter()
                .flat_map(|index| rows[*index].1.iter().map(move |key| (*key, *index)))
                .collect();
            merged.sort();
            let mut outputs: Vec<Vec<u64>> = Vec::new();
            for (key, _) in &merged {
                let cut = candidate
                    .cuts
                    .partition_point(|cut| cut.as_slice() <= key.to_be_bytes().as_slice());
                let new = outputs.last().is_none_or(|last| {
                    last.len() == settings.target_rows
                        || candidate.cuts.partition_point(|c| {
                            c.as_slice() <= last.last().unwrap().to_be_bytes().as_slice()
                        }) != cut
                });
                if new {
                    outputs.push(Vec::new());
                }
                outputs.last_mut().unwrap().push(*key);
            }
            let bounds: Vec<_> = outputs
                .iter()
                .map(|keys| Bounds {
                    min: keys[0].to_be_bytes().to_vec(),
                    max: keys.last().unwrap().to_be_bytes().to_vec(),
                })
                .collect();
            let overlap = merged
                .iter()
                .find(|(key, _)| {
                    candidate
                        .inputs
                        .iter()
                        .filter(|f| {
                            f.live() > 0
                                && f.bounds().0 <= key.to_be_bytes().as_slice()
                                && key.to_be_bytes().as_slice() <= f.bounds().1
                        })
                        .count()
                        > 1
                })
                .map(|(key, index)| plan::LiveWitness {
                    cluster: key.to_be_bytes().to_vec(),
                    file: files[*index].key.clone(),
                    ordinal: rows[*index].0.iter().position(|k| k == key).unwrap() as u64,
                });
            let moved: Vec<_> = indexes.iter().map(|i| rows[*i].1.len() as u64).collect();
            if candidate
                .verify(&bounds, &moved, overlap, &settings)
                .is_ok()
            {
                let mut after: Vec<_> = rows
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !indexes.contains(i))
                    .map(|(_, r)| r.clone())
                    .collect();
                after.extend(outputs.iter().map(|keys| (keys.clone(), keys.clone())));
                assert!(
                    phi(&after) < phi(&rows),
                    "state={state}, inputs={indexes:?}"
                );
                assert!(after.len() <= rows.len());
                accepted += 1;
            }
        }
    }
    assert!(
        accepted > 100,
        "the matrix must exercise successful rewrites"
    );
}

#[tokio::test(start_paused = true)]
async fn disk_relocation_admits_four_inputs_at_former_memory_boundary() {
    let files: Vec<_> = ["a", "b", "c", "d"]
        .into_iter()
        .map(|id| entry(id, 1, 100, 65536, 0, 1 << 20))
        .collect();
    // Isolate the commit memory boundary with realistic encoded bytes.
    let mut cfg = config(4 * 65536);
    cfg.target_bytes = 16 << 20;
    cfg.fan_in = 3;
    cfg.max_inputs = 4;
    cfg.memory_bytes = 64 << 20;
    // Isolate admission from score ordering by testing each fan-in directly.
    let select = |cfg: &CompactionConfig, count| {
        select::choose(
            &catalog(&files),
            cfg,
            cfg.fan_in,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(1),
            |c| c.inputs.len() != count,
        )
        .unwrap()
    };
    assert_eq!(super::catalog::commit_bytes(4 * 65536, 4), 48 << 10);
    assert_eq!(select(&cfg, 3).candidate.unwrap().inputs.len(), 3);
    assert_eq!(select(&cfg, 4).candidate.unwrap().inputs.len(), 4);
}

pub(crate) fn with_patch(file: &Arc<Entry>, bytes: u64) -> Arc<Entry> {
    let fixed = Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/override/{bytes}"),
            "v1".into(),
            bytes,
            [bytes as u8; 32],
            ObjectKind::Data,
        )
        .unwrap(),
    );
    let refs = crate::format::FilePatches::new(Some(fixed), vec![1].into(), None).unwrap();
    let mut entry = super::catalog::entry(file.state.clone().with_patches(refs), None).unwrap();
    Arc::get_mut(&mut entry).unwrap().closing = file.closing.clone();
    entry
}

fn disjoint(rows: &[u64]) -> Vec<Arc<Entry>> {
    disjoint_with_bytes(rows, 100)
}

fn disjoint_with_bytes(rows: &[u64], bytes: u64) -> Vec<Arc<Entry>> {
    rows.iter()
        .enumerate()
        .map(|(i, &n)| {
            let key = i as u64 * 200000;
            entry(&format!("base{i}"), key, key + n - 1, n, 0, bytes)
        })
        .collect()
}

#[test]
fn m9_open_files_job39_rejected() {
    let files = disjoint(&[131072, 10, 131072, 71392]);
    // Use the diagnostic budget. The default commit cap stops this job before selection.
    let cfg = CompactionConfig {
        memory_bytes: 162_179_754,
        target_rows: 131_072,
        ..Default::default()
    };
    assert!(super::catalog::commit_bytes(333546, 4) <= cfg.memory_bytes);
    // The diagnostic selected four inputs inside a larger catalog. Check
    // that unrelated endpoints cannot change this decision.
    for outside in [0, 16] {
        let mut all = files.clone();
        all.extend((0..outside).map(|i| {
            let k = 1_000_000 + i * 200_000;
            entry(&format!("remote{i}"), k, k + 131071, 131072, 0, 100)
        }));
        assert!(
            select::evaluate(files.clone(), &all, &cfg, cfg.fan_in, false)
                .unwrap()
                .candidate()
                .is_none(),
            "outside={outside}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn m9_packing_uses_checkpoint_rows_only_for_small_files() {
    let cfg = config(128);
    let select = |files: &[Arc<Entry>], due| {
        let mut catalog = catalog_with_rows(files, 64);
        catalog.prepare_debt(&cfg);
        assert_eq!(catalog.due(&cfg, cfg.fan_in), due);
        select::choose(
            &catalog,
            &cfg,
            cfg.fan_in,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(10),
            |_| false,
        )
        .unwrap()
        .candidate
    };
    assert!(select(&disjoint(&[64; 4]), false).is_none());
    assert!(select(&disjoint(&[33; 4]), true).is_none());
    let partial = select(&disjoint(&[32; 4]), true).unwrap();
    assert_eq!(partial.reason, Reason::SmallFiles);
    assert_eq!(partial.estimated.len(), 2);
    let overlap = select(&overlapping_sizes(&[64; 4]), true).unwrap();
    assert_eq!(overlap.reason, Reason::Overlap);
    assert_eq!(overlap.estimated.len(), 2);
}

#[test]
fn m9_full_file_cascade_requires_overlap() {
    for rows in [&[96, 96, 96, 10][..], &[96, 96, 96, 96, 10]] {
        assert!(choose(&disjoint(rows), &config(100)).candidate.is_none());
    }
}

#[test]
fn m9_reference_ranges_cannot_change_overlap_selection() {
    let cfg = config(1000);
    let files: Vec<_> = (0..4)
        .map(|i| entry(&format!("f{i}"), 1, 1000, 1000, 0, 1000))
        .collect();
    let original = choose(&files, &cfg).candidate.unwrap();
    let mut more_opens = cfg.clone();
    more_opens.reference_ranges *= 4;
    assert_eq!(
        choose(&files, &more_opens).candidate.unwrap().identity,
        original.identity
    );
    assert_eq!(
        choose(&files, &more_opens).candidate.unwrap().reason,
        Reason::Overlap
    );
}

#[test]
fn m9_short_reference_horizon_does_not_block_packing() {
    let mut cfg = config(100);
    let files = disjoint(&[40; 4]);
    cfg.reference_ranges = 3;
    assert_eq!(
        choose(&files, &cfg).candidate.unwrap().reason,
        Reason::SmallFiles
    );
}

#[test]
fn m9_io_window_independent_eligibility() {
    for window in [2u64 << 30, 10u64 << 30] {
        let mut cfg = config(100);
        cfg.io_budget_bytes_per_window = window;
        assert!(
            choose(&disjoint_with_bytes(&[30; 4], 300), &cfg)
                .candidate
                .is_some()
        );
        assert!(
            choose(&disjoint(&[90, 90, 90, 10]), &cfg)
                .candidate
                .is_none()
        );
    }
}

#[test]
fn m9_weighted_overlap_sliver_and_four_way() {
    let mut cfg = config(100);
    cfg.fan_in = 2;
    let sliver = [
        entry("left", 1, 99, 60, 0, 100),
        entry("right", 99, 200, 60, 0, 100),
    ];
    assert_eq!(
        choose(&sliver, &cfg).candidate.unwrap().reason,
        Reason::Overlap
    );
    cfg.fan_in = 4;
    let full: Vec<_> = (0..4)
        .map(|i| entry(&format!("f{i}"), 1, 100, 100, 0, 1000))
        .collect();
    assert_eq!(choose(&full, &cfg).candidate.unwrap().inputs.len(), 4);
    let partial = entry("partial", 1, 10, 10, 7, 100);
    assert_eq!(
        fanout::scan(&[partial], 10)
            .unwrap()
            .iter()
            .map(|s| s.weight)
            .sum::<f64>(),
        3.0
    );
}

#[test]
fn m9_catalog_urgent_peak_subset() {
    let cfg = config(100);
    let pair = vec![
        entry("left", 1, 99, 100, 0, 100),
        entry("right", 99, 200, 100, 0, 100),
    ];
    let mut files = pair.clone();
    for i in 2..cfg.warn_fanout {
        files.push(entry(&format!("other{i}"), 90, 110, 100, 0, 100));
    }
    let eligible = |files: &[Arc<Entry>]| {
        select::evaluate(pair.clone(), files, &cfg, cfg.fan_in, false)
            .unwrap()
            .candidate()
            .is_some()
    };
    assert!(eligible(&files));
    assert!(!eligible(&files[0..files.len() - 1]));
}

fn overlapping_sizes(rows: &[u64]) -> Vec<Arc<Entry>> {
    rows.iter()
        .enumerate()
        .map(|(i, &n)| entry(&format!("s{i}"), 1, 100, n, 0, n * 10))
        .collect()
}

#[test]
fn m9_structural_selection_prefers_larger_overlap_batch() {
    let cfg = config(100);
    let full = overlapping_sizes(&[100; 8]);
    let best = choose(&full, &cfg).candidate.unwrap();
    assert_eq!(best.inputs.len(), 8);
    assert_eq!(best.reason, Reason::Overlap);
    let packed = overlapping_sizes(&[50; 4]);
    let both = choose(&packed, &cfg).candidate.unwrap();
    assert_eq!(both.reason, Reason::Overlap);
    assert_eq!(both.gain, 0.75);
}

#[test]
fn m9_packing_prefers_larger_reduction() {
    let cfg = config(100);
    let files = disjoint_with_bytes(&[50; 8], 500);
    let best = choose(&files, &cfg).candidate.unwrap();
    assert_eq!((best.inputs.len(), best.estimated.len()), (8, 4));
    assert_eq!(best.reason, Reason::SmallFiles);
}

#[test]
fn m9_closing_reason_never_changes_eligibility() {
    use crate::storage::analytics::file_write::ClosingReason::*;
    let cfg = config(100);
    for closing in [
        RowLimit,
        CanonicalByteLimit,
        EncodedByteLimit,
        MaterializeLimit,
        SplitConstraint,
        Unknown,
    ] {
        let mut separate = disjoint(&[50; 4]);
        let mut overlap = overlapping_sizes(&[50; 4]);
        for entry in separate.iter_mut().chain(overlap.iter_mut()) {
            Arc::get_mut(entry).unwrap().closing = closing.into();
        }
        assert!(catalog(&separate).due(&cfg, cfg.fan_in));
        assert_eq!(
            choose(&separate, &cfg).candidate.unwrap().reason,
            Reason::SmallFiles
        );
        assert_eq!(
            choose(&overlap, &cfg).candidate.unwrap().reason,
            Reason::Overlap
        );
        let mut dead = entry("dead", 1, 100, 50, 30, 500);
        Arc::get_mut(&mut dead).unwrap().closing = closing.into();
        assert_eq!(
            choose(&[dead], &cfg).candidate.unwrap().reason,
            Reason::DeadRows
        );
    }
}

#[test]
fn m9_small_files_requires_threshold() {
    let cfg = config(100);
    let files = disjoint_with_bytes(&[50; 4], 500);
    let pair = &files[..2];
    let two = catalog(pair);
    assert!(!two.due(&cfg, cfg.fan_in));
    assert!(two.due(&cfg, cfg.quiet_fan_in));
    assert!(choose(pair, &cfg).candidate.is_none());
    let mut pack = select::evaluate(pair.to_vec(), pair, &cfg, cfg.quiet_fan_in, false)
        .unwrap()
        .candidate()
        .unwrap();
    assert_eq!(pack.estimated.len(), 1);
    pack.threshold = cfg.fan_in;
    assert!(pack.verify(&pack.estimated, &[50, 50], None, &cfg).is_err());
    let four = choose(&files, &cfg).candidate.unwrap();
    assert_eq!((four.inputs.len(), four.estimated.len()), (4, 2));
}

#[test]
fn m9_active_homogeneous_and_urgent_mixed() {
    let mut cfg = config(100);
    let files = overlapping_sizes(&[40, 80, 40, 80]);
    assert!(choose(&files, &cfg).candidate.is_none());
    cfg.warn_fanout = cfg.fan_in;
    let urgent = choose(&files, &cfg).candidate.unwrap();
    assert!(urgent.urgent);
    assert_eq!(urgent.reason, Reason::Overlap);
}

#[tokio::test(start_paused = true)]
async fn m9_interleaved_homogeneous_windows() {
    let cfg = config(100);
    let files = overlapping_sizes(&[40, 80, 40, 80, 40, 80, 40, 80]);
    let catalog = catalog(&files);
    for small in [true, false] {
        let plan = select::choose(
            &catalog,
            &cfg,
            cfg.fan_in,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(10),
            |c| c.inputs.iter().any(|f| f.small(&cfg) != small),
        )
        .unwrap()
        .candidate
        .unwrap();
        assert_eq!(plan.inputs.len(), 4);
        assert!(plan.inputs.iter().all(|f| f.small(&cfg) == small));
    }
}

#[test]
fn m9_stage2_recovery_packs_unknown_without_skipping_neighbors() {
    let mut cfg = config(100);
    cfg.fan_in = 2;
    let mut files = disjoint(&[35, 30]);
    for file in &mut files {
        Arc::get_mut(file).unwrap().closing =
            crate::storage::analytics::file_write::ClosingReason::Unknown.into();
    }
    let plan = choose(&files, &cfg).candidate.unwrap();
    assert_eq!((plan.reason, plan.estimated.len()), (Reason::SmallFiles, 1));
    assert!(choose(&disjoint(&[35, 100, 30]), &cfg).candidate.is_none());
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_quiet_pair_and_purge() {
    let mut cfg = config(100);
    cfg.merge_base = 4;
    let quiet = |files: &[Arc<Entry>]| {
        select::choose_for_rewrite(
            &catalog(files),
            select::test_limits(&cfg, true),
            2,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(10),
            |_| false,
        )
        .unwrap()
        .candidate
        .unwrap()
    };
    let pair = [
        entry("a", 1, 10, 10, 0, 500),
        entry("b", 10, 20, 60, 0, 1000),
    ];
    assert_eq!(quiet(&pair).reason, Reason::Overlap);
    assert_eq!(
        quiet(&[entry("c", 1, 100, 100, 1, 500)]).reason,
        Reason::DeadRows
    );
}

#[test]
fn m9_stage2_separator_and_class_limits() {
    let mut cfg = config(100);
    cfg.fan_in = 2;
    let mut files = vec![
        entry("wide", 1, 1000, 100, 0, 1000),
        entry("left", 2, 50, 100, 0, 1000),
    ];
    for i in 1..=6 {
        files.push(entry(&format!("f{i}"), i * 100, i * 100 + 50, 100, 0, 1000));
    }
    let plan = select::evaluate(files[..2].to_vec(), &files, &cfg, 2, false)
        .unwrap()
        .candidate()
        .unwrap();
    assert_eq!(plan.cuts, vec![400u64.to_be_bytes().to_vec()]);
    assert_eq!(plan.estimated.len(), 3);
}

#[test]
fn m9_stage2_direct_retirement_rechecks_authoritative_descriptor() {
    let dead = entry("f", 1, 20, 10, 10, 500);
    let config = config(20);
    let plan = choose(std::slice::from_ref(&dead), &config)
        .candidate
        .unwrap();
    plan.validate_retirement(&dead.state).unwrap();
    for other in [
        entry("f", 1, 20, 10, 10, 501),
        entry("f", 1, 20, 10, 9, 500),
    ] {
        assert!(matches!(
            plan.validate_retirement(&other.state),
            Err(crate::domain::error::EngineError::CompactionNoBenefit)
        ));
    }
    assert_eq!(plan.max_outputs(&config), 0);
}

#[test]
fn m9_stage2_output_allowance_is_exclusive_to_overlap() {
    let mut cfg = config(100);
    cfg.fan_in = 2;
    let packed = choose(&disjoint(&[40, 40]), &cfg).candidate.unwrap();
    let purged = choose(&[entry("purge", 0, 100, 100, 40, 500)], &cfg)
        .candidate
        .unwrap();
    let overlap = choose(&overlapping_sizes(&[70, 70]), &cfg)
        .candidate
        .unwrap();
    assert_eq!(overlap.max_outputs(&cfg), 3);
    for plan in [packed, purged] {
        assert_eq!(plan.max_outputs(&cfg), 1);
        let expanded: Vec<_> = (0..=plan.inputs.len())
            .map(|i| Bounds {
                min: vec![i as u8],
                max: vec![i as u8],
            })
            .collect();
        let moved: Vec<_> = plan.inputs.iter().map(|file| file.live()).collect();
        assert!(plan.verify(&expanded, &moved, None, &cfg).is_err());
    }
}

#[test]
fn m9_stage2_wide_span_witness_scaling() {
    let cfg = config(100);
    let inputs = [
        entry("wide", 0, 1000, 100, 0, 1000),
        entry("left", 1, 5, 100, 0, 1000),
    ];
    for d in [4, 5, 62] {
        let mut files = inputs.to_vec();
        for i in 1..=d {
            files.push(entry(&format!("e{i}"), i * 10, i * 10 + 3, 100, 0, 1000));
        }
        let plan = select::evaluate(inputs.to_vec(), &files, &cfg, 2, false)
            .unwrap()
            .candidate()
            .unwrap();
        assert_eq!(plan.witnesses.len(), d as usize);
        let median = (d / 2 + 1) * 10;
        assert_eq!(plan.cuts, vec![median.to_be_bytes().to_vec()]);
        let bounds = |a: u64, b: u64| Bounds {
            min: a.to_be_bytes().to_vec(),
            max: b.to_be_bytes().to_vec(),
        };
        assert!(fanout::separated(
            &[bounds(0, median - 1), bounds(median, 1000)],
            &plan.witnesses
        ));
        assert!(!fanout::separated(&[bounds(0, 1000)], &plan.witnesses));
    }
}

#[tokio::test(start_paused = true)]
async fn media_capacity_resumes_past_disjoint_endpoints() {
    let cfg = config(100);
    let mut files: Vec<_> = (0..2049)
        .map(|i| entry(&format!("f{i}"), 3 * i, 3 * i + 1, 100, 0, 500))
        .collect();
    files.extend((0..4).map(|i| entry(&format!("tail{i}"), 7000, 7001, 4, 0, 100)));
    let catalog = catalog(&files);
    let mut limits = select::test_limits(&cfg, false);
    let deadline = Instant::now() + Duration::from_secs(30);
    for _ in 0..64 {
        let selected = select::choose_for_rewrite(
            &catalog,
            limits,
            cfg.fan_in,
            false,
            u64::MAX,
            deadline,
            |_| false,
        )
        .unwrap();
        if let Some(plan) = selected.candidate {
            assert_eq!(plan.reason, Reason::Overlap);
            assert_eq!(plan.inputs.len(), 4);
            return;
        }
        assert!(!selected.capacity_conflict);
        limits.resume = Some(selected.resume.expect("search must advance"));
    }
    panic!("overlap at end was never reached");
}

#[test]
fn media_capacity_relocation_workspace_is_bounded() {
    let small = super::catalog::commit_bytes(262144, 4);
    let large = super::catalog::commit_bytes(1048576, 4);
    assert_eq!(small, large);
    assert!(large < 1 << 20);
}

#[tokio::test]
async fn media_capacity_catalog_crosses_former_resident_limit() {
    use super::catalog::{Accounting, Generation};
    use crate::common::config::CompactionConfig;
    use crate::format::page::FileKey;
    use crate::format::zonemap;
    use crate::resources::Ledger;

    let (snapshot, _) = zonemap::scan_fixture(16384, 100, &mut Default::default()).await;
    // Only two synthetic inputs straddle the common point. The evidence
    // comes from 16,383 disjoint external intervals across all eight windows.
    let inputs = [
        entry("left", 0, 81920, 10, 0, 100),
        entry("right", 81920, 163835, 10, 0, 100),
    ];
    let common = fanout::intersection(&inputs).unwrap();
    let mut previous = None;
    let total = fanout::visit_witnesses(&snapshot.directory, &inputs, &common, |_, min, max| {
        assert!(previous.as_deref().is_none_or(|p: &[u8]| p < min));
        previous = Some(max.to_vec());
    })
    .unwrap();
    assert_eq!(total, 16383);
    let inside = 20483u64.to_be_bytes();
    assert_eq!(
        snapshot
            .directory
            .intersections(&inside, &inside)
            .unwrap()
            .count(),
        1
    );
    let outside = 20486u64.to_be_bytes();
    assert_eq!(
        snapshot
            .directory
            .intersections(&outside, &outside)
            .unwrap()
            .count(),
        0
    );
    let file = snapshot
        .file(&FileKey::new(0u64.to_be_bytes().to_vec(), "0".into()).unwrap())
        .unwrap()
        .unwrap();
    let (table, history, _, _) = file.deleted().domain();
    let cfg = CompactionConfig::default();
    let ledger = Arc::new(Ledger::default());
    let mut catalog = Catalog::empty(
        TableHistory {
            table_id: table.into(),
            history_id: history.into(),
        },
        Generation(1),
        8192,
        Some(Arc::new(Accounting {
            ledger: ledger.clone(),
            limit: cfg.memory_bytes,
        })),
    );
    catalog.bind(snapshot.clone(), false);
    let mut start = 0;
    let mut total = 0;
    let mut end = 0;
    loop {
        let page = catalog.window(start, &cfg).unwrap();
        assert!(page.bytes <= cfg.catalog_bytes);
        assert!(page.entries.len() * 2 <= cfg.max_boundaries);
        assert_eq!(ledger.used("compaction state"), page.bytes);
        total += page
            .entries
            .values()
            .skip(end - start)
            .map(|e| e.charge)
            .sum::<u64>();
        end = start + page.entries.len();
        if end == snapshot.directory.len() {
            break;
        }
        start = end - (cfg.max_inputs - 1);
    }
    assert!(total > 16 << 20);
    assert_eq!(ledger.used("compaction state"), 0);
}
