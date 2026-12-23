use std::sync::Arc;

use super::layer::Layer;
use super::local_files::LocalFiles;
use super::shard::{KeyLayout, Shard};
use crate::resources::Ledger;

#[test]
fn variable_and_fixed_shards_match_layers_and_release_disk() {
    for width in [16, 10, 257] {
        let directory = tempfile::tempdir().unwrap();
        let ledger = Arc::new(Ledger::default());
        let entries: Vec<_> = (0..500u64)
            .map(|number| {
                let mut key = vec![1; width];
                key[width - 8..].copy_from_slice(&number.to_be_bytes());
                let mut value = [0; 32];
                value[..8].copy_from_slice(&number.to_le_bytes());
                (key, value)
            })
            .collect();
        let local_files = LocalFiles::new(ledger.clone(), 1 << 24);
        let shard = Shard::build(directory.path(), &entries, &local_files).unwrap();
        let layer = Layer::build(
            if width == 16 {
                KeyLayout::Fixed16
            } else {
                KeyLayout::Variable
            },
            entries.iter().map(|(key, value)| (key.as_slice(), *value)),
        );
        let keys: Vec<_> = entries.iter().map(|(key, _)| key.as_slice()).collect();
        let found = shard.lookup(&keys).unwrap();
        for ((key, value), found) in entries.iter().zip(found) {
            assert_eq!(found, Some(*value));
            assert_eq!(layer.get(key), Some(value));
        }
        assert_eq!(layer.len(), entries.len());
        assert_eq!(layer.iter().count(), entries.len());
        assert!(layer.bytes() > 0);
        assert!(ledger.used("exact local shards") > 0);
        drop(shard);
        assert_eq!(ledger.used("exact local shards"), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

use std::collections::BTreeMap;

use super::budget::ExactResources;
use super::directory::BbtreeDirectory;
use crate::common::config::ExactConfig;
use crate::common::identity::{CommitSeq, MutationStamp, TableHistory};
use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;
use crate::format::page::FileKey;

pub(super) fn history(table: usize) -> TableHistory {
    TableHistory {
        table_id: format!("t{table}"),
        history_id: "h".into(),
    }
}
pub(super) fn key(number: u64, width: usize) -> EncodedKey {
    let mut bytes = vec![1; width];
    bytes[width - 8..].copy_from_slice(&number.to_be_bytes());
    EncodedKey::from_record(&bytes).unwrap()
}
pub(super) fn location(csn: CommitSeq, ordinal: u64) -> ExactLocation {
    ExactLocation {
        stamp: MutationStamp {
            csn,
            mutation_ordinal: ordinal,
        },
        file: FileKey::new(vec![1], format!("file-{csn}")).unwrap(),
        ordinal,
    }
}

#[test]
fn immutable_layers_match_ordered_model_across_rebuilds() {
    for width in [10, 16, 257] {
        let directory = tempfile::tempdir().unwrap();
        let resources = ExactResources::new(ExactConfig {
            memory_bytes: 16_000_000,
            ..ExactConfig::default()
        })
        .unwrap();
        let initial: Vec<_> = (0..400)
            .map(|number| ExactMutation {
                key: key(number, width),
                value: Some(location(0, number)),
            })
            .collect();
        let mut model: BTreeMap<_, _> = initial
            .iter()
            .map(|entry| (entry.key.clone(), entry.value.clone().unwrap()))
            .collect();
        let base = Arc::new(
            BbtreeDirectory::from_entries(
                history(0),
                Generation(0),
                directory.path().into(),
                resources.clone(),
                &initial,
            )
            .unwrap(),
        );
        let mut current = base.clone();
        let mut pins = Vec::new();
        for generation in 1..=10 {
            let mut mutations = Vec::new();
            for ordinal in 0..180 {
                let number = (ordinal * 17 + generation * 31) % 600;
                let mutation = ExactMutation {
                    key: key(number, width),
                    value: if ordinal % 5 == 0 {
                        None
                    } else {
                        Some(location(generation, ordinal))
                    },
                };
                if let Some(value) = &mutation.value {
                    model.insert(mutation.key.clone(), value.clone());
                } else {
                    model.remove(&mutation.key);
                }
                mutations.push(mutation);
            }
            // Last duplicate in the input must win, including a final tombstone.
            let duplicate = ExactMutation {
                key: mutations[1].key.clone(),
                value: None,
            };
            model.remove(&duplicate.key);
            mutations.push(duplicate);
            pins.push(current.clone());
            current = Arc::new(current.updated(Generation(generation), &mutations).unwrap());
            assert!(current.layer_counts().0 <= 3);
            assert!(current.layer_counts().1 <= 1);
            let keys: Vec<_> = (0..650).rev().map(|number| key(number, width)).collect();
            let expected: Vec<_> = keys.iter().map(|key| model.get(key).cloned()).collect();
            assert_eq!(current.lookup_batch(&keys, 1 << 22).unwrap(), expected);
            let exported = current
                .scan_prefix(&[], 4096)
                .map(|entry| {
                    let entry = entry.unwrap();
                    (entry.key, entry.value)
                })
                .collect::<BTreeMap<_, _>>();
            assert_eq!(exported, model);
            let prefix = &keys[300].as_bytes()[..width - 1];
            let expected: Vec<_> = model
                .iter()
                .filter(|(key, _)| key.as_bytes().starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            let actual: Vec<_> = current
                .scan_prefix(prefix, 4096)
                .map(|entry| {
                    let entry = entry.unwrap();
                    (entry.key, entry.value)
                })
                .collect();
            assert_eq!(actual, expected);
        }
        assert_eq!(base.scan_prefix(&[], 4096).count(), initial.len());
        assert!(current.lookup_batch(&[key(0, width)], 0).is_err());
        assert!(current.scan_prefix(&[], 0).next().unwrap().is_err());
        assert!(current.updated(Generation(12), &[]).is_err());
        drop(current);
        drop(pins);
        drop(base);
        assert_eq!(resources.memory_bytes().unwrap(), 0);
        assert_eq!(resources.disk.used("exact local shards"), 0);
    }
}

#[test]
fn invalid_exact_memory_limits_are_rejected() {
    assert!(
        ExactResources::new(ExactConfig {
            memory_bytes: 0,
            ..ExactConfig::default()
        })
        .is_err()
    );
    assert!(
        ExactResources::new(ExactConfig {
            memory_bytes: 1 << 20,
            ..ExactConfig::default()
        })
        .is_err()
    );
}

#[test]
fn rejected_disk_build_leaves_no_file_or_charge() {
    let directory = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    assert!(
        Shard::build(
            directory.path(),
            &[(vec![0; 16], [0; 32])],
            &LocalFiles::new(ledger.clone(), 1)
        )
        .is_err()
    );
    assert_eq!(ledger.used("exact local shards"), 0);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn prefix_merge_crosses_shards_and_preserves_duplicate_request_order() {
    for width in [10, 16, 257] {
        let directory = tempfile::tempdir().unwrap();
        let resources = ExactResources::new(ExactConfig {
            memory_bytes: 16_000_000,
            ..ExactConfig::default()
        })
        .unwrap();
        let mut view = BbtreeDirectory::empty(
            history(0),
            Generation(0),
            directory.path().into(),
            resources,
        );
        for interval in [0..173, 173..346, 346..519] {
            let entries: Vec<_> = interval
                .map(|number| {
                    (
                        key(number, width).as_bytes().to_vec(),
                        view.files.encode(Some(&location(0, number))).unwrap(),
                    )
                })
                .collect();
            view.shards.push(
                view.resources
                    .build_shard(directory.path(), &entries)
                    .unwrap(),
            );
        }
        let target = key(256, width);
        let prefix = &target.as_bytes()[..width - 1];
        let actual = view
            .scan_prefix(prefix, 4096)
            .map(|entry| entry.unwrap().key)
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            (256..512)
                .map(|number| key(number, width))
                .collect::<Vec<_>>()
        );
        let keys = [
            key(346, width),
            key(172, width),
            key(346, width),
            key(800, width),
        ];
        assert_eq!(
            view.lookup_batch(&keys, 4096).unwrap(),
            [
                Some(location(0, 346)),
                Some(location(0, 172)),
                Some(location(0, 346)),
                None
            ]
        );
        let next = view
            .updated(
                Generation(1),
                &[ExactMutation {
                    key: key(346, width),
                    value: None,
                }],
            )
            .unwrap();
        assert_eq!(next.scan_prefix(prefix, 4096).count(), 255);
        assert_eq!(view.scan_prefix(prefix, 4096).count(), 256);
    }
}

#[test]
fn two_tables_reserve_observed_rebuild_peaks_within_sixteen_mb() {
    let limit = 16_000_000;
    let resources = ExactResources::new(ExactConfig {
        memory_bytes: limit,
        ..ExactConfig::default()
    })
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let mut tables: Vec<_> = (0..2)
        .map(|table| {
            BbtreeDirectory::empty(
                history(table),
                Generation(0),
                directory.path().join(format!("table-{table}")),
                resources.clone(),
            )
        })
        .collect();
    let mut rebuilt = 0;
    let mut max_overhead = 0;
    let mut rejected = false;
    'generations: for generation in 1..=64 {
        for table in 0..tables.len() {
            let count = if table == 0 { 4096 } else { 2048 };
            let mutations: Vec<_> = (0..count)
                .map(|ordinal| ExactMutation {
                    key: key((generation - 1) * count + ordinal, 16),
                    value: Some(location(generation, ordinal)),
                })
                .collect();
            let before = resources.memory_bytes().unwrap();
            let expected_target = tables
                .iter()
                .filter_map(|view| {
                    view.tier
                        .as_ref()
                        .map(|tier| (view.identity.clone(), tier.map.bytes()))
                })
                .max_by_key(|(_, bytes)| *bytes)
                .map(|(identity, _)| identity);
            assert_eq!(resources.rewrite_target().unwrap(), expected_target);
            match tables[table].updated(Generation(generation), &mutations) {
                Ok(next) => {
                    let (deltas, tiers) = next.layer_counts();
                    assert!(deltas <= 3 && tiers <= 1);
                    if let Some(tier) = &next.tier
                        && tables[table]
                            .tier
                            .as_ref()
                            .is_none_or(|old| !Arc::ptr_eq(old, tier))
                    {
                        rebuilt += 1;
                        max_overhead =
                            max_overhead.max(tier.map.construction_peak() - tier.map.bytes());
                    }
                    tables[table] = next;
                }
                Err(EngineError::ReservationRejected(error)) => {
                    assert_eq!(error.history, expected_target);
                    assert_eq!(resources.memory_bytes().unwrap(), before);
                    rejected = true;
                    break 'generations;
                }
                Err(error) => panic!("unexpected build error: {error:?}"),
            }
            let live: u64 = tables
                .iter()
                .map(|view| {
                    view.tier
                        .iter()
                        .chain(view.deltas.iter())
                        .map(|layer| layer.map.bytes())
                        .sum::<u64>()
                })
                .sum();
            let rebuild_peak = tables
                .iter()
                .filter_map(|view| view.tier.as_ref())
                .map(|tier| tier.map.construction_peak())
                .max()
                .unwrap_or(0);
            assert_eq!(resources.memory_bytes().unwrap(), live + rebuild_peak);
            assert!(resources.peak_memory_bytes().unwrap() <= limit);
        }
    }
    assert!(
        rebuilt >= 2,
        "both tables must exercise real T construction"
    );
    assert!(
        max_overhead > 0,
        "fixture must expose temporary allocator bytes"
    );
    assert!(rejected, "fixture must reach global admission rejection");
    assert!(resources.peak_memory_bytes().unwrap() <= limit);
    eprintln!(
        "EXACT_BUDGET tables=2 limit={limit} peak={} rebuilds={rebuilt} allocator_overhead_max={max_overhead} rejected={rejected}",
        resources.peak_memory_bytes().unwrap()
    );
    drop(tables);
    assert_eq!(resources.memory_bytes().unwrap(), 0);
}
