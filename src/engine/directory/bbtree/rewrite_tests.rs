use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use super::budget::ExactResources;
use super::directory::BbtreeDirectory;
use super::shard::Shard;
use super::tests::{history, key, location};
use crate::common::config::{EXACT_SHARD_ENTRIES, ExactConfig};
use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;

fn fixture(path: &Path, width: usize, sizes: &[usize]) -> BbtreeDirectory {
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    let mut view = BbtreeDirectory::empty(history(0), Generation(0), path.into(), resources);
    let mut ordinal = 0;
    for size in sizes {
        let entries: Vec<_> = (0..*size)
            .map(|_| {
                let entry = (
                    key(ordinal, width).as_bytes().to_vec(),
                    view.files.encode(Some(&location(0, ordinal))).unwrap(),
                );
                ordinal += 1;
                entry
            })
            .collect();
        view.shards
            .push(Shard::build(path, &entries, &view.resources.local_files).unwrap());
    }
    view
}

fn model(view: &BbtreeDirectory) -> BTreeMap<EncodedKey, ExactLocation> {
    view.scan_prefix(&[], 4096)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect()
}

#[test]
fn selective_rewrite_preserves_untouched_neighbors_and_old_views() {
    for width in [16, 257] {
        let directory = tempfile::tempdir().unwrap();
        let base = fixture(directory.path(), width, &[64, 64, 64, 64]);
        let old_model = model(&base);
        let mut expected = old_model.clone();
        let mutations: Vec<_> = (0..256)
            .filter(|ordinal| *ordinal < 65 || *ordinal >= 193)
            .map(|ordinal| {
                let value = if ordinal == 64 {
                    Some(location(1, ordinal))
                } else {
                    None
                };
                if let Some(value) = &value {
                    expected.insert(key(ordinal, width), value.clone());
                } else {
                    expected.remove(&key(ordinal, width));
                }
                ExactMutation {
                    key: key(ordinal, width),
                    value,
                }
            })
            .collect();
        let mut changed = base.updated(Generation(1), &mutations).unwrap();
        for generation in 2..=4 {
            changed = changed.updated(Generation(generation), &mutations).unwrap();
        }
        assert_eq!(
            changed.layer_counts().1,
            1,
            "rewrite must consume a real cumulative T"
        );
        let candidate = changed.rewrite().unwrap();
        assert_eq!(candidate.counts.rewritten_shards, 3);
        assert_eq!(candidate.counts.reused_shards, 1);
        assert_eq!(candidate.counts.output_shards, 2);
        assert_eq!(candidate.counts.peak_writers, 1);
        assert!(
            Arc::ptr_eq(&candidate.directory.shards[1], &base.shards[2]),
            "untouched neighbor of the one-entry shard must retain its file"
        );
        assert_eq!(candidate.directory.layer_counts(), (0, 0));
        assert_eq!(model(&candidate.directory), expected);
        for index in [0, 1, 3] {
            fs::remove_file(base.shards[index].path()).unwrap();
        }
        assert_eq!(
            model(&base),
            old_model,
            "unlink must not invalidate a pinned mmap"
        );
        assert_eq!(model(&changed), expected);
        // Insertion into the removed first range routes into the new directory.
        let next = candidate
            .directory
            .updated(
                Generation(5),
                &[ExactMutation {
                    key: key(1, width),
                    value: Some(location(2, 1)),
                }],
            )
            .unwrap();
        expected.insert(key(1, width), location(2, 1));
        assert_eq!(model(&next.rewrite().unwrap().directory), expected);
    }
}

#[test]
fn adjacent_touched_shards_merge_and_empty_directory_accepts_new_keys() {
    let directory = tempfile::tempdir().unwrap();
    let base = fixture(directory.path(), 16, &[64, 64, 64]);
    // Deleting a whole middle range must not rewrite either unchanged neighbor.
    let remove_middle: Vec<_> = (64..128)
        .map(|ordinal| ExactMutation {
            key: key(ordinal, 16),
            value: None,
        })
        .collect();
    let removed = base
        .updated(Generation(1), &remove_middle)
        .unwrap()
        .rewrite()
        .unwrap();
    assert_eq!(removed.counts.output_shards, 0);
    assert_eq!(removed.counts.reused_shards, 2);
    assert!(Arc::ptr_eq(&removed.directory.shards[0], &base.shards[0]));
    assert!(Arc::ptr_eq(&removed.directory.shards[1], &base.shards[2]));
    assert_eq!(
        removed
            .directory
            .lookup_batch(&[key(80, 16)], 4096)
            .unwrap(),
        vec![None]
    );
    let updates: Vec<_> = [0, 64]
        .into_iter()
        .map(|ordinal| ExactMutation {
            key: key(ordinal, 16),
            value: Some(location(1, ordinal)),
        })
        .collect();
    let changed = base.updated(Generation(1), &updates).unwrap();
    let noop = base.rewrite().unwrap();
    assert_eq!(noop.counts.output_shards, 0);
    assert_eq!(noop.counts.reused_shards, base.shards.len());
    for (old, new) in base.shards.iter().zip(&noop.directory.shards) {
        assert!(Arc::ptr_eq(old, new));
    }
    let expected = model(&changed);
    let rewritten = changed.rewrite().unwrap();
    assert_eq!(rewritten.counts.output_shards, 1);
    assert_eq!(rewritten.counts.reused_shards, 1);
    assert_eq!(
        rewritten.directory.shards[0].open().unwrap().iter().count(),
        128
    );
    assert!(Arc::ptr_eq(&rewritten.directory.shards[1], &base.shards[2]));
    assert_eq!(model(&rewritten.directory), expected);
    let deletes: Vec<_> = expected
        .keys()
        .map(|key| ExactMutation {
            key: key.clone(),
            value: None,
        })
        .collect();
    let empty = rewritten
        .directory
        .updated(Generation(2), &deletes)
        .unwrap()
        .rewrite()
        .unwrap();
    assert!(empty.directory.shards.is_empty());
    assert_eq!(empty.counts.output_shards, 0);
    let new = empty
        .directory
        .updated(
            Generation(3),
            &[ExactMutation {
                key: key(5, 16),
                value: Some(location(3, 5)),
            }],
        )
        .unwrap()
        .rewrite()
        .unwrap();
    assert_eq!(
        new.directory.lookup_batch(&[key(5, 16)], 4096).unwrap(),
        vec![Some(location(3, 5))]
    );
}

#[test]
fn overflow_splits_evenly_and_failed_rewrite_removes_completed_outputs() {
    let directory = tempfile::tempdir().unwrap();
    let base = fixture(directory.path(), 16, &[EXACT_SHARD_ENTRIES]);
    let extra = EXACT_SHARD_ENTRIES as u64;
    let changed = base
        .updated(
            Generation(1),
            &[ExactMutation {
                key: key(extra, 16),
                value: Some(location(1, extra)),
            }],
        )
        .unwrap();
    let paths = || {
        fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<BTreeSet<_>>()
    };
    let before_paths = paths();
    let before_bytes = base.resources.disk.used("exact local shards");
    let mut writes = 0;
    let failure = changed.rewrite_with(|completed| {
        writes = completed;
        if completed == 1 {
            Err(EngineError::ResourceExhausted {
                resource: "injected rewrite failure",
            })
        } else {
            Ok(())
        }
    });
    assert!(matches!(
        failure,
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(
        writes, 1,
        "failure must happen after a complete output exists"
    );
    assert_eq!(paths(), before_paths);
    assert_eq!(base.resources.disk.used("exact local shards"), before_bytes);
    let rewritten = changed.rewrite().unwrap();
    let sizes: Vec<_> = rewritten
        .directory
        .shards
        .iter()
        .map(|shard| shard.open().unwrap().iter().count())
        .collect();
    assert_eq!(
        sizes,
        vec![EXACT_SHARD_ENTRIES / 2 + 1, EXACT_SHARD_ENTRIES / 2]
    );
    assert_eq!(rewritten.counts.peak_writers, 1);
    assert!(rewritten.counts.max_output_entries <= EXACT_SHARD_ENTRIES);
    let probes: Vec<_> = [0, extra / 2, extra - 1, extra]
        .into_iter()
        .map(|ordinal| key(ordinal, 16))
        .collect();
    assert_eq!(
        rewritten.directory.lookup_batch(&probes, 4096).unwrap(),
        changed.lookup_batch(&probes, 4096).unwrap()
    );
    assert_eq!(
        base.lookup_batch(&[key(extra, 16)], 4096).unwrap(),
        vec![None]
    );
    for (ordinal, entry) in rewritten.directory.scan_prefix(&[], 4096).enumerate() {
        let entry = entry.unwrap();
        assert_eq!(entry.key, key(ordinal as u64, 16));
        assert_eq!(entry.value.ordinal, ordinal as u64);
    }
}

#[test]
fn direct_checkpoint_rewrite_keeps_tombstones_and_remote_reuse() {
    use crate::format::{ObjectKind, ObjectRef};
    let directory = tempfile::tempdir().unwrap();
    let mut base = fixture(directory.path(), 16, &[64, 64, 64]);
    let objects = (0..3)
        .map(|index| {
            Arc::new(
                ObjectRef::new(
                    format!("rust-analytics-1/checkpoint/old/pk-shard-{index}"),
                    "version".into(),
                    base.shards[index].bytes().len() as u64,
                    [0; 32],
                    ObjectKind::PkShard,
                )
                .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    base.bind_shards(objects.clone()).unwrap();
    let changed = base
        .updated(
            Generation(1),
            &[
                ExactMutation {
                    key: key(1, 16),
                    value: None,
                },
                ExactMutation {
                    key: key(65, 16),
                    value: Some(location(1, 65)),
                },
            ],
        )
        .unwrap();
    let mutations = [ExactMutation {
        key: key(2, 16),
        value: None,
    }];
    let expected = changed.updated(Generation(2), &mutations).unwrap();
    let rewritten = changed.rewrite_updated(Generation(2), &mutations).unwrap();
    assert_eq!(model(&rewritten.directory), model(&expected));
    assert_eq!(rewritten.directory.layer_counts(), (0, 0));
    assert_eq!(rewritten.counts.reused_shards, 1);
    let reused = rewritten
        .directory
        .shard_objects()
        .filter_map(|(_, object)| object)
        .collect::<Vec<_>>();
    assert_eq!(reused, vec![objects[2].clone()]);
    assert!(model(&base).contains_key(&key(1, 16)));
}
