use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use super::budget::ExactResources;
use super::directory::BbtreeDirectory;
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
            .push(view.resources.build_shard(path, &entries).unwrap());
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
    assert_eq!(sizes.iter().sum::<usize>(), EXACT_SHARD_ENTRIES + 1);
    assert!(sizes.len() > 1);
    assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1);
    assert!(
        rewritten
            .directory
            .shards
            .iter()
            .all(|s| s.bytes().len() as u64 <= base.resources.shard_limit)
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

#[test]
fn physical_boundaries_and_entry_ceiling() {
    use super::rewrite::rewrite_shards;
    let tmp = tempfile::tempdir().unwrap();
    for width in [10usize, 16, 257, 65_536] {
        let k = key(9, width);
        let value = ExactMutation {
            key: k.clone(),
            value: Some(location(1, 9)),
        };
        let build = |cap| {
            BbtreeDirectory::from_entries(
                history(0),
                Generation(1),
                tmp.path().into(),
                ExactResources::with_limit(ExactConfig::default(), cap).unwrap(),
                std::slice::from_ref(&value),
            )
        };
        let size = build(32 << 20).unwrap().shard_payload(0).len() as u64;
        assert_eq!(build(size).unwrap().shard_payload(0).len() as u64, size);
        assert!(
            matches!(build(size-1),Err(EngineError::CheckpointCapacity{required,limit,..}) if required==size && limit==size-1)
        );
        for cap in [size, size - 1] {
            let res = ExactResources::with_limit(ExactConfig::default(), cap).unwrap();
            let attempt = rewrite_shards(
                &[],
                tmp.path(),
                &res,
                None,
                || Ok(std::iter::once(Ok((k.as_bytes(), [0; 32])))),
                |_| Ok(()),
            );
            if cap == size {
                assert_eq!(attempt.unwrap().1.peak_writers, 1);
            } else {
                assert!(matches!(
                    attempt,
                    Err(EngineError::CheckpointCapacity { .. })
                ));
            }
            assert_eq!(res.disk.used("exact local shards"), 0);
        }
    }
}

#[test]
fn skewed_widths_and_configured_ceiling() {
    use crate::common::config::KivoConfig;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.objects.max_object_bytes = 128 << 10;
    let resources = ExactResources::for_service(&config).unwrap();
    let entries: Vec<_> = (0..6000u64)
        .map(|i| {
            let width = match i {
                0..=5969 => 10,
                5970..=5989 => 4097,
                _ => 65536,
            };
            let mut bytes = vec![1; width];
            bytes[1..9].copy_from_slice(&i.to_be_bytes());
            ExactMutation {
                key: EncodedKey::from_record(&bytes).unwrap(),
                value: Some(location(1, i)),
            }
        })
        .collect();
    let initial = BbtreeDirectory::from_entries(
        history(0),
        Generation(1),
        tmp.path().into(),
        resources.clone(),
        &entries,
    )
    .unwrap();
    let empty = BbtreeDirectory::empty(history(0), Generation(0), tmp.path().into(), resources);
    let rewrite = empty.rewrite_updated(Generation(1), &entries).unwrap();
    assert_eq!(rewrite.counts.peak_writers, 1);
    assert_eq!(initial.shards.len(), rewrite.counts.output_shards);
    for view in [&initial, &rewrite.directory] {
        assert!(view.shards.iter().all(|s| s.bytes().len() <= 128 << 10));
        let mut rows = view.scan_prefix(&[], 1 << 20);
        for m in &entries {
            let row = rows.next().unwrap().unwrap();
            assert_eq!(row.key, m.key);
            assert_eq!(Some(row.value), m.value);
        }
        assert!(rows.next().is_none());
    }
    config.write.maintenance_bytes = 100 << 10;
    assert_eq!(
        ExactResources::for_service(&config).unwrap().shard_limit,
        100 << 10
    );
}

#[test]
fn initial_entry_limit_is_independent_of_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let resources = ExactResources::with_limit(ExactConfig::default(), 128 << 20).unwrap();
    let entries: Vec<_> = (0..=EXACT_SHARD_ENTRIES as u64)
        .map(|n| ExactMutation {
            key: key(n, 16),
            value: Some(location(1, n)),
        })
        .collect();
    let view = BbtreeDirectory::from_entries(
        history(0),
        Generation(1),
        tmp.path().into(),
        resources,
        &entries,
    )
    .unwrap();
    assert_eq!(view.shards.len(), 2);
    assert_eq!(
        view.shards[0].open().unwrap().iter().count(),
        EXACT_SHARD_ENTRIES / 2 + 1
    );
    assert_eq!(
        view.shards[1].open().unwrap().iter().count(),
        EXACT_SHARD_ENTRIES / 2
    );
}

#[test]
fn shard_keys_and_scan_bounds_follow_byte_order() {
    use super::shard::ShardLayout;
    let tmp = tempfile::tempdir().unwrap();
    let short: Vec<_> = (1..=15)
        .flat_map(|len| {
            [0, 1, 255].map(move |last| {
                let mut k = vec![0; len];
                k[0] = 1;
                if len > 1 {
                    k[len - 1] = last;
                }
                k
            })
        })
        .collect();
    let wide = |len| {
        [0, 1, 255]
            .map(|last| {
                let mut k = vec![0; len];
                k[0] = 1;
                k[len - 1] = last;
                k
            })
            .to_vec()
    };
    for (layout, keys) in [
        (ShardLayout::Inline15, short),
        (ShardLayout::Fixed16, wide(16)),
        (ShardLayout::Variable, wide(257)),
        (ShardLayout::Variable, [wide(10), wide(16)].concat()),
        (ShardLayout::Variable, [wide(10), wide(20)].concat()),
    ] {
        let keys: Vec<_> = keys
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mutations: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| ExactMutation {
                key: EncodedKey::from_record(k).unwrap(),
                value: Some(location(1, i as u64)),
            })
            .collect();
        let base = BbtreeDirectory::from_entries(
            history(0),
            Generation(1),
            tmp.path().into(),
            ExactResources::new(ExactConfig::default()).unwrap(),
            &mutations,
        )
        .unwrap();
        let shard = &base.shards[0];
        assert_eq!(shard.layout, layout);
        let got: Vec<_> = shard
            .open()
            .unwrap()
            .iter()
            .map(|(k, _)| k.to_vec())
            .collect();
        assert_eq!(got, keys);
        let mut probes = keys.clone();
        probes.extend([vec![], vec![0], vec![2], vec![255; 19]]);
        for n in 1..=18 {
            let mut key = vec![0; n];
            key[0] = 1;
            probes.push(key);
        }
        let refs: Vec<_> = probes.iter().map(Vec::as_slice).collect();
        let hits = shard.lookup(&refs).unwrap();
        for (probe, hit) in probes.iter().zip(hits) {
            let expected = keys.binary_search(probe).ok();
            assert_eq!(
                hit.map(|v| u64::from_le_bytes(v[20..28].try_into().unwrap()) as usize),
                expected
            );
        }
        for &prefix in &refs {
            let expected: Vec<_> = keys
                .iter()
                .filter(|k| k.starts_with(prefix))
                .map(Vec::as_slice)
                .collect();
            let actual: Vec<_> = base
                .scan_prefix(prefix, 4096)
                .map(|e| e.unwrap().key.as_bytes().to_vec())
                .collect();
            assert_eq!(actual, expected);
            for after in std::iter::once(None).chain(refs.iter().copied().map(Some)) {
                let want: Vec<_> = expected
                    .iter()
                    .copied()
                    .filter(|&k| after.is_none_or(|a| k > a))
                    .collect();
                let got: Vec<_> = shard
                    .scan_chunk(after, prefix, 4096)
                    .unwrap()
                    .into_iter()
                    .map(|(k, _)| k)
                    .collect();
                assert_eq!(got, want, "{layout:?} {after:?} {prefix:?}");
            }
        }
        if layout == ShardLayout::Inline15 {
            let mut expected = model(&base);
            let long = EncodedKey::from_record(&wide(20)[0]).unwrap();
            let remove = mutations[2].key.clone();
            let additions = [
                ExactMutation {
                    key: remove.clone(),
                    value: None,
                },
                ExactMutation {
                    key: long.clone(),
                    value: Some(location(2, 51)),
                },
            ];
            expected.remove(&remove);
            expected.insert(long, location(2, 51));
            let next = base.updated(Generation(2), &additions).unwrap();
            assert_eq!(model(&next), expected);
            assert_eq!(model(&next.rewrite().unwrap().directory), expected);
        }
    }
}

#[test]
fn routing_keeps_input_order_across_stack_and_heap_batches() {
    let tmp = tempfile::tempdir().unwrap();
    for width in [10, 16, 257] {
        let view = fixture(tmp.path(), width, &[16; 9]);
        for n in (0..=9).chain([16, 31, 32, 33, 100, 128]) {
            let keys: Vec<_> = (0..n).map(|i| key((i % 13) * 13, width)).collect();
            let expected: Vec<_> = (0..n)
                .map(|i| {
                    let id = (i % 13) * 13;
                    (id < 144).then(|| location(0, id))
                })
                .collect();
            assert_eq!(view.lookup_batch(&keys, 1 << 20).unwrap(), expected);
            if n > 0 {
                assert!(matches!(
                    view.lookup_batch(&keys, 0),
                    Err(EngineError::ResourceExhausted { .. })
                ));
            }
        }
    }
}
