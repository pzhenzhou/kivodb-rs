use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;

use super::recover::{Request, Source};
use super::tests::{history, key, location};
use super::{BbtreeDirectory, ExactResources, persist};
use crate::common::config::{ArtifactCaps, ExactConfig};
use crate::directory::{ExactDirectory, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::format::{ObjectKind, ObjectRef};
use crate::object_store;

const CAPS: ArtifactCaps = ArtifactCaps {
    encoded: 32 << 20,
    decoded: 64 << 20,
};
#[derive(Default)]
struct Objects {
    bytes: HashMap<String, Bytes>,
    reads: Mutex<Vec<ObjectKind>>,
}
impl Objects {
    fn add(&mut self, name: &str, kind: ObjectKind, bytes: Vec<u8>) -> Arc<ObjectRef> {
        let key = format!("rust-analytics-1/checkpoint/test/{name}");
        let object = Arc::new(
            ObjectRef::new(
                key.clone(),
                "v1".into(),
                bytes.len() as u64,
                object_store::digest(&bytes),
                kind,
            )
            .unwrap(),
        );
        self.bytes.insert(key, bytes.into());
        object
    }
}
impl Source for Objects {
    fn reserve(&self, _: u64) -> Result<crate::resources::Retained, EngineError> {
        Ok(crate::resources::Retained::new(()))
    }

    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>> {
        Box::pin(async move {
            self.reads.lock().unwrap().push(object.kind());
            let bytes = self.bytes[object.key()].clone();
            assert_eq!(object_store::digest(&bytes), *object.digest());
            Ok(bytes)
        })
    }
}
fn request(
    path: &std::path::Path,
    remote: persist::Remote,
    generation: u64,
    resources: Arc<ExactResources>,
) -> Request {
    Request {
        identity: history(0),
        generation,
        checkpoint: 3,
        remote,
        directory: path.into(),
        resources,
        caps: CAPS,
        work: Arc::new(Semaphore::new(1)),
    }
}

#[tokio::test]
async fn local_restart_volume_loss_and_invalid_published_chains() {
    for width in [10, 16, 257] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("exact");
        let resources = ExactResources::new(ExactConfig::default()).unwrap();
        let entries: Vec<_> = (0..128)
            .map(|number| ExactMutation {
                key: key(number, width),
                value: Some(location(1, number)),
            })
            .collect();
        let mut base = BbtreeDirectory::from_entries(
            history(0),
            Generation(1),
            path.clone(),
            resources.clone(),
            &entries,
        )
        .unwrap();
        let mut objects = Objects::default();
        let shard = objects.add(
            "pk-shard-0",
            ObjectKind::PkShard,
            base.shard_payload(0).to_vec(),
        );
        base.bind_shards(vec![shard]).unwrap();
        base.remote.snapshot = Some(objects.add(
            "pk-index",
            ObjectKind::PkIndex,
            base.snapshot_bytes(1, CAPS).unwrap(),
        ));
        let mutations = vec![
            ExactMutation {
                key: key(0, width),
                value: None,
            },
            ExactMutation {
                key: key(64, width),
                value: Some(location(2, 640)),
            },
        ];
        base.remote.deltas.push(
            objects.add(
                "pk-delta-2",
                ObjectKind::PkDelta,
                persist::delta(
                    &history(0),
                    Generation(1),
                    Generation(2),
                    2,
                    &mutations,
                    CAPS,
                )
                .unwrap(),
            ),
        );
        base.remote.deltas.push(objects.add(
            "pk-delta-3",
            ObjectKind::PkDelta,
            persist::delta(&history(0), Generation(2), Generation(3), 3, &[], CAPS).unwrap(),
        ));
        let mut base = base
            .updated(Generation(2), &mutations)
            .unwrap()
            .updated(Generation(3), &[])
            .unwrap();
        base.install_local().unwrap();
        let remote = base.remote.clone();
        // The wire manifest has no local mapping owners.
        let remote: persist::Remote =
            serde_json::from_value(serde_json::to_value(&remote).unwrap()).unwrap();
        let expected: Vec<_> = base
            .scan_prefix(&[], 1 << 20)
            .map(|entry| entry.map(|entry| (entry.key, entry.value)))
            .collect::<Result<_, _>>()
            .unwrap();
        base.remote.shards.clear();
        drop(base);
        drop(resources);
        std::fs::write(path.join("crash-partial.bbtree"), [1, 2]).unwrap();
        std::fs::write(path.join("installed.tmp"), [1, 2]).unwrap();
        let restarted_resources = ExactResources::new(ExactConfig::default()).unwrap();
        let reopened = request(&path, remote.clone(), 3, restarted_resources.clone())
            .load(&objects)
            .await
            .unwrap();
        assert_eq!(
            reopened
                .scan_prefix(&[], 1 << 20)
                .map(|entry| entry.map(|entry| (entry.key, entry.value)))
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            expected
        );
        assert!(!objects.reads.lock().unwrap().contains(&ObjectKind::PkShard));
        assert!(!path.join("crash-partial.bbtree").exists());
        assert!(!path.join("installed.tmp").exists());
        reopened.install_local().unwrap();
        drop(reopened);
        restarted_resources.retire_directory(&path).unwrap();
        assert!(!path.exists());
        objects.reads.lock().unwrap().clear();
        let recovered = request(&path, remote.clone(), 3, restarted_resources.clone())
            .load(&objects)
            .await
            .unwrap();
        assert_eq!(
            recovered
                .scan_prefix(&[], 1 << 20)
                .map(|entry| entry.map(|entry| (entry.key, entry.value)))
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            expected
        );
        assert_eq!(
            *objects.reads.lock().unwrap(),
            vec![
                ObjectKind::PkIndex,
                ObjectKind::PkShard,
                ObjectKind::PkDelta,
                ObjectKind::PkDelta
            ]
        );
        drop(recovered);
        let mut gap = remote.clone();
        gap.deltas.remove(0);
        assert!(
            request(&path, gap, 3, restarted_resources.clone())
                .load(&objects)
                .await
                .is_err()
        );
        let mut duplicate = remote.clone();
        duplicate.deltas[1] = duplicate.deltas[0].clone();
        assert!(
            request(&path, duplicate, 3, restarted_resources.clone())
                .load(&objects)
                .await
                .is_err()
        );
        let mut wrong = request(&path, remote, 3, restarted_resources);
        wrong.identity = history(1);
        assert!(wrong.load(&objects).await.is_err());
    }
}

#[test]
fn delta_cap_overflow_reports_resource_exhausted_not_corruption() {
    let entries = vec![ExactMutation {
        key: key(1, 16),
        value: Some(location(1, 1)),
    }];
    let tiny = ArtifactCaps {
        encoded: 16,
        decoded: 32,
    };
    let err =
        persist::delta(&history(0), Generation(0), Generation(1), 1, &entries, tiny).unwrap_err();
    assert!(
        matches!(err, EngineError::ResourceExhausted { .. }),
        "expected ResourceExhausted, got {err:?}"
    );
}

#[test]
fn m9_exact_recovery_ipc_admission_and_transfer() {
    use crate::resources::Retained;
    let mutations = [ExactMutation {
        key: key(1, 16),
        value: Some(location(2, 1)),
    }];
    let bytes = Bytes::from(
        persist::delta(
            &history(0),
            Generation(1),
            Generation(2),
            2,
            &mutations,
            CAPS,
        )
        .unwrap(),
    );
    let mut required = 0;
    let denied = super::decode::delta(bytes.clone(), &history(0), 2, 2, CAPS, |reservation| {
        required = reservation;
        Err(EngineError::ResourceExhausted {
            resource: "decode probe",
        })
    });
    assert!(matches!(
        denied,
        Err(EngineError::ResourceExhausted {
            resource: "decode probe"
        })
    ));
    assert!(required > 0);
    let probe = Arc::new(());
    let bound = ArtifactCaps {
        encoded: CAPS.encoded,
        decoded: required,
    };
    assert!(matches!(
        persist::delta(
            &history(0),
            Generation(1),
            Generation(2),
            2,
            &mutations,
            ArtifactCaps {
                decoded: required - 1,
                ..bound
            }
        ),
        Err(EngineError::ResourceExhausted { .. })
    ));
    let (entries, workspace) =
        super::decode::delta(bytes.clone(), &history(0), 2, 2, bound, |reservation| {
            assert_eq!(reservation, required);
            Ok(Retained::new(probe.clone()))
        })
        .unwrap();
    eprintln!(
        "delta encoded={} decoded={} mutations={}",
        bytes.len(),
        required,
        entries.len()
    );
    assert_eq!(Arc::strong_count(&probe), 2);
    assert_eq!(entries.len(), 1);
    drop(workspace);
    assert_eq!(Arc::strong_count(&probe), 1);
    assert!(
        super::decode::delta(
            bytes,
            &history(0),
            2,
            2,
            ArtifactCaps {
                decoded: required - 1,
                ..bound
            },
            |_| panic!("over-limit decode")
        )
        .is_err()
    );
}

#[tokio::test]
async fn legacy_full_shards_are_reused_until_touched() {
    use super::shard::ShardLayout;
    use crate::common::config::EXACT_SHARD_ENTRIES;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("legacy");
    let old = ExactResources::with_limit(ExactConfig::default(), 128 << 20).unwrap();
    let mut base = BbtreeDirectory::empty(history(0), Generation(1), path.clone(), old);
    let mut objects = Objects::default();
    let mut refs = Vec::new();
    let value = base.files.encode(Some(&location(1, 0))).unwrap();
    // Force the old wire layouts independently of the current write classifier.
    let make_key = |part: u8, n: usize| {
        let mut bytes = vec![1; if part == 0 { 16 } else { 10 }];
        bytes[1] = part;
        bytes[2..10].copy_from_slice(&(n as u64).to_be_bytes());
        bytes
    };
    for (part, layout) in [(0, ShardLayout::Fixed16), (1, ShardLayout::Variable)] {
        let shard = base
            .resources
            .build_shard_stream(
                &path,
                layout,
                (0..EXACT_SHARD_ENTRIES).map(|n| (make_key(part, n), value)),
            )
            .unwrap();
        assert!(shard.bytes().len() > 32 << 20);
        refs.push(objects.add(
            &format!("pk-shard-{part}"),
            ObjectKind::PkShard,
            shard.bytes().to_vec(),
        ));
        base.shards.push(shard);
    }
    base.bind_shards(refs).unwrap();
    base.install_local().unwrap();
    let remote = persist::Remote {
        snapshot_generation: 1,
        snapshot: Some(objects.add(
            "pk-index",
            ObjectKind::PkIndex,
            base.snapshot_bytes(1, CAPS).unwrap(),
        )),
        ..Default::default()
    };
    drop(base);
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    for (folder, expected_gets) in [(path, 0), (tmp.path().join("cold"), 2)] {
        objects.reads.lock().unwrap().clear();
        let recovered = request(&folder, remote.clone(), 1, resources.clone())
            .load(&objects)
            .await
            .unwrap();
        assert_eq!(
            objects
                .reads
                .lock()
                .unwrap()
                .iter()
                .filter(|&&k| k == ObjectKind::PkShard)
                .count(),
            expected_gets
        );
        for part in [0, 1] {
            let k = crate::domain::key::EncodedKey::from_record(&make_key(
                part,
                EXACT_SHARD_ENTRIES - 1,
            ))
            .unwrap();
            assert_eq!(
                recovered.lookup_batch(&[k], 4096).unwrap(),
                vec![Some(location(1, 0))]
            );
        }
        let part = u8::from(expected_gets != 0);
        let other = usize::from(1 - part);
        let mutation = ExactMutation {
            key: crate::domain::key::EncodedKey::from_record(&make_key(part, 0)).unwrap(),
            value: None,
        };
        let rewritten = recovered
            .rewrite_updated(Generation(2), &[mutation])
            .unwrap();
        assert_eq!(rewritten.counts.reused_shards, 1);
        assert_eq!(rewritten.counts.peak_writers, 1);
        for (idx, known) in rewritten.directory.shard_objects() {
            let s = &rewritten.directory.shards[idx];
            if let Some(object) = known {
                assert!(Arc::ptr_eq(s, &recovered.shards[other]));
                assert!(Arc::ptr_eq(&object, &recovered.remote.shards[other].object));
            } else {
                assert!(s.bytes().len() as u64 <= resources.shard_limit);
            }
        }
    }
}

#[test]
fn malformed_slots_with_matching_digest_are_corruption() {
    use bbtree::file::FileWriter;

    use super::shard::ShardLayout;
    let tmp = tempfile::tempdir().unwrap();
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    for (len, pad) in [(0, 0), (16, 0), (1, 1)] {
        let mut slot = [0u8; 16];
        slot[0] = 1;
        slot[1] = pad;
        slot[15] = len;
        let mut bytes = Vec::new();
        FileWriter::<[u8; 16], [u8; 32]>::from_ascending([(slot, [0; 32])])
            .unwrap()
            .write(|b| {
                bytes.extend_from_slice(b);
                Ok::<_, ()>(())
            })
            .unwrap();
        let object = ObjectRef::new(
            "rust-analytics-1/checkpoint/test/pk-shard-0".into(),
            "v1".into(),
            bytes.len() as u64,
            object_store::digest(&bytes),
            ObjectKind::PkShard,
        )
        .unwrap();
        assert!(matches!(
            resources.download_shard(tmp.path(), vec![1], ShardLayout::Inline15, &object, &bytes),
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(resources.disk.used("exact local shards"), 0);
    }
}

#[test]
fn unknown_persisted_shard_layout_is_corruption() {
    use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
    let tmp = tempfile::tempdir().unwrap();
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    let mut base = BbtreeDirectory::from_entries(
        history(0),
        Generation(1),
        tmp.path().into(),
        resources,
        &[ExactMutation {
            key: key(1, 10),
            value: Some(location(1, 1)),
        }],
    )
    .unwrap();
    let mut objects = Objects::default();
    let shard = objects.add(
        "pk-shard-0",
        ObjectKind::PkShard,
        base.shard_payload(0).to_vec(),
    );
    base.bind_shards(vec![shard]).unwrap();
    let bytes = base.snapshot_bytes(1, CAPS).unwrap();
    let batch = arrow_ipc::reader::FileReader::try_new(std::io::Cursor::new(bytes), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut columns = batch.columns().to_vec();
    assert_eq!(
        columns[2]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        3
    );
    columns[2] = Arc::new(UInt64Array::from(vec![Some(4), None])) as ArrayRef;
    let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
    let invalid = crate::format::zonemap::codec::encode(&batch, CAPS).unwrap();
    assert!(matches!(
        super::decode::snapshot(invalid.into(), &history(0), 1, 1, CAPS, |_| Ok(
            crate::resources::Retained::new(())
        )),
        Err(EngineError::Corruption { .. })
    ));
}

fn with_carries(remote: &persist::Remote, ranges: &[(u64, u64)]) -> persist::Remote {
    let mut wire = serde_json::to_value(remote).unwrap();
    wire["carried_generations"] = serde_json::json!(ranges);
    serde_json::from_value(wire).unwrap()
}

fn delta_chain(objects: &mut Objects, generations: &[u64]) -> persist::Remote {
    let mut remote = persist::Remote {
        snapshot_generation: 1,
        ..Default::default()
    };
    for &g in generations {
        remote.deltas.push(objects.add(
            &format!("pk-delta-{g}"),
            ObjectKind::PkDelta,
            persist::delta(&history(0), Generation(g - 1), Generation(g), 3, &[], CAPS).unwrap(),
        ));
    }
    remote
}

#[tokio::test]
async fn m9_carry_canonical_generation_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    let mut objects = Objects::default();
    let remote = delta_chain(&mut objects, &[3, 5]);
    let check = |ranges: &[(u64, u64)]| {
        request(
            dir.path(),
            with_carries(&remote, ranges),
            6,
            resources.clone(),
        )
    };
    for bad in [
        &[(2, 2), (4, 4)][..],
        &[(2, 2), (4, 4), (7, 7)],
        &[(1, 1), (4, 4), (6, 6)],
        &[(2, 2), (6, 6), (4, 4)],
        &[(2, 3), (3, 3)],
        &[(2, 2), (3, 4)],
        &[(2, 2), (4, 3), (6, 6)],
        &[(2, 2), (3, 3), (4, 4), (6, 6)],
        &[(2, 4)],
    ] {
        assert!(check(bad).load(&objects).await.is_err(), "{bad:?}");
    }
    let view = check(&[(2, 2), (4, 4), (6, 6)])
        .load(&objects)
        .await
        .unwrap();
    assert_eq!(view.generation, Generation(6));
    let empty = delta_chain(&mut objects, &[]);
    let huge = with_carries(&empty, &[(2, u64::MAX)]);
    assert_eq!(
        request(dir.path(), huge, u64::MAX, resources)
            .load(&objects)
            .await
            .unwrap()
            .generation
            .0,
        u64::MAX
    );
}

#[tokio::test]
async fn m9_carry_next_delta_and_snapshot_reset() {
    let dir = tempfile::tempdir().unwrap();
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    let mut objects = Objects::default();
    let legacy = serde_json::to_value(delta_chain(&mut objects, &[2])).unwrap();
    assert!(legacy.get("carried_generations").is_none());
    request(
        dir.path(),
        serde_json::from_value(legacy).unwrap(),
        2,
        resources.clone(),
    )
    .load(&objects)
    .await
    .unwrap();
    let remote = delta_chain(&mut objects, &[4]);
    let mut view = request(dir.path(), with_carries(&remote, &[(2, 3)]), 4, resources)
        .load(&objects)
        .await
        .unwrap();
    assert_eq!(view.generation, Generation(4));
    let index = objects.add(
        "pk-index",
        ObjectKind::PkIndex,
        view.snapshot_bytes(3, CAPS).unwrap(),
    );
    view.snapshot_uploaded(index, remote.deltas[0].clone());
    assert_eq!(view.remote.snapshot_generation, 4);
    assert!(view.remote.deltas.is_empty());
    assert!(
        serde_json::to_value(&view.remote)
            .unwrap()
            .get("carried_generations")
            .is_none()
    );
}

#[tokio::test]
async fn m9_carried_warm_shards_zero_redownload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exact");
    let mut objects = Objects::default();
    let entries: Vec<_> = (0..128)
        .map(|number| ExactMutation {
            key: key(number, 10),
            value: Some(location(1, number)),
        })
        .collect();
    let mut base = BbtreeDirectory::from_entries(
        history(0),
        Generation(1),
        path.clone(),
        ExactResources::new(ExactConfig::default()).unwrap(),
        &entries,
    )
    .unwrap();
    let shard = objects.add(
        "pk-shard-0",
        ObjectKind::PkShard,
        base.shard_payload(0).to_vec(),
    );
    base.bind_shards(vec![shard]).unwrap();
    base.remote.snapshot = Some(objects.add(
        "pk-index",
        ObjectKind::PkIndex,
        base.snapshot_bytes(1, CAPS).unwrap(),
    ));
    base.install_local().unwrap();
    let remote = with_carries(&base.remote, &[(2, 4)]);
    drop(base);
    let view = request(
        &path,
        remote,
        4,
        ExactResources::new(ExactConfig::default()).unwrap(),
    )
    .load(&objects)
    .await
    .unwrap();
    assert_eq!(
        view.scan_prefix(&[], 1 << 20)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        128
    );
    assert_eq!(*objects.reads.lock().unwrap(), vec![ObjectKind::PkIndex]);
}
