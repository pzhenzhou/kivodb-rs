use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;

use super::recover::{Request, Source};
use super::tests::{history, key, location};
use super::{BbtreeDirectory, ExactResources, persist};
use crate::api::EngineError;
use crate::common::config::{ArtifactCaps, ExactConfig};
use crate::index::exact::{ExactDirectory, ExactMutation, Generation};
use crate::object_store;
use crate::storage::analytics::{ObjectKind, ObjectRef};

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
    for width in [16, 257] {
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

async fn upload(
    store: &crate::object_store::S3Store,
    name: &str,
    kind: ObjectKind,
    bytes: Vec<u8>,
) -> Arc<ObjectRef> {
    let key = crate::object_store::ObjectKey::new(format!(
        "rust-analytics-1/checkpoint/recovery-fixture/{name}"
    ))
    .unwrap();
    let identity = store
        .put(
            key,
            crate::object_store::ObjectBytes::new(bytes, 128 << 20).unwrap(),
            crate::object_store::WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    Arc::new(
        ObjectRef::new(
            identity.key.as_str().into(),
            identity.version.0,
            identity.length,
            identity.sha256,
            kind,
        )
        .unwrap(),
    )
}

/// Shared correctness fixture; only the dedicated B10 caller records a measurement.
pub(crate) async fn s3_fixture(
    store: Arc<crate::object_store::S3Store>,
    rows: u64,
    identity: crate::api::LogIdentity,
    generation: u64,
) -> (persist::Remote, u64) {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("exact");
    let resources = ExactResources::new(ExactConfig::default()).unwrap();
    let mut base = BbtreeDirectory::empty(
        identity.clone(),
        Generation(generation),
        path.clone(),
        resources.clone(),
    );
    let mut shard_objects = Vec::new();
    for start in (0..rows).step_by(1_000_000) {
        let directory = path.clone();
        let resources = resources.clone();
        let identity = identity.clone();
        let part = tokio::task::spawn_blocking(move || {
            let entries: Vec<_> = (start..(start + 1_000_000).min(rows))
                .map(|number| ExactMutation {
                    key: key(number, 16),
                    value: Some(location(1, number)),
                })
                .collect();
            BbtreeDirectory::from_entries(
                identity.clone(),
                Generation(generation),
                directory,
                resources,
                &entries,
            )
            .unwrap()
        })
        .await
        .unwrap();
        shard_objects.push(
            upload(
                &store,
                &format!("pk-shard-{start}"),
                ObjectKind::PkShard,
                part.shard_payload(0).to_vec(),
            )
            .await,
        );
        base.files = part.files.clone();
        base.shards.extend(part.shards);
    }
    base.bind_shards(shard_objects).unwrap();
    base.remote.snapshot = Some(
        upload(
            &store,
            "pk-index",
            ObjectKind::PkIndex,
            base.snapshot_bytes(1, CAPS).unwrap(),
        )
        .await,
    );
    let mutations = vec![
        ExactMutation {
            key: key(0, 16),
            value: None,
        },
        ExactMutation {
            key: key(rows - 1, 16),
            value: Some(location(1, rows)),
        },
    ];
    base.remote.deltas.push(
        upload(
            &store,
            "pk-delta-2",
            ObjectKind::PkDelta,
            persist::delta(
                &identity,
                Generation(generation),
                Generation(generation + 1),
                1,
                &mutations,
                CAPS,
            )
            .unwrap(),
        )
        .await,
    );
    let expected_bytes = base.remote.recovery_bytes();
    let remote: persist::Remote =
        serde_json::from_value(serde_json::to_value(&base.remote).unwrap()).unwrap();
    drop(base);
    resources.retire_directory(&path).unwrap();
    assert!(!path.exists());
    (remote, expected_bytes)
}
