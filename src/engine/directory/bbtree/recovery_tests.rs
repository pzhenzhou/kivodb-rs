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
