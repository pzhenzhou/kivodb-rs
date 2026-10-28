use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::catalog::MetadataObjects;
use crate::object_store::{
    Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion, ReadTarget,
    WriteCondition,
};

#[derive(Default)]
struct Store {
    objects: Mutex<HashMap<ObjectKey, Object>>,
    reads: Mutex<Vec<(String, u64)>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}
impl Store {
    fn save(&self, name: &str, bytes: Vec<u8>) -> Arc<ObjectRef> {
        let key = ObjectKey::new(format!("rust-analytics-1/checkpoint/cold/{name}")).unwrap();
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion("v1".into()),
            length: bytes.len() as u64,
            sha256: object_store::digest(&bytes),
        };
        let reference = Arc::new(
            ObjectRef::new(
                key.as_str().into(),
                "v1".into(),
                identity.length,
                identity.sha256,
                ObjectKind::FileMetadata,
            )
            .unwrap(),
        );
        self.objects.lock().unwrap().insert(
            key,
            Object {
                identity,
                bytes: ObjectBytes::new(bytes, usize::MAX).unwrap(),
            },
        );
        reference
    }
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        assert!(object.bytes.len() <= limit);
        let ReadTarget::Pinned(expected) = target else {
            panic!("cold load must pin identity")
        };
        assert_eq!(expected, object.identity);
        let mut reads = self.reads.lock().unwrap();
        if expected.key.as_str().contains("zonemap-shard") {
            assert!(
                reads.iter().any(|(key, _)| key.ends_with("zonemap-index")),
                "shards depend on the completed index read"
            );
        }
        reads.push((expected.key.as_str().into(), expected.length));
        Ok(object)
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("read fixture".into()))
    }

    async fn close(&self) {}
}

#[tokio::test]
async fn cold_file_metadata_has_two_dependencies_and_bounded_waves() {
    for count in [100, 10000] {
        let store = Store::default();
        let layout = layout();
        let entries = (0..count)
            .map(|id| entry(id, id * 10, id * 10 + 5))
            .collect::<Vec<_>>();
        let mut shards = Vec::new();
        // Small configured shards force several scheduling waves at 10K.
        for (number, entries) in entries.chunks(1024).enumerate() {
            let shard = Shard::build(&layout, entries).unwrap();
            let object = store.save(
                &format!("zonemap-shard-{number}"),
                shard.encode(caps()).unwrap(),
            );
            shards.push(StoredShard {
                object,
                shard: Arc::new(shard),
            });
        }
        let directory = Directory::new(shards).unwrap();
        let mut roots = (0..count)
            .map(|id| {
                Arc::new(
                    SelectionRoot::new(
                        "t".into(),
                        "h".into(),
                        id.to_string(),
                        10,
                        0,
                        SelectionMode::None,
                    )
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        roots.sort_by(|a, b| a.domain().2.cmp(b.domain().2));
        let index = store.save("zonemap-index", directory.index(&layout, caps()).unwrap());
        let deletions = store.save(
            "deletions",
            super::super::deletions(&layout, &roots, caps()).unwrap(),
        );
        let expected = directory
            .shards
            .iter()
            .map(|shard| shard.object.length())
            .sum::<u64>()
            + index.length()
            + deletions.length();
        let shard_count = directory.shards.len();
        // Drop all decoded source arrays before the cold load.
        drop((directory, entries, roots));
        let (loaded, metrics) = load(
            &store,
            LoadRequest {
                index,
                deletions,
                layout,
                caps: caps(),
                budget: 256 << 20,
                retention: Arc::new(()),
            },
        )
        .await
        .unwrap();
        assert_eq!(loaded.directory.len(), count as usize);
        assert_eq!(metrics.dependency_layers, 2);
        assert_eq!(metrics.gets, 2 + shard_count);
        assert_eq!(metrics.bytes, expected);
        assert_eq!(metrics.waves, 1 + shard_count.div_ceil(4));
        let reads = store.reads.lock().unwrap();
        assert_eq!(reads.len(), metrics.gets);
        assert_eq!(reads.iter().map(|(_, n)| n).sum::<u64>(), metrics.bytes);
        assert!(store.peak.load(Ordering::SeqCst) <= 4);
        eprintln!(
            "S3 cold files={count} dependency_layers={} GET={} bytes={} waves={} peak={}",
            metrics.dependency_layers,
            metrics.gets,
            metrics.bytes,
            metrics.waves,
            store.peak.load(Ordering::SeqCst)
        );
    }
}
