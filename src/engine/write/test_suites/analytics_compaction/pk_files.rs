//! Correctness and ownership checks for real flat-file PK projection.
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{exact, fixtures};
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::domain::error::EngineError;
use crate::index::base::{DirectorySnapshot, PkRequest, PkSnapshot};
use crate::index::pk_files::PkFiles;
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    WriteCondition,
};
use crate::resources::Retained;
use crate::storage::analytics::file_write::Registry;
use crate::write::{publication_tests, tests};

fn request(snapshot: Arc<DirectorySnapshot>, keys: Vec<crate::index::EncodedKey>) -> PkRequest {
    PkRequest {
        snapshot,
        keys,
        output_bytes: 1 << 20,
        deadline: Instant::now() + Duration::from_secs(30),
        lease: Retained::new(()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_pk_projection_resolves_files_deletions_stamps_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = false;
    let (service, table, objects, reader) = fixtures::setup(&config).await;
    for values in [vec![1, 2, 3], vec![1, 4]] {
        let put = table.put(tests::batch(values)).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap();
    let entries: Vec<_> = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(Result::unwrap)
        .collect();
    let keys: Vec<_> = entries.iter().map(|entry| entry.key.clone()).collect();
    let source = table.inner.pk_source.lock().unwrap().clone();
    let uncovered = exact::changed_files(snapshot, false, false);
    objects.reads.lock().unwrap().clear();
    let found = source
        .lookup_batch(request(uncovered.clone(), keys.clone()))
        .await
        .unwrap();
    for ((key, found), wanted) in found.iter().zip(&entries) {
        let found = found.as_ref().unwrap();
        assert_eq!(key, &wanted.key);
        assert_eq!(found.stamp, wanted.value.stamp);
        assert_eq!(found.file_key, wanted.value.file);
        assert_eq!(found.ordinal, wanted.value.ordinal);
    }
    let missing = crate::index::KeyCodec::new(table.inner.definition.limits())
        .encode_layout_primary(
            &table.inner.definition,
            &tests::batch(vec![999]).records,
            snapshot.format.layout(),
        )
        .unwrap()
        .remove(0)
        .key;
    let absent = source
        .lookup_batch(request(uncovered.clone(), vec![missing]))
        .await
        .unwrap();
    assert!(absent[0].1.is_none());
    let data: Vec<_> = uncovered
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap()
        .into_iter()
        .map(|state| state.data().data().clone())
        .collect();
    assert!(data.len() >= 2);
    for object in &data {
        assert!(
            objects
                .reads
                .lock()
                .unwrap()
                .iter()
                .any(|key| key.as_str() == object.key())
        );
    }
    // A complete scan of all deleted rows proves absent. Use the file reader
    // directly because a live exact entry referring to a deleted row is corrupt.
    let registry = Arc::new(Registry::default());
    let mut files = PkFiles {
        objects: objects.clone(),
        schema: view.schema().clone(),
        deletions: reader,
        ledger: service.resources.clone(),
        limits: config.analytics_write.clone(),
        work: Arc::new(Semaphore::new(1)),
        registry: registry.clone(),
    };
    // Keep both physical versions live in this controlled capture. The reader
    // must choose the latest full stamp across files, not the first match.
    let old_files = uncovered.files.as_ref().unwrap();
    let mut roots = old_files.roots.clone();
    for root in roots.values_mut() {
        let (table, history, file, rows) = root.domain();
        *root = Arc::new(
            crate::storage::analytics::SelectionRoot::new(
                table.into(),
                history.into(),
                file.into(),
                rows,
                0,
                crate::storage::analytics::SelectionMode::None,
            )
            .unwrap(),
        );
    }
    let mut all_live = (*uncovered).clone();
    all_live.files = Some(Arc::new(crate::storage::analytics::zonemap::Snapshot {
        index: old_files.index.clone(),
        deletions: old_files.deletions.clone(),
        directory: crate::storage::analytics::zonemap::Directory::new(
            old_files
                .directory
                .shards
                .iter()
                .map(|stored| crate::storage::analytics::zonemap::StoredShard {
                    object: stored.object.clone(),
                    shard: stored.shard.clone(),
                })
                .collect(),
        )
        .unwrap(),
        layout: old_files.layout.clone(),
        roots,
        retention: old_files.retention.clone(),
    }));
    let all_live = files
        .lookup_batch(request(Arc::new(all_live), keys.clone()))
        .await
        .unwrap();
    for ((_, found), wanted) in all_live.iter().zip(&entries) {
        assert_eq!(found.as_ref().unwrap().stamp, wanted.value.stamp);
    }
    let deleted = exact::changed_files(snapshot, false, true);
    assert!(
        files
            .lookup_batch(request(deleted, keys.clone()))
            .await
            .unwrap()
            .iter()
            .all(|(_, value)| value.is_none())
    );
    files.limits.file_bytes = data.iter().map(|file| file.length()).min().unwrap() - 1;
    objects.reads.lock().unwrap().clear();
    assert!(matches!(
        files
            .lookup_batch(request(uncovered.clone(), keys.clone()))
            .await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert!(
        objects.reads.lock().unwrap().is_empty(),
        "full encoded length must be admitted before GET"
    );
    files.limits = config.analytics_write.clone();
    let key = ObjectKey::new(data.last().unwrap().key()).unwrap();
    let original = objects.objects.lock().unwrap().remove(&key).unwrap();
    assert!(
        files
            .lookup_batch(request(uncovered.clone(), keys.clone()))
            .await
            .is_err(),
        "partial read cannot prove absent"
    );
    let mut broken = original.clone();
    broken.bytes = ObjectBytes::new(vec![0; original.bytes.len()], usize::MAX).unwrap();
    objects.objects.lock().unwrap().insert(key.clone(), broken);
    assert!(matches!(
        files
            .lookup_batch(request(uncovered.clone(), keys.clone()))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    let mut short = original.clone();
    short.bytes = ObjectBytes::new(vec![0], usize::MAX).unwrap();
    objects.objects.lock().unwrap().insert(key.clone(), short);
    assert!(matches!(
        files
            .lookup_batch(request(uncovered.clone(), keys.clone()))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    objects.objects.lock().unwrap().insert(key, original);
    let mut expired = request(uncovered, keys);
    expired.deadline = Instant::now();
    assert!(matches!(
        files.lookup_batch(expired).await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    registry.close().await.unwrap();
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}

struct Held {
    objects: Arc<publication_tests::Memory>,
    entered: Arc<Semaphore>,
    resume: Arc<Semaphore>,
}
impl MetadataObjects for Held {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.entered.add_permits(1);
        self.resume.acquire().await.unwrap().forget();
        self.objects.read(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.objects.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.objects.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_pk_observer_retains_full_input_charge_and_close_drains() {
    let dir = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&dir);
    let (service, table, objects, reader) = fixtures::setup(&config).await;
    let put = table.put(tests::batch(vec![1, 2])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = exact::changed_files(view.directories().unwrap(), false, false);
    let keys = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| entry.unwrap().key)
        .collect();
    let expected_bytes = snapshot.files.as_ref().unwrap().files().unwrap()[0]
        .data()
        .data()
        .length();
    let entered = Arc::new(Semaphore::new(0));
    let resume = Arc::new(Semaphore::new(0));
    let registry = Arc::new(Registry::default());
    let source = Arc::new(PkFiles {
        objects: Arc::new(Held {
            objects,
            entered: entered.clone(),
            resume: resume.clone(),
        }),
        schema: view.schema().clone(),
        deletions: reader,
        ledger: service.resources.clone(),
        limits: config.analytics_write.clone(),
        work: Arc::new(Semaphore::new(1)),
        registry: registry.clone(),
    });
    let lease = Arc::new(());
    let weak = Arc::downgrade(&lease);
    let mut input = request(snapshot, keys);
    input.lease = Retained::from_arc(lease);
    let observer = tokio::spawn(async move { source.lookup_batch(input).await });
    entered.acquire().await.unwrap().forget();
    assert_eq!(service.resources.used("PK encoded input"), expected_bytes);
    observer.abort();
    assert!(matches!(observer.await, Err(error) if error.is_cancelled()));
    assert!(weak.upgrade().is_some());
    assert!(!registry.releasable());
    resume.add_permits(1);
    registry.close().await.unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(service.resources.used("PK encoded input"), 0);
    assert_eq!(service.resources.used("PK decoded workspace"), 0);
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_real_pk_projection() {
    let dir = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{}", std::env::var("KIVODB_E2E_S3_ADDR").unwrap());
    let (_, table, objects) = fixtures::s3_setup(&endpoint, &dir).await;
    let put = table.put(tests::batch(vec![1, 2, 3])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let entries: Vec<_> = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(Result::unwrap)
        .collect();
    let source = table.inner.pk_source.lock().unwrap().clone();
    let keys = entries.iter().map(|entry| entry.key.clone()).collect();
    let results = source
        .lookup_batch(request(exact::changed_files(&snapshot, false, false), keys))
        .await
        .unwrap();
    for ((_, found), wanted) in results.iter().zip(entries) {
        let found = found.as_ref().unwrap();
        assert_eq!(found.stamp, wanted.value.stamp);
        assert_eq!(found.file_key, wanted.value.file);
        assert_eq!(found.ordinal, wanted.value.ordinal);
    }
    table.close().await.unwrap();
    objects.close().await;
}
