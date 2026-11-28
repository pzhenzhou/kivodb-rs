//! Cold PK recovery from a checkpoint with matching business rows and PK entries.
use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::{availability, batch, s3_store};
use crate::api::{QueryableTracker, Writer};
use crate::database::Database;
use crate::directory::bbtree::{BbtreeDirectory, local};
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    S3Store, VerifiedBytes, WriteCondition,
};
use crate::storage::analytics::file_write::DataObjects;
use crate::write::publication_tests::configured;

struct Counted {
    store: Arc<S3Store>,
    pk_bytes: Arc<AtomicU64>,
    shard_gets: Arc<AtomicU64>,
}
impl MetadataObjects for Counted {
    fn sibling(self: &Arc<Self>) -> Result<Arc<Self>, ObjectError> {
        Ok(Arc::new(Self {
            store: self.store.sibling()?,
            pk_bytes: self.pk_bytes.clone(),
            shard_gets: self.shard_gets.clone(),
        }))
    }

    fn supports_pinned_range(&self) -> bool {
        self.store.supports_pinned_range()
    }

    async fn read_range(
        &self,
        object: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<bytes::Bytes, ObjectError> {
        self.store.read_range(object, start, end, limit).await
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let value = self.store.read(target, limit).await?;
        if value.identity.key.as_str().contains("/pk-") {
            self.pk_bytes
                .fetch_add(value.bytes.len() as u64, Ordering::Relaxed);
            if value.identity.key.as_str().contains("/pk-shard-") {
                self.shard_gets.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(value)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.store.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.store.close().await;
    }
}

impl DataObjects for Counted {
    fn version_bytes(&self) -> usize {
        self.store.version_bytes()
    }

    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.store.put_data(key, bytes).await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        self.store.verify_data(key, length, sha256).await
    }
}

pub(super) async fn run(rows: u64) {
    let temporary = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{}", env::var("KIVODB_E2E_S3_ADDR").unwrap());
    let mut config = configured(&temporary);
    config.s3.bucket = "kivodb-rs-tests".into();
    config.s3.endpoint = endpoint.clone();
    config.s3.prefix = format!("pk-volume-loss/{}/", uuid::Uuid::new_v4());
    config.s3.force_path_style = true;
    config.s3.region = "us-east-1".into();
    config.objects.timeout = Duration::from_secs(60);
    config.catalog.io_timeout = Duration::from_secs(60);
    config.catalog.operation_timeout = Duration::from_secs(60);
    let db = Database::initialize(s3_store(&config), config.clone(), "volume-loss".into())
        .await
        .unwrap();
    let table = availability::create(&db, "events").await;
    // Build a real file directory and matching exact entries. Each checkpoint
    // bounds preparation memory, including for the separate 10M-row profile.
    for start in (0..rows).step_by(512) {
        let put = table
            .put(batch(
                (start..rows.min(start + 512)).map(|n| n as i64).collect(),
            ))
            .await
            .unwrap();
        table.await_queryable(put.revision()).await.unwrap();
        if (start + 512) % 8192 == 0 || start + 512 >= rows {
            table.request_checkpoint().unwrap().wait().await.unwrap();
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
        }
    }
    let generation = table.read_view().unwrap().directories().unwrap().generation;
    table.request_exact_rewrite(table.identity()).unwrap();
    super::fixtures::wait_s3(|| {
        table.read_view().unwrap().directories().unwrap().generation > generation
    })
    .await;
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap();
    let exact = snapshot.exact.as_deref().unwrap() as &dyn std::any::Any;
    let remote = exact
        .downcast_ref::<BbtreeDirectory>()
        .unwrap()
        .remote_for_test();
    let expected_bytes = remote.recovery_bytes();
    let expected_shards = remote.shards.len() as u64;
    assert!(expected_shards > 0);
    let checkpoint = snapshot.checkpoint;
    let id = table.identity().clone();
    drop(view);
    db.close().await.unwrap();
    drop((table, db));
    let local_path = local::directory(std::path::Path::new(&config.checkpoint.directory), &id);
    std::fs::remove_dir_all(&local_path).unwrap();
    let counted = Arc::new(Counted {
        store: s3_store(&config),
        pk_bytes: Arc::default(),
        shard_gets: Arc::default(),
    });
    let started = Instant::now();
    let db = Database::open(counted.clone(), config, "volume-loss".into())
        .await
        .unwrap();
    let recovered = db.writer(&id).unwrap();
    let elapsed = started.elapsed();
    let bytes = counted.pk_bytes.load(Ordering::Relaxed);
    if rows == 10_000_000 {
        eprintln!(
            "B10 rows={rows} backend=SeaweedFS endpoint={endpoint} download_bytes={bytes} elapsed_ms={} samples=1 full_recovery=true",
            elapsed.as_millis()
        );
    }
    assert_eq!(bytes, expected_bytes);
    assert_eq!(counted.shard_gets.load(Ordering::Relaxed), expected_shards);
    assert_eq!(
        recovered.progress().unwrap().queryable().revision,
        checkpoint
    );
    assert!(bytes <= 1 << 30);
    assert!(elapsed <= Duration::from_secs(60));
    let put = recovered.put(batch(vec![4])).await.unwrap();
    assert_eq!(put.original.revision, checkpoint + 1);
    db.close().await.unwrap();
}
