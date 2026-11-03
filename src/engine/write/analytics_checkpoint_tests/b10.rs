//! A single full startup measurement on a synthetic 10M-entry exact directory.
use std::env;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::fixtures::{RecoveryFixture, s3_setup_configured};
use super::{Reader, batch};
use crate::api::{QueryableTracker, ServiceLifecycle, Writer};
use crate::catalog::persistence::Limits;
use crate::directory::bbtree::{local, recovery_tests};
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    S3Store, WriteCondition,
};
use crate::storage::analytics::{ObjectKind, ObjectRef};
use crate::write::WriteTable;
use crate::{authority, lifecycle};

struct Counted {
    store: Arc<S3Store>,
    pk_bytes: AtomicU64,
    shard_gets: AtomicU64,
}
impl MetadataObjects for Counted {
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

    async fn close(&self) {}
}

pub(super) async fn run(rows: u64) {
    let temporary = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{}", env::var("KIVODB_E2E_S3_ADDR").unwrap());
    let (config, table, store) = s3_setup_configured(&endpoint, &temporary, |config| {
        config.objects.timeout = Duration::from_secs(60);
        config.catalog.io_timeout = Duration::from_secs(60);
        config.catalog.operation_timeout = Duration::from_secs(60);
    })
    .await;
    let put = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_queryable(put.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let view = table.read_view().unwrap();
    let mut snapshot = (**view.directories().unwrap()).clone();
    snapshot.exact = None;
    drop(view);
    assert!(table.close().await.unwrap().failures.is_empty());
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let mut head = authority::restore(store.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let (pk, expected_bytes) = recovery_tests::s3_fixture(
        store.clone(),
        rows,
        table.identity().clone(),
        head.current.generation,
    )
    .await;
    let original = store
        .read(
            ReadTarget::Pinned(head.current.manifest.clone()),
            config.checkpoint.max_manifest_bytes,
        )
        .await
        .unwrap();
    let mut manifest: serde_json::Value =
        serde_json::from_slice(original.bytes.as_slice()).unwrap();
    let publication = uuid::Uuid::new_v4().simple().to_string();
    head.current.generation += 1;
    head.current.publication = publication.clone();
    manifest["generation"] = head.current.generation.into();
    manifest["publication"] = publication.clone().into();
    manifest["parent"] = serde_json::to_value(&head.current.manifest).unwrap();
    manifest["pk"] = serde_json::to_value(pk).unwrap();
    head.current.manifest = store
        .put(
            ObjectKey::new(format!(
                "rust-analytics-1/checkpoint/{publication}/manifest.json"
            ))
            .unwrap(),
            ObjectBytes::new(
                serde_json::to_vec(&manifest).unwrap(),
                config.checkpoint.max_manifest_bytes,
            )
            .unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    store
        .put(
            authority::current_key(table.identity()).unwrap(),
            ObjectBytes::new(serde_json::to_vec(&head.current).unwrap(), 1 << 20).unwrap(),
            WriteCondition::IfVersion(head.version.clone()),
        )
        .await
        .unwrap();
    let head = authority::restore(store.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    snapshot.generation = head.current.generation;
    snapshot.manifest = Some(Arc::new(
        ObjectRef::new(
            head.current.manifest.key.as_str().into(),
            head.current.manifest.version.0.clone(),
            head.current.manifest.length,
            head.current.manifest.sha256,
            ObjectKind::Manifest,
        )
        .unwrap(),
    ));
    let local_path = local::directory(
        std::path::Path::new(&config.checkpoint.directory),
        table.identity(),
    );
    table
        .inner
        .service
        .retire_exact(table.identity())
        .await
        .unwrap();
    assert!(!local_path.exists());
    let counted = Arc::new(Counted {
        store: store.clone(),
        pk_bytes: 0.into(),
        shard_gets: 0.into(),
    });
    let reader = Arc::new(Reader {
        objects: counted.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    let source = RecoveryFixture {
        reader,
        snapshot: Arc::new(snapshot),
    };
    let started = Instant::now();
    // Preparation closes admission. The measured interval ends only after the
    // production recovery installs Q and activation allows writes.
    let recovered =
        WriteTable::prepared(table.inner.definition.clone(), table.inner.service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(counted.clone(), lifecycle::remote_bounds(&limits), head);
    assert!(recovered.put(batch(vec![4])).await.is_err());
    recovered
        .recover_analytics(&source, counted.as_ref())
        .await
        .unwrap();
    recovered.activate().unwrap();
    recovered.available().unwrap();
    let elapsed = started.elapsed();
    let bytes = counted.pk_bytes.load(Ordering::Relaxed);
    if rows == 10_000_000 {
        eprintln!(
            "B10 rows={rows} backend=SeaweedFS endpoint={endpoint} download_bytes={bytes} elapsed_ms={} samples=1 full_recovery=true",
            elapsed.as_millis()
        );
    }
    assert_eq!(bytes, expected_bytes);
    assert_eq!(
        counted.shard_gets.load(Ordering::Relaxed),
        rows.div_ceil(1_000_000)
    );
    assert_eq!(
        recovered.progress().unwrap().queryable().revision,
        put.original.revision
    );
    assert!(bytes <= 1 << 30);
    assert!(elapsed <= Duration::from_secs(60));
    assert!(recovered.close().await.unwrap().failures.is_empty());
    recovered
        .inner
        .service
        .retire_exact(table.identity())
        .await
        .unwrap();
    store.close().await;
}
