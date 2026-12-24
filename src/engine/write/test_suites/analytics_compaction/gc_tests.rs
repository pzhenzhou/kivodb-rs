//! Real compaction publication, exact DELETE resolution, and GC recovery.
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::{FilesFixture, Reader, batch, fixture_files, proxy, s3_setup_configured};
use crate::api::{CheckpointPhase, IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::Readers;
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::gc::snapshot::recovery::Recovery;
use crate::gc::{GraphRequest, GraphSource, owner};
use crate::object_store::{ObjectError, ObjectIdentity, ReadTarget};
use crate::resources::Retained;
use crate::storage::analytics::file_write::FileWriter;

pub(in crate::write) struct CachedGraph;
impl GraphSource for CachedGraph {
    fn children(&self, _: GraphRequest) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
        Box::pin(async { panic!("collector must use its persisted graph") })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_compaction_gc_unknown_restart_and_reader_release() {
    let proxy = proxy::Proxy::start(std::env::var("KIVODB_E2E_S3_ADDR").unwrap());
    let directory = tempfile::tempdir().unwrap();
    let (config, table, store) = s3_setup_configured(&proxy.endpoint, &directory, |config| {
        config.gc.enabled = true;
        config.compaction.enabled = true;
        config.gc.interval = Duration::from_secs(3600);
        config.write.maintenance_bytes += config.gc.scan_bytes * 2 + config.compaction.memory_bytes;
    })
    .await;
    for values in [vec![1, 2, 3], vec![2, 3]] {
        let result = table.put(batch(values)).await.unwrap();
        table.await_indexed(result.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let reader = Arc::new(Reader {
        objects: store.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    let files = fixture_files(&reader, snapshot.clone()).await;
    let retired_data = files[0].data().data().clone();
    let old_shard = snapshot.files.as_ref().unwrap().directory.shards[0]
        .object
        .clone();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    // Hold resolution too: a lost response alone can be resolved by an
    // immediate CURRENT read inside the same publication attempt.
    proxy.arm_table(proxy::Fault::HideCommittedPut);
    let publication = table.publish_checkpoint().unwrap().wait().await;
    let publication_id = match publication {
        Err(EngineError::PublicationUnknown { publication_id, .. }) => publication_id,
        result => panic!("compaction publication must remain Unknown: {result:?}"),
    };
    proxy.arm_table(proxy::Fault::None);
    table
        .resume_publication(&publication_id)
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.discard_local_checkpoint().await.unwrap();
    // Coverage confirmation is a separate publication. Finish that owner before
    // the GC fixture replaces compaction dependencies below.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let covered = !table
                .read_view()
                .unwrap()
                .directories()
                .unwrap()
                .files
                .as_ref()
                .unwrap()
                .has_uncovered_files()
                .unwrap();
            if covered && table.checkpoint_sample().phase == CheckpointPhase::Idle {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(table.read_view().unwrap().directories().unwrap().generation > snapshot.generation);
    let writer = FileWriter::new(
        store.clone(),
        table.inner.service.resources.clone(),
        config.analytics_write.clone(),
        directory.path().join("gc"),
        TableHistory {
            table_id: "gc-compaction".into(),
            history_id: "metadata".into(),
        },
    )
    .unwrap();
    let mut recovery = Recovery::initialize(
        store.clone(),
        writer.clone(),
        "gc-compaction".into(),
        AnalyticsFormatLimits::correctness_profile(),
        config.gc.persistence.clone(),
        Retained::new(()),
    )
    .unwrap();
    let current = recovery
        .finish(Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    recovery.join().await.unwrap();
    drop(recovery);
    let gc = owner::start(
        current,
        writer.clone(),
        store.clone(),
        table.inner.service.resources.clone(),
        table.inner.service.protection.clone(),
        table.inner.service.gc_client.clone(),
        config.gc.clone(),
    )
    .await
    .unwrap();
    table
        .collect_garbage(store.clone(), Arc::new(CachedGraph))
        .await
        .unwrap();
    let identity = ObjectIdentity {
        key: crate::object_store::ObjectKey::new(retired_data.key()).unwrap(),
        version: crate::object_store::ObjectVersion(retired_data.version().into()),
        length: retired_data.length(),
        sha256: *retired_data.digest(),
    };
    assert!(
        store
            .read(
                ReadTarget::Pinned(identity.clone()),
                identity.length as usize
            )
            .await
            .is_ok()
    );
    let shard_object = reader.object(&old_shard).await.unwrap();
    let old_metadata = snapshot.files.as_ref().unwrap();
    let decoded = crate::storage::analytics::zonemap::Shard::decode(
        bytes::Bytes::copy_from_slice(shard_object.bytes.as_slice()),
        &old_shard,
        &old_metadata.layout,
        snapshot.format.limits().zonemap,
        4096,
    )
    .unwrap();
    assert_eq!(
        decoded.batch(),
        old_metadata.directory.shards[0].shard.batch()
    );
    gc.close().await.unwrap();
    drop(gc);
    // Compaction input fixtures retain their snapshot too. Rebind the fixture
    // to the current head before releasing the last old ReadView.
    let current = table.read_view().unwrap().directories().unwrap().clone();
    let current_files = fixture_files(&reader, current.clone()).await;
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: current,
                files: current_files,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    drop((snapshot, old));
    let mut recovery = Recovery::new(
        store.clone(),
        writer.clone(),
        "gc-compaction".into(),
        config.gc.persistence.clone(),
        Retained::new(()),
    )
    .unwrap();
    let current = recovery
        .finish(Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    recovery.join().await.unwrap();
    drop(recovery);
    proxy.arm_object(identity.key.as_str(), proxy::Fault::LoseNextDelete);
    let gc = owner::start(
        current,
        writer.clone(),
        store.clone(),
        table.inner.service.resources.clone(),
        table.inner.service.protection.clone(),
        table.inner.service.gc_client.clone(),
        config.gc.clone(),
    )
    .await
    .unwrap();
    let mut unknown = false;
    for _ in 0..8 {
        match table
            .collect_garbage(store.clone(), Arc::new(CachedGraph))
            .await
        {
            Err(EngineError::GcRetirementUnknown { .. }) => {
                unknown = true;
                break;
            }
            Ok(_) => {}
            Err(error) => panic!("GC failed: {error}"),
        }
    }
    assert!(unknown, "real DELETE reply loss must remain Unknown");
    gc.close().await.unwrap();
    drop(gc);
    let mut recovery = Recovery::new(
        store.clone(),
        writer.clone(),
        "gc-compaction".into(),
        config.gc.persistence.clone(),
        Retained::new(()),
    )
    .unwrap();
    let current = recovery
        .finish(Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    recovery.join().await.unwrap();
    drop(recovery);
    let gc = owner::start(
        current,
        writer.clone(),
        store.clone(),
        table.inner.service.resources.clone(),
        table.inner.service.protection.clone(),
        table.inner.service.gc_client.clone(),
        config.gc.clone(),
    )
    .await
    .unwrap();
    for _ in 0..4 {
        table
            .collect_garbage(store.clone(), Arc::new(CachedGraph))
            .await
            .unwrap();
    }
    assert!(matches!(
        store.read(ReadTarget::Latest(identity.key), 1024).await,
        Err(ObjectError::NotFound)
    ));
    gc.close().await.unwrap();
    drop(gc);
    writer.close().await.unwrap();
    table.close().await.unwrap();
    store.close().await;
}
