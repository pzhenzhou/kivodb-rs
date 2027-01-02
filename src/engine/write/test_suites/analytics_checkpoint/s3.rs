use std::env;

use tokio::time::Instant;

use super::*;
use crate::api::{IndexTracker, OperationState, OperationTracker, ServiceLifecycle, Writer};
use crate::authority;
use crate::domain::error::{EngineError, RemotePhase, RetryClass};
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectError, ReadTarget};
use crate::resources::Retained;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_pre_cas_windows_recover_automatically() {
    for manifest in [false, true] {
        for status in [Some(503), Some(429), None] {
            let proxy = proxy::Proxy::start(
                env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into()),
            );
            let dir = tempfile::tempdir().unwrap();
            let (c, table, s3) = s3_setup(&proxy.endpoint, &dir).await;
            let put = table.put(batch(vec![1, 2, 1])).await.unwrap();
            table.await_indexed(put.commit_point()).await.unwrap();
            let old = table.read_view().unwrap();
            table.request_checkpoint().unwrap().wait().await.unwrap();
            let prefix = format!("/{}/{}rust-analytics-1/", c.s3.bucket, c.s3.prefix);
            if manifest {
                proxy.window_suffix(
                    prefix,
                    "/manifest.json",
                    &["PUT", "GET", "HEAD"],
                    status,
                    Duration::from_secs(15),
                );
            } else {
                proxy.window(
                    prefix,
                    false,
                    &["PUT", "GET", "HEAD"],
                    status,
                    Duration::from_secs(15),
                );
            }
            table.request_maintenance().unwrap();
            wait_s3(|| {
                table
                    .maintenance_sample()
                    .checkpoint_retry
                    .failure
                    .is_some()
            })
            .await;
            let failed = table.maintenance_sample().checkpoint_retry.failure.unwrap();
            assert!(
                matches!(failed,EngineError::RemotePublication{phase,cas_may_have_started:false,source:ObjectError::OutcomeUnknown(_),..} if phase==if manifest{RemotePhase::RemoteManifest}else{RemotePhase::Artifact}),
                "{failed:?}"
            );
            assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
            let sample = table.checkpoint_sample();
            let orphan = table.maintenance_sample().last_orphan.unwrap();
            assert!(
                orphan.outcome_unknown && orphan.possible_bytes > 0 && orphan.attempted_objects > 0
            );
            eprintln!(
                "S6 pre-CAS manifest={manifest} status={status:?} builds={} workspace={} build_us={} local_read={} upload_bytes={} cleaned={}",
                sample.builds,
                sample.utilization.workspace_bytes,
                sample.utilization.build_time.as_micros(),
                sample.local_read_bytes,
                sample.upload_attempt_bytes,
                sample.cleaned_bytes
            );
            proxy.release();
            wait_s3(|| table.watermarks().unwrap().checkpointed().csn == put.original.csn).await;
            if manifest && status.is_none() {
                let view = table.read_view().unwrap();
                let source = view.directories().unwrap().files.as_ref().unwrap();
                let mut reader = Reader {
                    objects: s3.clone(),
                    definition: table.inner.definition.clone(),
                    format: view.history_format().unwrap().clone(),
                    fail: std::sync::atomic::AtomicBool::new(false),
                    reads: std::sync::Mutex::new(Vec::new()),
                    pk_reads: std::sync::atomic::AtomicUsize::new(0),
                };
                let loaded = reader
                    .file_metadata(source, c.write.index_handoff_pool_bytes, Retained::new(()))
                    .await
                    .unwrap();
                assert_eq!(loaded.files().unwrap(), source.files().unwrap());
                use crate::storage::analytics::ObjectKind;
                // This one-leaf fixture has one authenticated file directory
                // pack, two markers and one metadata read per shard.
                let reads = reader.reads.get_mut().unwrap();
                let (pack, metadata) = reads.split_first().unwrap();
                assert_eq!(*pack, ObjectKind::DirectoryPack);
                assert_eq!(metadata.len(), 2 + source.directory.shards.len());
                assert!(
                    metadata
                        .iter()
                        .all(|kind| *kind == ObjectKind::FileMetadata)
                );
            }
            assert_eq!(old.checkpoint_csn(), 0);
            assert_eq!(old.indexed_csn(), put.original.csn);
            let report = table.close().await.unwrap();
            assert!(report.failures.is_empty(), "{report:?}");
            s3.close().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_current_fence_races_recover_automatically() {
    use proxy::Fault;
    for scenario in [
        "original_first",
        "original_wins_fence_race",
        "fence_first",
        "fence_response_lost",
        "divergent",
    ] {
        let proxy = proxy::Proxy::start(
            env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into()),
        );
        let dir = tempfile::tempdir().unwrap();
        let (c, table, s3) = s3_setup(&proxy.endpoint, &dir).await;
        let put = table.put(batch(vec![1, 2, 1])).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        let old = table.read_view().unwrap();
        let local = table.request_checkpoint().unwrap().wait().await.unwrap();
        let original = local.publication.unwrap();
        let current_key = authority::current_key(table.identity()).unwrap();
        let path = format!("/{}/{}{}", c.s3.bucket, c.s3.prefix, current_key.as_str());
        proxy.arm_table(Fault::HoldBeforePut);
        let waiter = table.publish_checkpoint().unwrap();
        proxy.reached().await;
        if scenario == "original_first" || scenario == "divergent" {
            proxy.window(path, true, &["GET"], Some(503), Duration::from_secs(15));
        } else if scenario == "fence_response_lost" {
            proxy.arm_table(Fault::LoseNextPut);
        }
        assert!(
            matches!(waiter.wait().await,Err(EngineError::PublicationUnknown{publication_id,..}) if publication_id==original)
        );
        assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
        assert!(matches!(
            table.try_submit_put(batch(vec![3])),
            Err(EngineError::PublicationUnknown { .. })
        ));
        assert!(
            matches!(table.resolve_operation(put.operation.clone()).await.unwrap().state,OperationState::Committed(r) if r.result==put)
        );
        if scenario == "original_wins_fence_race" {
            proxy.arm_table(Fault::HoldBeforePut);
            proxy.reached().await;
            proxy.release_hold();
            wait_s3(|| proxy.writes() >= 1).await;
            proxy.release_hold();
        }
        if scenario == "divergent" {
            let mut direct = c.clone();
            direct.s3.endpoint = format!("http://{}", env::var("KIVODB_E2E_S3_ADDR").unwrap());
            let direct = s3_store(&direct);
            let parent = direct
                .read(ReadTarget::Latest(current_key.clone()), 65536)
                .await
                .unwrap();
            let mut foreign: serde_json::Value =
                serde_json::from_slice(parent.bytes.as_slice()).unwrap();
            foreign["publication"] = "foreign-writer".into();
            direct
                .put(
                    current_key.clone(),
                    ObjectBytes::new(serde_json::to_vec(&foreign).unwrap(), 65536).unwrap(),
                    WriteCondition::IfVersion(parent.identity.version),
                )
                .await
                .unwrap();
            proxy.end_window();
            wait_s3(|| {
                table.maintenance_sample().checkpoint_retry.class == Some(RetryClass::Terminal)
            })
            .await;
            assert_eq!(proxy.writes(), 0);
            assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
            proxy.release_hold();
            wait_s3(|| proxy.writes() == 1).await;
            assert!(
                table
                    .close()
                    .await
                    .unwrap()
                    .failures
                    .iter()
                    .any(|e| matches!(e, EngineError::Corruption { .. }))
            );
            direct.close().await;
            s3.close().await;
            continue;
        }
        if scenario == "original_first" {
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
            proxy.release_hold();
            wait_s3(|| proxy.writes() >= 1).await;
            proxy.end_window();
        } else if scenario == "fence_response_lost" {
            proxy.reached().await;
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
        }
        wait_s3(|| table.watermarks().unwrap().checkpointed().csn == put.original.csn).await;
        let before = s3
            .read(ReadTarget::Latest(current_key.clone()), 65536)
            .await
            .unwrap();
        let current: serde_json::Value = serde_json::from_slice(before.bytes.as_slice()).unwrap();
        assert_eq!(
            current["publication"] == original,
            scenario.starts_with("original")
        );
        if !scenario.starts_with("original") {
            let count = proxy.writes();
            proxy.release_hold();
            wait_s3(|| proxy.writes() > count).await;
            let after = s3
                .read(ReadTarget::Latest(current_key), 65536)
                .await
                .unwrap();
            assert_eq!(before.identity, after.identity);
        }
        assert_eq!(old.indexed_csn(), put.original.csn);
        assert_eq!(old.checkpoint_csn(), 0);
        table.put(batch(vec![3])).await.unwrap();
        let report = table.close().await.unwrap();
        assert!(report.failures.is_empty(), "{report:?}");
        s3.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the isolated S3 fixture"]
async fn analytics_checkpoint_s3_gc_list_and_immutable_delete() {
    let address = env::var("KIVODB_E2E_S3_ADDR").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{address}");
    let (_c, table, store) = s3_setup(&endpoint, &dir).await;
    let prefix = ObjectKey::new("rust-analytics-1/checkpoint/gc-fixture").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut identities = Vec::new();
    for name in ["a", "b", "c"] {
        identities.push(
            store
                .put(
                    ObjectKey::new(format!("{}/{name}", prefix.as_str())).unwrap(),
                    ObjectBytes::new(vec![1, 2, 3], 3).unwrap(),
                    WriteCondition::IfAbsent,
                )
                .await
                .unwrap(),
        );
    }
    let mut after = None;
    let mut listed = Vec::new();
    loop {
        let page = MaintenanceObjects::list(store.as_ref(), prefix.clone(), after, 1)
            .await
            .unwrap();
        listed.extend(page.objects);
        match page.after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].key, identities[0].key);
    let changed = store
        .put(
            identities[0].key.clone(),
            ObjectBytes::new(vec![9], 1).unwrap(),
            WriteCondition::IfVersion(identities[0].version.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(
        MaintenanceObjects::delete(store.clone(), listed[0].clone(), deadline).await,
        Err(ObjectError::Conflict(_))
    ));
    for object in listed.into_iter().skip(1) {
        MaintenanceObjects::delete(store.clone(), object, deadline)
            .await
            .unwrap();
    }
    MaintenanceObjects::delete(
        store.clone(),
        ListedObject {
            key: changed.key,
            version: changed.version,
            length: changed.length,
        },
        deadline,
    )
    .await
    .unwrap();
    assert!(
        MaintenanceObjects::list(store.as_ref(), prefix, None, 10)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    table.close().await.unwrap();
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_pk_artifacts_and_reused_shards() {
    use std::any::Any;
    use std::io::Cursor;

    use arrow_ipc::reader::FileReader;

    use crate::directory::bbtree::BbtreeDirectory;
    use crate::format::references;

    let directory = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{}", env::var("KIVODB_E2E_S3_ADDR").unwrap());
    let (_, table, store) = s3_setup(&endpoint, &directory).await;
    let put = table.put(batch(vec![1, 2, 1])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let generation = table.read_view().unwrap().directories().unwrap().generation;
    table.request_exact_rewrite(table.identity()).unwrap();
    wait_s3(|| table.read_view().unwrap().directories().unwrap().generation > generation).await;
    let view = table.read_view().unwrap();
    let exact = (view.directories().unwrap().exact.as_ref().unwrap().as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .unwrap();
    assert_eq!(exact.remote_for_test().shards.len(), 1);
    let shard = exact.remote_for_test().shards[0].object.clone();
    let downloaded = store
        .read(
            ReadTarget::Pinned(references::identity(&shard).unwrap()),
            shard.length() as usize,
        )
        .await
        .unwrap();
    assert_eq!(downloaded.bytes.as_slice(), exact.shard_payload(0));
    for reference in exact
        .remote_for_test()
        .snapshot
        .iter()
        .chain(&exact.remote_for_test().deltas)
        .chain(&exact.remote_for_test().covered_delta)
    {
        let object = store
            .read(
                ReadTarget::Pinned(references::identity(reference).unwrap()),
                reference.length() as usize,
            )
            .await
            .unwrap();
        let reader = FileReader::try_new(Cursor::new(object.bytes.as_slice()), None).unwrap();
        assert_eq!(
            reader.schema().metadata()["kivodb.generation"],
            (generation + 1).to_string()
        );
    }
    wait_s3(|| table.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle).await;
    table.request_exact_rewrite(table.identity()).unwrap();
    wait_s3(|| table.read_view().unwrap().directories().unwrap().generation > generation + 1).await;
    let next = table.read_view().unwrap();
    let exact = (next.directories().unwrap().exact.as_ref().unwrap().as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .unwrap();
    assert_eq!(exact.remote_for_test().shards[0].object, shard);
    table.close().await.unwrap();
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_pk_volume_loss_recovery() {
    super::b10::run(128).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "one B10 run on isolated S3 fixture; excluded from regular e2e"]
async fn bbtree_b10_volume_loss_recovery() {
    super::b10::run(10_000_000).await;
}
