//! Run explicitly against the isolated SeaweedFS fixture. No shell probe can
//! substitute for these production Rust adapter and Catalog calls.
use std::sync::Arc;

use kivodb::catalog::{CatalogError, CreateOptions, TableSpec};
use kivodb::common::config::{KivoConfig, S3Config};
use kivodb::object_store::{
    ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, S3Credentials, S3Store,
    WriteCondition,
};
use proxy::{Fault, Proxy};

use super::proxy;
use crate as kivodb;
use crate::database::Database;

fn config(endpoint: &str, prefix: &str, directory: &tempfile::TempDir) -> KivoConfig {
    let mut config = KivoConfig {
        s3: S3Config {
            bucket: "kivodb-rs-tests".into(),
            prefix: prefix.into(),
            region: "us-east-1".into(),
            endpoint: endpoint.into(),
            force_path_style: true,
        },
        ..KivoConfig::default()
    };
    config.wal.dir = directory.path().join("wal").to_string_lossy().into_owned();
    config.checkpoint.directory = directory
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    config
}
fn store(config: &KivoConfig) -> Arc<S3Store> {
    Arc::new(
        S3Store::new(
            &config.s3,
            config.objects.clone(),
            Some(S3Credentials {
                access_key: "kivodb-rs-dev".into(),
                secret_key: "local-test-only".into(),
                token: None,
            }),
        )
        .unwrap(),
    )
}
fn spec(name: &str) -> TableSpec {
    serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"})).unwrap()
}
fn options(id: &str) -> CreateOptions {
    CreateOptions {
        operation_id: id.into(),
        if_not_exists: false,
    }
}
fn key(value: &str) -> ObjectKey {
    ObjectKey::new(value).unwrap()
}
fn bytes(value: &[u8]) -> ObjectBytes {
    ObjectBytes::new(value.to_vec(), 64 << 20).unwrap()
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn upstream() -> String {
    std::env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into())
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_checkpoint_s3_catalog_commit_response_loss_receipts_fencing_and_restart() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let mut cfg = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        cfg.wal.max_open_logs = 1;
        let s3 = store(&cfg);
        let db = Database::initialize(s3.clone(), cfg.clone(), "db".into())
            .await
            .unwrap();
        assert!(matches!(
            db.catalog().open_table("missing").await,
            Err(CatalogError::NotFound)
        ));
        proxy.arm(Fault::LoseNextPut);
        let receipt = db
            .catalog()
            .create_table(spec("events"), options("create-1"))
            .await
            .unwrap();
        assert_eq!(proxy.writes(), 1, "transport must not retry a lost PUT");
        assert!(db.is_table_active(&receipt.identity));
        assert_eq!(
            db.catalog()
                .create_table(spec("EVENTS"), options("create-1"))
                .await
                .unwrap(),
            receipt
        );
        assert!(matches!(
            db.catalog()
                .create_table(spec("other"), options("create-1"))
                .await,
            Err(CatalogError::Conflict(_))
        ));
        assert!(matches!(
            db.catalog()
                .create_table(spec("events"), options("different-id"))
                .await,
            Err(CatalogError::Conflict(_))
        ));
        assert!(matches!(
            db.catalog()
                .create_table(spec("over_capacity"), options("capacity"))
                .await,
            Err(CatalogError::ResourceExhausted)
        ));
        assert!(matches!(
            db.catalog().resolve_ddl("capacity".into()).await,
            Err(CatalogError::NotFound)
        ));
        let noop = db
            .catalog()
            .create_table(
                spec("events"),
                CreateOptions {
                    operation_id: "noop".into(),
                    if_not_exists: true,
                },
            )
            .await
            .unwrap();
        assert!(!noop.created);
        assert_eq!(noop.identity, receipt.identity);
        let old_catalog = s3
            .read(
                ReadTarget::Latest(key("rust-v1/catalog/CURRENT.json")),
                65536,
            )
            .await
            .unwrap();
        let table_key = key(&format!(
            "rust-v1/tables/{}/{}/CURRENT.json",
            receipt.identity.table_id, receipt.identity.history_id
        ));
        let old_table = s3
            .read(ReadTarget::Latest(table_key.clone()), 65536)
            .await
            .unwrap();
        use kivodb::api::{IndexTracker, OperationState, OperationTracker, Put, Writer};
        let writer = db.writer(&receipt.identity).unwrap();
        let input = arrow_array::RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
                arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
            ])),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![7, 7, 8])),
                Arc::new(arrow_array::StringArray::from(vec![
                    "first", "last", "other",
                ])),
            ],
        )
        .unwrap();
        let committed = writer
            .put(Put {
                records: input,
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(committed.original.affected_rows, 3);
        assert_eq!(writer.watermarks().unwrap().committed().csn, 1);
        writer
            .await_indexed(committed.commit_point())
            .await
            .unwrap();
        let old_view = writer.read_view().unwrap();
        assert_eq!(old_view.indexed_csn(), 1);
        assert_eq!(old_view.roots().winners().len(), 2);
        assert!(old_view.base_manifest().is_some());
        let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(local.target, committed.commit_point());
        writer.discard_local_checkpoint().await.unwrap();
        assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
        let unchanged = s3
            .read(ReadTarget::Latest(table_key.clone()), 65536)
            .await
            .unwrap();
        assert_eq!(unchanged.identity, old_table.identity);
        let pin = writer.pin_committed(0, 1).unwrap();
        db.close().await.unwrap();
        let s3 = store(&cfg);
        let reopened = Database::open(s3.clone(), cfg.clone(), "db".into())
            .await
            .unwrap();
        assert_eq!(
            reopened
                .catalog()
                .resolve_ddl("create-1".into())
                .await
                .unwrap(),
            receipt
        );
        assert!(reopened.is_table_active(&receipt.identity));
        let writer = reopened.writer(&receipt.identity).unwrap();
        assert_eq!(writer.watermarks().unwrap().committed().csn, 1);
        let OperationState::Committed(retained) = writer
            .resolve_operation(committed.operation.clone())
            .await
            .unwrap()
            .state
        else {
            panic!("lost original Put result")
        };
        assert_eq!(retained.result, committed);
        writer
            .await_indexed(committed.commit_point())
            .await
            .unwrap();
        let new_view = writer.read_view().unwrap();
        assert_eq!(new_view.indexed_csn(), 1);
        assert_eq!(new_view.base_manifest(), old_view.base_manifest());
        let versions = |view: &kivodb::write::ReadView| {
            view.roots()
                .winners()
                .map(|(k, v)| (k.clone(), v.stamp, v.location.map(|p| p.row)))
                .collect::<Vec<_>>()
        };
        assert_eq!(versions(&new_view), versions(&old_view));
        assert_ne!(
            new_view.tail().records().next().unwrap().run,
            old_view.tail().records().next().unwrap().run
        );
        let recovered = writer.pin_committed(0, 1).unwrap();
        assert_eq!(
            recovered.records().next().unwrap().record,
            pin.records().next().unwrap().record
        );

        for object in [old_catalog, old_table] {
            let current = s3
                .read(ReadTarget::Latest(object.identity.key.clone()), 65536)
                .await
                .unwrap();
            assert_ne!(current.identity.version, object.identity.version);
            assert!(matches!(
                s3.put(
                    object.identity.key,
                    object.bytes,
                    WriteCondition::IfVersion(object.identity.version)
                )
                .await,
                Err(ObjectError::PreconditionFailed)
            ));
        }
        reopened.close().await.unwrap();
        // Catalog existence cannot authorize bootstrap of a missing local WAL.
        let absent = tempfile::tempdir().unwrap();
        let mut missing = cfg.clone();
        missing.wal.dir = absent.path().join("missing").to_string_lossy().into_owned();
        assert!(matches!(
            Database::open(store(&missing), missing.clone(), "db".into()).await,
            Err(CatalogError::Unsupported(_))
        ));
        assert!(!std::path::Path::new(&missing.wal.dir).exists());
        // An existing but empty local store must not recreate an active history.
        let local_config = missing.wal.clone();
        tokio::task::spawn_blocking(move || {
            use kivodb::wal::WalStorage;
            let wal = kivodb::wal::WalStore::initialize(local_config, "db".into()).unwrap();
            wal.close().unwrap();
        })
        .await
        .unwrap();
        // Pass the format gate, then verify the missing history is still rejected.
        std::fs::write(
            std::path::Path::new(&missing.wal.dir).join("ANALYTICS.json"),
            crate::storage::analytics::encode_marker(
                crate::storage::analytics::StoreRole::Local,
                "db",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            Database::open(store(&missing), missing.clone(), "db".into()).await,
            Err(CatalogError::LocalStorage(_))
        ));
        // A missing remote Catalog also fails ordinary open without initialization.
        missing.s3.prefix = format!("rust-e2e/{}/", uuid::Uuid::new_v4());
        let format_store = store(&missing);
        format_store
            .put(
                key("rust-analytics-1/catalog/FORMAT.json"),
                bytes(
                    &crate::storage::analytics::encode_marker(
                        crate::storage::analytics::StoreRole::Catalog,
                        "db",
                    )
                    .unwrap(),
                ),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        format_store.close().await;
        assert!(matches!(
            Database::open(store(&missing), missing.clone(), "db".into()).await,
            Err(CatalogError::Object(ObjectError::NotFound))
        ));
        let empty = store(&missing);
        assert!(matches!(
            empty
                .read(
                    ReadTarget::Latest(key("rust-v1/catalog/CURRENT.json")),
                    65536
                )
                .await,
            Err(ObjectError::NotFound)
        ));
        empty.close().await;
        // A valid CURRENT with a missing referenced manifest is corruption.
        let s3 = store(&cfg);
        let current = s3
            .read(ReadTarget::Latest(table_key.clone()), 65536)
            .await
            .unwrap();
        let mut pointer: serde_json::Value =
            serde_json::from_slice(current.bytes.as_slice()).unwrap();
        let publication = uuid::Uuid::new_v4().simple().to_string();
        pointer["publication"] = publication.clone().into();
        pointer["manifest"]["key"] = format!(
            "rust-v1/tables/{}/{}/manifests/{publication}.json",
            receipt.identity.table_id, receipt.identity.history_id
        )
        .into();
        s3.put(
            table_key,
            bytes(&serde_json::to_vec(&pointer).unwrap()),
            WriteCondition::IfVersion(current.identity.version),
        )
        .await
        .unwrap();
        s3.close().await;
        assert!(matches!(
            Database::open(store(&cfg), cfg, "db".into()).await,
            Err(CatalogError::Corruption(_))
        ));
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_checkpoint_s3_rust_checkpoint_response_loss_close_and_fenced_reopen() {
    use kivodb::api::{
        CheckpointTracker, EngineError, IndexTracker, OperationState, OperationTracker, Put, Writer,
    };
    runtime().block_on(async {
        for fault in [Fault::LoseNextPut, Fault::HideCommittedPut, Fault::HoldNextPut] {
            let proxy = Proxy::start(upstream());
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config(&proxy.endpoint, &format!("rust-checkpoint/{}/", uuid::Uuid::new_v4()), &dir);
            cfg.catalog.io_timeout = std::time::Duration::from_secs(2);
            cfg.catalog.operation_timeout = std::time::Duration::from_secs(8);
            let db = Database::initialize(store(&cfg), cfg.clone(), "checkpoint".into()).await.unwrap();
            let receipt = db.catalog().create_table(spec("records"), options("records_create")).await.unwrap();
            let writer = db.writer(&receipt.identity).unwrap();
            let records = arrow_array::RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false), arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false)])),
                vec![Arc::new(arrow_array::Int64Array::from(vec![3, 3, 4])), Arc::new(arrow_array::StringArray::from(vec!["old", "winner", "other"]))],
            ).unwrap();
            let put = writer.put(Put { records, timeout: None }).await.unwrap();
            writer.await_indexed(put.commit_point()).await.unwrap();
            let old = writer.read_view().unwrap();
            let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
            let later_records = arrow_array::RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false), arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false)])),
                vec![Arc::new(arrow_array::Int64Array::from(vec![7])), Arc::new(arrow_array::StringArray::from(vec!["later"]))],
            ).unwrap();
            let later = writer.put(Put { records: later_records, timeout: None }).await.unwrap();
            writer.await_indexed(later.commit_point()).await.unwrap();
            proxy.arm_table(fault);
            let waiter = writer.publish_checkpoint().unwrap();
            let unknown = fault == Fault::HideCommittedPut;
            if fault == Fault::HoldNextPut {
                proxy.reached().await;
                assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
                drop(waiter);
                let owner = db.clone();
                let close = tokio::spawn(async move { owner.close().await });
                tokio::task::yield_now().await;
                close.abort();
                proxy.release();
                db.close().await.unwrap();
                assert_eq!(writer.watermarks().unwrap().checkpointed(), put.commit_point());
            } else {
                let result = waiter.wait().await;
                if unknown {
                    assert!(matches!(result, Err(EngineError::PublicationUnknown { .. })));
                    assert!(matches!(writer.await_checkpointed(put.commit_point()).await, Err(EngineError::PublicationUnknown { publication_id, .. }) if Some(&publication_id) == local.publication.as_ref()));
                    assert!(matches!(db.close().await, Err(CatalogError::RecoveryRequired(reason)) if reason.contains(local.publication.as_deref().unwrap())), "unknown shutdown must report its original publication identity");
                } else {
                    assert_eq!(result.unwrap(), put.commit_point());
                    assert_eq!(proxy.writes(), 1, "lost response resolved by exact CURRENT read");
                    writer.await_checkpointed(put.commit_point()).await.unwrap();
                    db.close().await.unwrap();
                }
            }
            assert_eq!(old.roots().winners().len(), 2);
            // A cached original result remains usable. Otherwise Close requires
            // reopen before reading the persisted Operation directory.
            match writer.resolve_operation(put.operation.clone()).await {
                Ok(resolution) => assert!(matches!(resolution.state, OperationState::Committed(r) if r.result.original.affected_rows == 3)),
                Err(EngineError::Closed) => {},
                result => panic!("closed resolution must not invent a commit verdict: {result:?}"),
            }
            proxy.arm_table(Fault::None);
            drop(writer);
            drop(db);
            let reopened = Database::open(store(&cfg), cfg.clone(), "checkpoint".into()).await.unwrap();
            let writer = reopened.writer(&receipt.identity).unwrap();
            assert_eq!(writer.watermarks().unwrap().checkpointed(), put.commit_point());
            assert_eq!(writer.watermarks().unwrap().committed(), later.commit_point());
            writer.await_indexed(later.commit_point()).await.unwrap();
            assert!(matches!(writer.resolve_operation(later.operation).await.unwrap().state, OperationState::Committed(_)));
            let view = writer.read_view().unwrap();
            assert_eq!(view.checkpoint_csn(), put.commit_point().csn);
            let pinned_manifest = view.base_manifest().unwrap().clone();
            assert!(matches!(writer.resolve_operation(put.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 3));
            let dropped = reopened.catalog().drop_table("records",kivodb::catalog::DropOptions {operation_id:"drop_records".into(),if_exists:false}).await.unwrap();
            assert_eq!(dropped.identity,Some(receipt.identity.clone()));
            assert!(matches!(writer.read_view(),Err(EngineError::Dropped)));
            reopened.close().await.unwrap();
            assert_eq!(view.base_manifest(), Some(&pinned_manifest));
            assert_eq!(view.checkpoint_csn(), put.commit_point().csn);
            assert_eq!(old.roots().winners().len(), 2);
            let final_db=Database::open(store(&cfg),cfg,"checkpoint".into()).await.unwrap();
            assert_eq!(final_db.catalog().resolve_drop("drop_records".into()).await.unwrap(),dropped);
            assert!(matches!(final_db.catalog().open_table("records").await,Err(CatalogError::NotFound)));
            final_db.close().await.unwrap();
        }
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_checkpoint_s3_maintenance_recovers_pre_cas_upload_windows() {
    use std::time::Duration;

    use kivodb::api::{EngineError, IndexTracker, RemotePhase, Writer};
    runtime().block_on(async {
        for manifest in [false, true] {
            for status in [Some(503), Some(429), None, Some(0)] {
                if manifest && status == Some(0) { continue; }
                let proxy = Proxy::start(upstream());
                let dir = tempfile::tempdir().unwrap();
                let prefix = format!("maintenance/{}/", uuid::Uuid::new_v4());
                let mut cfg = config(&proxy.endpoint, &prefix, &dir);
                cfg.checkpoint.retry_interval = Duration::from_millis(20);
                cfg.checkpoint.retry_backoff_max = Duration::from_millis(100);
                cfg.checkpoint.retry_round_timeout = Duration::from_secs(1);
                cfg.catalog.io_timeout = Duration::from_secs(1);
                let db = Database::initialize(store(&cfg), cfg.clone(), "rounds".into()).await.unwrap();
                let created = db.catalog().create_table(spec("t"), options("create")).await.unwrap();
                let writer = db.writer(&created.identity).unwrap();
                let records = s2_records();
                let put = writer.put(kivodb::api::Put { records, timeout: None }).await.unwrap();
                writer.await_indexed(put.commit_point()).await.unwrap();
                let old = writer.read_view().unwrap();
                let path = format!("/{}/{prefix}rust-analytics-1/", cfg.s3.bucket);
                if manifest {
                    proxy.window_suffix(path, "/manifest.json", &["PUT", "GET", "HEAD"], status, Duration::from_secs(15));
                } else {
                    proxy.window(path, false, &["PUT", "GET", "HEAD"], status, Duration::from_secs(15));
                }
                let cpu_start = process_cpu_seconds();
                let elapsed = std::time::Instant::now();
                if status == Some(0) { proxy.pause_endpoint(true).await; }
                writer.request_maintenance().unwrap();
                wait_for(|| writer.maintenance_sample().checkpoint_retry.rounds >= 2).await;
                let cpu_seconds = process_cpu_seconds() - cpu_start;
                eprintln!("S2 two completed rounds process_cpu_seconds={cpu_seconds:.6} elapsed_seconds={:.6}", elapsed.elapsed().as_secs_f64());
                let sample = writer.maintenance_sample();
                assert!(matches!(sample.checkpoint_retry.failure, Some(EngineError::RemotePublication { phase, cas_may_have_started: false, source: ObjectError::OutcomeUnknown(_), .. }) if phase == if manifest {RemotePhase::RemoteManifest} else {RemotePhase::Artifact}));
                assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
                let (hits, gets, _) = proxy.counts();
                if status != Some(0) { assert!(hits >= 4 && gets >= 2, "confirmation GET must hit the window"); }
                else { assert_eq!((hits, gets), (0, 0)); }
                let orphan = sample.last_orphan.unwrap();
                assert!(orphan.outcome_unknown && orphan.possible_bytes > 0);
                assert!(orphan.attempted_objects > 0);
                let cost = writer.checkpoint_sample();
                assert_eq!(cost.builds, 2);
                eprintln!("S2 two-round costs builds={} upload_attempt_bytes={} local_read_bytes={} cleaned_bytes={} cleanup_debt={}", cost.builds, cost.upload_attempt_bytes, cost.local_read_bytes, cost.cleaned_bytes, cost.cleanup_debt_bytes);
                let utilization = cost.utilization;
                eprintln!("S2 round manifest={manifest} status={status:?} build_us={} workspace={} local_written={} attempted_unique_bytes={} requests={hits} confirmation_gets={gets}", utilization.build_time.as_micros(), utilization.workspace_bytes, utilization.artifact_bytes, orphan.possible_bytes);
                let restored_at = std::time::Instant::now();
                proxy.release();
                if status == Some(0) { proxy.pause_endpoint(false).await; }
                wait_for(|| writer.watermarks().unwrap().checkpointed().csn == 1).await;
                eprintln!("S2 recovery_us={} manifest={manifest} status={status:?}", restored_at.elapsed().as_micros());
                assert_eq!(old.tail().records().count(), 1);
                assert!(writer.maintenance_sample().checkpoint_retry.failure.is_none());
                if manifest && status == Some(503) {
                    let inspect = store(&cfg);
                    let current_key = format!("rust-v1/tables/{}/{}/CURRENT.json", created.identity.table_id, created.identity.history_id);
                    let current = inspect.read(ReadTarget::Latest(key(&current_key)), 65536).await.unwrap();
                    let pointer: serde_json::Value = serde_json::from_slice(current.bytes.as_slice()).unwrap();
                    let old_manifest: ObjectIdentity = serde_json::from_value(pointer["manifest"].clone()).unwrap();
                    let envelope = inspect.read(ReadTarget::Pinned(old_manifest.clone()), cfg.checkpoint.max_manifest_bytes).await.unwrap();
                    let wire: serde_json::Value = serde_json::from_slice(envelope.bytes.as_slice()).unwrap();
                    assert_eq!(wire["format"], "kivodb.manifest/analytics-1");
                    let next = writer.put(kivodb::api::Put { records: s2_records(), timeout: None }).await.unwrap();
                    writer.await_indexed(next.commit_point()).await.unwrap();
                    writer.request_maintenance().unwrap();
                    wait_for(|| writer.watermarks().unwrap().checkpointed().csn == 2).await;
                    inspect.read(ReadTarget::Pinned(old_manifest), cfg.checkpoint.max_manifest_bytes).await.unwrap();
                    inspect.close().await;
                }
                db.close().await.unwrap();
            }
        }
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_checkpoint_s3_automatic_current_resolution_and_retained_fence_races() {
    use std::time::Duration;

    use kivodb::api::{EngineError, IndexTracker, OperationState, OperationTracker, Writer};
    runtime().block_on(async {
        for scenario in ["original_first",
            "original_wins_fence_race", "fence_first", "fence_response_lost", "divergent"] {
            let proxy = Proxy::start(upstream());
            let dir = tempfile::tempdir().unwrap();
            let prefix = format!("current-race/{}/", uuid::Uuid::new_v4());
            let mut cfg = config(&proxy.endpoint, &prefix, &dir);
            cfg.checkpoint.retry_attempts = 1;
            cfg.checkpoint.retry_interval = Duration::from_millis(100);
            cfg.checkpoint.retry_backoff_max = Duration::from_millis(200);
            cfg.checkpoint.retry_round_timeout = Duration::from_secs(3);
            cfg.catalog.io_timeout = Duration::from_secs(1);
            let s3 = store(&cfg);
            let db = Database::initialize(s3.clone(), cfg.clone(), "current".into()).await.unwrap();
            let created = db.catalog().create_table(spec("t"), options("create")).await.unwrap();
            let writer = db.writer(&created.identity).unwrap();
            let put = writer.put(kivodb::api::Put { records: s2_records(), timeout: None }).await.unwrap();
            writer.await_indexed(put.commit_point()).await.unwrap();
            let old = writer.read_view().unwrap();
            let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
            let original = local.publication.unwrap();
            let current_key = format!("rust-v1/tables/{}/{}/CURRENT.json", created.identity.table_id, created.identity.history_id);
            let path = format!("/{}/{prefix}{current_key}", cfg.s3.bucket);
            proxy.arm_table(Fault::HoldBeforePut);
            let waiter = writer.publish_checkpoint().unwrap();
            proxy.reached().await;
            if scenario == "original_first" || scenario == "divergent" {
                proxy.window(path, true, &["GET"], Some(503), Duration::from_secs(15));
            } else if scenario == "fence_response_lost" {
                proxy.arm_table(Fault::LoseNextPut);
            }
            assert!(matches!(waiter.wait().await, Err(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == original));
            assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
            assert!(matches!(writer.put(kivodb::api::Put { records: s2_records(), timeout: None }).await, Err(EngineError::PublicationUnknown { .. })));
            assert!(matches!(writer.resolve_operation(put.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result.original == put.original));
            if scenario == "original_wins_fence_race" {
                proxy.arm_table(Fault::HoldBeforePut);
                proxy.reached().await; // Fence has read the old version, but has not reached S3.
                proxy.release_hold(); // Original CAS wins before that fence executes.
                wait_for(|| proxy.writes() >= 1).await;
                proxy.release_hold();
            }
            if scenario == "divergent" {
                let mut direct_cfg = cfg.clone();
                direct_cfg.s3.endpoint = format!("http://{}", upstream());
                let direct = store(&direct_cfg);
                let parent = direct.read(ReadTarget::Latest(key(&current_key)), 65536).await.unwrap();
                let mut foreign: serde_json::Value = serde_json::from_slice(parent.bytes.as_slice()).unwrap();
                foreign["publication"] = "foreign-writer".into();
                direct.put(key(&current_key), bytes(&serde_json::to_vec(&foreign).unwrap()), WriteCondition::IfVersion(parent.identity.version)).await.unwrap();
                proxy.end_window();
                wait_for(|| writer.maintenance_sample().checkpoint_retry.class == Some(kivodb::api::RetryClass::Terminal)).await;
                assert_eq!(proxy.writes(), 0, "divergent authority must not be fenced");
                assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
                proxy.release_hold();
                wait_for(|| proxy.writes() == 1).await;
                assert!(db.close().await.is_err());
                direct.close().await;
                continue;
            }
            if scenario == "original_first" {
                wait_for(|| writer.maintenance_sample().checkpoint_retry.rounds >= 2).await;
                proxy.release_hold();
                wait_for(|| proxy.writes() >= 1).await;
                proxy.end_window();
            } else if scenario == "fence_response_lost" {
                proxy.reached().await;
                wait_for(|| writer.maintenance_sample().checkpoint_retry.rounds >= 2).await;
            }
            // No explicit resume/recover/request call after the fault.
            wait_for(|| writer.watermarks().unwrap().checkpointed().csn == 1).await;
            let before = s3.read(ReadTarget::Latest(key(&current_key)), 65536).await.unwrap();
            let pointer: serde_json::Value = serde_json::from_slice(before.bytes.as_slice()).unwrap();
            assert_eq!(pointer["checkpoint"], 1);
            assert_eq!(pointer["publication"] == original, scenario.starts_with("original"));
            if !scenario.starts_with("original") {
                let writes = proxy.writes();
                proxy.release_hold();
                wait_for(|| proxy.writes() > writes).await;
                let after = s3.read(ReadTarget::Latest(key(&current_key)), 65536).await.unwrap();
                assert_eq!(before.identity, after.identity, "late CAS must not replace fenced authority");
            }
            assert_eq!(old.tail().records().count(), 1);
            writer.put(kivodb::api::Put { records: s2_records(), timeout: None }).await.unwrap();
            db.close().await.unwrap();
        }
    });
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while !predicate() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition deadline");
}

fn s2_records() -> arrow_array::RecordBatch {
    arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
        ])),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(arrow_array::StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap()
}

fn process_cpu_seconds() -> f64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: t is writable and initialized; clock_gettime writes exactly one
    // timespec. The process CPU clock does not accept any other pointer.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut t) };
    assert_eq!(rc, 0);
    t.tv_sec as f64 + t.tv_nsec as f64 / 1e9
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_checkpoint_s3_shredded_compaction_and_recovery() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let config = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        super::super::query_plan_tests::dynamic_query_tests::shredded_lifecycle(store, config)
            .await;
    })
}
