//! Run explicitly against the isolated SeaweedFS fixture. No shell probe can
//! substitute for these production Rust adapter and Catalog calls.
#[path = "support/proxy.rs"]
mod proxy;
use std::sync::Arc;

use kivodb::catalog::{CatalogError, CreateOptions, TableSpec};
use kivodb::common::config::{KivoConfig, S3Config};
use kivodb::database::Database;
use kivodb::object_store::*;
use proxy::{Fault, Proxy};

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
fn rust_s3_conditions_pinned_reads_and_bounded_sources() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(
            &format!("http://{}", upstream()),
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        let s3 = store(&cfg);
        let first = s3
            .put(key("object"), bytes(b"first"), WriteCondition::IfAbsent)
            .await
            .unwrap();
        assert!(matches!(
            s3.put(key("object"), bytes(b"duplicate"), WriteCondition::IfAbsent)
                .await,
            Err(ObjectError::PreconditionFailed)
        ));
        assert_eq!(
            s3.read(ReadTarget::Pinned(first.clone()), 10)
                .await
                .unwrap()
                .bytes
                .as_slice(),
            b"first"
        );
        let second = s3
            .put(
                key("object"),
                bytes(b"second"),
                WriteCondition::IfVersion(first.version.clone()),
            )
            .await
            .unwrap();
        assert_ne!(first.version, second.version);
        assert!(matches!(
            s3.put(
                key("object"),
                bytes(b"stale"),
                WriteCondition::IfVersion(first.version.clone())
            )
            .await,
            Err(ObjectError::PreconditionFailed)
        ));
        assert!(matches!(
            s3.read(ReadTarget::Pinned(first), 10).await,
            Err(ObjectError::PreconditionFailed)
        ));
        assert!(matches!(
            s3.read(ReadTarget::Latest(key("object")), 1).await,
            Err(ObjectError::ResourceExhausted)
        ));
        assert!(matches!(
            s3.read(ReadTarget::Latest(key("absent")), 10).await,
            Err(ObjectError::NotFound)
        ));
        let source = dir.path().join("artifact");
        std::fs::write(&source, b"bounded").unwrap();
        let artifact = s3
            .put_file(key("artifact"), &source, 7, digest(b"bounded"))
            .await
            .unwrap();
        assert_eq!(
            s3.read(ReadTarget::Pinned(artifact), 7)
                .await
                .unwrap()
                .bytes
                .as_slice(),
            b"bounded"
        );
        std::fs::write(&source, b"changed").unwrap();
        assert!(matches!(
            s3.put_file(key("bad-source"), &source, 7, digest(b"bounded"))
                .await,
            Err(ObjectError::Corruption(_))
        ));
        s3.close().await;
        assert!(matches!(
            s3.read(ReadTarget::Latest(key("object")), 10).await,
            Err(ObjectError::Closed)
        ));
        let mut absent_bucket = cfg;
        absent_bucket.s3.bucket = format!("absent-{}", uuid::Uuid::new_v4());
        let absent_bucket = store(&absent_bucket);
        assert!(matches!(
            absent_bucket
                .read(ReadTarget::Latest(key("object")), 10)
                .await,
            Err(ObjectError::Configuration(_))
        ));
        absent_bucket.close().await;
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn catalog_commit_response_loss_receipts_fencing_and_restart() {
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
            receipt.identity.table_id, receipt.identity.history_epoch
        ));
        let old_table = s3
            .read(ReadTarget::Latest(table_key.clone()), 65536)
            .await
            .unwrap();
        use kivodb::api::{OperationState, OperationTracker, Put, QueryableTracker, Writer};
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
        let committed = writer.put(Put { records: input }).await.unwrap();
        assert_eq!(committed.original.affected_rows, 3);
        assert_eq!(writer.progress().unwrap().ingested().revision, 1);
        writer.await_queryable(committed.revision()).await.unwrap();
        let old_view = writer.read_view().unwrap();
        assert_eq!(old_view.queryable(), 1);
        assert_eq!(old_view.roots().primary().len(), 2);
        assert!(old_view.base_manifest().is_some());
        let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(local.target, committed.revision());
        assert_eq!(local.utilization.winners, 2);
        let proposal = writer.checkpoint_sample().manifest.unwrap();
        assert_eq!(proposal.parent.as_ref(), old_view.base_manifest());
        assert_eq!(writer.progress().unwrap().checkpoint().revision, 0);
        let unchanged = s3
            .read(ReadTarget::Latest(table_key.clone()), 65536)
            .await
            .unwrap();
        assert_eq!(unchanged.identity, old_table.identity);
        let pin = writer.pin_ingested(0, 1).unwrap();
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
        assert_eq!(writer.progress().unwrap().ingested().revision, 1);
        let OperationState::Committed(retained) = writer
            .resolve_operation(committed.operation.clone())
            .await
            .unwrap()
            .state
        else {
            panic!("lost original Put result")
        };
        assert_eq!(retained.result, committed);
        writer.await_queryable(committed.revision()).await.unwrap();
        let new_view = writer.read_view().unwrap();
        assert_eq!(new_view.queryable(), 1);
        assert_eq!(new_view.base_manifest(), old_view.base_manifest());
        let versions = |view: &kivodb::write::ReadView| {
            view.roots()
                .primary()
                .iter()
                .map(|(k, v)| (k.clone(), v.stamp, v.location.map(|p| p.row)))
                .collect::<Vec<_>>()
        };
        assert_eq!(versions(&new_view), versions(&old_view));
        assert_ne!(
            new_view.tail().records().next().unwrap().run,
            old_view.tail().records().next().unwrap().run
        );
        let recovered = writer.pin_ingested(0, 1).unwrap();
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
            Err(CatalogError::LocalStorage(_))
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
        assert!(matches!(
            Database::open(store(&missing), missing.clone(), "db".into()).await,
            Err(CatalogError::LocalStorage(_))
        ));
        // A missing remote Catalog also fails ordinary open without initialization.
        missing.s3.prefix = format!("rust-e2e/{}/", uuid::Uuid::new_v4());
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
            receipt.identity.table_id, receipt.identity.history_epoch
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
fn unknown_publication_is_retained_and_fenced_restart_recovers_it() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap(); let proxy = Proxy::start(upstream());
        let cfg = config(&proxy.endpoint, &format!("rust-e2e/{}/", uuid::Uuid::new_v4()), &dir);
        let db = Database::initialize(store(&cfg), cfg.clone(), "db".into()).await.unwrap();
        proxy.arm(Fault::HideCommittedPut);
        assert!(matches!(db.catalog().create_table(spec("unknown"), options("pending")).await, Err(CatalogError::OutcomeUnknown { operation }) if operation == "pending"));
        assert!(matches!(db.catalog().create_table(spec("blocked"), options("blocked")).await, Err(CatalogError::OutcomeUnknown { .. })));
        let report = db.close().await.unwrap(); assert_eq!(report.unresolved_operation.as_deref(), Some("pending"));
        proxy.arm(Fault::None);
        let db = Database::open(store(&cfg), cfg, "db".into()).await.unwrap();
        let receipt = db.catalog().resolve_ddl("pending".into()).await.unwrap();
        assert!(db.is_table_active(&receipt.identity));
        assert!(matches!(db.catalog().open_table("blocked").await, Err(CatalogError::NotFound)));
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn canceled_ddl_observer_and_close_retain_actual_work() {
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        let db = Database::initialize(store(&cfg), cfg.clone(), "db".into())
            .await
            .unwrap();
        proxy.arm(Fault::HoldNextPut);
        let writer = db.clone();
        let observer = tokio::spawn(async move {
            writer
                .catalog()
                .create_table(spec("retained"), options("accepted"))
                .await
        });
        proxy.reached().await;
        // The real remote commit has happened, but its reply is withheld. Read
        // its table identity through a separate direct adapter for the assertion.
        let mut direct_cfg = cfg.clone();
        direct_cfg.s3.endpoint = format!("http://{}", upstream());
        let direct = store(&direct_cfg);
        let current = direct
            .read(
                ReadTarget::Latest(key("rust-v1/catalog/CURRENT.json")),
                65536,
            )
            .await
            .unwrap();
        let pointer: serde_json::Value = serde_json::from_slice(current.bytes.as_slice()).unwrap();
        let snapshot = direct
            .read(
                ReadTarget::Latest(key(pointer["snapshot"]["key"].as_str().unwrap())),
                1 << 20,
            )
            .await
            .unwrap();
        let snapshot: serde_json::Value =
            serde_json::from_slice(snapshot.bytes.as_slice()).unwrap();
        let identity = serde_json::from_value(snapshot["tables"][0]["identity"].clone()).unwrap();
        assert!(
            !db.is_table_active(&identity),
            "prepare must not open admission"
        );
        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        let closer = db.clone();
        let (started, wait) = tokio::sync::oneshot::channel();
        let close = tokio::spawn(async move {
            let _ = started.send(());
            closer.close().await
        });
        wait.await.unwrap();
        tokio::task::yield_now().await;
        assert!(
            !close.is_finished(),
            "close must wait for actual entered DDL I/O"
        );
        close.abort();
        assert!(close.await.unwrap_err().is_cancelled());
        proxy.release();
        db.close().await.unwrap();
        direct.close().await;
        let db = Database::open(store(&cfg), cfg, "db".into()).await.unwrap();
        let receipt = db.catalog().resolve_ddl("accepted".into()).await.unwrap();
        assert_eq!(receipt.identity, identity);
        assert!(db.is_table_active(&identity));
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn rust_checkpoint_response_loss_close_and_fenced_reopen() {
    use kivodb::api::{
        CheckpointTracker, EngineError, OperationState, OperationTracker, Put, QueryableTracker,
        Writer,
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
            let put = writer.put(Put { records }).await.unwrap();
            writer.await_queryable(put.revision()).await.unwrap();
            let old = writer.read_view().unwrap();
            let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
            let later_records = arrow_array::RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false), arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false)])),
                vec![Arc::new(arrow_array::Int64Array::from(vec![7])), Arc::new(arrow_array::StringArray::from(vec!["later"]))],
            ).unwrap();
            let later = writer.put(Put { records: later_records }).await.unwrap();
            writer.await_queryable(later.revision()).await.unwrap();
            proxy.arm_table(fault);
            let ticket = writer.publish_checkpoint().unwrap();
            let unknown = fault == Fault::HideCommittedPut;
            if fault == Fault::HoldNextPut {
                proxy.reached().await;
                assert_eq!(writer.progress().unwrap().checkpoint().revision, 0);
                drop(ticket);
                let owner = db.clone();
                let close = tokio::spawn(async move { owner.close().await });
                tokio::task::yield_now().await;
                close.abort();
                proxy.release();
                db.close().await.unwrap();
                assert_eq!(writer.progress().unwrap().checkpoint(), put.revision());
            } else {
                let result = ticket.wait().await;
                if unknown {
                    assert!(matches!(result, Err(EngineError::PublicationUnknown { .. })));
                    assert!(matches!(writer.await_checkpoint(put.revision()).await, Err(EngineError::PublicationUnknown { publication_id, .. }) if Some(&publication_id) == local.publication.as_ref()));
                    assert!(matches!(db.close().await, Err(CatalogError::RecoveryRequired(reason)) if reason.contains(local.publication.as_deref().unwrap())), "unknown shutdown must report its original publication identity");
                } else {
                    assert_eq!(result.unwrap(), put.revision());
                    assert_eq!(proxy.writes(), 1, "lost response resolved by exact CURRENT read");
                    writer.await_checkpoint(put.revision()).await.unwrap();
                    db.close().await.unwrap();
                }
            }
            assert_eq!(old.roots().primary().len(), 2);
            assert!(matches!(writer.resolve_operation(put.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 3));
            proxy.arm_table(Fault::None);
            drop(writer);
            drop(db);
            let reopened = Database::open(store(&cfg), cfg.clone(), "checkpoint".into()).await.unwrap();
            let writer = reopened.writer(&receipt.identity).unwrap();
            assert_eq!(writer.progress().unwrap().checkpoint(), put.revision());
            assert_eq!(writer.progress().unwrap().ingested(), later.revision());
            writer.await_queryable(later.revision()).await.unwrap();
            assert!(matches!(writer.resolve_operation(later.operation).await.unwrap().state, OperationState::Committed(_)));
            let view = writer.read_view().unwrap();
            assert_eq!(view.checkpoint(), put.revision().revision);
            let pinned_manifest = view.base_manifest().unwrap().clone();
            assert!(matches!(writer.resolve_operation(put.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 3));
            let dropped = reopened.catalog().drop_table("records",kivodb::catalog::DropOptions {operation_id:"drop_records".into(),if_exists:false}).await.unwrap();
            assert_eq!(dropped.identity,Some(receipt.identity.clone()));
            assert!(matches!(writer.read_view(),Err(EngineError::Dropped)));
            reopened.close().await.unwrap();
            assert_eq!(view.base_manifest(), Some(&pinned_manifest));
            assert_eq!(view.checkpoint(), put.revision().revision);
            assert_eq!(old.roots().primary().len(), 2);
            let final_db=Database::open(store(&cfg),cfg,"checkpoint".into()).await.unwrap();
            assert_eq!(final_db.catalog().resolve_drop("drop_records".into()).await.unwrap(),dropped);
            assert!(matches!(final_db.catalog().open_table("records").await,Err(CatalogError::NotFound)));
            final_db.close().await.unwrap();
        }
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn durable_drop_lost_response_and_canceled_observer_survive_restart() {
    use kivodb::api::{EngineError, Writer};
    use kivodb::catalog::DropOptions;
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        let db = Database::initialize(store(&cfg), cfg.clone(), "drop".into())
            .await
            .unwrap();
        let receipt = db
            .catalog()
            .create_table(spec("dropped"), options("create-drop"))
            .await
            .unwrap();
        let old = db.writer(&receipt.identity).unwrap();
        proxy.arm(Fault::HideCommittedPut);
        assert!(matches!(
            db.catalog()
                .drop_table(
                    "dropped",
                    DropOptions {
                        operation_id: "lost-drop".into(),
                        if_exists: false
                    }
                )
                .await,
            Err(CatalogError::OutcomeUnknown { .. })
        ));
        assert!(matches!(
            old.exec("".into()).await,
            Err(EngineError::DropPending { .. })
        ));
        assert_eq!(
            db.close().await.unwrap().unresolved_operation.as_deref(),
            Some("lost-drop")
        );
        proxy.arm(Fault::None);
        let db = Database::open(store(&cfg), cfg.clone(), "drop".into())
            .await
            .unwrap();
        assert_eq!(
            db.catalog()
                .resolve_drop("lost-drop".into())
                .await
                .unwrap()
                .identity,
            Some(receipt.identity)
        );
        assert!(matches!(
            db.catalog().open_table("dropped").await,
            Err(CatalogError::NotFound)
        ));
        let recreated = db
            .catalog()
            .create_table(spec("dropped"), options("recreate-drop"))
            .await
            .unwrap();
        proxy.arm(Fault::HoldNextPut);
        let observer_db = db.clone();
        let observer = tokio::spawn(async move {
            observer_db
                .catalog()
                .drop_table(
                    "dropped",
                    DropOptions {
                        operation_id: "canceled-drop".into(),
                        if_exists: false,
                    },
                )
                .await
        });
        proxy.reached().await;
        observer.abort();
        let closing_db = db.clone();
        let closing = tokio::spawn(async move { closing_db.close().await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert!(!closing.is_finished());
        proxy.release();
        closing.await.unwrap().unwrap();
        proxy.arm(Fault::None);
        let db = Database::open(store(&cfg), cfg, "drop".into())
            .await
            .unwrap();
        assert_eq!(
            db.catalog()
                .resolve_drop("canceled-drop".into())
                .await
                .unwrap()
                .identity,
            Some(recreated.identity)
        );
        db.close().await.unwrap();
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

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn maintenance_recovers_pre_cas_upload_windows() {
    use std::time::Duration;

    use kivodb::api::{EngineError, QueryableTracker, RemotePhase, Writer};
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
                cfg.catalog.io_timeout = Duration::from_millis(100);
                let db = Database::initialize(store(&cfg), cfg.clone(), "rounds".into()).await.unwrap();
                let created = db.catalog().create_table(spec("t"), options("create")).await.unwrap();
                let writer = db.writer(&created.identity).unwrap();
                let records = s2_records();
                let put = writer.put(kivodb::api::Put { records }).await.unwrap();
                writer.await_queryable(put.revision()).await.unwrap();
                let old = writer.read_view().unwrap();
                let path = format!("/{}/{prefix}rust-v1/tables/{}/{}/{}/", cfg.s3.bucket, created.identity.table_id, created.identity.history_epoch, if manifest {"manifests"} else {"artifacts"});
                proxy.window(path, false, &["PUT", "GET", "HEAD"], status, Duration::from_secs(15));
                let cpu_start = process_cpu_seconds();
                let elapsed = std::time::Instant::now();
                if status == Some(0) { proxy.pause_endpoint(true).await; }
                writer.request_maintenance().unwrap();
                wait_for(|| writer.maintenance_sample().checkpoint_retry.rounds >= 2).await;
                let cpu_seconds = process_cpu_seconds() - cpu_start;
                eprintln!("S2 two completed rounds process_cpu_seconds={cpu_seconds:.6} elapsed_seconds={:.6}", elapsed.elapsed().as_secs_f64());
                let sample = writer.maintenance_sample();
                assert!(matches!(sample.checkpoint_retry.failure, Some(EngineError::RemotePublication { phase, cas_may_have_started: false, source: ObjectError::OutcomeUnknown(_), .. }) if phase == if manifest {RemotePhase::RemoteManifest} else {RemotePhase::Artifact}));
                assert_eq!(writer.progress().unwrap().checkpoint().revision, 0);
                let (hits, gets, _) = proxy.counts();
                if status != Some(0) { assert!(hits >= 4 && gets >= 2, "confirmation GET must hit the window"); }
                else { assert_eq!((hits, gets), (0, 0)); }
                let orphan = sample.last_orphan.unwrap();
                assert!(orphan.outcome_unknown && orphan.possible_bytes > 0);
                assert_eq!(orphan.attempted_objects, if manifest {writer.checkpoint_sample().utilization.artifact_count + 1} else {1});
                let cost = writer.checkpoint_sample();
                assert_eq!(cost.builds, 2);
                eprintln!("S2 two-round costs builds={} upload_attempt_bytes={} local_read_bytes={} cleaned_bytes={} cleanup_debt={}", cost.builds, cost.upload_attempt_bytes, cost.local_read_bytes, cost.cleaned_bytes, cost.cleanup_debt_bytes);
                let utilization = cost.utilization;
                eprintln!("S2 round manifest={manifest} status={status:?} build_us={} workspace={} local_written={} attempted_unique_bytes={} requests={hits} confirmation_gets={gets}", utilization.build_time.as_micros(), utilization.workspace_bytes, utilization.artifact_bytes, orphan.possible_bytes);
                let restored_at = std::time::Instant::now();
                proxy.release();
                if status == Some(0) { proxy.pause_endpoint(false).await; }
                wait_for(|| writer.progress().unwrap().checkpoint().revision == 1).await;
                eprintln!("S2 recovery_us={} manifest={manifest} status={status:?}", restored_at.elapsed().as_micros());
                assert_eq!(old.tail().records().count(), 1);
                assert!(writer.maintenance_sample().checkpoint_retry.failure.is_none());
                if manifest && status == Some(503) {
                    let inspect = store(&cfg);
                    let current_key = format!("rust-v1/tables/{}/{}/CURRENT.json", created.identity.table_id, created.identity.history_epoch);
                    let current = inspect.read(ReadTarget::Latest(key(&current_key)), 65536).await.unwrap();
                    let pointer: serde_json::Value = serde_json::from_slice(current.bytes.as_slice()).unwrap();
                    let old_manifest: ObjectIdentity = serde_json::from_value(pointer["manifest"].clone()).unwrap();
                    let envelope = inspect.read(ReadTarget::Pinned(old_manifest.clone()), cfg.checkpoint.max_manifest_bytes).await.unwrap();
                    let wire: serde_json::Value = serde_json::from_slice(envelope.bytes.as_slice()).unwrap();
                    let old_bytes: u64 = wire["objects"].as_array().unwrap().iter().map(|o| o["length"].as_u64().unwrap()).sum::<u64>() + old_manifest.length;
                    let next = writer.put(kivodb::api::Put { records: s2_records() }).await.unwrap();
                    writer.await_queryable(next.revision()).await.unwrap();
                    writer.request_maintenance().unwrap();
                    wait_for(|| writer.progress().unwrap().checkpoint().revision == 2).await;
                    inspect.read(ReadTarget::Pinned(old_manifest), cfg.checkpoint.max_manifest_bytes).await.unwrap();
                    eprintln!("S2 retained_remote failed_round_artifact_bytes={} replaced_successful_generation_bytes={} ratio={:.4}", cost.local_read_bytes, old_bytes, cost.local_read_bytes as f64 / old_bytes as f64);
                    inspect.close().await;
                }
                db.close().await.unwrap();
            }
        }
    });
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
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut t) },
        0
    );
    t.tv_sec as f64 + t.tv_nsec as f64 / 1e9
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn automatic_current_resolution_and_retained_fence_races() {
    use std::time::Duration;

    use kivodb::api::{EngineError, OperationState, OperationTracker, QueryableTracker, Writer};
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
            cfg.catalog.io_timeout = Duration::from_millis(100);
            let s3 = store(&cfg);
            let db = Database::initialize(s3.clone(), cfg.clone(), "current".into()).await.unwrap();
            let created = db.catalog().create_table(spec("t"), options("create")).await.unwrap();
            let writer = db.writer(&created.identity).unwrap();
            let put = writer.put(kivodb::api::Put { records: s2_records() }).await.unwrap();
            writer.await_queryable(put.revision()).await.unwrap();
            let old = writer.read_view().unwrap();
            let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
            let original = local.publication.unwrap();
            let current_key = format!("rust-v1/tables/{}/{}/CURRENT.json", created.identity.table_id, created.identity.history_epoch);
            let path = format!("/{}/{prefix}{current_key}", cfg.s3.bucket);
            proxy.arm_table(Fault::HoldBeforePut);
            let ticket = writer.publish_checkpoint().unwrap();
            proxy.reached().await;
            if scenario == "original_first" || scenario == "divergent" {
                proxy.window(path, true, &["GET"], Some(503), Duration::from_secs(15));
            } else if scenario == "fence_response_lost" {
                proxy.arm_table(Fault::LoseNextPut);
            }
            assert!(matches!(ticket.wait().await, Err(EngineError::PublicationUnknown { publication_id, .. }) if publication_id == original));
            assert_eq!(writer.progress().unwrap().checkpoint().revision, 0);
            assert!(matches!(writer.put(kivodb::api::Put { records: s2_records() }).await, Err(EngineError::PublicationUnknown { .. })));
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
                assert_eq!(writer.progress().unwrap().checkpoint().revision, 0);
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
            wait_for(|| writer.progress().unwrap().checkpoint().revision == 1).await;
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
            writer.put(kivodb::api::Put { records: s2_records() }).await.unwrap();
            db.close().await.unwrap();
        }
    });
}

fn file_batch(rows: usize, bytes_per_row: usize) -> arrow_array::RecordBatch {
    let value = vec![23_u8; bytes_per_row];
    let array = arrow_array::BinaryArray::from_iter_values((0..rows).map(|_| value.as_slice()));
    arrow_array::RecordBatch::try_from_iter([("value", Arc::new(array) as arrow_array::ArrayRef)])
        .unwrap()
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_files_above_64_mib_and_at_256_mib_use_independent_upload_capacity() {
    use std::io::Write;

    use kivodb::storage::analytics::file_write::DataObjects;
    use sha2::{Digest, Sha256};
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(
            &format!("http://{}", upstream()),
            &format!("analytics/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        cfg.objects.timeout = std::time::Duration::from_secs(60);
        cfg.analytics_write.retry_timeout = std::time::Duration::from_secs(120);
        let s3 = store(&cfg);
        let db = Database::initialize(s3.clone(), cfg.clone(), "analytics".into())
            .await
            .unwrap();
        let created = db
            .catalog()
            .create_table(spec("t"), options("create"))
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), dir.path().join("files"))
            .unwrap();
        assert_eq!(cfg.objects.max_object_bytes, 64 << 20);
        let mut files = writer
            .encode(file_batch(80, 1 << 20))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let file = files.pop().unwrap();
        assert!(file.length() > 64 << 20);
        let length = file.length();
        let digest = file.digest();
        let uploaded = writer
            .upload(file.clone(), key("rust-analytics-1/large.vortex"))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(uploaded.rows, 80);
        let verified = DataObjects::verify_data(&*s3, key(uploaded.data.key()), length, digest)
            .await
            .unwrap();
        assert_eq!(verified.length, length);
        let descriptor = s3
            .read(
                ReadTarget::Latest(key(uploaded.integrity.descriptor().key())),
                1 << 20,
            )
            .await
            .unwrap();
        assert_eq!(
            descriptor.identity.sha256,
            *uploaded.integrity.descriptor().digest()
        );
        let path = file.path().to_owned();
        drop(file);
        assert!(!path.exists());

        let source = dir.path().join("hard-cap.encoded");
        let source_copy = source.clone();
        let digest = tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::create(source_copy).unwrap();
            let buffer = [0_u8; 64 << 10];
            let mut hash = Sha256::new();
            for _ in 0..4096 {
                file.write_all(&buffer).unwrap();
                hash.update(buffer);
            }
            file.sync_all().unwrap();
            <[u8; 32]>::from(hash.finalize())
        })
        .await
        .unwrap();
        let file = writer
            .take_encoded_file(source, 256 << 20, digest, 1)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let uploaded = writer
            .upload(file.clone(), key("rust-analytics-1/hard-cap.encoded"))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(uploaded.data.length(), 256 << 20);
        assert!(
            writer
                .take_encoded_file(dir.path().join("oversized"), (256 << 20) + 1, digest, 1)
                .is_err()
        );
        let confirmed = DataObjects::verify_data(&*s3, key(uploaded.data.key()), 256 << 20, digest)
            .await
            .unwrap();
        assert_eq!(confirmed.sha256, digest);
        drop(file);
        writer.close().await.unwrap();
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_file_split_faults_cancellation_and_frozen_source_use_real_adapter() {
    use std::io::Write;
    use std::time::Duration;

    use kivodb::api::EngineError;
    runtime().block_on(async {
        let proxy = Proxy::start(upstream());
        let dir = tempfile::tempdir().unwrap();
        let prefix = format!("analytics-faults/{}/", uuid::Uuid::new_v4());
        let mut cfg = config(&proxy.endpoint, &prefix, &dir);
        cfg.analytics_write.target_bytes = 200 << 10;
        cfg.analytics_write.file_bytes = 256 << 10;
        cfg.analytics_write.temporary_bytes = 4 << 20;
        // The independent compaction writer must fit this fixture's small temp budget.
        cfg.compaction.target_bytes = cfg.analytics_write.file_bytes;
        let s3 = store(&cfg);
        let db = Database::initialize(s3.clone(), cfg.clone(), "analytics-faults".into())
            .await
            .unwrap();
        let created = db
            .catalog()
            .create_table(spec("t"), options("create"))
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), dir.path().join("files"))
            .unwrap();
        let files = writer
            .encode(file_batch(16, 64 << 10))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(files.len() > 1);
        assert_eq!(files.iter().map(|f| f.rows()).sum::<u64>(), 16);
        for (index, file) in files.iter().enumerate() {
            let key = key(&format!("rust-analytics-1/split-{index}.vortex"));
            if index == 0 {
                proxy.arm_object(key.as_str(), Fault::LoseNextPut);
            }
            let uploaded = writer
                .upload(file.clone(), key)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(uploaded.data.length(), file.length());
            assert_eq!(uploaded.rows, file.rows());
        }
        let file = files[0].clone();
        drop(files);
        let before = proxy.writes();
        let mut source = std::fs::OpenOptions::new()
            .write(true)
            .open(file.path())
            .unwrap();
        source.write_all(b"changed").unwrap();
        drop(source);
        assert!(matches!(
            writer
                .upload(file.clone(), key("rust-analytics-1/changed.vortex"))
                .unwrap()
                .wait()
                .await,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(proxy.writes(), before);
        drop(file);
        assert!(matches!(
            writer
                .encode(file_batch(1, 512 << 10))
                .unwrap()
                .wait()
                .await,
            Err(EngineError::ResourceExhausted { .. })
        ));

        let mut files = writer
            .encode(file_batch(1, 64))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let file = files.pop().unwrap();
        let object = key("rust-analytics-1/failure.vortex");
        proxy.window(
            format!("/{}/{prefix}{}", cfg.s3.bucket, object.as_str()),
            true,
            &["PUT", "GET"],
            Some(503),
            Duration::from_secs(10),
        );
        assert!(
            writer
                .upload(file.clone(), object)
                .unwrap()
                .wait()
                .await
                .is_err()
        );
        assert!(file.path().exists());
        proxy.end_window();
        drop(file);

        let mut files = writer
            .encode(file_batch(1, 64))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let file = files.pop().unwrap();
        let path = file.path().to_owned();
        let object = key("rust-analytics-1/canceled.vortex");
        proxy.arm_object(object.as_str(), Fault::HoldNextPut);
        let ticket = writer.upload(file, object).unwrap();
        proxy.reached().await;
        drop(ticket);
        let owner = db.clone();
        let close = tokio::spawn(async move { owner.close().await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!close.is_finished());
        assert!(path.exists());
        proxy.release();
        close.await.unwrap().unwrap();
        assert!(!path.exists());
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_control_s3_lost_response_and_reopen() {
    use std::time::Duration;

    use kivodb::api::EngineError;
    use kivodb::gc::control::{self, Publication};
    use tokio::time::Instant;

    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        let s3 = store(&cfg);
        // This test verifies control publication, not the GC snapshot reader.
        let snapshot = s3
            .put(
                key("rust-analytics-1/gc/snapshot/control-fixture"),
                bytes(b"{}"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let mut publication = Publication::prepare(
            s3.clone(),
            None,
            "fixture".into(),
            "first-owner".into(),
            snapshot.clone(),
            8192,
            Arc::new(()),
        )
        .unwrap();
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        let deadline = || Instant::now() + Duration::from_secs(20);
        assert!(matches!(
            publication.finish(deadline()).await,
            Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
        ));
        let confirmed = publication.finish(deadline()).await.unwrap();
        assert_eq!(confirmed.revision().value(), 1);
        publication.join().await.unwrap();
        let recovered = control::load(s3.as_ref(), "fixture", 8192, deadline())
            .await
            .unwrap();
        assert_eq!(recovered.snapshot(), &snapshot);
        assert_eq!(recovered.fence(), "first-owner");
        let mut fence = Publication::prepare(
            s3.clone(),
            Some(&recovered),
            "fixture".into(),
            "second-owner".into(),
            snapshot.clone(),
            8192,
            Arc::new(()),
        )
        .unwrap();
        assert_eq!(
            fence.finish(deadline()).await.unwrap().revision().value(),
            2
        );
        let mut stale = Publication::prepare(
            s3.clone(),
            Some(&confirmed),
            "fixture".into(),
            "first-owner".into(),
            snapshot,
            8192,
            Arc::new(()),
        )
        .unwrap();
        assert!(stale.finish(deadline()).await.is_err());
        assert!(matches!(
            stale.finish(deadline()).await,
            Err(EngineError::Conflict { .. })
        ));
        s3.close().await;
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_work_snapshot_s3_publish_reopen_and_complete() {
    use std::time::Duration;

    use kivodb::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
    use kivodb::common::identity::LogIdentity;
    use kivodb::gc::snapshot::{self, Commit};
    use kivodb::storage::analytics::page::LeafValue;
    use kivodb::storage::analytics::page::gc_graph::{
        Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node,
    };
    use kivodb::storage::analytics::page::gc_graph_job::{
        ChunkSequence, GraphJobRecord, JobOrdinal, JobPhase, TransitionId,
    };
    use kivodb::storage::analytics::page::gc_source::{SourceRecord, Traversal};
    use kivodb::storage::analytics::page::gc_work::{
        CandidateOrdinal, WorkRecord, WorkSource, WorkState,
    };
    use kivodb::storage::analytics::read::ReadCancellation;
    use kivodb::storage::analytics::tree::scheduler::{PageRequest, PageSource};
    use kivodb::storage::analytics::tree::{BuildError, Expectation, Mutation, PageSet};
    use tokio::time::Instant;

    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("gc-work/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        let s3 = store(&cfg);
        let database = Database::initialize(s3.clone(), cfg, "gc-fixture".into())
            .await
            .unwrap();
        let table = database
            .catalog()
            .create_table(spec("gc_fixture"), options("create"))
            .await
            .unwrap();
        let table = database.writer(&table.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), directory.path().join("gc"))
            .unwrap();
        let object = s3
            .put(
                key("rust-analytics-1/checkpoint/orphan-fixture"),
                bytes(b"retired data"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let manifest = s3
            .put(
                key("rust-analytics-1/checkpoint/source-fixture"),
                bytes(b"{}"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let source_record = SourceRecord {
            history: LogIdentity {
                table_id: "gc_fixture".into(),
                history_epoch: "history".into(),
            },
            completed_through: None,
            traversal: Some(Traversal {
                target_head: manifest.clone(),
                current: manifest.clone(),
                next_parent: None,
                next_candidate: CandidateOrdinal(1),
            }),
        };
        let source_key = source_record.key().unwrap();
        let source_value = LeafValue::GcSource(Arc::new(source_record));
        let graph_record = GraphRecord {
            object: object.clone(),
            value: GraphValue::Node(Node {
                incoming: 0,
                roots: 0,
                coverage: Coverage::Complete { edges: 0 },
            }),
        };
        let job_record = GraphJobRecord {
            transition: TransitionId::new("s3-root-transition".into()).unwrap(),
            job: JobOrdinal(0),
            phase: JobPhase::Remove,
            root: object.clone(),
            retained_root: None,
            object: object.clone(),
            next_edge: EdgeOrdinal(0),
            applied_chunk: ChunkSequence(1),
        };
        let job_key = job_record.key();
        let job_value = LeafValue::GcGraphJob(Arc::new(job_record));
        let graph_key = graph_record.key().unwrap();
        let graph_value = LeafValue::GcGraph(Arc::new(graph_record));
        let work = LeafValue::GcWork(Arc::new(WorkRecord {
            object: ListedObject {
                key: object.key.clone(),
                version: object.version.clone(),
                length: object.length,
            },
            sha256: Some(object.sha256),
            source: WorkSource::Manifest {
                manifest,
                ordinal: CandidateOrdinal(0),
            },
            state: WorkState::Unknown,
            attempts: 1,
            retry_at_ms: 0,
            error_code: 1,
        }));
        let tree = snapshot::empty_work("gc-fixture", AnalyticsFormatLimits::correctness_profile())
            .unwrap();
        let candidate = tree
            .apply(
                &[Mutation {
                    expected: Expectation::Absent,
                    key: object.key.as_str().as_bytes().to_vec(),
                    value: Some(work.clone()),
                }],
                &PageSet::default(),
                16 << 20,
            )
            .unwrap();
        let settings = GcPersistenceConfig::default();
        let mut commit = Commit::prepare(
            s3.clone(),
            writer.clone(),
            None,
            "owner".into(),
            snapshot::Candidates {
                graph_job: snapshot::empty_graph_job(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: job_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(job_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
                graph: snapshot::empty_graph(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: graph_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(graph_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
                work: candidate,
                source: snapshot::empty_source(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: source_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(source_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
            },
            settings.clone(),
            Arc::new(()),
        )
        .unwrap();
        let deadline = || Instant::now() + Duration::from_secs(30);
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        assert!(commit.finish(deadline()).await.is_err());
        let confirmed = commit.finish(deadline()).await.unwrap();
        drop(commit);
        let recovered =
            snapshot::recover(s3.as_ref(), &writer, "gc-fixture", &settings, deadline())
                .await
                .unwrap();
        assert_eq!(
            confirmed.current().snapshot(),
            recovered.current().snapshot()
        );
        let reader = recovered.reader(writer.clone(), settings.clone()).unwrap();
        let mut pages = PageSet::default();
        loop {
            match recovered
                .work()
                .lookup(object.key.as_str().as_bytes(), &pages)
            {
                Ok(value) => {
                    assert_eq!(value, Some(work.clone()));
                    break;
                }
                Err(BuildError::NeedPages(references)) => {
                    let decoded_bytes = references.iter().map(|page| page.decoded_bytes()).sum();
                    let loaded = reader
                        .load(PageRequest {
                            references,
                            binding: recovered.work().binding().clone(),
                            decoded_bytes,
                            deadline: deadline(),
                            cancellation: ReadCancellation::default(),
                            lease: Arc::new(()),
                        })
                        .await
                        .unwrap();
                    for page in loaded {
                        pages.insert(page);
                    }
                }
                Err(error) => panic!("GC cold read failed: {error}"),
            }
        }
        for (index, key, expected) in [
            (recovered.source(), &source_key, &source_value),
            (recovered.graph(), &graph_key, &graph_value),
            (recovered.graph_job(), &job_key, &job_value),
        ] {
            loop {
                match index.lookup(key, &pages) {
                    Ok(value) => {
                        assert_eq!(value, Some(expected.clone()));
                        break;
                    }
                    Err(BuildError::NeedPages(references)) => {
                        let decoded_bytes =
                            references.iter().map(|page| page.decoded_bytes()).sum();
                        for page in reader
                            .load(PageRequest {
                                references,
                                binding: index.binding().clone(),
                                decoded_bytes,
                                deadline: deadline(),
                                cancellation: ReadCancellation::default(),
                                lease: Arc::new(()),
                            })
                            .await
                            .unwrap()
                        {
                            pages.insert(page);
                        }
                    }
                    Err(error) => panic!("GC index cold read: {error}"),
                }
            }
        }
        let candidate = recovered
            .work()
            .apply(
                &[Mutation {
                    expected: Expectation::Value(work),
                    key: object.key.as_str().as_bytes().to_vec(),
                    value: None,
                }],
                &pages,
                16 << 20,
            )
            .unwrap();
        let mut complete = Commit::prepare(
            s3.clone(),
            writer.clone(),
            Some(recovered.current()),
            "owner".into(),
            snapshot::Candidates {
                graph_job: recovered.graph_job().apply(&[], &pages, 16 << 20).unwrap(),
                graph: recovered.graph().apply(&[], &pages, 16 << 20).unwrap(),
                work: candidate,
                source: recovered.source().apply(&[], &pages, 16 << 20).unwrap(),
            },
            settings.clone(),
            Arc::new(()),
        )
        .unwrap();
        assert!(
            complete
                .finish(deadline())
                .await
                .unwrap()
                .work()
                .root()
                .is_none()
        );
        assert!(
            snapshot::recover(s3.as_ref(), &writer, "gc-fixture", &settings, deadline())
                .await
                .unwrap()
                .work()
                .root()
                .is_none()
        );
        // Work removal tests persistence only; no collector has deletion authority.
        assert!(s3.read(ReadTarget::Pinned(object), 1024).await.is_ok());
        reader.close().await.unwrap();
        drop((reader, recovered, confirmed, complete, pages));
        writer.close().await.unwrap();
        database.close().await.unwrap();
    });
}
