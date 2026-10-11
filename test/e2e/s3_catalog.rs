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
            let base = view.resident_base().unwrap();
            assert_eq!(base.primary.len(), 2);
            assert!(base.primary.values().any(|row| row.stamp.mutation_ordinal == 1));
            assert!(matches!(writer.resolve_operation(put.operation).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 3));
            let dropped = reopened.catalog().drop_table("records",kivodb::catalog::DropOptions {operation_id:"drop_records".into(),if_exists:false}).await.unwrap();
            assert_eq!(dropped.identity,Some(receipt.identity.clone()));
            assert!(matches!(writer.read_view(),Err(EngineError::Dropped)));
            reopened.close().await.unwrap();
            assert_eq!(view.resident_base().unwrap().primary.len(),2);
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
