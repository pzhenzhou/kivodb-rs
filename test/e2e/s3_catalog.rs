//! Run explicitly against the isolated SeaweedFS fixture. No shell probe can
//! substitute for these production Rust adapter and Catalog calls.
#[path = "support/proxy.rs"]
#[allow(dead_code)] // Shared with the analytics library e2e scenarios.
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

#[path = "gc_snapshot.rs"]
mod gc_snapshot;

#[path = "analytics_files.rs"]
mod analytics_files;

#[path = "ranges.rs"]
mod ranges;
