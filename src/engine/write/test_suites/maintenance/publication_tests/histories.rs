//! A CREATE owns a private WAL history until the catalog decides its fate.
use super::*;
use crate::catalog::{CatalogError, CreateOptions, DdlReceipt, DropOptions};
use crate::database::Database;
use crate::write::recovery_tests::Disk;

async fn create<O: MetadataObjects>(
    db: &Database<O>,
    name: &str,
) -> Result<DdlReceipt, CatalogError> {
    let spec = serde_json::from_value(serde_json::json!({
        "name": name, "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]}, "primary_key":"pk"
    }))
    .unwrap();
    db.catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: name.into(),
                if_not_exists: false,
            },
        )
        .await
}

fn directories(config: &KivoConfig) -> usize {
    std::fs::read_dir(std::path::Path::new(&config.wal.dir).join("histories"))
        .unwrap()
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_creates_release_history_and_bootstrap_before_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.wal.max_open_logs = 2;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    *memory.upload_failure.lock().unwrap() = Some(ObjectError::Authorization("blocked".into()));
    for index in 0..4 {
        assert!(create(&db, &format!("failed_{index}")).await.is_err());
        assert_eq!(directories(&cfg), 0);
        assert_eq!(db.test_history_slots(), 2);
    }
    *memory.upload_failure.lock().unwrap() = None;
    let registry = db.test_protection();
    memory.before_current.arm(CheckpointPhase::Publish);
    *memory.current_put_error.lock().unwrap() =
        Some(ObjectError::Authorization("catalog CAS".into()));
    let pending = tokio::spawn({
        let db = db.clone();
        async move { create(&db, "rejected").await }
    });
    until(|| memory.before_current.entered.load(Ordering::Acquire)).await;
    let before = registry.capture().unwrap();
    assert_eq!(registry.test_authorities(), 1);
    assert_eq!(db.test_history_slots(), 1);
    memory.before_current.release.notify_one();
    assert!(pending.await.unwrap().is_err());
    assert_eq!(registry.test_authorities(), 0);
    assert!(!registry.epoch_matches(before.epoch).unwrap());
    let after = registry.capture().unwrap();
    assert_eq!(before.roots, after.roots);
    assert_eq!(before.heads, after.heads);
    assert_eq!(directories(&cfg), 0);
    let active = create(&db, "healthy").await.unwrap();
    db.close().await.unwrap();

    let key = crate::authority::current_key(&active.identity).unwrap();
    let saved = memory.objects.lock().unwrap().remove(&key).unwrap();
    assert!(
        Database::open(memory.clone(), cfg.clone(), "db".into())
            .await
            .is_err()
    );
    assert_eq!(
        directories(&cfg),
        1,
        "failed restore must keep the empty active WAL"
    );
    memory.objects.lock().unwrap().insert(key, saved);
    let reopened = Database::open(memory, cfg.clone(), "db".into())
        .await
        .unwrap();
    assert!(reopened.writer(&active.identity).is_ok());
    create(&reopened, "after_restart").await.unwrap();
    assert_eq!(directories(&cfg), 2);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_create_keeps_wal_and_delayed_tombstone_holds_permit() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.wal.max_open_logs = 2;
    cfg.catalog.drop_retention = Duration::from_secs(3600);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    memory.mode.store(1, Ordering::Release);
    assert!(matches!(
        create(&db, "uncertain").await,
        Err(CatalogError::OutcomeUnknown { .. })
    ));
    assert_eq!(directories(&cfg), 1);
    assert_eq!(db.test_history_slots(), 1);
    memory.mode.store(0, Ordering::Release);
    let receipt = db.catalog().resolve_ddl("uncertain".into()).await.unwrap();
    assert!(db.writer(&receipt.identity).is_ok());
    db.catalog()
        .drop_table(
            "uncertain",
            DropOptions {
                operation_id: "drop".into(),
                if_exists: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(db.test_history_slots(), 1);
    db.close().await.unwrap();
    let db = Database::open(memory, cfg.clone(), "db".into())
        .await
        .unwrap();
    assert_eq!(db.test_history_slots(), 1);
    create(&db, "next").await.unwrap();
    assert_eq!(db.test_history_slots(), 0);
    assert!(matches!(
        create(&db, "full").await,
        Err(CatalogError::ResourceExhausted)
    ));
    assert_eq!(directories(&cfg), 2);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_reconciles_unpublished_history_at_each_durable_boundary() {
    if let Some(root) = std::env::var_os("KIVO_ABANDON_CHILD") {
        let root = std::path::PathBuf::from(root);
        let cfg =
            serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
        let db = Database::open(Disk::new(&root), cfg, "db".into())
            .await
            .unwrap();
        let _ = create(&db, "orphan").await;
        panic!("crash point not reached");
    }
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.wal.max_open_logs = 1;
    let db = Database::initialize(Disk::new(dir.path()), cfg.clone(), "db".into())
        .await
        .unwrap();
    db.close().await.unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        serde_json::to_vec(&cfg).unwrap(),
    )
    .unwrap();
    for point in [
        "after_history_publish",
        "before_abandon_rename",
        "after_abandon_rename",
        "after_history_publish",
        "after_abandon_sync",
    ] {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","write::publication_tests::histories::restart_reconciles_unpublished_history_at_each_durable_boundary"])
            .env("KIVO_ABANDON_CHILD",dir.path())
            .env("KIVO_RECOVERY_CRASH",point).status().unwrap();
        assert_eq!(status.code(), Some(86), "{point}");
        assert_eq!(directories(&cfg), 1);
        if point == "after_abandon_rename" {
            let db = Database::open(Disk::new(dir.path()), cfg.clone(), "db".into())
                .await
                .unwrap();
            assert_eq!(directories(&cfg), 0);
            db.close().await.unwrap();
        }
    }
    let db = Database::open(Disk::new(dir.path()), cfg.clone(), "db".into())
        .await
        .unwrap();
    assert_eq!(directories(&cfg), 0);
    create(&db, "healthy").await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_orphan_fails_startup_before_any_abandonment() {
    use crate::wal::{WalStorage, WalStore};
    for invalid in ["nonempty", "retired", "mismatched"] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = configured(&dir);
        cfg.wal.max_open_logs = 2;
        cfg.catalog.drop_retention = Duration::ZERO;
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(memory.clone(), cfg.clone(), "db".into())
            .await
            .unwrap();
        let empty_catalog = memory.objects.lock().unwrap().clone();
        create(&db, "empty").await.unwrap();
        if invalid == "nonempty" {
            let live = create(&db, "live").await.unwrap();
            let writer = db.writer(&live.identity).unwrap();
            writer.put(batch(vec![1])).await.unwrap();
        } else if invalid == "retired" {
            create(&db, "gone").await.unwrap();
            db.catalog()
                .drop_table(
                    "gone",
                    DropOptions {
                        operation_id: "drop".into(),
                        if_exists: false,
                    },
                )
                .await
                .unwrap();
            until(|| db.test_history_slots() == 1).await;
        }
        db.close().await.unwrap();
        if invalid == "mismatched" {
            let store = WalStore::open(cfg.wal.clone(), "db".into()).unwrap();
            let mut original = store.histories().unwrap().pop().unwrap();
            original.identity.history_id = "different".into();
            store
                .create_history(original.identity, original.initial_schema)
                .unwrap();
            store.close().unwrap();
        }
        // A fenced catalog that names neither log must not authorize a
        // partial cleanup when the other history cannot be explained.
        *memory.objects.lock().unwrap() = empty_catalog;
        let result = Database::open(memory, cfg.clone(), "db".into()).await;
        let Err(CatalogError::Corruption(reason)) = result else {
            panic!("expected orphan corruption for {invalid}");
        };
        assert!(reason.contains("orphan WAL"), "{reason}");
        assert_eq!(directories(&cfg), 2, "{invalid}");
    }
}
