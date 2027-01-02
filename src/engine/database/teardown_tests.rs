//! Service-owned shutdown, including failed startup and crash recovery.
use std::fs;
use std::path::Path;
use std::sync::atomic::Ordering;

use super::*;
use crate::common::identity::fresh_id;
use crate::write::publication_tests::{Memory, configured};

async fn failed_close(poison: bool) {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    for name in ["first_table", "second_table"] {
        let spec=serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"})).unwrap();
        db.catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: name.into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
    }
    let probe = &db.inner.executors.probe;
    if poison {
        db.inner.lifecycle.poison_tables();
    } else {
        probe.fail_writer.store(true, Ordering::Relaxed);
    }
    let error = db.close().await.err().unwrap();
    assert_eq!(
        *probe.shutdown.lock().unwrap(),
        ["queries", "writer", "writer", "retirement", "wal", "cache"],
        "{error:?}"
    );
    assert!(matches!(error, CatalogError::RecoveryRequired(_)));
    Database::open(store, config, "db".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_with_poisoned_tables() {
    failed_close(true).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_with_writer_failure() {
    failed_close(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_unwinds_before_cache_close() {
    let store = Arc::new(Memory::default());
    let original = tempfile::tempdir().unwrap();
    Database::initialize(store.clone(), configured(&original), "db".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.resolve_resources().unwrap();
    let runtimes = RuntimeSet::new(&cfg).unwrap();
    let probe = runtimes.clone_executors().probe;
    let (send, recv) = oneshot::channel();
    runtimes.spawn_startup(move |rt| async move {
        let result = Database::boot(
            RuntimeObjects::new(store).unwrap(),
            cfg,
            "db".into(),
            Startup::Initialize,
            Readers::Explicit(Arc::new(crate::write::recovery::UnavailableRecoverySource)),
            None,
            rt,
        )
        .await;
        send.send(result.is_err()).unwrap();
    });
    assert!(recv.await.unwrap());
    assert_eq!(
        *probe.shutdown.lock().unwrap(),
        ["queries", "retirement", "wal", "cache"]
    );
}

const MARKER: &str = ".kivodb-checkpoint-build-v1";
fn mark(path: &Path, db: &str) {
    fs::write(
        path.join(MARKER),
        format!("{db}\n{}", path.file_name().unwrap().to_str().unwrap()),
    )
    .unwrap();
}
#[test]
fn crash_in_build() {
    let Some(path) = std::env::var_os("KIVO_M3_BUILD") else {
        return;
    };
    let path = Path::new(&path);
    let stage = std::env::var("KIVO_M3_STAGE").unwrap();
    match stage.as_str() {
        "empty" | "partial" => {
            fs::create_dir(path).unwrap();
            if stage == "partial" {
                fs::write(path.join(MARKER), b"db\n").unwrap();
            }
        }
        "marked" | "scratch" => {
            let permit = Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap();
            let mut build = crate::checkpoint::build::Directory::reserved(path.to_owned(), permit);
            build.create("db").unwrap();
            if stage == "scratch" {
                for name in [
                    "assign-0.arrow".to_string(),
                    "mapping-0.bin".into(),
                    "compaction-evidence.bin".into(),
                    format!("sort-{}.arrow", fresh_id()),
                    format!("pk-change-{}.arrow", fresh_id()),
                ] {
                    fs::write(path.join(name), b"partial").unwrap();
                }
            }
        }
        _ => unreachable!(),
    }
    std::process::exit(73);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sweep_only_owned_checkpoint_builds() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let cfg = configured(&dir);
    let store = Arc::new(Memory::default());
    Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let root = Path::new(&cfg.checkpoint.directory);
    fs::create_dir_all(root).unwrap();
    let mut keep = vec![];
    let mut remove = vec![];
    for stage in ["empty", "partial", "marked", "scratch"] {
        let path = root.join(fresh_id());
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!(
                    "{}::crash_in_build",
                    module_path!().split_once("::").unwrap().1
                ),
            ])
            .env("KIVO_M3_BUILD", &path)
            .env("KIVO_M3_STAGE", stage)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        if matches!(stage, "marked" | "scratch") {
            remove.push(path)
        } else {
            keep.push(path)
        }
    }
    let mut sentinels = Vec::new();
    let mut links = Vec::new();
    for name in [
        "gc",
        "exact",
        "unknown",
        "foreign",
        "mismatched",
        "linked",
        "link_marker",
        "unmarked",
    ] {
        let path = root.join(if matches!(name, "gc" | "exact") {
            name.into()
        } else {
            fresh_id()
        });
        fs::create_dir_all(&path).unwrap();
        match name {
            "foreign" => mark(&path, "other"),
            "mismatched" => fs::write(path.join(MARKER), format!("db\n{}", fresh_id())).unwrap(),
            "linked" => {
                mark(&path, "db");
                links.push((path.join("assign-0.arrow"), keep[0].clone()));
            }
            "link_marker" => links.push((path.join(MARKER), keep[1].clone())),
            _ => {
                if name == "unknown" {
                    mark(&path, "db");
                }
                fs::write(path.join("sentinel"), b"keep").unwrap();
                sentinels.push(path.join("sentinel"));
            }
        }
        keep.push(path);
    }
    let mut sibling_files = Vec::new();
    for ext in ["ipc", "vortex", "encoded"] {
        let path = root.join(fresh_id());
        fs::create_dir(&path).unwrap();
        mark(&path, "db");
        let name = path.join(format!("{}.{ext}", fresh_id()));
        fs::write(&name, b"sibling").unwrap();
        fs::write(path.join("assign-0.arrow"), b"keep").unwrap();
        sibling_files.push(name);
    }
    links.push((root.join(fresh_id()), keep[0].clone()));
    for (link, target) in &links {
        symlink(target, link).unwrap();
    }
    for _ in 0..2 {
        Database::open(store.clone(), cfg.clone(), "db".into())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        for (link, target) in &links {
            assert_eq!(fs::read_link(link).unwrap(), *target);
        }
        for path in &sentinels {
            assert_eq!(fs::read(path).unwrap(), b"keep");
        }
        for name in &sibling_files {
            let parent = name.parent().unwrap();
            assert!(name.is_file(), "{name:?}");
            assert_eq!(fs::read(name).unwrap(), b"sibling");
            assert_eq!(fs::read(parent.join("assign-0.arrow")).unwrap(), b"keep");
            assert_eq!(
                fs::read_to_string(parent.join(MARKER)).unwrap(),
                format!("db\n{}", parent.file_name().unwrap().to_str().unwrap())
            );
        }
        assert!(keep.iter().all(|p| p.exists()));
        assert!(remove.iter().all(|p| !p.exists()), "{remove:?}");
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sweep_reports_directory_io_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    let store = Arc::new(Memory::default());
    Database::initialize(store.clone(), cfg.clone(), "db".into())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let file = dir.path().join("file");
    fs::write(&file, b"keep").unwrap();
    cfg.checkpoint.directory = file.join("builds").to_string_lossy().into_owned();
    assert!(matches!(
        Database::open(store, cfg, "db".into()).await,
        Err(CatalogError::LocalStorage(_))
    ));
    assert_eq!(fs::read(file).unwrap(), b"keep");
}
