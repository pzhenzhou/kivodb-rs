//! Abrupt child-process exits bypass Drop at protocol boundaries. This proves
//! process restart behavior, not power-loss durability of the test object store.
mod ordinal;

use std::sync::Mutex;

use super::publication_tests::configured;
use super::tests::{batch, until};
use super::*;
use crate::api::{CheckpointTracker, IndexTracker, OperationState, OperationTracker, Writer};
use crate::catalog::{CreateOptions, MetadataObjects, TableSpec};
use crate::common::config::KivoConfig;
use crate::database::Database;
use crate::object_store::*;
use crate::wal::TableHistory;

#[derive(serde::Serialize, serde::Deserialize)]
struct Stored {
    identity: ObjectIdentity,
    bytes: Vec<u8>,
}
pub(crate) struct Disk {
    root: std::path::PathBuf,
    gate: Mutex<()>,
}
impl Disk {
    pub(crate) fn new(root: &std::path::Path) -> Arc<Self> {
        Arc::new(Self {
            root: root.join("objects"),
            gate: Mutex::new(()),
        })
    }

    fn load(&self, key: &ObjectKey) -> Result<Stored, ObjectError> {
        let bytes = std::fs::read(self.root.join(key.as_str())).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                ObjectError::NotFound
            } else {
                ObjectError::Transient(e.to_string())
            }
        })?;
        serde_json::from_slice(&bytes).map_err(|e| ObjectError::Corruption(e.to_string()))
    }
}
impl MetadataObjects for Disk {
    fn supports_pinned_range(&self) -> bool {
        true
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<bytes::Bytes, ObjectError> {
        if end <= start || end > pin.length || end - start > limit as u64 {
            return Err(ObjectError::ResourceExhausted);
        }
        let read = self
            .read(ReadTarget::Pinned(pin.clone()), pin.length as usize)
            .await?;
        Ok(bytes::Bytes::copy_from_slice(
            &read.bytes.as_slice()[start as usize..end as usize],
        ))
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read_bounded(target, limit).await?.into_object()
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        let _gate = self.gate.lock().unwrap();
        let s = self.load(target.key())?;
        if let ReadTarget::Pinned(expected) = &target
            && expected != &s.identity
        {
            return Err(ObjectError::PreconditionFailed);
        }
        if s.identity.length != s.bytes.len() as u64 || s.identity.sha256 != digest(&s.bytes) {
            return Err(ObjectError::Corruption("test object digest".into()));
        }
        if s.bytes.len() > limit {
            return Ok(BoundedRead::ExceedsLimit);
        }
        Ok(BoundedRead::Object(Object {
            identity: s.identity,
            bytes: ObjectBytes::new(s.bytes, limit)?,
        }))
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let _gate = self.gate.lock().unwrap();
        let old = match self.load(&key) {
            Ok(s) => Some(s.identity),
            Err(ObjectError::NotFound) => None,
            Err(e) => return Err(e),
        };
        let valid = match condition {
            WriteCondition::IfAbsent => old.is_none(),
            WriteCondition::IfVersion(v) => old.is_some_and(|s| s.version == v),
        };
        if !valid {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(crate::common::identity::fresh_id()),
            length: bytes.len() as u64,
            sha256: digest(bytes.as_slice()),
        };
        let s = Stored {
            identity: identity.clone(),
            bytes: bytes.as_slice().to_vec(),
        };
        let path = self.root.join(key.as_str());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let temporary = path.with_extension("pending");
        std::fs::write(&temporary, serde_json::to_vec(&s).unwrap()).unwrap();
        std::fs::File::open(&temporary).unwrap().sync_all().unwrap();
        std::fs::rename(temporary, &path).unwrap();
        std::fs::File::open(path.parent().unwrap())
            .unwrap()
            .sync_all()
            .unwrap();
        Ok(identity)
    }

    async fn close(&self) {}
}
async fn create(db: &Database<Disk>) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"crash","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let r = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&r.identity).unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_crash_child() {
    let Ok(root) = std::env::var("KIVO_RECOVERY_CHILD") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let c: KivoConfig =
        serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    let id: TableHistory =
        serde_json::from_slice(&std::fs::read(root.join("identity.json")).unwrap()).unwrap();
    let db = Database::open(Disk::new(&root), c, "db".into())
        .await
        .unwrap();
    let t = db.writer(&id).unwrap();
    let target = t.watermarks().unwrap().committed().clone();
    t.await_indexed(target).await.unwrap();
    if root.join("ordinal").exists() {
        ordinal::crash_publish(&t).await;
        panic!("ordinal crash hook not reached");
    }
    t.request_maintenance().unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    panic!("crash hook not reached");
}
pub(in crate::write) async fn crash_on_open(
    dir: &tempfile::TempDir,
    c: &KivoConfig,
    id: &TableHistory,
    point: &'static str,
) {
    std::fs::write(
        dir.path().join("config.json"),
        serde_json::to_vec(c).unwrap(),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("identity.json"),
        serde_json::to_vec(id).unwrap(),
    )
    .unwrap();
    let root = dir.path().to_owned();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "write::recovery_tests::recovery_crash_child",
                "--nocapture",
            ])
            .env("KIVO_RECOVERY_CHILD", root)
            .env("KIVO_RECOVERY_CRASH", point)
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(status.code(), Some(86), "{point}");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_restart_windows_preserve_remote_baseline_full_results_and_tail() {
    for point in [
        "before_cas",
        "after_cas",
        "before_marker",
        "after_marker",
        "after_directory_sync",
        "after_shard_registration",
        "after_install",
        "before_reclaim",
        "after_reclaim",
        "during_replay",
        "before_finish",
        "after_finish",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.retry_interval = Duration::from_millis(20);
        let objects = Disk::new(dir.path());
        let db = Database::initialize(objects.clone(), c.clone(), "db".into())
            .await
            .unwrap();
        let t = create(&db).await;
        let first = t.put(batch(vec![8, 8])).await.unwrap();
        t.await_indexed(first.commit_point()).await.unwrap();
        let is_recovery = point.ends_with("finish") || point == "during_replay";
        if is_recovery {
            t.request_maintenance().unwrap();
            t.await_checkpointed(first.commit_point()).await.unwrap();
            until(|| t.maintenance_sample().reclaimed_through == 1).await;
            t.put(batch(vec![9])).await.unwrap();
            t.put(batch(vec![10])).await.unwrap();
        }
        let id = t.identity().clone();
        db.close().await.unwrap();
        crash_on_open(&dir, &c, &id, point).await;
        let reopened = Database::open(objects, c, "db".into()).await.unwrap();
        let t = reopened.writer(&id).unwrap();
        let p = t.watermarks().unwrap();
        assert_eq!(
            p.checkpointed().csn,
            u64::from(point != "before_cas"),
            "{point}"
        );
        assert_eq!(
            p.committed().csn,
            if is_recovery { 3 } else { 1 },
            "{point}"
        );
        assert!(
            matches!(t.resolve_operation(first.operation).await.unwrap().state, OperationState::Committed(r) if r.result.original == first.original)
        );
        t.await_indexed(p.committed().clone()).await.unwrap();
        assert_eq!(
            t.put(batch(vec![10])).await.unwrap().original.csn,
            p.committed().csn + 1
        );
        reopened.close().await.unwrap();
    }
}

impl crate::storage::analytics::file_write::DataObjects for Disk {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: crate::object_store::VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(
            key,
            ObjectBytes::new(bytes.bytes().as_slice().to_vec(), usize::MAX)?,
            WriteCondition::IfAbsent,
        )
        .await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        let object = self.read(ReadTarget::Latest(key), usize::MAX).await?;
        if object.identity.length != length || object.identity.sha256 != sha256 {
            return Err(ObjectError::Corruption("fixture data identity".into()));
        }
        Ok(object.identity)
    }

    fn version_bytes(&self) -> usize {
        32
    }
}

mod revision_limit;

pub(crate) mod classification;
