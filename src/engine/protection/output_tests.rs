//! Output capability lifetime and admission checks.
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

use super::{Output, Protection, Registry};
use crate::common::config::FileWriteConfig;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::format::ObjectKind;
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion,
    ReadTarget, VerifiedBytes, WriteCondition,
};
use crate::resources::Ledger;
use crate::storage::analytics::file_write::{
    ArtifactBytes, DataObjects, EncodedArtifact, FileWriter,
};

#[test]
fn poisoned_registry_rejects_output_admission() {
    let registry = Arc::new(Registry::default());
    let poisoned = registry.clone();
    assert!(
        std::thread::spawn(move || {
            let _state = poisoned.state.lock().unwrap();
            panic!("inject interrupted protection transition");
        })
        .join()
        .is_err()
    );
    assert!(matches!(
        Output::open(&registry),
        Err(EngineError::ComponentFailed { .. })
    ));
}

#[test]
fn fresh_outputs_cannot_adopt_saved_keys_and_clones_retain_pins() {
    let registry = Arc::new(Registry::default());
    let first = Output::open(&registry).unwrap();
    let pack = first.new_pack().unwrap();
    let second = Output::open(&registry).unwrap();
    assert_ne!(first.publication(), second.publication());
    let other_pack = second.new_pack().unwrap();
    assert_ne!(pack, other_pack);
    let key = ObjectKey::new(format!(
        "rust-analytics-1/checkpoint/{}/data",
        first.publication()
    ))
    .unwrap();
    let similar = ObjectKey::new(format!(
        "rust-analytics-1/checkpoint/{}extra/data",
        first.publication()
    ))
    .unwrap();
    assert!(first.check_key(&similar).is_err());
    first.check_key(&key).unwrap();
    first.check_key(&pack).unwrap();
    assert!(matches!(
        second.check_key(&key),
        Err(EngineError::Conflict { .. })
    ));
    assert!(matches!(
        second.check_key(&pack),
        Err(EngineError::Conflict { .. })
    ));
    let retained = first.clone();
    drop(first);
    assert_eq!(registry.state.lock().unwrap().pins.len(), 4);
    drop(retained);
    assert_eq!(registry.state.lock().unwrap().pins.len(), 2);
    let third = Output::open(&registry).unwrap();
    assert!(third.check_key(&key).is_err());
    assert!(third.check_key(&pack).is_err());
    drop((second, third));
    assert!(registry.state.lock().unwrap().pins.is_empty());
}

#[test]
fn manifest_transport_bytes_retain_output_without_copying() {
    let registry = Arc::new(Registry::default());
    let output = Output::open(&registry).unwrap();
    let original = ObjectBytes::new(vec![1, 2, 3], 3).unwrap();
    let bytes = output.hold_bytes(original.clone()).unwrap();
    assert_eq!(original.as_slice().as_ptr(), bytes.as_slice().as_ptr());
    let transport = bytes.clone();
    drop((output, bytes));
    assert_eq!(registry.state.lock().unwrap().pins.len(), 1);
    drop(transport);
    assert!(registry.state.lock().unwrap().pins.is_empty());
}

struct PausedUpload {
    entered: Semaphore,
    release: Semaphore,
    retained: Mutex<Option<VerifiedBytes>>,
}
impl MetadataObjects for PausedUpload {
    async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
        Err(ObjectError::Unsupported("not used".into()))
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("not used".into()))
    }

    async fn close(&self) {}
}
impl DataObjects for PausedUpload {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        *self.retained.lock().unwrap() = Some(bytes.clone());
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(ObjectIdentity {
            key,
            version: ObjectVersion("confirmed".into()),
            length: bytes.bytes().len() as u64,
            sha256: bytes.sha256(),
        })
    }

    async fn verify_data(
        &self,
        _: ObjectKey,
        _: u64,
        _: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("not used".into()))
    }
}

#[tokio::test]
async fn accepted_upload_and_transport_keep_protection_after_observer_cancellation() {
    upload_lifetime(Observer::Cancel).await;
}

#[tokio::test]
async fn completed_upload_keeps_protection_until_transport_releases_bytes() {
    upload_lifetime(Observer::Wait).await;
}

enum Observer {
    Cancel,
    Wait,
}

async fn upload_lifetime(observer: Observer) {
    let directory = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let registry = Arc::new(Registry::with_ledger(ledger.clone(), Default::default()));
    let output = Output::open(&registry).unwrap();
    let key = output.new_pack().unwrap();
    let store = Arc::new(PausedUpload {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        retained: Mutex::new(None),
    });
    let writer = FileWriter::new(
        store.clone(),
        ledger.clone(),
        FileWriteConfig::default(),
        directory.path().join("files"),
        TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        },
    )
    .unwrap();
    let EncodedArtifact { file, .. } = writer
        .encode_artifact(32, 32, || {
            Ok(ArtifactBytes {
                bytes: vec![7; 32],
                metadata: (),
            })
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    let stale = ObjectKey::new("rust-analytics-1/pack/stale").unwrap();
    assert!(matches!(
        writer.upload_object_owned(
            file.clone(),
            stale,
            ObjectKind::DirectoryPack,
            None,
            Some(output.clone()),
        ),
        Err(EngineError::Conflict { .. })
    ));
    assert_eq!(ledger.used("file upload"), 0);
    assert_eq!(store.entered.available_permits(), 0);
    let pending_upload = writer
        .upload_object_owned(
            file.clone(),
            key.clone(),
            ObjectKind::DirectoryPack,
            None,
            Some(output.clone()),
        )
        .unwrap();
    store.entered.acquire().await.unwrap().forget();
    drop((output, file));
    match observer {
        Observer::Cancel => drop(pending_upload),
        Observer::Wait => {
            store.release.add_permits(1);
            pending_upload.wait().await.unwrap();
        }
    }
    {
        let state = registry.state.lock().unwrap();
        assert!(
            state
                .pins
                .values()
                .any(|pin| matches!(pin, Protection::Key(held) if held == key.as_str()))
        );
        assert_eq!(state.pins.len(), 2);
    }
    if matches!(observer, Observer::Cancel) {
        store.release.add_permits(1);
    }
    // The transport can keep body bytes after the request finishes. That copy
    // owns the pin and quota until the adapter releases it.
    let transport = store.retained.lock().unwrap().take().unwrap();
    assert_eq!(ledger.used("file temporary"), 32);
    assert_eq!(registry.state.lock().unwrap().pins.len(), 2);
    drop(transport);
    writer.close().await.unwrap();
    assert!(registry.state.lock().unwrap().pins.is_empty());
    assert_eq!(ledger.used("file temporary"), 0);
    assert_eq!(ledger.used("file upload"), 0);
}
