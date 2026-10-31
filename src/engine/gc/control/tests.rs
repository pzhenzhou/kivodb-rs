use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Semaphore;

use super::*;
use crate::object_store::ObjectVersion;

struct Store {
    current: Mutex<Option<Object>>,
    writes: AtomicUsize,
    lose_response: AtomicBool,
    block: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
impl Default for Store {
    fn default() -> Self {
        Self {
            current: Mutex::new(None),
            writes: AtomicUsize::new(0),
            lose_response: AtomicBool::new(false),
            block: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let object = self
            .current
            .lock()
            .unwrap()
            .clone()
            .ok_or(ObjectError::NotFound)?;
        assert_eq!(target.key(), &object.identity.key);
        if object.bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        Ok(object)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let attempt = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
        if self.block.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        let mut current = self.current.lock().unwrap();
        let matches = match condition {
            WriteCondition::IfAbsent => current.is_none(),
            WriteCondition::IfVersion(version) => current
                .as_ref()
                .is_some_and(|current| current.identity.version == version),
        };
        if !matches {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key,
            version: ObjectVersion(attempt.to_string()),
            length: bytes.len() as u64,
            sha256: object_store::digest(bytes.as_slice()),
        };
        *current = Some(Object {
            identity: identity.clone(),
            bytes,
        });
        if self.lose_response.swap(false, Ordering::SeqCst) {
            return Err(ObjectError::OutcomeUnknown("lost receipt".into()));
        }
        Ok(identity)
    }

    async fn close(&self) {}
}
fn snapshot() -> ObjectIdentity {
    ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/gc/snapshot/one").unwrap(),
        version: ObjectVersion("v1".into()),
        length: 10,
        sha256: [1; 32],
    }
}
fn prepare(store: Arc<Store>, parent: Option<&ConfirmedRoot>) -> Publication<Store> {
    Publication::prepare(
        store,
        parent,
        "database".into(),
        "owner".into(),
        snapshot(),
        8192,
        Retained::new(()),
    )
    .unwrap()
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn gc_control_lost_reply_restart_and_stale_condition() {
    let store = Arc::new(Store::default());
    assert!(matches!(
        load(store.as_ref(), "database", 8192, deadline()).await,
        Err(EngineError::Object(ObjectError::NotFound))
    ));
    store.lose_response.store(true, Ordering::SeqCst);
    let mut initial = prepare(store.clone(), None);
    assert!(matches!(
        initial.finish(deadline()).await,
        Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
    ));
    assert!(initial.join().await.is_err());
    let recovered = load(store.as_ref(), "database", 8192, deadline())
        .await
        .unwrap();
    assert_eq!(recovered.revision().value(), 1);
    let confirmed = initial.finish(deadline()).await.unwrap();
    assert_eq!(confirmed.identity, recovered.identity);
    assert_eq!(
        store.writes.load(Ordering::SeqCst),
        1,
        "read resolves lost reply without another CAS"
    );
    initial.join().await.unwrap();
    let mut next = prepare(store.clone(), Some(&confirmed));
    let mut stale = prepare(store.clone(), Some(&confirmed));
    let next = next.finish(deadline()).await.unwrap();
    assert_eq!(next.revision().value(), 2);
    assert!(matches!(
        stale.finish(deadline()).await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    // This fixture intentionally prepared identical bytes. Reading those bytes
    // confirms the same state; a different fence must never be adopted.
    assert_eq!(
        stale.finish(deadline()).await.unwrap().identity,
        next.identity
    );
    let mut wrong_owner = Publication::prepare(
        store.clone(),
        Some(&confirmed),
        "database".into(),
        "other-owner".into(),
        snapshot(),
        8192,
        Retained::new(()),
    )
    .unwrap();
    assert!(wrong_owner.finish(deadline()).await.is_err());
    assert!(matches!(
        wrong_owner.finish(deadline()).await,
        Err(EngineError::Conflict { .. })
    ));
    assert!(
        load(store.as_ref(), "other-database", 8192, deadline())
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn gc_control_cancellation_retains_active_request_and_lease() {
    let store = Arc::new(Store::default());
    store.block.store(true, Ordering::SeqCst);
    let lease = Arc::new(());
    let weak = Arc::downgrade(&lease);
    let mut publication = Publication::prepare(
        store.clone(),
        None,
        "database".into(),
        "owner".into(),
        snapshot(),
        8192,
        Retained::from_arc(lease),
    )
    .unwrap();
    {
        let operation = publication.finish(deadline());
        tokio::pin!(operation);
        tokio::select! {
            _ = &mut operation => panic!("blocked request completed"),
            permit = store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    assert!(
        weak.upgrade().is_some(),
        "cancelled observer does not release accepted bytes"
    );
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
    assert!(matches!(
        publication.finish(Instant::now()).await,
        Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
    ));
    store.release.add_permits(1);
    let confirmed = publication.finish(deadline()).await.unwrap();
    assert_eq!(confirmed.revision().value(), 1);
    assert_eq!(
        store.writes.load(Ordering::SeqCst),
        1,
        "resume joins the original request"
    );
    publication.join().await.unwrap();
    drop(publication);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn gc_control_rejects_corruption_unknown_format_and_metadata_loss() {
    let store = Arc::new(Store::default());
    let confirmed = prepare(store.clone(), None)
        .finish(deadline())
        .await
        .unwrap();
    let original = store.current.lock().unwrap().clone().unwrap();
    for (field, value) in [
        ("format", serde_json::json!("kivodb.gc-current/2")),
        ("revision", serde_json::json!("01")),
        ("revision", serde_json::json!("18446744073709551616")),
        ("revision", serde_json::json!(1)),
        ("revision", serde_json::json!("0")),
        ("fence", serde_json::json!("")),
        ("foreign", serde_json::json!(1)),
    ] {
        let mut json: serde_json::Value =
            serde_json::from_slice(original.bytes.as_slice()).unwrap();
        json[field] = value;
        let bytes = ObjectBytes::new(serde_json::to_vec(&json).unwrap(), 8192).unwrap();
        let mut changed = original.clone();
        changed.identity.length = bytes.len() as u64;
        changed.identity.sha256 = object_store::digest(bytes.as_slice());
        changed.bytes = bytes;
        *store.current.lock().unwrap() = Some(changed);
        assert!(
            load(store.as_ref(), "database", 8192, deadline())
                .await
                .is_err(),
            "invalid {field}"
        );
    }
    *store.current.lock().unwrap() = Some(original.clone());
    assert!(
        load(store.as_ref(), "database", 1, deadline())
            .await
            .is_err()
    );
    let mut changed = original;
    changed.identity.sha256[0] ^= 1;
    *store.current.lock().unwrap() = Some(changed);
    assert!(
        load(store.as_ref(), "database", 8192, deadline())
            .await
            .is_err()
    );
    *store.current.lock().unwrap() = None;
    assert!(
        load(store.as_ref(), "database", 8192, deadline())
            .await
            .is_err()
    );
    assert!(
        Publication::prepare(
            store.clone(),
            Some(&confirmed),
            "other".into(),
            "owner".into(),
            snapshot(),
            8192,
            Retained::new(())
        )
        .is_err()
    );
    assert!(
        Publication::prepare(
            store,
            None,
            "database".into(),
            "owner".into(),
            snapshot(),
            1,
            Retained::new(())
        )
        .is_err()
    );
}
