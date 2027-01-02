use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::write::publication_tests::Memory;

#[derive(Default)]
struct Store {
    memory: Memory,
    puts: AtomicUsize,
    gets: AtomicUsize,
    transferred: AtomicUsize,
    put_error: Option<ObjectError>,
    read_error: Option<ObjectError>,
}

impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read_bounded(target, limit).await?.into_object()
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        assert_eq!(limit, 5);
        if let Some(error) = &self.read_error {
            return Err(error.clone());
        }
        let result = self.memory.read_bounded(target, limit).await?;
        if let BoundedRead::Object(object) = &result {
            self.transferred
                .fetch_add(object.bytes.len(), Ordering::Relaxed);
        }
        Ok(result)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let stored = self.memory.put(key, bytes, condition).await;
        match &self.put_error {
            Some(error) => Err(error.clone()),
            None => stored,
        }
    }

    async fn close(&self) {}
}

impl Store {
    fn counts(&self) -> (usize, usize, usize) {
        (
            self.puts.load(Ordering::Relaxed),
            self.gets.load(Ordering::Relaxed),
            self.transferred.load(Ordering::Relaxed),
        )
    }

    async fn publish(&self) -> Result<ObjectIdentity, ControlError> {
        let bounds = ControlBounds {
            attempts: 3,
            io_timeout: Duration::from_secs(1),
        };
        immutable(
            self,
            key(),
            bytes(b"short"),
            &bounds,
            Instant::now() + Duration::from_secs(5),
        )
        .await
    }
}

fn key() -> ObjectKey {
    ObjectKey::new("catalog/snapshot").unwrap()
}

fn bytes(value: &[u8]) -> ObjectBytes {
    ObjectBytes::new(value.to_vec(), value.len()).unwrap()
}

#[tokio::test]
async fn immutable_collisions_read_at_most_the_proposed_length() {
    let mut failures = Vec::new();
    for value in [
        b"shor".to_vec(),
        b"short".to_vec(),
        b"other".to_vec(),
        vec![1; 6],
        vec![1; 1005],
    ] {
        let store = Store::default();
        let existing = store
            .memory
            .put(key(), bytes(&value), WriteCondition::IfAbsent)
            .await
            .unwrap();
        let result = store.publish().await;
        let count = if value.len() > 5 {
            assert!(matches!(
                store.memory.read(ReadTarget::Latest(key()), 5).await,
                Err(ObjectError::ResourceExhausted)
            ));
            0
        } else {
            value.len()
        };
        assert_eq!(store.counts(), (1, 1, count));
        if value == b"short" {
            assert_eq!(result.unwrap(), existing);
        } else if !matches!(result, Err(ControlError::Conflict(_))) {
            failures.push((value.len(), result));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[tokio::test]
async fn allocation_failure_is_not_a_length_mismatch() {
    let store = Store {
        read_error: Some(ObjectError::ResourceExhausted),
        ..Default::default()
    };
    store
        .memory
        .put(key(), bytes(b"short"), WriteCondition::IfAbsent)
        .await
        .unwrap();
    assert!(matches!(
        store.publish().await,
        Err(ControlError::Object(ObjectError::ResourceExhausted))
    ));
    assert_eq!(store.counts(), (1, 1, 0));
}

fn ambiguous_write() -> ObjectError {
    ObjectError::Unclassified {
        writing: true,
        reason: "lost reply".into(),
    }
}

#[tokio::test]
async fn unclassified_write_confirms_matching_object_once() {
    let store = Store {
        put_error: Some(ambiguous_write()),
        ..Default::default()
    };
    let result = store.publish().await;
    assert_eq!(
        result.unwrap(),
        store
            .memory
            .read(ReadTarget::Latest(key()), 5)
            .await
            .unwrap()
            .identity
    );
    assert_eq!(store.counts(), (1, 1, 5));
}

#[tokio::test]
async fn unclassified_write_stays_unknown_without_confirmation() {
    let store = Store {
        put_error: Some(ambiguous_write()),
        read_error: Some(ObjectError::NotFound),
        ..Default::default()
    };
    let result = store.publish().await;
    assert!(
        matches!(result, Err(ControlError::OutcomeUnknown { .. })),
        "{result:?}"
    );
    assert_eq!(store.counts(), (1, 3, 0));
}

#[tokio::test]
async fn ambiguous_put_cannot_hide_a_proven_longer_collision() {
    let store = Store {
        put_error: Some(ObjectError::OutcomeUnknown("lost reply".into())),
        ..Default::default()
    };
    store
        .memory
        .put(key(), bytes(b"longer"), WriteCondition::IfAbsent)
        .await
        .unwrap();
    let result = store.publish().await;
    assert!(
        matches!(result, Err(ControlError::Conflict(_))),
        "{result:?}"
    );
    assert_eq!(store.counts(), (1, 1, 0));
}
