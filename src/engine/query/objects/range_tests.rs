//! The object adapter preserves retry categories and exact request identity.
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::{QueryReads, ReadRetry};
use crate::common::config::ReadRetryConfig;
use crate::domain::error::EngineError;
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget,
    RetryQuota, WriteCondition,
};
use crate::query::tests;
use crate::storage::analytics::read::{
    ObjectRangeSource, RangeSource, ReadCancellation, ReadError, ReadRequest,
};
use crate::storage::analytics::{ByteRange, ObjectKind, ObjectRef};
use crate::write::publication_tests::Memory;

#[derive(Debug, PartialEq, Eq)]
struct Call {
    pin: ObjectIdentity,
    range: Range<u64>,
    limit: usize,
}
#[derive(Default)]
struct State {
    calls: Vec<Call>,
    failures: VecDeque<ObjectError>,
}
#[derive(Default)]
struct Scripted {
    state: Mutex<State>,
}
impl MetadataObjects for Scripted {
    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        let failure = {
            let mut state = self.state.lock().unwrap();
            state.calls.push(Call {
                pin: pin.clone(),
                range: start..end,
                limit,
            });
            state.failures.pop_front()
        };
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(Bytes::from((start as u8..end as u8).collect::<Vec<_>>()))
    }

    async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
        Err(ObjectError::Unsupported(
            "whole read in Range fixture".into(),
        ))
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("put in Range fixture".into()))
    }

    async fn close(&self) {}
}

struct WholeOnly;
impl MetadataObjects for WholeOnly {
    async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
        Err(ObjectError::Unsupported("fixture whole read".into()))
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("fixture put".into()))
    }

    async fn close(&self) {}
}

#[tokio::test(start_paused = true)]
async fn b1_2_object_range_source_preserves_retry_class_and_identity() {
    let store = Arc::new(Scripted::default());
    let source = Arc::new(ObjectRangeSource::new(store.clone()));
    let object = Arc::new(
        ObjectRef::new(
            "rust-analytics-1/checkpoint/test/data-0".into(),
            "v1".into(),
            16,
            [1; 32],
            ObjectKind::Data,
        )
        .unwrap(),
    );
    let range = ByteRange::new(4, 5, object.length()).unwrap();
    let reads = QueryReads {
        source: source.clone(),
        retry: Arc::new(ReadRetry::new(
            ReadRetryConfig {
                attempts: 3,
                total: Duration::from_secs(60),
                backoff_base: Duration::from_millis(1),
                backoff_max: Duration::from_millis(2),
            },
            Arc::new(RetryQuota::default()),
        )),
        registration: tests::registration(),
        concurrency: 1,
    };
    store
        .state
        .lock()
        .unwrap()
        .failures
        .push_back(ObjectError::Transient("503".into()));
    let bytes = reads.read(&object, range).await.unwrap();
    assert_eq!(bytes.as_ref(), (4..9).collect::<Vec<u8>>());
    {
        let state = store.state.lock().unwrap();
        assert_eq!(state.calls.len(), 2);
        assert_eq!(state.calls[0], state.calls[1]);
        let call = &state.calls[0];
        assert_eq!(call.range, 4..9);
        assert_eq!(call.limit, 5);
        assert_eq!(call.pin.key.as_str(), object.key());
        assert_eq!(call.pin.version.0, object.version());
        assert_eq!(call.pin.length, object.length());
        assert_eq!(&call.pin.sha256, object.digest());
    }
    store
        .state
        .lock()
        .unwrap()
        .failures
        .push_back(ObjectError::Corruption("bad object".into()));
    assert!(matches!(
        reads.read(&object, range).await,
        Err(EngineError::Object(ObjectError::Corruption(_)))
    ));
    assert_eq!(store.state.lock().unwrap().calls.len(), 3);
    let mut request = ReadRequest {
        object: object.clone(),
        range,
        input_bytes: 4,
        output_bytes: 5,
        deadline: Instant::now() + Duration::from_secs(60),
        cancellation: ReadCancellation::default(),
    };
    assert!(matches!(
        source.read(request.clone()).await,
        Err(ReadError::Object(ObjectError::ResourceExhausted))
    ));
    request.input_bytes = 5;
    request.cancellation.cancel();
    assert!(matches!(
        source.read(request).await,
        Err(ReadError::Cancelled)
    ));
    assert_eq!(store.state.lock().unwrap().calls.len(), 3);
    let unsupported = ObjectRangeSource::new(Arc::new(WholeOnly));
    assert!(matches!(
        unsupported
            .read(ReadRequest {
                object: object.clone(),
                range,
                input_bytes: 5,
                output_bytes: 5,
                deadline: Instant::now() + Duration::from_secs(60),
                cancellation: ReadCancellation::default(),
            })
            .await,
        Err(ReadError::Object(ObjectError::Unsupported(_)))
    ));
    // A slice keeps the ObjectRef even after both the request and reader go away.
    let weak = Arc::downgrade(&object);
    let slice = bytes.slice(1..3);
    drop(bytes);
    drop(object);
    drop(reads);
    assert!(weak.upgrade().is_some());
    drop(slice);
    assert!(weak.upgrade().is_none());
}

#[tokio::test(start_paused = true)]
async fn b1_2_memory_missing_and_conflict_are_terminal() {
    let store = Arc::new(Memory::default());
    let model: Vec<u8> = (0..16).collect();
    let pin = store
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/memory/data-0").unwrap(),
            ObjectBytes::new(model.clone(), model.len()).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let object = Arc::new(
        ObjectRef::new(
            pin.key.as_str().into(),
            pin.version.0.clone(),
            pin.length,
            pin.sha256,
            ObjectKind::Data,
        )
        .unwrap(),
    );
    let reads = QueryReads {
        source: Arc::new(ObjectRangeSource::new(store.clone())),
        retry: Arc::new(ReadRetry::new(
            ReadRetryConfig {
                attempts: 3,
                total: Duration::from_secs(60),
                backoff_base: Duration::from_millis(1),
                backoff_max: Duration::from_millis(2),
            },
            Arc::new(RetryQuota::default()),
        )),
        registration: tests::registration(),
        concurrency: 1,
    };
    let replacement: Vec<u8> = model.iter().map(|byte| byte ^ 0xff).collect();
    store
        .put(
            pin.key.clone(),
            ObjectBytes::new(replacement, model.len()).unwrap(),
            WriteCondition::IfVersion(pin.version.clone()),
        )
        .await
        .unwrap();
    let range = ByteRange::new(4, 5, object.length()).unwrap();
    assert!(matches!(
        reads.read(&object, range).await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    assert_eq!(store.ranges.lock().unwrap().requests.len(), 1);
    store.objects.lock().unwrap().remove(&pin.key);
    assert!(matches!(
        reads.read(&object, range).await,
        Err(EngineError::Object(ObjectError::Corruption(reason)))
            if reason == "referenced object missing"
    ));
    assert_eq!(store.ranges.lock().unwrap().requests.len(), 2);
}
