//! Cache boundaries use real foyer tiers and deterministic query ownership.
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use foyer::Code;
use futures_util::{FutureExt, poll};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::file::SegmentSpec;
use vortex::io::VortexReadAt;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

use super::store::{CacheValue, StoreKey};
use super::{CacheKey, FileSegments, ReadCache};
use crate::common::config::{KivoConfig, ReadRetryConfig};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::{
    MetadataObjects, ObjectBytes, ObjectError, ObjectKey, RetryQuota, WriteCondition,
};
use crate::query::objects::{FileReader, QueryReads, ReadRetry};
use crate::query::snapshot::QuerySnapshot;
use crate::query::{QueryService, base_tests, error, tests};
use crate::storage::analytics::read::ObjectRangeSource;
use crate::storage::analytics::{FileState, ObjectKind, ObjectRef};
use crate::write::publication_tests::Memory;

fn reads() -> QueryReads {
    QueryReads {
        source: Arc::new(ObjectRangeSource::new(Arc::new(Memory::default()))),
        registration: tests::registration(),
        retry: Arc::new(ReadRetry::new(ReadRetryConfig::default(), Arc::default())),
        concurrency: 1,
    }
}

pub(super) fn object(bytes: &[u8]) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            "rust-analytics-1/checkpoint/cache/data-0".into(),
            "v1".into(),
            bytes.len() as u64,
            crate::object_store::digest(bytes),
            ObjectKind::Data,
        )
        .unwrap(),
    )
}

#[test]
fn store_key_round_trip_uses_content_not_location() {
    let first = object(&[1, 2, 3]);
    let second = ObjectRef::new(
        "rust-analytics-1/checkpoint/other/data-0".into(),
        "v2".into(),
        first.length(),
        *first.digest(),
        ObjectKind::Data,
    )
    .unwrap();
    let key = StoreKey::new(&first, 1, 7);
    assert_eq!(key, StoreKey::new(&second, 1, 7));
    assert_ne!(key, StoreKey::new(&second, 1, 8));
    assert_ne!(key, StoreKey::new(&second, 3, 7));
    let mut bytes = Vec::new();
    key.encode(&mut bytes).unwrap();
    assert_eq!(bytes.len(), 45);
    assert_eq!(key, StoreKey::decode(&mut Cursor::new(bytes)).unwrap());
}

pub(crate) async fn clear(service: &QueryService) {
    service.registry.drained().await;
    service.cache.store.clear().await;
}

fn remove_decoded_objects(service: &QueryService, object: &ObjectRef) {
    for key in [
        CacheKey::SelectionPages { object },
        CacheKey::Visible { object },
        CacheKey::Bloom { object },
    ] {
        service.cache.store.remove(&key.stored());
    }
}

pub(crate) async fn corrupt_disk_object(
    service: &QueryService,
    object: &ObjectRef,
    memory: &Memory,
) {
    let key = CacheKey::Object { object }.stored();
    remove_decoded_objects(service, object);
    let value = memory.objects.lock().unwrap()[&ObjectKey::new(object.key()).unwrap()]
        .bytes
        .as_slice()
        .to_vec();
    service.cache.store.corrupt_disk_entry(key, value).await;
}

pub(crate) fn inject_backend_error(service: &QueryService, object: &ObjectRef) {
    remove_decoded_objects(service, object);
    service
        .cache
        .store
        .inject_error(CacheKey::Object { object }.stored());
}

pub(crate) fn remove_object(service: &QueryService, object: &ObjectRef) {
    remove_decoded_objects(service, object);
    service
        .cache
        .store
        .remove(&CacheKey::Object { object }.stored());
}

pub(crate) async fn contains_object(service: &QueryService, object: &ObjectRef) -> bool {
    let key = CacheKey::Object { object }.stored();
    service.cache.store.memory(&key).is_some()
        || service
            .cache
            .store
            .disk(&key, object.length())
            .await
            .is_some()
}

/// Hold actual copied cache buffers across replacement by foreground reads.
pub(crate) fn hold_capacity(service: &QueryService, headroom: usize) -> Vec<arrow_array::ArrayRef> {
    use arrow_array::{ArrayRef, StringArray};
    use datafusion::execution::memory_pool::MemoryConsumer;

    use super::columns::{ColumnKey, PhysicalColumn};
    use super::store::CacheKey as StoredKey;
    let store = &service.cache.store;
    let pool = service.memory.view(
        "cache pressure".into(),
        service.config.query.max_query_memory_bytes,
    );
    let staging = MemoryConsumer::new("cache pressure copy").register(&pool);
    let payload = (store.entry_limit() / 2).max(1);
    let mut held = Vec::new();
    for block in 0..store.capacity.saturating_sub(headroom).div_ceil(payload) {
        let array: ArrayRef = Arc::new(StringArray::from(vec!["p".repeat(payload)]));
        let key = ColumnKey {
            sparse: None,
            digest: [91; 32],
            length: 1,
            schema: [92; 32],
            block: block as u64,
            field: 1,
            path: Vec::new(),
            nested: Vec::new(),
            target: arrow_schema::DataType::Utf8,
        };
        let mut column = PhysicalColumn::new(&pool, &staging);
        assert!(column.append(&array, store.entry_limit()).unwrap());
        let column = store
            .publish_column(StoredKey::Column(Arc::new(key)), column)
            .unwrap();
        held.push(column.pin_part(0).unwrap());
    }
    held
}

pub(crate) fn usage(service: &QueryService) -> usize {
    service.cache.store.usage()
}

struct Hold {
    entered: Semaphore,
    release: Semaphore,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }
}

struct HeldSegment {
    object: Arc<ObjectRef>,
    reads: QueryReads,
    hold: Option<Arc<Hold>>,
}

impl SegmentSource for HeldSegment {
    fn request(&self, _: SegmentId) -> SegmentFuture {
        let object = self.object.clone();
        let reads = self.reads.clone();
        let hold = self.hold.clone();
        async move {
            let buffer = FileReader::new(object.clone(), reads)
                .read_at(0, object.length() as usize, Alignment::none())
                .await?;
            if let Some(hold) = hold {
                hold.entered.add_permits(1);
                hold.release.acquire().await.unwrap().forget();
            }
            Ok(buffer)
        }
        .boxed()
    }
}

struct SegmentFixture {
    cache: Arc<ReadCache>,
    memory: Arc<Memory>,
    object: Arc<ObjectRef>,
    model: Vec<u8>,
}

async fn segment_fixture() -> SegmentFixture {
    segment_fixture_disk(None).await
}

async fn segment_fixture_disk(dir: Option<&std::path::Path>) -> SegmentFixture {
    let model: Vec<u8> = (0..128).map(|v| v ^ 13).collect();
    let memory = Arc::new(Memory::default());
    let pin = memory
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/cache/data-0").unwrap(),
            ObjectBytes::new(model.clone(), model.len()).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let object = Arc::new(
        ObjectRef::new(
            pin.key.as_str().into(),
            pin.version.0,
            pin.length,
            pin.sha256,
            ObjectKind::Data,
        )
        .unwrap(),
    );
    let mut config = KivoConfig::default();
    config.query.cache.disk_bytes = if let Some(dir) = dir {
        config.wal.dir = dir.display().to_string();
        64 << 20
    } else {
        0
    };
    let cache = Arc::new(ReadCache::new(&config, Handle::current()));
    cache.open().await.unwrap();
    cache.ready().await;
    SegmentFixture {
        cache,
        memory,
        object,
        model,
    }
}

fn segment_reader(
    cache: &Arc<ReadCache>,
    memory: &Arc<Memory>,
    object: &Arc<ObjectRef>,
    model: &[u8],
    hold: Option<Arc<Hold>>,
) -> FileSegments {
    let reads = QueryReads {
        source: Arc::new(ObjectRangeSource::new(memory.clone())),
        retry: Arc::new(ReadRetry::new(
            ReadRetryConfig::default(),
            Arc::new(RetryQuota::default()),
        )),
        registration: tests::registration(),
        concurrency: 1,
    };
    let pool: Arc<dyn MemoryPool> = reads.registration.memory().clone();
    FileSegments::new(
        cache.file(object.clone()),
        Arc::new(HeldSegment {
            object: object.clone(),
            reads: reads.clone(),
            hold,
        }),
        FileReader::new(object.clone(), reads.clone()),
        reads,
        vec![SegmentSpec {
            offset: 0,
            length: model.len() as u32,
            alignment: Alignment::none(),
        }]
        .into(),
        vec![crc32c::crc32c(model)].into(),
        Arc::new(MemoryConsumer::new("cache test").register(&pool)),
    )
}

#[tokio::test(start_paused = true)]
async fn c3_two_queries_share_one_origin_segment() {
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let hold = Hold::new();
    let leader = segment_reader(&cache, &memory, &object, &model, Some(hold.clone()));
    let waiter = segment_reader(&cache, &memory, &object, &model, None);
    let mut first = leader.request(0.into());
    tokio::select! {
        result = &mut first => panic!("leader completed before release: {result:?}"),
        entered = hold.entered.acquire() => entered.unwrap().forget(),
    }
    let mut second = waiter.request(0.into());
    tokio::select! {
        result = &mut second => panic!("waiter did not join flight: {result:?}"),
        _ = cache.flights.waiter_entered.notified() => {},
    }
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    hold.release.add_permits(1);
    assert_eq!(
        first.await.unwrap().as_host_opt().unwrap().as_slice(),
        model
    );
    assert_eq!(
        second.await.unwrap().as_host_opt().unwrap().as_slice(),
        model
    );
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    cache.close().await;
}

#[tokio::test(start_paused = true)]
async fn c4_cancelled_leader_hands_off_to_live_waiter() {
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let hold = Hold::new();
    let leader = segment_reader(&cache, &memory, &object, &model, Some(hold.clone()));
    let waiter = segment_reader(&cache, &memory, &object, &model, None);
    let mut first = leader.request(0.into());
    tokio::select! {
        result = &mut first => panic!("leader completed before release: {result:?}"),
        entered = hold.entered.acquire() => entered.unwrap().forget(),
    }
    let mut second = waiter.request(0.into());
    tokio::select! {
        result = &mut second => panic!("waiter did not join flight: {result:?}"),
        _ = cache.flights.waiter_entered.notified() => {},
    }
    leader.reads.registration.cancel();
    assert!(matches!(
        error::from_vortex(first.await.unwrap_err()),
        EngineError::Cancelled
    ));
    assert_eq!(
        second.await.unwrap().as_host_opt().unwrap().as_slice(),
        model
    );
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 2);
    assert!(!waiter.reads.registration.is_cancelled());
    cache.close().await;
}

#[tokio::test(start_paused = true)]
async fn whole_object_other_errors_are_not_evicted_or_retried() {
    let dir = tempfile::tempdir().unwrap();
    let SegmentFixture {
        cache,
        object,
        model,
        ..
    } = segment_fixture_disk(Some(dir.path())).await;
    let key = CacheKey::Object { object: &object }.stored();
    cache
        .store
        .inject_bytes(key, CacheValue::Bytes(ByteBuffer::from(model.clone())));
    assert!(cache.store.flush_bytes().await > 0);
    let calls = AtomicUsize::new(0);
    let outcome = cache
        .object(
            &object,
            &reads(),
            |_| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(ByteBuffer::from(model.clone()))
            },
            |_| {
                Err::<(), _>(EngineError::ResourceExhausted {
                    resource: "test decoder",
                })
            },
        )
        .await;
    assert!(matches!(
        outcome,
        Err(EngineError::ResourceExhausted {
            resource: "test decoder"
        })
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(cache.store.disk(&key, object.length()).await.is_some());
    cache.store.remove(&key);
    let _ = cache
        .object(
            &object,
            &reads(),
            |_| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(ByteBuffer::from(model.clone()))
            },
            |_| {
                Err::<(), _>(EngineError::ResourceExhausted {
                    resource: "test decoder",
                })
            },
        )
        .await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(cache.store.memory(&key).is_none());
    cache.close().await;
}

#[tokio::test]
async fn c5_capacity_measures_retained_bytes_not_entry_count() {
    let mut config = KivoConfig::default();
    config.query.cache.memory_bytes = 8192;
    config.query.cache.disk_bytes = 0;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;
    let mut keys = Vec::new();
    for number in 0..4096u32 {
        let bytes: Vec<_> = (0..32)
            .map(|offset| (number.wrapping_add(offset) % 251) as u8)
            .collect();
        let object = object(&bytes);
        let key = StoreKey::new(&object, 1, number);
        cache
            .store
            .inject_bytes(key, CacheValue::Bytes(ByteBuffer::from(bytes)));
        assert!(cache.store.memory(&key).is_none());
        cache.store.admit(
            key,
            CacheValue::Visible(super::Metadata::new(None, 32, cache.store.backing.clone())),
        );
        keys.push(key);
    }
    let retained: usize = keys
        .iter()
        .filter_map(|key| cache.store.memory(key))
        .map(|value| value.weight())
        .sum();
    assert!(retained > 0);
    assert!(
        retained <= config.query.cache.memory_bytes as usize,
        "retained={retained}"
    );
    assert!(cache.store.usage() >= retained);
    assert!(cache.store.usage() <= 8192);
    cache.close().await;
}

#[tokio::test]
async fn bloom_cache_rejects_corrupt_bytes_and_wrong_object_kind() {
    use crate::format::zonemap::bloom;

    let dir = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = dir.path().to_str().unwrap().into();
    config.query.cache.memory_bytes = 1 << 20;
    config.query.cache.disk_bytes = 256 << 20;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;

    let memory = Arc::new(Memory::default());
    let mut bytes = bloom::encode(1, [Ok(vec![42])], 4096).unwrap();
    let data = object(&bytes);
    let pin = memory
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/cache/bloom-0").unwrap(),
            ObjectBytes::new(bytes.clone(), bytes.len()).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let object = Arc::new(
        ObjectRef::new(
            pin.key.as_str().into(),
            pin.version.0,
            pin.length,
            pin.sha256,
            ObjectKind::Bloom,
        )
        .unwrap(),
    );
    let reads = QueryReads {
        source: Arc::new(ObjectRangeSource::new(memory.clone())),
        ..reads()
    };
    let pool: Arc<dyn MemoryPool> = reads.registration.memory().clone();
    let charge = || MemoryConsumer::new("test Bloom").register(&pool);
    let decoded = CacheKey::Bloom { object: &object }.stored();
    let raw = CacheKey::Object { object: &object }.stored();

    // Store a valid Foyer entry whose contents differ from the pinned digest.
    bytes[0] ^= 1;
    cache
        .store
        .inject_bytes(raw, CacheValue::Bytes(ByteBuffer::from(bytes)));
    assert!(cache.store.flush_bytes().await > 0);
    assert!(cache.store.memory(&raw).is_none());
    assert!(
        cache
            .bloom(&object, &reads, &charge())
            .await
            .unwrap()
            .0
            .may_contain(&[42])
    );
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    assert!(cache.store.memory(&decoded).is_some());
    memory.ranges.lock().unwrap().requests.clear();
    cache.store.clear().await;

    memory.ranges.lock().unwrap().flip_next = 2;
    assert!(matches!(
        cache.bloom(&object, &reads, &charge()).await,
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 2);
    assert!(cache.store.memory(&decoded).is_none());
    assert!(cache.store.memory(&raw).is_none());

    let held = charge();
    let (valid, _pin) = cache.bloom(&object, &reads, &held).await.unwrap();
    assert!(valid.may_contain(&[42]));
    let sample = cache.sample();
    assert!(matches!(
        cache.bloom(&data, &reads, &charge()).await,
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(cache.sample(), sample);
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 3);

    cache.store.remove(&decoded);
    assert!(valid.may_contain(&[42]));
    assert_eq!(held.size(), 0);
    cache.store.flush_bytes().await;
    let before = cache.bloom_decodes();
    let (replacement, _) = cache.bloom(&object, &reads, &charge()).await.unwrap();
    assert_eq!(cache.bloom_decodes(), before + 1);
    assert!(!Arc::ptr_eq(&valid, &replacement));
    assert_eq!(
        cache.sample().hit_bytes[1] - sample.hit_bytes[1],
        object.length()
    );
    cache.close().await;
}

#[tokio::test]
async fn disk_bytes_round_trip_and_format_error_propagates() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = dir.path().to_str().unwrap().into();
    config.query.cache.memory_bytes = crate::common::config::FLOOR_CACHE_BYTES;
    config.query.cache.disk_bytes = 256 << 20;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;
    let model: Vec<_> = (0..2048).map(|n| (n % 251) as u8).collect();
    let object = object(&model);
    let calls = AtomicUsize::new(0);
    let fetch = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(ByteBuffer::from(model.clone()))
    };
    let decode = |bytes: &ByteBuffer| {
        if bytes.as_slice() == model {
            Ok(bytes.clone())
        } else {
            Err(failure::corrupt("test bytes"))
        }
    };
    cache
        .object(&object, &reads(), |_| fetch(), decode)
        .await
        .unwrap();
    assert!(cache.store.flush_bytes().await > 0);
    let key = CacheKey::Object { object: &object }.stored();
    assert!(cache.store.memory(&key).is_none());
    assert_eq!(
        cache
            .object(&object, &reads(), |_| fetch(), decode)
            .await
            .unwrap()
            .as_slice(),
        model
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(cache.sample().hit_bytes[1], model.len() as u64);
    let mut corrupt = model.clone();
    corrupt[0] ^= 1;
    cache
        .store
        .inject_bytes(key, CacheValue::Bytes(ByteBuffer::from(corrupt)));
    cache.store.flush_bytes().await;
    assert!(cache.store.memory(&key).is_none());
    assert_eq!(
        cache
            .object(&object, &reads(), |_| fetch(), decode)
            .await
            .unwrap()
            .as_slice(),
        model
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    cache.store.flush_bytes().await;
    assert!(cache.store.disk(&key, object.length()).await.is_some());
    cache.close().await;
    drop(cache);

    let reopened = ReadCache::new(&config, Handle::current());
    reopened.open().await.unwrap();
    reopened.ready().await;
    assert_eq!(
        reopened
            .object(&object, &reads(), |_| fetch(), decode)
            .await
            .unwrap()
            .as_slice(),
        model
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(reopened.sample().hit_bytes[1], model.len() as u64);
    assert!(matches!(
        reopened.store.memory(&key),
        Some(CacheValue::Verified(_))
    ));
    reopened.close().await;
}

#[tokio::test(start_paused = true)]
async fn waiter_cancellation_does_not_cancel_origin_owner() {
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let hold = Hold::new();
    let leader = segment_reader(&cache, &memory, &object, &model, Some(hold.clone()));
    let waiter = segment_reader(&cache, &memory, &object, &model, None);
    let mut first = leader.request(0.into());
    tokio::select! {
        result = &mut first => panic!("leader completed before release: {result:?}"),
        entered = hold.entered.acquire() => entered.unwrap().forget(),
    }
    let mut second = waiter.request(0.into());
    tokio::select! {
        result = &mut second => panic!("waiter did not join flight: {result:?}"),
        _ = cache.flights.waiter_entered.notified() => {},
    }
    waiter.reads.registration.cancel();
    assert!(matches!(
        error::from_vortex(second.await.unwrap_err()),
        EngineError::Cancelled
    ));
    hold.release.add_permits(1);
    assert_eq!(
        first.await.unwrap().as_host_opt().unwrap().as_slice(),
        model
    );
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    cache.close().await;
}

#[tokio::test(start_paused = true)]
async fn non_cancelled_origin_error_is_shared_without_new_read() {
    let flights = super::flight::Flights::default();
    let object = object(&[1]);
    let key = CacheKey::Object { object: &object }.stored();
    let hold = Semaphore::new(0);
    let calls = AtomicUsize::new(0);
    let registration = tests::registration();
    let mut first = Box::pin(flights.read(key, &registration, || async {
        calls.fetch_add(1, Ordering::Relaxed);
        hold.acquire().await.unwrap().forget();
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    }));
    assert!(poll!(&mut first).is_pending());
    let mut second = Box::pin(flights.read(key, &registration, || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(ByteBuffer::from(vec![1]))
    }));
    assert!(poll!(&mut second).is_pending());
    hold.add_permits(1);
    for result in [first.await, second.await] {
        assert!(matches!(
            result,
            Err(EngineError::Object(ObjectError::PreconditionFailed))
        ));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

pub(crate) async fn shared_footer(service: &QueryService, memory: Arc<Memory>, file: &FileState) {
    use vortex::file::OpenOptionsSessionExt;
    use vortex::io::runtime::tokio::TokioRuntime;

    use crate::storage::segment_checksum;

    let cache = &service.cache;
    cache.ready().await;
    let object = file.data().data();
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let reads = QueryReads {
        source: Arc::new(ObjectRangeSource::new(memory.clone())),
        retry: Arc::new(ReadRetry::new(
            ReadRetryConfig::default(),
            Arc::new(RetryQuota::default()),
        )),
        registration: tests::registration(),
        concurrency: 1,
    };
    let other = QueryReads {
        registration: tests::registration(),
        ..reads.clone()
    };
    let hold = Hold::new();
    let fetch = |reads| {
        let session = session.clone();
        async move {
            let opened = session
                .open_options()
                .with_file_size(object.length())
                .open_read(FileReader::new(object.clone(), reads))
                .await
                .map_err(error::from_vortex)?;
            let checksums = segment_checksum::checksums(&opened).map_err(error::from_vortex)?;
            Ok(super::CachedFooter {
                bytes: 0,
                pins: None,
                _pin: None,
                footer: opened.footer().clone(),
                checksums,
            })
        }
    };
    let owner = reads.registration.clone();
    let waiter = other.registration.clone();
    let mut first = Box::pin(cache.open_footer(object, &owner, || async {
        let footer = fetch(reads).await?;
        hold.entered.add_permits(1);
        hold.release.acquire().await.unwrap().forget();
        Ok(footer)
    }));
    tokio::select! {
        result = &mut first => panic!("footer owner completed before release: {result:?}"),
        entered = hold.entered.acquire() => entered.unwrap().forget(),
    }
    let before = memory.ranges.lock().unwrap().requests.len();
    assert!(before > 0);
    let mut second = Box::pin(cache.open_footer(object, &waiter, || fetch(other)));
    tokio::select! {
        result = &mut second => panic!("footer waiter did not join: {result:?}"),
        _ = cache.footer_flights.waiter_entered.notified() => {},
    }
    hold.release.add_permits(1);
    let first = first.await.unwrap();
    let second = second.await.unwrap();
    assert!(Arc::ptr_eq(
        first.footer.segment_map(),
        second.footer.segment_map()
    ));
    assert!(Arc::ptr_eq(&first.checksums, &second.checksums));
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), before);
}

/// Wait until disk-tier recovery has published the cache tiers.
pub(crate) async fn ready(service: &QueryService) {
    service.cache.ready().await;
}

fn whole(bytes: &ByteBuffer) -> Result<Vec<u8>, EngineError> {
    Ok(bytes.as_slice().to_vec())
}

// Recovery runs in the background: lookups miss and admissions are skipped
// until it publishes the tiers. The paused clock turns a wait into a timeout.
#[tokio::test(start_paused = true)]
async fn lookups_do_not_wait_for_cache_recovery() {
    let mut config = KivoConfig::default();
    config.query.cache.disk_bytes = 0;
    let cache = ReadCache::new(&config, Handle::current());
    let gate = cache.store.hold_recovery();
    cache.open().await.unwrap();
    let model = vec![7u8; 64];
    let object = object(&model);
    let calls = AtomicUsize::new(0);
    let fetch = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(ByteBuffer::from(model.clone()))
    };
    for _ in 0..2 {
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            cache.object(&object, &reads(), |_| fetch(), whole),
        )
        .await
        .expect("a lookup must not wait for recovery")
        .unwrap();
        assert_eq!(read, model);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(cache.sample().hit_bytes, [0, 0]);
    gate.add_permits(1);
    cache.ready().await;
    for _ in 0..2 {
        assert_eq!(
            cache
                .object(&object, &reads(), |_| fetch(), whole)
                .await
                .unwrap(),
            model
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(cache.sample().hit_bytes, [model.len() as u64, 0]);
    cache.close().await;
}

#[tokio::test]
async fn close_joins_cache_recovery() {
    let mut config = KivoConfig::default();
    config.query.cache.disk_bytes = 0;
    let cache = ReadCache::new(&config, Handle::current());
    let gate = cache.store.hold_recovery();
    cache.open().await.unwrap();
    let close = cache.close();
    tokio::pin!(close);
    assert!(poll!(close.as_mut()).is_pending());
    gate.add_permits(1);
    close.await;
    cache.ready().await;
}

pub(crate) async fn flush_bytes(service: &QueryService) -> usize {
    service.registry.drained().await;
    service.cache.store.flush_bytes().await
}

/// Observe every admission, including a corrupt first attempt that a later one could overwrite.
pub(crate) async fn checked_segment_admissions(
    service: &QueryService,
    snapshot: QuerySnapshot,
    memory: Arc<Memory>,
    file: &FileState,
) -> Vec<RecordBatch> {
    use vortex::file::OpenOptionsSessionExt;
    use vortex::io::runtime::tokio::TokioRuntime;

    use crate::storage::segment_checksum;
    let receiver = service.cache.store.observe_admissions();
    let batches = base_tests::e7(service, snapshot, memory.clone(), 1)
        .await
        .unwrap();
    let object = file.data().data();
    let bytes = memory.objects.lock().unwrap()[&ObjectKey::new(object.key()).unwrap()]
        .bytes
        .as_slice()
        .to_vec();
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let opened = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes.clone()))
        .unwrap();
    service.cache.store.flush_bytes().await;
    let admitted: Vec<_> = receiver.try_iter().collect();
    assert!(!admitted.is_empty());
    for admission in admitted {
        let spec = opened
            .footer()
            .segment_map()
            .iter()
            .enumerate()
            .find_map(|(id, spec)| {
                (CacheKey::Segment {
                    object,
                    segment: SegmentId::from(id as u32),
                }
                .stored()
                    == admission.key)
                    .then_some(spec)
            })
            .expect("admitted key must be a segment of the data object");
        let expected =
            &bytes[spec.offset as usize..(spec.offset + u64::from(spec.length)) as usize];
        assert_eq!(
            admission.bytes.as_slice(),
            expected,
            "unverified bytes entered cache"
        );
        let Some(CacheValue::Bytes(cached)) = service
            .cache
            .store
            .disk(&admission.key, expected.len() as u64)
            .await
        else {
            panic!("validated segment missing");
        };
        assert_eq!(cached.as_slice(), expected);
    }
    service.cache.store.stop_observing();
    batches
}

#[tokio::test]
async fn warm_uploaded_respects_expired_deadline() {
    use std::time::Duration;

    use super::CacheWarmer;
    use crate::object_store::ObjectBytes;
    use crate::storage::analytics::ObjectKind;
    use crate::storage::analytics::file_write::ObjectCacheWarm;

    let dir = tempfile::tempdir().unwrap();
    let SegmentFixture {
        cache,
        object,
        model,
        ..
    } = segment_fixture_disk(Some(dir.path())).await;
    let receiver = cache.store.observe_admissions();
    let warmer = CacheWarmer(cache.clone());
    let expired = tokio::time::Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap_or_else(tokio::time::Instant::now);
    let len = model.len();
    warmer
        .warm(
            object.clone(),
            ObjectKind::Bloom,
            ObjectBytes::new(model.clone(), len).unwrap(),
            Some(expired),
        )
        .await;
    assert_eq!(receiver.try_iter().count(), 0);

    warmer
        .warm(
            object,
            ObjectKind::Bloom,
            ObjectBytes::new(model, len).unwrap(),
            Some(tokio::time::Instant::now() + Duration::from_secs(5)),
        )
        .await;
    assert_eq!(receiver.try_iter().count(), 1);
    cache.store.stop_observing();
    cache.close().await;
}

#[tokio::test]
async fn disk_disabled_verified_ram_hits_skip_crc_until_eviction() {
    use crate::storage::segment_checksum;

    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let reader = segment_reader(&cache, &memory, &object, &model, None);
    segment_checksum::VERIFIED_BYTES
        .scope(std::cell::Cell::new(0), async {
            let first = reader.request(0.into()).await.unwrap();
            assert_eq!(first.as_host_opt().unwrap().as_slice(), model.as_slice());
            let verified = segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get);
            assert_eq!(verified, model.len() as u64);
            let second = reader.request(0.into()).await.unwrap();
            assert_eq!(second.as_host_opt().unwrap().as_slice(), model.as_slice());
            assert_eq!(
                segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get),
                verified
            );
            cache.store.remove(
                &CacheKey::Segment {
                    object: &object,
                    segment: 0.into(),
                }
                .stored(),
            );
            let third = reader.request(0.into()).await.unwrap();
            assert_eq!(third.as_host_opt().unwrap().as_slice(), model.as_slice());
            assert_eq!(
                segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get),
                verified * 2
            );
        })
        .await;
    cache.close().await;
}

/// Preserve immutable metadata while cooling Arrow blocks.
pub(crate) async fn clear_columns(service: &QueryService) {
    service
        .cache
        .store
        .remove_if(|value| matches!(value, super::store::CacheValue::Column(_)))
        .await;
}

pub(crate) async fn clear_verified(service: &QueryService) {
    service
        .cache
        .store
        .remove_if(|value| matches!(value, super::store::CacheValue::Verified(_)))
        .await;
}

#[path = "lease_tests.rs"]
mod lease_tests;

pub(crate) use lease_tests::{occupy_verified, reload_displaced};

#[tokio::test]
async fn flight_re_elects_after_query_local_failure() {
    let object = object(&[1]);
    let mut broken = Vec::new();
    for key in [
        CacheKey::Footer { object: &object },
        CacheKey::Bloom { object: &object },
        CacheKey::Segment {
            object: &object,
            segment: SegmentId::from(0_u32),
        },
    ] {
        let key = key.stored();
        for cancel in [false, true] {
            let flights = super::flight::Flights::default();
            let owner = tests::registration();
            let follower = tests::registration();
            let hold = Semaphore::new(0);
            let calls = AtomicUsize::new(0);
            let mut first = Box::pin(flights.read(key, &owner, || async {
                calls.fetch_add(1, Ordering::Relaxed);
                hold.acquire().await.unwrap().forget();
                if cancel {
                    return Err(EngineError::Cancelled);
                }
                MemoryConsumer::new("owner")
                    .register(owner.memory())
                    .try_grow(2 << 20)
                    .map_err(error::from_datafusion)?;
                Ok(0)
            }));
            assert!(poll!(&mut first).is_pending());
            let mut next = Box::pin(flights.read(key, &follower, || async {
                calls.fetch_add(1, Ordering::Relaxed);
                MemoryConsumer::new("follower")
                    .register(follower.memory())
                    .try_grow(64)
                    .map_err(error::from_datafusion)?;
                Ok(1)
            }));
            assert!(poll!(&mut next).is_pending());
            flights.waiter_entered.notified().await;
            hold.add_permits(1);
            assert!(matches!(
                (cancel, first.await),
                (true, Err(EngineError::Cancelled))
                    | (
                        false,
                        Err(EngineError::ResourceExhausted {
                            resource: "query memory"
                        })
                    )
            ));
            let result = next.await;
            let count = calls.load(Ordering::Relaxed);
            if !matches!(result, Ok(1)) || count != 2 {
                broken.push((cancel, result, count));
            }
        }
    }
    assert!(broken.is_empty(), "{broken:?}");
}

#[tokio::test]
async fn media_capacity_real_device_drains_before_exact_borrows() {
    use crate::resources::volume::Volumes;
    let dir = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = dir.path().display().to_string();
    config.checkpoint.directory = dir.path().join("work").display().to_string();
    config.resources.local_disk_space = Some(2 << 30);
    config.resources.memory_limit = Some(512 << 20);
    config.resolve_resources().unwrap();
    config.query.cache.disk_bytes = 256 << 20;
    let capacity = (2 << 30) - config.wal.max_disk_bytes - config.installation_disk_bytes();
    let volumes = Volumes::new(&config).unwrap();
    let exact = volumes.exact.unwrap();
    assert!(Arc::ptr_eq(&exact, volumes.cache.as_ref().unwrap()));
    let cache = ReadCache::with_volume(&config, Handle::current(), volumes.cache);
    cache.open().await.unwrap();
    cache.ready().await;
    assert!(cache.store.can_demote());
    let charge = exact.reserve(0).unwrap();
    assert!(charge.resize(capacity).is_err());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while charge.resize(capacity).is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(capacity > 512 << 20);
    assert!(!cache.store.can_demote());
    assert!(exact.reserve(1).is_err());
    let path = dir
        .path()
        .join(&config.query.cache.disk_dir)
        .join("kivodb-device");
    let files = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .collect::<Vec<_>>();
    assert!(!files.is_empty() && files.iter().all(|bytes| *bytes == 0));
    cache.close().await;
}

#[tokio::test]
async fn media_capacity_poisoned_volume_fails_cache_open() {
    use crate::resources::volume::Volumes;

    let dir = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = dir.path().display().to_string();
    config.resources.local_disk_space = Some(2 << 30);
    config.resources.memory_limit = Some(512 << 20);
    config.resolve_resources().unwrap();
    let volume = Volumes::new(&config).unwrap().cache.unwrap();
    volume.poison_for_test();
    let cache = ReadCache::with_volume(&config, Handle::current(), Some(volume));
    let result = cache.open().await;
    cache.close().await;
    assert!(matches!(
        result,
        Err(crate::domain::error::EngineError::ComponentFailed {
            component: "local disk",
            ..
        })
    ));
}
