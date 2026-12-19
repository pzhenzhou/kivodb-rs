//! The cache cannot change the last-Put model, including persistent deletions.
use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use super::Fixture;
use crate::api::{QueryRequest, Reader, RecordCursor};
use crate::catalog::CatalogError;
use crate::common::config::FLOOR_CACHE_BYTES;
use crate::domain::error::EngineError;
use crate::query::{QuerySnapshot, cache_tests};
use crate::storage::analytics::{ObjectRef, SelectionMode};
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::query_tests::indexed;

async fn populated() -> Fixture {
    populated_with_cache(268_435_456, 0).await
}

async fn populated_with_cache(memory: u64, disk: u64) -> Fixture {
    let mut fixture = Fixture::with_cache(memory, disk).await;
    cache_tests::ready(&fixture.table.inner.service.queries).await;
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    fixture.put(vec![3, 7, 19], 1).await;
    fixture.checkpoint().await;
    assert!(
        fixture
            .files()
            .iter()
            .any(|f| matches!(f.deleted().mode(), SelectionMode::Flat(_)))
    );
    fixture
}

fn deletion(fixture: &Fixture) -> Arc<ObjectRef> {
    fixture
        .files()
        .iter()
        .find_map(|file| match file.deleted().mode() {
            SelectionMode::Flat(object) => Some(object.clone()),
            _ => None,
        })
        .unwrap()
}

fn count(fixture: &Fixture, key: &str) -> usize {
    fixture
        .memory
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.key.as_str() == key)
        .count()
}

// Real read/checkpoint runtimes exercise instance cache ownership and Close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c1_repeat_scan_caches_segments_and_deletions() {
    let fixture = populated_with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    cache_tests::clear(&fixture.table.inner.service.queries).await;
    fixture.reset_reads();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert!(count(&fixture, deletion(&fixture).key()) > 0);
    cache_tests::flush_bytes(&fixture.table.inner.service.queries).await;
    cache_tests::clear_columns(&fixture.table.inner.service.queries).await;
    fixture.reset_reads();
    let cache = fixture.db.cache_sample();
    let scan = fixture.table.read_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let cached = fixture.db.cache_sample();
    let scanned = fixture.table.read_sample();
    assert!(fixture.memory.ranges.lock().unwrap().requests.is_empty());
    let hits: u64 = cached
        .hit_bytes
        .iter()
        .zip(cache.hit_bytes)
        .map(|(after, before)| after - before)
        .sum();
    assert_eq!(hits, scanned.scan_bytes - scan.scan_bytes);
    assert!(hits > deletion(&fixture).length());
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c2a_foyer_disk_corruption_becomes_miss() {
    let fixture = populated_with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let object = deletion(&fixture);
    assert!(cache_tests::flush_bytes(&fixture.table.inner.service.queries).await > 0);
    cache_tests::corrupt_disk_object(
        &fixture.table.inner.service.queries,
        &object,
        &fixture.memory,
    )
    .await;
    fixture.reset_reads();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert_eq!(count(&fixture, object.key()), 1);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c2b_backend_error_becomes_miss() {
    let fixture = populated_with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let object = deletion(&fixture);
    assert!(cache_tests::flush_bytes(&fixture.table.inner.service.queries).await > 0);
    cache_tests::inject_backend_error(&fixture.table.inner.service.queries, &object);
    fixture.reset_reads();
    let before = fixture.db.cache_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert_eq!(count(&fixture, object.key()), 1);
    let after = fixture.db.cache_sample();
    assert_eq!(after.miss_bytes[1] - before.miss_bytes[1], object.length());
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c2d_origin_segment_is_verified_before_admission() {
    let mut fixture = Fixture::with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    cache_tests::clear(&fixture.table.inner.service.queries).await;
    let batches = cache_tests::checked_segment_admissions(
        &fixture.table.inner.service.queries,
        QuerySnapshot::new(fixture.table.read_view().unwrap(), None),
        fixture.memory.clone(),
        &fixture.files()[0],
    )
    .await;
    fixture.check(&batches);
    fixture.reset_reads();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert!(fixture.memory.ranges.lock().unwrap().requests.is_empty());
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c2c_origin_deletion_corruption_is_terminal_after_two_reads() {
    let fixture = populated().await;
    let object = deletion(&fixture);
    cache_tests::remove_object(&fixture.table.inner.service.queries, &object);
    fixture.reset_reads();
    fixture.memory.ranges.lock().unwrap().flip_next = 2;
    let mut cursor = fixture
        .table
        .query(QueryRequest {
            threads: Some(NonZeroUsize::MIN),
            ..indexed("SELECT * FROM base_model")
        })
        .await
        .unwrap();
    let error = loop {
        match cursor.next().await {
            Err(error) => break error,
            Ok(Some(_)) => {}
            Ok(None) => panic!("failure became normal stream end"),
        }
    };
    assert!(
        matches!(error, EngineError::Corruption { ref reason } if reason.contains(object.key())),
        "{error:?}"
    );
    drop(cursor);
    assert_eq!(count(&fixture, object.key()), 2);
    assert!(!cache_tests::contains_object(&fixture.table.inner.service.queries, &object).await);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c5_scan_with_pinned_cache_pressure_keeps_results() {
    let mut fixture = Fixture::with_cache(FLOOR_CACHE_BYTES, 0).await;
    fixture.put((0..2048).collect(), 0).await;
    fixture.checkpoint().await;
    cache_tests::clear(&fixture.table.inner.service.queries).await;
    let _held = cache_tests::hold_capacity(&fixture.table.inner.service.queries, 4096);
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert!(fixture.table.read_sample().scan_bytes > 4096);
    assert!(
        cache_tests::usage(&fixture.table.inner.service.queries)
            <= fixture.config.query.cache.memory_bytes as usize
    );
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c6_missing_disk_directory_restarts_from_origin() {
    let mut fixture = Fixture::with_cache(FLOOR_CACHE_BYTES, 128 << 20).await;
    let directory =
        PathBuf::from(&fixture.config.wal.dir).join(&fixture.config.query.cache.disk_dir);
    fs::create_dir_all(&directory).unwrap();
    fixture.put((0..256).collect(), 0).await;
    fixture.checkpoint().await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let identity = fixture.table.identity().clone();
    assert!(directory.is_dir());
    fixture.db.close().await.unwrap();
    fs::remove_dir_all(&directory).unwrap();
    fixture.db = Database::open(
        fixture.memory.clone(),
        fixture.config.clone(),
        "base-query".into(),
    )
    .await
    .unwrap();
    fixture.table = fixture.db.writer(&identity).unwrap();
    fixture.reset_reads();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert!(!fixture.memory.ranges.lock().unwrap().requests.is_empty());
    assert!(directory.is_dir());
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_fails_when_disk_cache_directory_is_unusable() {
    let fixture = Fixture::with_cache(FLOOR_CACHE_BYTES, 128 << 20).await;
    let directory =
        PathBuf::from(&fixture.config.wal.dir).join(&fixture.config.query.cache.disk_dir);
    fixture.db.close().await.unwrap();
    // The directory exists only when the cache created it; replace it with a file.
    if directory.exists() {
        fs::remove_dir_all(&directory).unwrap();
    }
    fs::write(&directory, b"not a directory").unwrap();
    let opened = Database::open(
        fixture.memory.clone(),
        fixture.config.clone(),
        "base-query".into(),
    )
    .await;
    let Err(error) = opened else {
        panic!("open must fail on an unusable disk cache directory");
    };
    assert!(
        matches!(error, CatalogError::LocalStorage(_))
            && error.to_string().contains("read cache directory"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_footer_opens_share_origin_work() {
    let mut fixture = Fixture::new().await;
    fixture.put((0..32).collect(), 0).await;
    fixture.checkpoint().await;
    cache_tests::clear(&fixture.table.inner.service.queries).await;
    fixture.reset_reads();
    cache_tests::shared_footer(
        &fixture.table.inner.service.queries,
        fixture.memory.clone(),
        &fixture.files()[0],
    )
    .await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c1_disk_hits_preserve_schema_alignment_and_metrics() {
    let fixture = populated_with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    assert!(cache_tests::flush_bytes(&fixture.table.inner.service.queries).await > 0);
    cache_tests::clear_columns(&fixture.table.inner.service.queries).await;
    fixture.reset_reads();
    let cache = fixture.db.cache_sample();
    let scan = fixture.table.read_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let cached = fixture.db.cache_sample();
    let scanned = fixture.table.read_sample();
    assert!(fixture.memory.ranges.lock().unwrap().requests.is_empty());
    assert!(cached.hit_bytes[1] > cache.hit_bytes[1]);
    let hits: u64 = cached
        .hit_bytes
        .iter()
        .zip(cache.hit_bytes)
        .map(|(after, before)| after - before)
        .sum();
    assert_eq!(hits, scanned.scan_bytes - scan.scan_bytes);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c5_checkpoint_warms_read_cache_for_first_query() {
    let mut fixture = populated_with_cache(FLOOR_CACHE_BYTES, 256 << 20).await;
    check_warm_scan(&fixture).await;
    // Replace two rows and insert one. Carried files must stay warm and
    // the next scan must see the new values and deletion masks.
    fixture.put(vec![9, 19, 301], 2).await;
    fixture.checkpoint().await;
    check_warm_scan(&fixture).await;
    fixture.db.close().await.unwrap();
}

// Read only once after each checkpoint. A second query could hide a miss.
async fn check_warm_scan(fixture: &Fixture) {
    fixture.reset_reads();
    let cache_before = fixture.db.cache_sample();
    let scan_before = fixture.table.read_sample();
    fixture.check(&fixture.read("SELECT * FROM base_model").await);
    let cache_after = fixture.db.cache_sample();
    let scan_after = fixture.table.read_sample();
    assert!(
        fixture.memory.ranges.lock().unwrap().requests.is_empty(),
        "first query after checkpoint should hit warmed cache with 0 origin range reads"
    );
    assert_eq!(cache_after.miss_bytes[1], cache_before.miss_bytes[1]);
    assert!(cache_after.hit_bytes[0] > cache_before.hit_bytes[0]);
    assert_eq!(cache_after.work.device_write_bytes, Some(0));
    assert_eq!(
        cache_after.work.device_read_bytes,
        cache_before.work.device_read_bytes
    );
    assert_eq!(cache_after.work.crc_bytes, cache_before.work.crc_bytes);
    assert_eq!(cache_after.work.hash_bytes, cache_before.work.hash_bytes);
    let hits: u64 = cache_after
        .hit_bytes
        .iter()
        .zip(cache_before.hit_bytes)
        .map(|(a, b)| a - b)
        .sum();
    assert_eq!(hits, scan_after.scan_bytes - scan_before.scan_bytes);
}
