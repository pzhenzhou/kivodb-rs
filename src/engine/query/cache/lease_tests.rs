//! Structural guards for byte ownership, admission, and verification boundaries.
use std::sync::Arc;

use vortex::buffer::Alignment;
use vortex::layout::segments::SegmentSource;

use super::{
    CacheKey, Hold, ObjectRef, QueryService, SegmentFixture, object, reads, segment_fixture,
    segment_reader,
};
use crate::query::cache::verified::VerifiedBytes;

#[tokio::test]
async fn maintenance_copies_resident_segments_and_checks_evicted_bytes() {
    use crate::storage::segment_checksum;

    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let reader = segment_reader(&cache, &memory, &object, &model, None);
    let id = 0.into();
    let key = CacheKey::Segment {
        object: &object,
        segment: id,
    }
    .stored();
    drop(reader.request(id).await.unwrap());
    let origin = segment_checksum::verifying_source(reader.inner.clone(), reader.checksums.clone());
    let peek = || cache.peek_verified_segment(&object, id, Alignment::none());
    let before = cache.sample();
    segment_checksum::VERIFIED_BYTES
        .scope(std::cell::Cell::new(0), async {
            let copy = peek().unwrap();
            cache.store.remove(&key);
            assert!(peek().is_none());
            assert_eq!(copy.as_slice(), model.as_slice());
            assert_eq!(
                segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get),
                0
            );
            memory.ranges.lock().unwrap().flip_next = 1;
            let error = origin.request(id).await.unwrap_err();
            assert!(error.to_string().contains("checksum mismatch"));
            let bytes = origin.request(id).await.unwrap();
            assert_eq!(bytes.as_host_opt().unwrap().as_slice(), model.as_slice());
            assert_eq!(
                segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get),
                2 * model.len() as u64
            );
            assert!(peek().is_none());
        })
        .await;
    let after = cache.sample();
    assert_eq!(
        before.work.query_retained_bytes,
        after.work.query_retained_bytes
    );
    assert_eq!(before.miss_bytes, after.miss_bytes);
    cache.close().await;
}

#[tokio::test]
async fn segment_delivery_charges_once_and_escaped_slice_survives_eviction() {
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let reader = segment_reader(&cache, &memory, &object, &model, None);
    let pool = reader.reads.registration.memory().clone();
    let before = pool.reserved();
    let first = reader.request(0.into()).await.unwrap();
    let bytes = first.as_host_opt().unwrap();
    let expected = VerifiedBytes::weight_for(model.len());
    assert_eq!(pool.reserved() - before, expected);
    assert_eq!(
        reader._charge.size(),
        0,
        "FileSegments must not charge a second delivery reservation"
    );
    let slice = bytes.slice(model.len() - 1..);
    let second = reader.request(0.into()).await.unwrap();
    assert_eq!(
        pool.reserved() - before,
        expected,
        "same-query hits share one logical pin"
    );
    assert_eq!(
        cache.sample().work.query_retained_bytes,
        Some(expected as u64)
    );
    cache.store.remove(
        &CacheKey::Segment {
            object: &object,
            segment: 0.into(),
        }
        .stored(),
    );
    assert_eq!(cache.store.usage(), 0);
    drop((first, second, reader));
    assert_eq!(slice.as_slice(), &model[model.len() - 1..]);
    assert_eq!(pool.reserved() - before, expected);
    drop(slice);
    assert_eq!(pool.reserved(), before);
    assert_eq!(cache.store.backing.retained(), 0);
    assert_eq!(cache.store.backing.live(), 0);
    cache.close().await;
}

#[tokio::test(start_paused = true)]
async fn unpolled_flight_result_keeps_global_lease_after_eviction() {
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let hold = Hold::new();
    let leader = segment_reader(&cache, &memory, &object, &model, Some(hold.clone()));
    let mut waiter = segment_reader(&cache, &memory, &object, &model, None);
    waiter.reads.registration = leader.reads.registration.clone();
    let mut first = leader.request(0.into());
    tokio::select! {
        result = &mut first => panic!("loader escaped gate: {result:?}"),
        entered = hold.entered.acquire() => entered.unwrap().forget(),
    }
    let mut second = waiter.request(0.into());
    tokio::select! {
        result = &mut second => panic!("waiter escaped gate: {result:?}"),
        _ = cache.flights.waiter_entered.notified() => {},
    }
    hold.release.add_permits(1);
    drop(first.await.unwrap());
    cache.store.remove(
        &CacheKey::Segment {
            object: &object,
            segment: 0.into(),
        }
        .stored(),
    );
    assert_eq!(cache.store.usage(), 0);
    assert_eq!(
        cache.store.backing.retained(),
        VerifiedBytes::weight_for(model.len())
    );
    drop(second);
    assert_eq!(cache.store.backing.retained(), 0);
    assert_eq!(cache.store.backing.live(), 0);
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    cache.close().await;
}

#[tokio::test]
async fn admitted_bytes_share_capacity_and_skip_disk_until_evicted() {
    use vortex::buffer::Alignment;

    use super::{Handle, KivoConfig, ReadCache, object};
    use crate::query::cache::Metadata;
    use crate::query::cache::store::{CacheKey as StoredKey, CacheValue, StoreKey};

    let directory = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().display().to_string();
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 64 << 20;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;
    let payload = vec![9; 1024];
    let object = object(&payload);
    let key = CacheKey::Object { object: &object }.stored();
    cache.admit_verified(key, &payload, Alignment::none());
    let sample = cache.sample().work;
    assert!(sample.resident_indexed_bytes.unwrap() >= 1024);
    assert_eq!(sample.device_write_bytes, Some(0));
    assert_eq!(sample.query_retained_bytes, Some(0));
    assert!(matches!(
        cache.store.get(&StoredKey::Stored(key)),
        Some(CacheValue::Verified(_))
    ));
    let mut encoded = Vec::new();
    use foyer::Code;
    let value = cache.store.get(&StoredKey::Stored(key)).unwrap();
    value.encode(&mut encoded).unwrap();
    assert!(
        matches!(
            CacheValue::decode(&mut encoded.as_slice()).unwrap(),
            CacheValue::Bytes(_)
        ),
        "disk decode cannot restore verification proof"
    );
    let compute_key = StoreKey::new(&object, 7, 0);
    let compute = CacheValue::Visible(Metadata::new(None, 1024, cache.store.backing.clone()));
    assert!(compute.encode(&mut Vec::new()).is_err());
    cache.store.admit(compute_key, compute);
    assert!(cache.store.flush_bytes().await > 0);
    assert!(
        matches!(
            cache.store.memory(&compute_key),
            Some(CacheValue::Visible(_))
        ),
        "Bytes-only flush must preserve InMem compute values"
    );
    assert!(cache.store.memory(&key).is_none());
    assert!(cache.store.disk(&key, payload.len() as u64).await.is_some());
    cache.close().await;
}

#[tokio::test]
async fn disk_segment_verifies_before_promotion_and_ram_reuses_proof() {
    use vortex::buffer::ByteBuffer;

    use super::{CacheValue, segment_fixture_disk};

    let directory = tempfile::tempdir().unwrap();
    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture_disk(Some(directory.path())).await;
    let key = CacheKey::Segment {
        object: &object,
        segment: 0.into(),
    }
    .stored();
    let mut corrupt = model.clone();
    corrupt[0] ^= 1;
    cache
        .store
        .inject_bytes(key, CacheValue::Bytes(ByteBuffer::from(corrupt)));
    cache.store.flush_bytes().await;
    let reader = segment_reader(&cache, &memory, &object, &model, None);
    let first = reader.request(0.into()).await.unwrap();
    assert_eq!(first.as_host_opt().unwrap().as_slice(), model);
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    let verified = cache.sample().work;
    assert_eq!(verified.crc_bytes[0], 2 * model.len() as u64);
    assert!(matches!(
        cache.store.memory(&key),
        Some(CacheValue::Verified(_))
    ));
    let second = reader.request(0.into()).await.unwrap();
    assert_eq!(second.as_host_opt().unwrap().as_slice(), model);
    assert_eq!(cache.sample().work.crc_bytes, verified.crc_bytes);
    assert_eq!(
        cache.sample().work.device_read_bytes,
        verified.device_read_bytes
    );
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    cache.close().await;
}

#[tokio::test]
async fn rejected_byte_entry_never_reaches_foyer_phantom_spill() {
    use vortex::buffer::Alignment;

    use super::{Handle, KivoConfig, ReadCache, object};
    use crate::query::cache::store::CacheValue;

    let directory = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().display().to_string();
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 64 << 20;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;
    let payload = vec![11; cache.store.entry_limit()];
    let object = object(&payload);
    let key = CacheKey::Object { object: &object }.stored();
    assert!(!cache.store.can_admit_bytes(&key, payload.len()));
    let value =
        VerifiedBytes::copy_verified(&payload, Alignment::none(), cache.store.backing.clone());
    cache.store.admit(key, CacheValue::Verified(value));
    assert!(cache.store.memory(&key).is_none());
    assert_eq!(cache.store.flush_bytes().await, 0);
    assert_eq!(cache.store.usage(), 0);
    assert_eq!(cache.store.backing.live(), 0);
    cache.close().await;
}

#[test]
fn tail_weights_include_owned_identity_and_bounds_capacity() {
    use crate::common::identity::{LogIdentity, RunId};
    use crate::query::cache::store::CacheKey as StoredKey;
    use crate::query::cache::tail_block::{SealedTailBlock, TailBlockKey};
    use crate::storage::runs::{ColumnBounds, TailBounds};

    let mut key = TailBlockKey {
        identity: LogIdentity {
            table_id: String::new(),
            history_epoch: String::new(),
        },
        anchor_run: RunId::fresh(),
        block_index: 0,
        row_block: 0,
    };
    let empty_key = StoredKey::Tail(key.clone()).weight();
    key.identity.table_id = "t".repeat(4096);
    key.identity.history_epoch = "h".repeat(8192);
    let identity_bytes = key.identity.table_id.capacity() + key.identity.history_epoch.capacity();
    assert_eq!(
        StoredKey::Tail(key.clone()).weight() - empty_key,
        identity_bytes
    );
    let mut block = SealedTailBlock {
        key,
        bounds: TailBounds {
            columns: Vec::new(),
        },
        spans: Box::default(),
        rows: 0,
        columns: 0,
        pins: None,
    };
    let empty_bounds = block.weight();
    block.bounds.columns = Vec::with_capacity(128);
    assert_eq!(
        block.weight() - empty_bounds,
        block.bounds.columns.capacity() * size_of::<Option<ColumnBounds>>()
    );
}

/// Real byte admissions and deliveries at fit, 1.5x and 2x indexed capacity.
/// Run each release sample in a fresh process. This is a component profile;
/// profile_integrated_delivery covers the maintained database path separately.
#[tokio::test]
#[ignore = "isolated tiered-cache capacity profile"]
async fn profile_tiered_cache_capacity() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use vortex::buffer::{Alignment, ByteBuffer};

    use super::{Handle, KivoConfig, ReadCache, object, reads};
    use crate::query::cache::store::CacheKey as StoredKey;

    for ratio in [0.75, 1.5, 2.0] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = KivoConfig::default();
        config.wal.dir = directory.path().display().to_string();
        config.query.cache.memory_bytes = 32 << 20;
        config.query.cache.disk_bytes = 128 << 20;
        let cache = ReadCache::new(&config, Handle::current());
        cache.open().await.unwrap();
        cache.ready().await;
        let payload_bytes = (config.cache_limits().disk_entry_limit / 2).min(64 << 10);
        assert!(payload_bytes >= 1024);
        let prototype = object(&vec![0; payload_bytes]);
        let entry_weight = StoredKey::Stored(CacheKey::Object { object: &prototype }.stored())
            .weight()
            + VerifiedBytes::weight_for(payload_bytes);
        let count = ((cache.store.capacity as f64 * ratio) / entry_weight as f64) as usize;
        let mut objects = Vec::with_capacity(count);
        for i in 0..count {
            let mut bytes = vec![13; payload_bytes];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let object = object(&bytes);
            let key = CacheKey::Object { object: &object }.stored();
            assert!(cache.store.can_admit_bytes(&key, payload_bytes));
            cache.admit_verified(key, &bytes, Alignment::none());
            objects.push((object, bytes));
        }
        let tiers = cache.store.tiers().unwrap();
        tiers.storage().wait().await;
        let warmed = cache.sample().work;
        if ratio < 1.0 {
            assert_eq!(warmed.device_write_bytes, Some(0));
            assert_eq!(warmed.leave_events.unwrap()[0], 0);
        }
        let origin_reads = AtomicUsize::new(0);
        let mut escaped = Vec::new();
        let request = reads();
        let started = Instant::now();
        for pass in 0..2 {
            for (i, (object, model)) in objects.iter().enumerate() {
                let bytes = cache
                    .object(
                        object,
                        &request,
                        |_| async {
                            origin_reads.fetch_add(1, Ordering::Relaxed);
                            Ok(ByteBuffer::copy_from(model))
                        },
                        |bytes| Ok(bytes.clone()),
                    )
                    .await
                    .unwrap();
                assert_eq!(bytes.as_slice(), model);
                if pass == 0 && i < 8 {
                    escaped.push(bytes.slice(payload_bytes - 1..));
                }
                let work = cache.sample().work;
                assert!(work.resident_indexed_bytes.unwrap() <= cache.store.capacity as u64);
                assert!(
                    work.resident_charged_bytes
                        <= config.query.cache.memory_bytes + work.query_retained_bytes.unwrap()
                );
            }
        }
        let elapsed = started.elapsed().as_micros();
        tiers.storage().wait().await;
        let delivered = cache.sample().work;
        if ratio < 1.0 {
            assert_eq!(origin_reads.load(Ordering::Relaxed), 0);
            assert_eq!(delivered.device_read_bytes, warmed.device_read_bytes);
            assert_eq!(delivered.device_write_bytes, Some(0));
            assert_eq!(delivered.hash_bytes, warmed.hash_bytes);
        }
        assert!(delivered.query_retained_bytes.unwrap() > 0);
        drop(escaped);
        assert_eq!(cache.sample().work.query_retained_bytes, Some(0));
        println!(
            "CACHE_PRESSURE ratio={ratio} entries={count} entry_weight={entry_weight} logical_bytes={} elapsed_us={elapsed} origin_reads={} indexed_bytes={} live_bytes={} disk_read_bytes={} disk_write_bytes={} evictions={} retained_bytes={}",
            count * payload_bytes * 2,
            origin_reads.load(Ordering::Relaxed),
            delivered.resident_indexed_bytes.unwrap(),
            delivered.resident_charged_bytes,
            delivered.device_read_bytes.unwrap(),
            delivered.device_write_bytes.unwrap(),
            delivered.leave_events.unwrap()[0],
            delivered.query_retained_bytes.unwrap()
        );
        // Replace the active generation. Old immutable keys now have no readers.
        for i in 0..count {
            let mut payload = vec![42; payload_bytes];
            payload[..8].copy_from_slice(&i.to_le_bytes());
            let key = CacheKey::Object {
                object: &object(&payload),
            }
            .stored();
            cache.admit_verified(key, &payload, Alignment::none());
        }
        let stale = objects
            .iter()
            .filter(|(object, _)| {
                tiers
                    .memory()
                    .contains(&StoredKey::Stored(CacheKey::Object { object }.stored()))
            })
            .count();
        println!(
            "CACHE_CHURN ratio={ratio} initial_write_bytes={} repeat_write_bytes={} stale_entries={stale} stale_weight={} capacity={}",
            warmed.device_write_bytes.unwrap(),
            delivered.device_write_bytes.unwrap() - warmed.device_write_bytes.unwrap(),
            stale * entry_weight,
            cache.store.capacity
        );
        if ratio > 1.0 {
            measure_verified_rewrite(&cache, config.cache_limits().disk_entry_limit, ratio).await;
        }
        cache.close().await;
    }
}

/// Isolate one persisted, verified promotion. Every competing key is RAM-only.
async fn measure_verified_rewrite(cache: &super::ReadCache, disk_limit: usize, ratio: f64) {
    use vortex::buffer::Alignment;

    use super::{object, reads};
    use crate::query::cache::store::CacheKey as StoredKey;

    cache.store.flush_bytes().await;
    let model = vec![91; 64 << 10];
    let witness = object(&model);
    let key = CacheKey::Object { object: &witness }.stored();
    cache.admit_verified(key, &model, Alignment::none());
    cache.store.flush_bytes().await;
    let before = cache.sample().work.device_write_bytes.unwrap();
    let delivered = cache
        .object(
            &witness,
            &reads(),
            |_| async { panic!("expected prepared disk entry") },
            |buffer| Ok(buffer.clone()),
        )
        .await
        .unwrap();
    assert_eq!(delivered.as_slice(), model);
    drop(delivered);
    let tiers = cache.store.tiers().unwrap();
    assert!(tiers.memory().contains(&StoredKey::Stored(key)));
    let mut payload = vec![35; disk_limit + 1];
    for id in 0..2 * cache.store.capacity / payload.len() {
        payload[..8].copy_from_slice(&id.to_le_bytes());
        let replacement = CacheKey::Object {
            object: &object(&payload),
        }
        .stored();
        cache.admit_verified(replacement, &payload, Alignment::none());
    }
    assert!(!tiers.memory().contains(&StoredKey::Stored(key)));
    tiers.storage().wait().await;
    let writes = cache.sample().work.device_write_bytes.unwrap() - before;
    println!(
        "CACHE_REWRITE ratio={ratio} promoted_payload={} physical_write_bytes={writes}",
        model.len()
    );
}

#[tokio::test]
async fn unverified_bytes_cannot_enter_resident_memory() {
    use vortex::buffer::ByteBuffer;

    use crate::query::cache::store::{CacheKey as StoredKey, CacheValue};
    let fixture = segment_fixture().await;
    let key = CacheKey::Object {
        object: &fixture.object,
    }
    .stored();
    assert!(!fixture.cache.store.insert(
        StoredKey::Stored(key),
        CacheValue::Bytes(ByteBuffer::from(fixture.model))
    ));
    assert!(fixture.cache.store.memory(&key).is_none());
    fixture.cache.close().await;
}

#[tokio::test]
async fn bytes_above_spill_limit_stay_in_ram_until_eviction() {
    use vortex::buffer::Alignment;

    use super::{Handle, KivoConfig, ReadCache, object};
    let directory = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = directory.path().display().to_string();
    config.query.cache.memory_bytes = 32 << 20;
    config.query.cache.disk_bytes = 64 << 20;
    let cache = ReadCache::new(&config, Handle::current());
    cache.open().await.unwrap();
    cache.ready().await;
    let mut data = vec![7; config.cache_limits().disk_entry_limit + 1];
    let first = CacheKey::Object {
        object: &object(&data),
    }
    .stored();
    cache.admit_verified(first, &data, Alignment::none());
    assert!(cache.store.memory(&first).is_some());
    let mut inserted = Vec::new();
    for id in 0..(2 * cache.store.capacity / data.len()) {
        data[..8].copy_from_slice(&id.to_le_bytes());
        let key = CacheKey::Object {
            object: &object(&data),
        }
        .stored();
        cache.admit_verified(key, &data, Alignment::none());
        inserted.push(key);
    }
    let tiers = cache.store.tiers().unwrap();
    let evicted = inserted
        .into_iter()
        .find(|key| {
            !tiers
                .memory()
                .contains(&super::super::store::CacheKey::Stored(*key))
        })
        .expect("pressure must evict a RAM-only byte entry");
    assert_eq!(cache.store.flush_bytes().await, 0);
    assert!(
        cache
            .store
            .disk(&evicted, data.len() as u64)
            .await
            .is_none()
    );
    // An older configuration could spill this entry. Skip it before allocating
    // a read buffer when its verified length exceeds the current disk slot.
    let len = data.len() as u64;
    cache.store.inject_bytes(
        evicted,
        super::CacheValue::Bytes(vortex::buffer::ByteBuffer::from(data)),
    );
    cache.store.flush_bytes().await;
    let reads_before = cache.sample().work.device_read_bytes;
    assert!(cache.store.disk(&evicted, len).await.is_none());
    assert_eq!(cache.sample().work.device_read_bytes, reads_before);
    cache.close().await;
}

pub(crate) async fn occupy_verified(service: &QueryService, bytes: usize) -> Vec<Arc<ObjectRef>> {
    let cache = &service.cache;
    cache.ready().await;
    assert!(cache.store.can_demote());
    let mut cold = Vec::new();
    let mut payload = vec![11; bytes];
    let prototype = object(&payload);
    let key = CacheKey::Object { object: &prototype }.stored();
    let weight = crate::query::cache::store::CacheKey::Stored(key).weight()
        + VerifiedBytes::weight_for(bytes);
    while cache.store.capacity - cache.store.usage() >= weight {
        payload[..8].copy_from_slice(&(cold.len() as u64).to_le_bytes());
        let object = object(&payload);
        cache.admit_verified(
            CacheKey::Object { object: &object }.stored(),
            &payload,
            Alignment::none(),
        );
        cold.push(object);
        assert!(cold.len() <= cache.store.capacity / bytes + 1);
    }
    assert!(cold.len() * weight > cache.store.capacity * 85 / 100);
    cold
}

pub(crate) async fn reload_displaced(service: &QueryService, cold: &[Arc<ObjectRef>]) {
    let cache = &service.cache;
    cache.store.tiers().unwrap().storage().wait().await;
    let object = cold
        .iter()
        .find(|object| {
            cache
                .store
                .memory(&CacheKey::Object { object }.stored())
                .is_none()
        })
        .expect("an eligible Verified entry must be displaced");
    let before = cache.sample().work.device_read_bytes.unwrap();
    let bytes = cache
        .object(
            object,
            &reads(),
            |_| async { panic!("displaced Verified entry required an origin read") },
            |bytes| Ok(bytes.clone()),
        )
        .await
        .unwrap();
    assert_eq!(crate::object_store::digest(&bytes), *object.digest());
    assert!(cache.sample().work.device_read_bytes.unwrap() > before);
}

#[tokio::test]
async fn ordered_subsplits_share_one_segment_crc() {
    use crate::storage::segment_checksum;

    let SegmentFixture {
        cache,
        memory,
        object,
        model,
    } = segment_fixture().await;
    let reader = segment_reader(&cache, &memory, &object, &model, None);
    let origin = segment_checksum::verifying_source(reader.inner.clone(), reader.checksums.clone());
    segment_checksum::VERIFIED_BYTES
        .scope(std::cell::Cell::new(0), async {
            // Vortex registers a request for each sub-split before polling them.
            let pages = (0..16)
                .map(|_| origin.request(0.into()))
                .collect::<Vec<_>>();
            for page in pages {
                let data = page.await.unwrap();
                assert_eq!(data.as_host_opt().unwrap().as_slice(), model.as_slice());
            }
            assert_eq!(
                segment_checksum::VERIFIED_BYTES.with(std::cell::Cell::get),
                model.len() as u64
            );
            memory.ranges.lock().unwrap().flip_next = 1;
            assert!(
                origin
                    .request(0.into())
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("checksum mismatch")
            );
        })
        .await;
    cache.close().await;
}
