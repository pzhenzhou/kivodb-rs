//! Zone map publication accounting uses real Put and checkpoint construction.
use super::super::publication_tests;
use super::*;
use crate::api::{QueryableTracker, ServiceLifecycle, Writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zonemap_32k_random_mutations_report_uploaded_bytes_and_preserve_old_view() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.dynamic.max_input_bytes = 8 << 20;
    config.dynamic.max_output_bytes = 8 << 20;
    config.checkpoint.memory_bytes = 64 << 20;
    config.checkpoint.resident_bytes = 256 << 20;
    config.checkpoint.temp_bytes = 128 << 20;
    config.write.maintenance_bytes += 256 << 20;
    config.checkpoint.zonemap_shard_rows = 2;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.trigger_bytes = u64::MAX;
    // This fixture measures metadata bytes, not Q capacity. The existing Q
    // ledger reserves by maximum key size even for fixed-width integer keys.
    config.write.index_retained_bytes = 64 << 30;
    config.write.index_retained_global_bytes = 64 << 30;
    config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
    config.write.index_handoff_pool_bytes = (256 << 30) + (64 << 10);
    let (_service, table, objects, reader) = setup(&config).await;
    for start in [0, 32768] {
        for offset in (start..start + 32768).step_by(1024) {
            let result = table
                .put(batch((offset..offset + 1024).collect()))
                .await
                .unwrap();
            table.await_queryable(result.revision()).await.unwrap();
        }
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let old = table.read_view().unwrap();
    let source = old.directories().unwrap().files.as_ref().unwrap();
    let old_files = source.files().unwrap();
    let history_charge = table
        .inner
        .service
        .resources
        .lock()
        .get(&crate::resources::Key {
            dimension: "file metadata",
            history: Some(table.identity().clone()),
        })
        .copied()
        .unwrap_or(0);
    assert!(history_charge > 0);
    assert!(table.inner.service.resources.used("file metadata") >= history_charge);
    let before = objects
        .objects
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    // A seeded full-period LCG modulo 2^16 yields unique, scattered winners.
    let mut state = 17_u64;
    let mut keys = Vec::new();
    for _ in 0..32768 {
        state = (state * 25173 + 13849) & 65535;
        keys.push(state as i64);
    }
    for keys in keys.chunks(1024) {
        let result = table.put(batch(keys.to_vec())).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
    }
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let next = table.read_view().unwrap();
    let target = next.directories().unwrap().files.as_ref().unwrap();
    let mut zonemap_bytes = 0;
    let mut deletion_bytes = 0;
    let mut selection_bytes = 0;
    let mut shard_puts = 0;
    for (key, object) in objects.objects.lock().unwrap().iter() {
        if before.contains(key) {
            continue;
        }
        let name = key.as_str().rsplit('/').next().unwrap();
        if name.starts_with("zonemap-") {
            zonemap_bytes += object.identity.length;
        }
        if name.starts_with("zonemap-shard-") {
            shard_puts += 1;
        }
        if name == "deletions" {
            deletion_bytes += object.identity.length;
        }
        if name.starts_with("selection-") {
            selection_bytes += object.identity.length;
        }
        assert!(!name.starts_with("stats-"));
    }
    assert!(zonemap_bytes > 0 && deletion_bytes > 0 && selection_bytes > 0);
    let deleted = target
        .roots
        .values()
        .map(|root| root.cardinality())
        .sum::<u64>();
    assert_eq!(deleted, 32768);
    assert_eq!(source.files().unwrap(), old_files);
    assert!(source.roots.values().all(|root| root.cardinality() == 0));
    for shard in &source.directory.shards {
        let object = reader.object(&shard.object).await.unwrap();
        let decoded = crate::storage::analytics::zonemap::Shard::decode(
            bytes::Bytes::copy_from_slice(object.bytes.as_slice()),
            &shard.object,
            &source.layout,
            reader.format.limits().zonemap,
            2,
        )
        .unwrap();
        assert_eq!(decoded.batch(), shard.shard.batch());
    }
    let reused = target
        .directory
        .shards
        .iter()
        .filter(|shard| {
            source
                .directory
                .shards
                .iter()
                .any(|old| old.object == shard.object)
        })
        .count();
    eprintln!(
        "S3 random mutations=32768 base_rows=65536 seed=17 zonemap_bytes={zonemap_bytes} deletions_bytes={deletion_bytes} selection_bytes={selection_bytes} shard_PUTs={shard_puts} reused={reused}"
    );
    drop((old, next));
    table.close().await.unwrap();
}
