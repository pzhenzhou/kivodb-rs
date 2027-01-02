//! Real publication owners, with deterministic resource and authority faults.
use std::any::Any;
use std::io::Cursor;
use std::sync::atomic::Ordering;

use arrow_ipc::reader::FileReader;

use super::fixtures;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::directory::bbtree::BbtreeDirectory;
use crate::domain::error::EngineError;
use crate::write::{publication_tests, tests};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p2_tiny_checkpoints_roll_before_manifest_exhaustion() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.checkpoint.max_manifest_bytes = 16 << 10;
    let (service, table, _, _) = fixtures::setup(&config).await;
    let mut rolled = false;
    for id in 0..64 {
        let point = table
            .put(tests::batch(vec![id]))
            .await
            .unwrap()
            .commit_point();
        table.await_indexed(point.clone()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(
            table.publish_checkpoint().unwrap().wait().await.unwrap(),
            point
        );
        table.discard_local_checkpoint().await.unwrap();
        let view = table.read_view().unwrap();
        let exact = view.directories().unwrap().exact.as_deref().unwrap() as &dyn Any;
        let remote = exact
            .downcast_ref::<BbtreeDirectory>()
            .unwrap()
            .remote_for_test();
        assert!(remote.recovery_bytes() < 1 << 20);
        if remote.snapshot.is_some() {
            assert!(id > 0);
            assert!(remote.deltas.is_empty());
            assert!(remote.covered_delta.is_some());
            rolled = true;
            break;
        }
    }
    assert!(rolled);
    tests::close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_replay_budget_rolls_over_and_advances() {
    use crate::directory::bbtree::recovery_tests::REPLAY_LIMIT;

    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    let (service, table, _, _) = fixtures::setup(&config).await;
    service
        .exact_resources
        .replay_limit
        .set(REPLAY_LIMIT)
        .unwrap();
    let mut active = 0;
    let mut snapshots = 0;
    for ids in std::iter::once((0..512).collect()).chain((512..517).map(|id| vec![id])) {
        let point = table.put(tests::batch(ids)).await.unwrap().commit_point();
        table.await_indexed(point.clone()).await.unwrap();
        table.request_maintenance().unwrap();
        tests::until(|| {
            let sample = table.maintenance_sample();
            assert!(
                !sample.retry_exhausted,
                "C={}, retry stopped: {:?}",
                table.read_view().unwrap().checkpoint_csn(),
                sample.checkpoint_retry
            );
            table.read_view().unwrap().checkpoint_csn() == point.csn
        })
        .await;
        let view = table.read_view().unwrap();
        let exact = view.directories().unwrap().exact.as_deref().unwrap() as &dyn Any;
        let remote = exact
            .downcast_ref::<BbtreeDirectory>()
            .unwrap()
            .remote_for_test();
        assert!(remote.shards[0].object.length() > REPLAY_LIMIT);
        let delta = remote
            .covered_delta
            .as_ref()
            .or(remote.deltas.last())
            .unwrap();
        active += delta.length();
        if active > REPLAY_LIMIT {
            assert!(remote.covered_delta.is_some());
            active = 0;
            snapshots += 1;
        } else {
            assert!(remote.covered_delta.is_none());
        }
        assert_eq!(
            remote.deltas.iter().map(|o| o.length()).sum::<u64>(),
            active
        );
    }
    assert!(snapshots >= 2);
    tests::close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_generations_unknown_and_empty_rewrite_preserve_objects() {
    let directory = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&directory);
    let (service, table, objects, _) = fixtures::setup(&config).await;
    let first = table.put(tests::batch(vec![1, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let before = table.read_view().unwrap();
    objects.mode.store(1, Ordering::Release);
    let observer = table.publish_checkpoint().unwrap();
    let id = observer.publication_id.clone();
    assert!(matches!(
        observer.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        before.directories().unwrap().generation
    );
    let uploaded = table.checkpoint_sample().upload_attempt_bytes;
    let deltas = objects
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|key| key.as_str().contains("/pk-delta-"))
        .count();
    assert_eq!(deltas, 1);
    objects.mode.store(0, Ordering::Release);
    table.resume_publication(&id).unwrap().wait().await.unwrap();
    assert_eq!(table.checkpoint_sample().upload_attempt_bytes, uploaded);
    table.discard_local_checkpoint().await.unwrap();
    let pinned = table.read_view().unwrap();
    let initial_generation = pinned.directories().unwrap().generation;
    table.request_exact_rewrite(table.identity()).unwrap();
    tests::until(|| {
        assert!(
            table.checkpoint_sample().failure.is_none(),
            "{:?}",
            table.checkpoint_sample().failure
        );
        table.read_view().unwrap().directories().unwrap().generation > initial_generation
    })
    .await;
    let rewritten = table.read_view().unwrap();
    let exact = (rewritten
        .directories()
        .unwrap()
        .exact
        .as_ref()
        .unwrap()
        .as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .unwrap();
    assert_eq!(exact.layer_counts(), (0, 0));
    assert_eq!(exact.remote_for_test().shards.len(), 1);
    let shard = exact.remote_for_test().shards[0].object.clone();
    let snapshot = exact.remote_for_test().snapshot.as_ref().unwrap();
    let bytes = objects
        .objects
        .lock()
        .unwrap()
        .iter()
        .find(|(key, _)| key.as_str() == snapshot.key())
        .unwrap()
        .1
        .bytes
        .clone();
    let mut reader = FileReader::try_new(Cursor::new(bytes.as_slice()), None).unwrap();
    assert_eq!(
        reader.schema().metadata()["kivodb.format"],
        "analytics-pk-index/2"
    );
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 2);
    drop(reader);
    tests::until(|| table.checkpoint_sample().phase == crate::api::CheckpointPhase::Idle).await;
    let generation = rewritten.directories().unwrap().generation;
    table.request_exact_rewrite(table.identity()).unwrap();
    tests::until(|| table.read_view().unwrap().directories().unwrap().generation > generation)
        .await;
    let current = table.read_view().unwrap();
    let exact = (current
        .directories()
        .unwrap()
        .exact
        .as_ref()
        .unwrap()
        .as_ref() as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .unwrap();
    assert_eq!(exact.remote_for_test().shards[0].object, shard);
    let mut generations = Vec::new();
    for (key, object) in objects.objects.lock().unwrap().iter() {
        if !key.as_str().contains("/pk-delta-") {
            continue;
        }
        let mut reader = FileReader::try_new(Cursor::new(object.bytes.as_slice()), None).unwrap();
        let schema = reader.schema();
        let generation: u64 = schema.metadata()["kivodb.generation"].parse().unwrap();
        let parent: u64 = schema.metadata()["kivodb.parent_generation"]
            .parse()
            .unwrap();
        assert_eq!(parent + 1, generation);
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(
            batch.num_rows(),
            if generation == initial_generation {
                2
            } else {
                0
            }
        );
        generations.push(generation);
    }
    generations.sort();
    assert_eq!(
        generations,
        vec![
            initial_generation,
            initial_generation + 1,
            initial_generation + 2
        ]
    );
    assert_eq!(
        objects
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|key| key.as_str().contains("/pk-shard-"))
            .count(),
        1
    );
    assert_eq!(
        pinned
            .directories()
            .unwrap()
            .exact
            .as_ref()
            .unwrap()
            .scan_prefix(&[], 1 << 20)
            .count(),
        2
    );
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pk_disk_exhaustion_keeps_confirmed_view_and_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&directory);
    config.exact.local_bytes = 1 << 20;
    let (service, table, objects, _) = fixtures::setup(&config).await;
    let first = table.put(tests::batch(vec![1])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let generation = table.read_view().unwrap().directories().unwrap().generation;
    let attempts = objects.attempts.lock().unwrap().len();
    // The first publication now also owns a local visibility projection.
    // Leave one byte for the rewrite after that generation is installed.
    let free = service.exact_resources.available_disk();
    let _occupied = service
        .exact_resources
        .coverage_file(directory.path(), free - 1)
        .unwrap();
    table.request_exact_rewrite(table.identity()).unwrap();
    tests::until(|| table.checkpoint_sample().failure.is_some()).await;
    assert!(matches!(
        table.checkpoint_sample().failure,
        Some(EngineError::ReservationRejected(_)) | Some(EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        generation
    );
    assert_eq!(
        table.read_view().unwrap().checkpoint_csn(),
        first.commit_point().csn
    );
    assert_eq!(objects.attempts.lock().unwrap().len(), attempts);
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}
