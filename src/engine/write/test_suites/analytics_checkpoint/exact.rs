//! Exercise exact directory validation through the real Q owner.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::{self, Instant};

use super::fixtures;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::index::base::{DirectorySnapshot, PkRequest, PkSnapshot};
use crate::index::exact_source::ExactPkSource;
use crate::index::exact_tests::{LookupHold, MemoryExact};
use crate::resources::Retained;
use crate::storage::analytics::zonemap::{Directory, Shard, Snapshot, StoredShard};
use crate::storage::analytics::{SelectionMode, SelectionRoot};
use crate::write::{publication_tests, tests};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_pk_source_pins_manifest_and_preserves_tail_duplicate_order() {
    let dir = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&dir);
    let (service, table, _, reader) = fixtures::setup(&config).await;
    let first = table.put(tests::batch(vec![7, 9])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    let keys: Vec<_> = table
        .read_view()
        .unwrap()
        .roots()
        .winners()
        .map(|(key, _)| key)
        .cloned()
        .collect();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let request = |snapshot, keys, output_bytes| PkRequest {
        snapshot,
        keys,
        output_bytes,
        deadline: Instant::now() + Duration::from_secs(30),
        lease: Retained::new(()),
    };
    let before_reads = reader.reads.lock().unwrap().len();
    let expected = reader
        .lookup_batch(request(snapshot.clone(), keys.clone(), 1 << 20))
        .await
        .unwrap();
    let legacy_gets = reader.reads.lock().unwrap().len() - before_reads;
    let mutations: Vec<_> = expected
        .iter()
        .map(|(key, value)| {
            let value = value.as_ref().unwrap();
            ExactMutation {
                key: key.clone(),
                value: Some(ExactLocation {
                    stamp: value.stamp,
                    file: value.file_key.clone(),
                    ordinal: value.ordinal,
                }),
            }
        })
        .collect();
    let memory = MemoryExact::empty(
        snapshot.identity.clone(),
        Generation(snapshot.generation - 1),
    );
    let lookups = memory.lookups.clone();
    let directory = memory
        .batch_upsert(Generation(snapshot.generation), &mutations)
        .unwrap();
    let mut snapshot = (*snapshot).clone();
    snapshot.exact = Some(directory.clone());
    let snapshot = Arc::new(snapshot);
    let source = Arc::new(ExactPkSource::new(
        reader.clone(),
        Arc::new(Semaphore::new(1)),
    ));
    let before_reads = reader.reads.lock().unwrap().len();
    let actual = source
        .lookup_batch(request(snapshot.clone(), keys.clone(), 1 << 20))
        .await
        .unwrap();
    let exact_gets = reader.reads.lock().unwrap().len() - before_reads;
    assert_eq!(legacy_gets, 0, "the fixture also uses the exact directory");
    assert_eq!(
        exact_gets, 0,
        "covered local lookup must not fetch primary pages"
    );
    println!(
        "EXACT_LOOKUP keys={} legacy_gets={legacy_gets} exact_gets={exact_gets}",
        keys.len()
    );
    for ((key, value), (wanted_key, wanted)) in actual.iter().zip(&expected) {
        assert_eq!(key, wanted_key);
        let value = value.as_ref().unwrap();
        let wanted = wanted.as_ref().unwrap();
        assert_eq!(value.stamp, wanted.stamp);
        assert_eq!(value.file_key, wanted.file_key);
        assert_eq!(value.ordinal, wanted.ordinal);
    }
    assert!(matches!(
        source
            .lookup_batch(request(snapshot.clone(), keys.clone(), 0))
            .await,
        Err(EngineError::ResourceExhausted { .. })
    ));
    let mut wrong = (*snapshot).clone();
    wrong.generation += 1;
    assert!(matches!(
        source
            .lookup_batch(request(Arc::new(wrong), keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    let mut missing = (*snapshot).clone();
    missing.exact = None;
    assert!(matches!(
        source
            .lookup_batch(request(Arc::new(missing), keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Unsupported { .. })
    ));
    let mut wrong_history = (*snapshot).clone();
    wrong_history.identity.history_id = "different-history".into();
    assert!(matches!(
        source
            .lookup_batch(request(Arc::new(wrong_history), keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    let mut expired = request(snapshot.clone(), keys.clone(), 1 << 20);
    expired.deadline = Instant::now() - Duration::from_secs(1);
    assert!(matches!(
        source.lookup_batch(expired).await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    let mut invalid = mutations.clone();
    invalid[0].value.as_mut().unwrap().ordinal = u64::MAX;
    let mut invalid_snapshot = (*snapshot).clone();
    invalid_snapshot.exact = Some(
        memory
            .batch_upsert(Generation(snapshot.generation), &invalid)
            .unwrap(),
    );
    assert!(matches!(
        source
            .lookup_batch(request(Arc::new(invalid_snapshot), keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    let uncovered = changed_files(&snapshot, false, false);
    assert!(matches!(
        source
            .lookup_batch(request(uncovered, keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Unsupported {
            operation: "uncovered file PK lookup"
        })
    ));
    let deleted = changed_files(&snapshot, true, true);
    assert!(matches!(
        source
            .lookup_batch(request(deleted, keys.clone(), 1 << 20))
            .await,
        Err(EngineError::Corruption { .. })
    ));
    // Install only the controlled local representation of the already-published manifest.
    {
        let mut publication = table.inner.publication.lock().unwrap();
        let mut installed = (*publication.index.view).clone();
        installed.directories = Some(snapshot.clone());
        publication.index.view = Arc::new(installed);
    }
    *table.inner.pk_source.lock().unwrap() = source.clone();
    let second = table.put(tests::batch(vec![7, 7, 11])).await.unwrap();
    table.await_indexed(second.commit_point()).await.unwrap();
    let current = table.read_view().unwrap();
    let winner = current.roots().winner(keys[0].as_bytes()).unwrap();
    assert_eq!(winner.stamp.mutation_ordinal, 1);
    assert_eq!(
        current
            .roots()
            .live_pages()
            .map(|(_, page)| page.cardinality())
            .sum::<u64>(),
        2
    );
    assert_eq!(
        current
            .roots()
            .overlays()
            .map(|(_, file)| file.cardinality())
            .sum::<u64>(),
        1
    );
    let calls = lookups.load(Ordering::Relaxed);
    let third = table.put(tests::batch(vec![7])).await.unwrap();
    table.await_indexed(third.commit_point()).await.unwrap();
    assert_eq!(
        lookups.load(Ordering::Relaxed),
        calls,
        "Tail hit must not query base"
    );
    assert_eq!(
        directory.lookup_batch(&keys, 1 << 20).unwrap()[0]
            .as_ref()
            .unwrap()
            .stamp
            .csn,
        1
    );
    assert!(view.roots().overlays().next().is_none());
    // Cancellation drops the waiter, not the accepted lookup or its resources.
    let hold = Arc::new(LookupHold::default());
    let mut blocked =
        MemoryExact::empty(snapshot.identity.clone(), Generation(snapshot.generation));
    blocked.hold = Some(hold.clone());
    let mut blocked_snapshot = (*snapshot).clone();
    blocked_snapshot.exact = Some(Arc::new(blocked));
    let lease = Arc::new(());
    let weak = Arc::downgrade(&lease);
    let mut blocked_request = request(Arc::new(blocked_snapshot), keys.clone(), 1 << 20);
    blocked_request.lease = Retained::from_arc(lease);
    let permits = Arc::new(Semaphore::new(1));
    let blocked_source = Arc::new(ExactPkSource::new(reader, permits.clone()));
    let task = tokio::spawn(async move { blocked_source.lookup_batch(blocked_request).await });
    hold.entered.notified().await;
    task.abort();
    let cancelled = time::timeout(Duration::from_secs(5), task).await;
    let retained = weak.upgrade().is_some();
    let available = permits.available_permits();
    // Release before assertions so a regression cannot strand the test runtime.
    hold.release();
    assert!(matches!(cancelled, Ok(Err(error)) if error.is_cancelled()));
    assert!(retained, "accepted lookup keeps its request lease");
    assert_eq!(available, 0, "accepted lookup keeps its work permit");
    tests::until(|| weak.upgrade().is_none() && permits.available_permits() == 1).await;
    table.close().await.unwrap();
    service.wal.close().await.unwrap();
}

pub(super) fn changed_files(
    snapshot: &DirectorySnapshot,
    covered: bool,
    delete_all: bool,
) -> Arc<DirectorySnapshot> {
    let files = snapshot.files.as_ref().unwrap();
    let mut shards = Vec::new();
    for stored in &files.directory.test_shards() {
        let mut entries = Vec::new();
        for row in 0..stored.shard.len() {
            let mut entry = stored.shard.entry(&files.layout, row, usize::MAX).unwrap();
            entry.pk_covered = covered;
            entries.push(entry);
        }
        shards.push(StoredShard {
            object: stored.object.clone(),
            shard: Arc::new(Shard::build(&files.layout, &entries).unwrap()),
        });
    }
    let mut roots = files.test_roots();
    if delete_all {
        for data in files.files().unwrap() {
            let (table, history, file, rows) = data.deleted().domain();
            roots.insert(
                file.to_owned(),
                Arc::new(
                    SelectionRoot::new(
                        table.into(),
                        history.into(),
                        file.to_owned(),
                        rows,
                        rows,
                        SelectionMode::All,
                    )
                    .unwrap(),
                ),
            );
        }
    }
    let mut snapshot = snapshot.clone();
    snapshot.files = Some(Arc::new(Snapshot {
        index: files.index.clone(),
        deletions: files.deletions.clone(),
        directory: Directory::new(shards).unwrap(),
        layout: files.layout.clone(),
        roots,
        retention: files.retention.clone(),
    }));
    Arc::new(snapshot)
}
