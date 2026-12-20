//! Real index turns and analytics publications must each have completion capacity.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int64Array;
use tokio::sync::oneshot;
use tokio::time;

use super::index_tests::WorkspaceBarrier;
use super::publication_tests::{Memory, configured, create_table};
use super::query_tests::indexed;
use super::tests::{batch, until};
use crate::api::{IndexTracker, Reader, RecordCursor, Writer};
use crate::database::Database;
use crate::query::QueryCursor;

pub(super) async fn check_rows(mut cursor: QueryCursor, ids: &[i64]) {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for (row, key) in keys.values().iter().enumerate() {
            let value = arrow_cast::display::array_value_to_string(batch.column(1), row).unwrap();
            rows.push((*key, serde_json::from_str::<String>(&value).unwrap()));
        }
    }
    assert_eq!(
        rows,
        ids.iter()
            .map(|&id| (id, format!("value-{id}")))
            .collect::<Vec<_>>()
    );
}

fn check_installed(table: &crate::write::WriteTable, expected: Option<&String>) {
    let head = table.inner.checkpoint.lock().unwrap().test_head().unwrap();
    assert_eq!(&head.current.publication, expected.unwrap());
}

// Hold a captured foreground turn until the installer wins at unchanged Q.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn captured_index_completes_during_publication() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "handoff").await;
    let first = table.put(batch(vec![1, 2])).await.unwrap().commit_point();
    table.await_indexed(first.clone()).await.unwrap();
    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    let query = indexed("SELECT id, variant_to_json(value) FROM handoff ORDER BY id");
    let old = table.query(query.clone()).await.unwrap();
    let (captured, reached) = oneshot::channel();
    let (release, held) = oneshot::channel();
    *table.inner.index_hooks.before_workspace.lock().unwrap() = Some(WorkspaceBarrier {
        captured,
        release: held,
    });
    let second = table.put(batch(vec![2, 3])).await.unwrap().commit_point();
    time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap()
        .unwrap();
    let observer = table.publish_checkpoint().unwrap();
    assert_eq!(Some(&observer.publication_id), ready.publication.as_ref());
    let service = &table.inner.service;
    let installed = time::timeout(Duration::from_secs(5), observer.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(installed, first);
    assert!(!*table.inner.index_idle.borrow());
    assert_eq!(table.watermarks().unwrap().indexed(), first);
    check_installed(&table, ready.publication.as_ref());
    release.send(()).unwrap();
    table.await_indexed(second.clone()).await.unwrap();
    let p = table.watermarks().unwrap();
    assert_eq!(
        (p.checkpointed(), p.indexed(), p.committed()),
        (first, second.clone(), second)
    );
    check_rows(old, &[1, 2]).await;
    check_rows(table.query(query).await.unwrap(), &[1, 2, 3]).await;
    table.discard_local_checkpoint().await.unwrap();
    let close = time::timeout(Duration::from_secs(5), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(close.unresolved_operation.is_none());
    assert_eq!(
        service.q_workspace.available_bytes().unwrap(),
        service.config.write.index_workspace_bytes
    );
    println!(
        "original publication installed; C/Q/I={}/{}/{}; old and new rows verified; close={close:?}",
        p.checkpointed().csn,
        p.indexed().csn,
        p.committed().csn
    );
}

// A compaction and a checkpoint of different histories share one handoff slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_and_checkpoint_share_handoff_without_blocking_index() {
    use std::sync::atomic::Ordering;

    use super::analytics_checkpoint_tests::compaction_flush_values;
    use crate::api::CheckpointPhase;

    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let a = create_table(&db, "compact").await;
    let b = create_table(&db, "publish").await;
    compaction_flush_values(&a, vec![1, 2]).await;
    compaction_flush_values(&a, vec![2, 3]).await;
    let first = b.put(batch(vec![7])).await.unwrap().commit_point();
    b.await_indexed(first.clone()).await.unwrap();
    let checkpoint = b.request_checkpoint().unwrap().wait().await.unwrap();
    a.set_compaction_enabled(true).unwrap();
    let compact = a.request_compaction().unwrap().wait().await.unwrap();
    assert!(compact.compaction.is_some());
    let generation = a.read_view().unwrap().directories().unwrap().generation;
    let query = indexed("SELECT id, variant_to_json(value) FROM compact ORDER BY id");
    let old = a.query(query.clone()).await.unwrap();
    a.inner
        .publication_hooks
        .arm(CheckpointPhase::PrepareInstall);
    let holder = a.publish_checkpoint().unwrap();
    assert_eq!(Some(&holder.publication_id), compact.publication.as_ref());
    until(|| a.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    let pool = &a.inner.service.handoff_workspace;
    assert_eq!(pool.available_bytes().unwrap(), 0);
    let waiter = b.publish_checkpoint().unwrap();
    assert_eq!(
        Some(&waiter.publication_id),
        checkpoint.publication.as_ref()
    );
    until(|| pool.waiting_borrows() == 1).await;
    drop(waiter.clone());
    let next = b.put(batch(vec![8])).await.unwrap().commit_point();
    time::timeout(Duration::from_secs(5), b.await_indexed(next.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.watermarks().unwrap().checkpointed().csn, 0);
    assert_eq!(pool.available_bytes().unwrap(), 0);
    a.inner.publication_hooks.release.notify_one();
    assert_eq!(holder.wait().await.unwrap(), compact.target);
    check_installed(&a, compact.publication.as_ref());
    assert_eq!(
        a.read_view().unwrap().directories().unwrap().generation,
        generation + 1
    );
    assert_eq!(waiter.wait().await.unwrap(), first);
    check_installed(&b, checkpoint.publication.as_ref());
    let p = b.watermarks().unwrap();
    assert_eq!(
        (p.checkpointed(), p.indexed(), p.committed()),
        (first, next.clone(), next)
    );
    check_rows(old, &[1, 2, 3]).await;
    check_rows(a.query(query).await.unwrap(), &[1, 2, 3]).await;
    check_rows(
        b.query(indexed(
            "SELECT id, variant_to_json(value) FROM publish ORDER BY id",
        ))
        .await
        .unwrap(),
        &[7, 8],
    )
    .await;
    a.discard_local_checkpoint().await.unwrap();
    b.discard_local_checkpoint().await.unwrap();
    let close = time::timeout(Duration::from_secs(5), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(close.unresolved_operation.is_none());
    let bytes = a.inner.service.config.write.index_workspace_bytes;
    assert_eq!(pool.available_bytes().unwrap(), bytes);
    assert_eq!(
        a.inner.service.q_workspace.available_bytes().unwrap(),
        bytes
    );
    println!(
        "shared publications {:?} and {:?}; compaction C={} generation {}->{}; second Q advanced with handoff full; pools restored to {bytes}; close={close:?}",
        compact.publication,
        checkpoint.publication,
        compact.target.csn,
        generation,
        generation + 1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_handoff_expires_before_index_pause() {
    use crate::api::EngineError;
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    config.checkpoint.retry_round_timeout = Duration::from_secs(2);
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "deadline").await;
    let put = table.put(batch(vec![1])).await.unwrap().commit_point();
    table.await_indexed(put).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let service = &table.inner.service;
    let bytes = service.config.write.index_workspace_bytes;
    let occupied = service.handoff_workspace.try_borrow(bytes).unwrap();
    let pending = table.publish_checkpoint().unwrap();
    until(|| service.handoff_workspace.waiting_borrows() == 1).await;
    let result = time::timeout(Duration::from_secs(5), pending.wait())
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            Err(EngineError::MaintenanceDeadline {
                phase: "analytics prepare"
            })
        ),
        "{result:?}"
    );
    assert_eq!(service.handoff_workspace.waiting_borrows(), 0);
    assert_eq!(service.handoff_workspace.available_bytes().unwrap(), 0);
    assert_eq!(service.q_workspace.available_bytes().unwrap(), bytes);
    assert!(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .pause
            .is_none()
    );
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    drop(occupied);
    assert_eq!(service.handoff_workspace.available_bytes().unwrap(), bytes);
    table.discard_local_checkpoint().await.unwrap();
    let close = time::timeout(Duration::from_secs(5), db.close())
        .await
        .unwrap();
    assert!(
        matches!(close, Err(crate::catalog::CatalogError::RecoveryRequired(reason)) if reason == "maintenance round deadline before analytics prepare")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_workspace_does_not_block_foreground_indexing() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "dir_iso").await;
    let service = &table.inner.service;
    let dir_bytes = service.config.analytics_tree.global_workspace_bytes;
    let q_bytes = service.config.write.index_workspace_bytes;
    let occupied = service.directory_workspace.try_borrow(dir_bytes).unwrap();
    assert_eq!(service.directory_workspace.available_bytes().unwrap(), 0);
    assert_eq!(service.q_workspace.available_bytes().unwrap(), q_bytes);
    let rev = table
        .put(batch(vec![1, 2, 3]))
        .await
        .unwrap()
        .commit_point();
    time::timeout(Duration::from_secs(5), table.await_indexed(rev.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(table.watermarks().unwrap().indexed(), rev);
    assert_eq!(service.q_workspace.available_bytes().unwrap(), q_bytes);
    drop(occupied);
    assert_eq!(
        service.directory_workspace.available_bytes().unwrap(),
        dir_bytes
    );
    let close = time::timeout(Duration::from_secs(5), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(close.unresolved_operation.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_lookup_completes_while_exact_work_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let table = create_table(&db, "exact_iso").await;
    let first = table.put(batch(vec![1, 2])).await.unwrap().commit_point();
    table.await_indexed(first).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    // Hold exact_work as checkpoint directory construction/installation does.
    let occupied = table
        .inner
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let second = table.put(batch(vec![1, 3])).await.unwrap().commit_point();
    time::timeout(Duration::from_secs(2), table.await_indexed(second.clone()))
        .await
        .expect("foreground index exact lookup must not block on exact_work")
        .unwrap();
    assert_eq!(table.watermarks().unwrap().indexed(), second);
    drop(occupied);
    let close = time::timeout(Duration::from_secs(5), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(close.unresolved_operation.is_none());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catch_up_shares_winners_and_revalidates_overwrites_deletes_and_reinserts() {
    use crate::api::{Delete, Update};

    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.interval = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "guard".into())
        .await
        .unwrap();
    let table = create_table(&db, "handoff").await;
    let base = table
        .put(batch(vec![1, 2, 3]))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(base.clone()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.put(batch(vec![1, 4, 5])).await.unwrap();
    let keys = |ids| Delete::new(batch(ids).records.project(&[0]).unwrap());
    let pre = table.delete(keys(vec![2])).await.unwrap().commit_point();
    table.await_indexed(pre.clone()).await.unwrap();
    let hooks = &table.inner.publication_hooks;
    hooks.arm(crate::api::CheckpointPhase::Install);
    let observer = table.publish_checkpoint().unwrap();
    until(|| hooks.entered.load(std::sync::atomic::Ordering::Acquire)).await;
    let query = indexed("SELECT id, variant_to_json(value) FROM handoff ORDER BY id");
    let pinned = table.query(query.clone()).await.unwrap();

    table.put(batch(vec![2, 4, 4, 6])).await.unwrap();
    table
        .update(Update::new(batch(vec![1]).records))
        .await
        .unwrap();
    table.delete(keys(vec![1, 4, 5])).await.unwrap();
    table.put(batch(vec![3, 1, 7])).await.unwrap();
    table.delete(keys(vec![7])).await.unwrap();
    let end = table.delete(keys(vec![9999])).await.unwrap().commit_point();
    table.await_indexed(end.clone()).await.unwrap();

    let view = table.read_view().unwrap();
    let oracle = view.roots().rebase_survivors(base.csn);
    hooks.release.notify_one();
    assert_eq!(observer.wait().await.unwrap(), base);
    let new_view = table.read_view().unwrap();
    let roots = new_view.roots();
    assert!(table.checkpoint_sample().local.slices >= end.csn - pre.csn);
    assert_eq!(roots.estimated_bytes(), oracle.estimated_bytes());
    assert_eq!(roots.winners().len(), oracle.winners().len());
    for (key, expected) in oracle.winners() {
        assert!(Arc::ptr_eq(roots.winner(key.as_bytes()).unwrap(), expected));
    }
    assert_eq!(roots.live_pages().len(), oracle.live_pages().len());
    for (id, expected) in oracle.live_pages() {
        assert!(Arc::ptr_eq(roots.live_page(id).unwrap(), expected));
    }
    drop((new_view, oracle, view));
    let p = table.watermarks().unwrap();
    assert_eq!(
        (p.checkpointed(), p.indexed(), p.committed()),
        (base, end.clone(), end)
    );
    check_rows(pinned, &[1, 3, 4, 5]).await;
    check_rows(table.query(query).await.unwrap(), &[1, 2, 3, 6]).await;
    db.close().await.unwrap();
}
