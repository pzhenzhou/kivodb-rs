use std::sync::Mutex;

use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{CheckpointPhase, QueryableTracker, ServiceLifecycle, Writer};
use crate::domain::error::EngineError;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn impossible_result_history_blocks_only_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.max_result_records = 1;
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    super::publication_tests::bind(t, &c).await;
    let first = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(first.revision()).await.unwrap();
    assert!(matches!(
        t.submit_put(batch(vec![2])),
        Err(EngineError::ReservationRejected(e)) if e.dimension == "revision coverage"
    ));
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target.revision, 1);
    assert_eq!(t.progress().unwrap().ingested().revision, 1);
    close(&service, &tables).await;
}

#[derive(Default)]
pub(super) struct Hooks {
    state: Mutex<(bool, bool, bool)>,
    changed: std::sync::Condvar,
}
impl Hooks {
    /// Block the calling thread while the hook is held.
    pub fn enter(&self) {
        let mut state = self.state.lock().unwrap();
        if !state.0 {
            return;
        }
        state.1 = true;
        self.changed.notify_all();
        let (state, timeout) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(20), |s| !s.2)
            .unwrap();
        assert!(!timeout.timed_out() && state.2);
    }

    fn hold(&self) {
        self.state.lock().unwrap().0 = true;
    }

    fn release(&self) {
        self.state.lock().unwrap().2 = true;
        self.changed.notify_all();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_close_joins_build_and_keeps_cleanup_debt() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["one", "two"]).await;
    let t = &tables[0];
    super::publication_tests::bind(t, &c).await;
    let other = &tables[1];
    super::publication_tests::bind(other, &c).await;
    let result = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(result.revision()).await.unwrap();
    t.inner.checkpoint_hooks.hold();
    drop(t.request_checkpoint().unwrap());
    until(|| t.inner.checkpoint_hooks.state.lock().unwrap().1).await;
    let other_result = other.put(batch(vec![2])).await.unwrap();
    other
        .await_queryable(other_result.revision())
        .await
        .unwrap();
    let waiting = other.request_checkpoint().unwrap();
    // A queued Close can finish without waiting for another history's local lease.
    assert!(other.close().await.unwrap().failures.is_empty());
    assert!(matches!(waiting.wait().await, Err(EngineError::Closed)));
    let observer = t.clone();
    let close_waiter = tokio::spawn(async move { observer.close().await });
    until(|| t.inner.closing.load(Ordering::Acquire)).await;
    assert!(t.inner.close_done.borrow().is_none());
    close_waiter.abort();
    t.inner.checkpoint_hooks.release();
    let report = t.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    // Writer roots can remain empty; accepted local artifacts must be removed.
    for entry in std::fs::read_dir(&c.checkpoint.directory).unwrap() {
        let entry = entry.unwrap();
        assert!(matches!(
            entry.file_name().to_str(),
            Some("analytics-files" | "compaction-files" | "pk-files")
        ));
        assert!(std::fs::read_dir(entry.path()).unwrap().next().is_none());
    }
    assert_eq!(service.checkpoint_space.available_permits(), 1);
    service.wal.close().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.checkpoint.directory = dir
        .path()
        .join("checkpoints")
        .to_string_lossy()
        .into_owned();
    let (_, service, tables) = fixture(&c, &["debt"]).await;
    let t = &tables[0];
    super::publication_tests::bind(t, &c).await;
    let result = t.put(batch(vec![1])).await.unwrap();
    t.await_queryable(result.revision()).await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(t.checkpoint_sample().phase, CheckpointPhase::LocalReady);
    let path = t.checkpoint_sample().local_directory.unwrap();
    let displaced = path.with_extension("held");
    std::fs::rename(&path, &displaced).unwrap();
    std::fs::write(&path, b"not a directory").unwrap();
    t.inner.cleanup_hooks.hold();
    let observer = t.clone();
    let discard = tokio::spawn(async move { observer.discard_local_checkpoint().await });
    until(|| t.inner.cleanup_hooks.state.lock().unwrap().1).await;
    assert_eq!(t.checkpoint_sample().phase, CheckpointPhase::Cleaning);
    t.inner.cleanup_hooks.release();
    assert!(discard.await.unwrap().is_err());
    let sample = t.checkpoint_sample();
    assert_eq!(sample.phase, CheckpointPhase::CleanupDebt);
    assert!(sample.cleanup_debt_bytes > 0);
    assert_eq!(service.checkpoint_space.available_permits(), 0);
    // Debt rejects new work and publication with one error.
    for rejected in [
        t.request_checkpoint().map(|_| ()),
        t.publish_checkpoint().map(|_| ()),
    ] {
        assert!(matches!(
            rejected,
            Err(EngineError::ResourceExhausted {
                resource: "checkpoint cleanup debt"
            })
        ));
    }
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(displaced, &path).unwrap();
    t.discard_local_checkpoint().await.unwrap();
    assert_eq!(t.checkpoint_sample().phase, CheckpointPhase::Idle);
    assert_eq!(service.checkpoint_space.available_permits(), 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_checkpoint_keeps_winners_and_original_results() {
    let dir = tempfile::tempdir().unwrap();
    let c = super::publication_tests::configured(&dir);
    let (_, service, tables) = fixture(&c, &["winners"]).await;
    let table = &tables[0];
    let objects = super::publication_tests::bind(table, &c).await;
    let first = table.put(batch(vec![9, 7, 9])).await.unwrap();
    let second = table.put(batch(vec![7])).await.unwrap();
    table.await_queryable(second.revision()).await.unwrap();
    let old = table.read_view().unwrap();
    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target, second.revision());
    assert_eq!(ready.utilization.winners, 2);
    assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let values = super::tests::base_values(&view);
    assert_eq!(values.len(), 2);
    assert!(
        values
            .iter()
            .any(|value| value.stamp.revision == 1 && value.stamp.mutation_ordinal == 2)
    );
    assert!(
        values
            .iter()
            .any(|value| value.stamp.revision == 2 && value.stamp.mutation_ordinal == 0)
    );
    assert_eq!(old.checkpoint(), 0);
    assert_eq!(old.roots().primary().len(), 2);
    let manifest = objects
        .objects
        .lock()
        .unwrap()
        .get(view.base_manifest().map(|id| &id.key).unwrap())
        .unwrap()
        .bytes
        .clone();
    let manifest: serde_json::Value = serde_json::from_slice(manifest.as_slice()).unwrap();
    assert!(manifest.get("primary").is_none());
    assert!(manifest.get("files").is_none());
    assert!(manifest.get("pk").is_some());
    assert!(manifest.get("zonemap_index").is_some());
    assert!(manifest.get("deletions").is_some());
    use crate::api::{OperationState, OperationTracker};

    assert!(
        matches!(table.resolve_operation(first.operation).await.unwrap().state, OperationState::Committed(result) if result.result.original == first.original)
    );
    table.discard_local_checkpoint().await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poisoned_checkpoint_owners_finish_close_with_failure() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_, service, tables) = fixture(&c, &["poisoned"]).await;
    let table = tables[0].inner.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = table.checkpoint_writers.lock().unwrap();
            panic!("injected checkpoint owner poison");
        })
        .join()
        .is_err()
    );
    let report = tables[0].close().await.unwrap();
    assert!(
        report
            .failures
            .iter()
            .any(|error| matches!(error, EngineError::ComponentFailed { .. }))
    );
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_resolution_preserves_known_results_and_rejects_absence() {
    use crate::api::{OperationState, OperationTracker};

    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_, service, tables) = fixture(&c, &["closed_resolution"]).await;
    let table = &tables[0];
    let put = table.put(batch(vec![1])).await.unwrap();
    table.close().await.unwrap();
    assert!(
        matches!(table.resolve_operation(put.operation.clone()).await.unwrap().state,
        OperationState::Committed(result) if result.result == put)
    );
    assert!(matches!(
        table
            .resolve_operation(crate::common::identity::OperationId::new("unknown".into()).unwrap())
            .await,
        Err(EngineError::Closed)
    ));
    service.wal.close().await.unwrap();
}
