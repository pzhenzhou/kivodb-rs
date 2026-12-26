//! Deterministic schedules for the two sides of the equal-Q switch.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::time::timeout;

use super::{Hold, Memory, batch, bind, close, configured, create_table, fixture, until};
use crate::api::{
    CheckpointPhase, CheckpointTracker, Delete, IndexTracker, ServiceLifecycle, Writer,
};
use crate::common::config::AnalyticsFormatLimits;
use crate::database::Database;
use crate::domain::error::EngineError;
use crate::index::base::{PkRequest, PkResults, PkSnapshot};
use crate::write::{WriteTable, analytics_tests};

async fn indexed(t: &WriteTable, ids: Vec<i64>) {
    let r = t.put(batch(ids)).await.unwrap().commit_point();
    timeout(Duration::from_secs(5), t.await_indexed(r))
        .await
        .unwrap()
        .unwrap();
}

async fn build(t: &WriteTable) {
    indexed(t, vec![1, 2]).await;
    t.request_checkpoint().unwrap().wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn advancing_holds_keep_q_live_and_retain_the_old_view() {
    for phase in [
        Hold::Phase(CheckpointPhase::PrepareInstall),
        Hold::Phase(CheckpointPhase::Publish),
        Hold::Phase(CheckpointPhase::Install),
        Hold::Switch,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = configured(&dir);
        let (_, service, tables) = fixture(&c, &["live"]).await;
        let t = &tables[0];
        let memory = bind(t, &c).await;
        build(t).await;
        let hook = if phase == Hold::Phase(CheckpointPhase::Publish) {
            &memory.response
        } else {
            &t.inner.publication_hooks
        };
        hook.arm(phase);
        let waiter = t.publish_checkpoint().unwrap();
        until(|| hook.entered.load(Ordering::Acquire)).await;
        indexed(t, vec![2, 3]).await;
        indexed(t, vec![4]).await;
        let old = t.read_view().unwrap();
        assert_eq!((old.checkpoint_csn(), old.indexed_csn()), (0, 3));
        assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
        assert!(t.checkpoint_sample().pause_age.is_none());
        hook.release.notify_one();
        assert_eq!(waiter.wait().await.unwrap().csn, 1);
        let view = t.read_view().unwrap();
        assert_eq!((view.checkpoint_csn(), view.indexed_csn()), (1, 3));
        assert_eq!(view.roots().charged_revisions(), [2, 3]);
        assert_eq!(view.roots().winners().len(), 3);
        assert_eq!(old.roots().winners().len(), 4);
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        println!(
            "hold={phase:?} C=0 Q=1->3 pauses=0 {:?}",
            t.checkpoint_sample().local
        );
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn four_late_anchors_and_busy_locks_keep_the_completed_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.batch_rows = 1;
    c.checkpoint.retry_attempts = 3;
    let (_, service, tables) = fixture(&c, &["race"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    build(t).await;
    let hook = &t.inner.publication_hooks;
    hook.arm(Hold::Switch);
    let waiter = t.publish_checkpoint().unwrap();
    let mut scans = Vec::new();
    for i in 0..4 {
        until(|| hook.entered.load(Ordering::Acquire)).await;
        assert_eq!(t.checkpoint_sample().local.completed_h, 1 + i);
        indexed(t, vec![3 + i as i64]).await;
        // The lane takes the publication lock once more after notifying Q.
        // Separate the four stale attempts from the six forced busy locks.
        until(|| *t.inner.index_idle.borrow()).await;
        scans.push(
            t.inner
                .publication
                .lock()
                .unwrap()
                .index
                .view
                .tail()
                .enumerations
                .clone(),
        );
        hook.arm(Hold::Switch);
        hook.release.notify_one();
    }
    until(|| hook.entered.load(Ordering::Acquire)).await;
    assert!(t.inner.publication.lock().unwrap().index.pause.is_some());
    hook.busy.store(6, Ordering::Release);
    hook.advisory.store(true, Ordering::Release);
    hook.release.notify_one();
    waiter.wait().await.unwrap();
    let sample = t.checkpoint_sample();
    let s = sample.local;
    assert_eq!(sample.catch_up_switch_races, s.switch_races);
    assert_eq!(sample.priority_pool_pressure_count, 0);
    assert_eq!(
        sample.advancing_index_pause_count,
        hook.pause_acquisitions.load(Ordering::Relaxed) as u64
    );
    assert_eq!(sample.priority_delta_revisions_total, 1);
    assert_eq!(sample.priority_delta_revisions_max, 1);
    println!("races {s:?}");
    assert!(s.switch_races >= 4 && s.lock_yields >= 6);
    assert_eq!(
        (s.completed_h, s.slices, s.consecutive_io_failures),
        (5, 4, 0)
    );
    assert!(s.advisory_failure.is_some());
    assert_eq!(
        scans
            .iter()
            .map(|n| n.load(Ordering::Relaxed))
            .sum::<usize>(),
        0
    );
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    {
        let p = t.inner.publication.lock().unwrap();
        assert_eq!(p.index.anchors.front().unwrap().indexed_csn, 2);
        assert_eq!(p.index.anchors.back().unwrap().indexed_csn, 5);
        assert_eq!(p.index.view.checkpoint_csn(), 1);
    }
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stalled_install_keeps_one_ticket_and_frees_the_build_slot() {
    for expire in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.workers = 1;
        let (_, service, tables) = fixture(&c, &["first", "queued"]).await;
        let a = &tables[0];
        let b = &tables[1];
        let memory = bind(a, &c).await;
        bind(b, &c).await;
        build(a).await;
        indexed(b, vec![11]).await;
        let queued = b.request_checkpoint().unwrap();
        let hook = &a.inner.publication_hooks;
        hook.arm(CheckpointPhase::Install);
        let waiter = a.publish_checkpoint().unwrap();
        until(|| hook.entered.load(Ordering::Acquire)).await;
        timeout(Duration::from_secs(5), queued.wait())
            .await
            .unwrap()
            .unwrap();
        let id = waiter.publication_id.clone();
        let joined = a.resume_publication(&id).unwrap();
        hook.interrupts
            .store(if expire { 1 } else { 3 }, Ordering::Release);
        hook.expire.store(expire, Ordering::Release);
        hook.release.notify_one();
        for result in [
            waiter.wait().await,
            joined.wait().await,
            a.await_checkpointed(a.watermarks().unwrap().indexed())
                .await,
        ] {
            assert!(
                matches!(result, Err(EngineError::LocalInstallStalled { .. })),
                "{result:?}"
            );
        }
        assert_eq!(
            a.checkpoint_sample().local.consecutive_io_failures,
            if expire { 1 } else { 3 }
        );
        indexed(a, vec![3]).await;
        assert_eq!(a.watermarks().unwrap().checkpointed().csn, 0);
        if expire {
            a.resume_publication(&id).unwrap().wait().await.unwrap();
        } else {
            let report = a.close().await.unwrap();
            assert!(report.failures.is_empty(), "{report:?}");
        }
        assert_eq!(a.watermarks().unwrap().checkpointed().csn, 1);
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        close(&service, &tables).await;
    }
}

struct FailSecond {
    second: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    source: Arc<dyn PkSnapshot>,
    calls: AtomicUsize,
}
impl PkSnapshot for FailSecond {
    fn lookup_batch(
        &self,
        request: PkRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<PkResults, EngineError>> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 1 {
            return Box::pin(async {
                self.second.notify_one();
                self.resume.notified().await;
                Err(EngineError::LocalIo(
                    std::io::Error::from(std::io::ErrorKind::Interrupted).into(),
                ))
            });
        }
        self.source.lookup_batch(request)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn failed_second_lookup_resumes_inside_the_revision() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.analytics_tree.keys_per_chunk = 2;
    let (_, service, tables) = fixture(&c, &["partial"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    build(t).await;
    memory.response.arm(CheckpointPhase::Publish);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| memory.response.entered.load(Ordering::Acquire)).await;
    indexed(t, vec![1, 1, 2, 3]).await;
    let delete = |ids| Delete::new(batch(ids).records.project(&[0]).unwrap());
    let r = t.delete(delete(vec![99])).await.unwrap().commit_point();
    t.await_indexed(r).await.unwrap();
    let source = Arc::new(FailSecond {
        second: Default::default(),
        resume: Default::default(),
        source: t.inner.pk_source.lock().unwrap().clone(),
        calls: AtomicUsize::new(0),
    });
    *t.inner.pk_source.lock().unwrap() = source.clone();
    memory.response.release.notify_one();
    timeout(Duration::from_secs(5), source.second.notified())
        .await
        .unwrap();
    let snapshot = t.checkpoint_sample().local;
    assert_eq!(
        (
            snapshot.completed_h,
            snapshot.completed_rev,
            snapshot.mutation_offset,
            snapshot.slices
        ),
        (1, 1, c.analytics_tree.keys_per_chunk, 1)
    );
    source.resume.notify_one();
    waiter.wait().await.unwrap();
    let view = t.read_view().unwrap();
    assert_eq!(view.roots().charged_revisions(), [2, 3]);
    assert_eq!(view.roots().winners().len(), 3);
    assert_eq!(source.calls.load(Ordering::Acquire), 3);
    assert_eq!(t.checkpoint_sample().local.slices, 3);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(view.roots().overlays().len(), 1);
    assert_eq!(
        view.roots()
            .overlays()
            .map(|(_, file)| file.cardinality())
            .sum::<u64>(),
        2
    );
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn same_checkpoint_rewrite_keeps_proposal_without_pause_until_current_is_known() {
    use crate::write::analytics_checkpoint_tests::compaction_flush_values;
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.interval = Duration::ZERO;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c, "db".into())
        .await
        .unwrap();
    let t = create_table(&db, "rewrite").await;
    compaction_flush_values(&t, vec![1, 2]).await;
    compaction_flush_values(&t, vec![2, 3]).await;
    t.set_compaction_enabled(true).unwrap();
    let ready = t.request_compaction().unwrap().wait().await.unwrap();
    memory.mode.store(1, Ordering::Release);
    let waiter = t.publish_checkpoint().unwrap();
    assert!(matches!(
        waiter.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    assert!(t.inner.checkpoint.lock().unwrap().test_has_pending());
    assert_eq!(
        t.inner
            .publication_hooks
            .pause_acquisitions
            .load(Ordering::Relaxed),
        0
    );
    memory.mode.store(0, Ordering::Release);
    t.resume_publication(&ready.publication.unwrap())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    db.close().await.unwrap();
}

struct BlockingLookup {
    release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl PkSnapshot for BlockingLookup {
    fn lookup_batch(
        &self,
        request: PkRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<PkResults, EngineError>> {
        let release = self.release.lock().unwrap().take().unwrap();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let _ = release.blocking_recv();
                drop(request);
            })
            .await
            .unwrap();
            Ok(vec![])
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn timed_out_handoff_keeps_its_loan_while_foreground_progresses() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["timeout", "active"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    bind(&tables[1], &c).await;
    indexed(t, vec![1]).await;
    let (release, held) = tokio::sync::oneshot::channel();
    *t.inner.pk_source.lock().unwrap() = Arc::new(BlockingLookup {
        release: std::sync::Mutex::new(Some(held)),
    });
    let pool = &t.inner.service.handoff_workspace;
    let bytes = c.write.index_workspace_bytes;
    let workspace = Arc::new(pool.borrow(bytes).await.unwrap());
    let view = t.read_view().unwrap();
    let keys = view
        .roots()
        .winners()
        .map(|(key, _)| key)
        .cloned()
        .collect::<Vec<_>>();
    let result = crate::write::indexing::resolve_base_for_handoff(
        &t.inner,
        view.directories().unwrap().clone(),
        &keys,
        workspace,
        std::time::Instant::now() + Duration::from_millis(75),
    )
    .await;
    assert!(matches!(
        result,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    assert_eq!(pool.available_bytes().unwrap(), 0);
    indexed(&tables[1], vec![2]).await;
    release.send(()).unwrap();
    until(|| pool.available_bytes().unwrap() == bytes).await;
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drop_rejects_undispatched_work_and_drains_a_dispatched_cas() {
    for phase in [
        Hold::Phase(CheckpointPhase::PrepareInstall),
        Hold::Phase(CheckpointPhase::Publish),
        Hold::Phase(CheckpointPhase::Install),
        Hold::Switch,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = configured(&dir);
        let (_, service, tables) = fixture(&c, &["retire"]).await;
        let t = &tables[0];
        let memory = bind(t, &c).await;
        build(t).await;
        let hook = if phase == Hold::Phase(CheckpointPhase::Publish) {
            &memory.response
        } else {
            &t.inner.publication_hooks
        };
        hook.arm(phase);
        let waiter = t.publish_checkpoint().unwrap();
        until(|| hook.entered.load(Ordering::Acquire)).await;
        t.begin_drop("op".into()).unwrap();
        t.commit_drop();
        hook.release.notify_one();
        let result = waiter.wait().await;
        if phase == Hold::Phase(CheckpointPhase::PrepareInstall) {
            assert!(
                matches!(
                    result,
                    Err(EngineError::Dropped | EngineError::DropPending { .. })
                ),
                "{result:?}"
            );
            assert!(memory.attempts.lock().unwrap().is_empty());
        } else {
            assert_eq!(result.unwrap().csn, 1);
            assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        }
        let _report = t.close().await.unwrap();
        assert!(!t.inner.checkpoint.lock().unwrap().test_has_pending());
        t.detach_retired().await;
        service.wal.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cleanup_debt_releases_the_next_table_before_local_completion() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.workers = 1;
    c.checkpoint.retry_interval = Duration::from_millis(250);
    let (_, service, tables) = fixture(&c, &["debt", "queued"]).await;
    let a = &tables[0];
    let b = &tables[1];
    let memory = bind(a, &c).await;
    bind(b, &c).await;
    build(a).await;
    indexed(b, vec![3]).await;
    let queued = b.request_checkpoint().unwrap();
    let path = a.checkpoint_sample().local_directory.unwrap();
    let saved = path.with_extension("saved");
    memory.response.arm(CheckpointPhase::Publish);
    a.inner.publication_hooks.arm(CheckpointPhase::Install);
    let waiter = a.publish_checkpoint().unwrap();
    until(|| memory.response.entered.load(Ordering::Acquire)).await;
    std::fs::rename(&path, &saved).unwrap();
    std::fs::write(&path, b"obstruction").unwrap();
    memory.response.release.notify_one();
    until(|| a.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    let debt = a.checkpoint_sample();
    assert!(debt.cleanup_debt_bytes > 0);
    assert_eq!(debt.local_directory.as_ref(), Some(&path));
    assert_eq!(b.checkpoint_sample().builds, 0);
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&saved, &path).unwrap();
    timeout(Duration::from_secs(5), queued.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.checkpoint_sample().cleanup_debt_bytes, 0);
    assert!(a.checkpoint_sample().local_directory.is_none());
    assert!(!path.exists());
    b.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(a.watermarks().unwrap().checkpointed().csn, 0);
    a.inner.publication_hooks.release.notify_one();
    waiter.wait().await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn capacity_deferral_keeps_demand_without_an_observer() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(25);
    let (_, service, tables) = fixture(&c, &["defer"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    build(t).await;
    let path = t.checkpoint_sample().local_directory.unwrap();
    let pool = c.write.index_handoff_pool_bytes;
    let reservation = service
        .resources
        .reserve(
            &mut service.resources.lock(),
            vec![crate::resources::Claim::global("index handoff", pool, pool)],
            "test saturation",
        )
        .unwrap();
    assert!(matches!(
        t.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::ReservationRejected(_))
    ));
    assert!(!path.exists());
    assert_eq!(memory.attempts.lock().unwrap().len(), 0);
    until(|| {
        t.maintenance_sample().checkpoint_retry.class == Some(crate::api::RetryClass::Capacity)
    })
    .await;
    t.inner
        .publication_hooks
        .interrupts
        .store(2, Ordering::Release);
    drop(reservation);
    until(|| t.watermarks().unwrap().checkpointed().csn == 1).await;
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(t.checkpoint_sample().builds, 2);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn real_time_increment_rebuilds_on_equal_q_switch_with_ingested_only_append() {
    use crate::api::Reader;
    use crate::query::QueryRequest;
    use crate::write::handoff_tests::check_rows;
    use crate::write::query_tests::indexed as indexed_query;
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.interval = Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into())
        .await
        .unwrap();
    let t = create_table(&db, "delta").await;
    build(&t).await;
    let hook = &t.inner.publication_hooks;
    hook.arm(Hold::Switch);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| hook.entered.load(Ordering::Acquire)).await;
    t.hold_index_builds();
    let last = t.put(batch(vec![2, 3])).await.unwrap().commit_point();
    let sql = "SELECT id, variant_to_json(value) FROM delta ORDER BY id";
    let old = t.query(QueryRequest::new(sql)).await.unwrap();
    hook.release.notify_one();
    waiter.wait().await.unwrap();
    let p = t.watermarks().unwrap();
    assert_eq!(
        (p.checkpointed().csn, p.indexed().csn, p.committed().csn),
        (1, 1, 2)
    );
    assert_eq!(t.checkpoint_sample().local.switch_races, 0);
    check_rows(t.query(indexed_query(sql)).await.unwrap(), &[1, 2]).await;
    check_rows(t.query(QueryRequest::new(sql)).await.unwrap(), &[1, 2, 3]).await;
    check_rows(old, &[1, 2, 3]).await;
    t.release_index_builds();
    t.await_indexed(last).await.unwrap();
    check_rows(t.query(indexed_query(sql)).await.unwrap(), &[1, 2, 3]).await;
    db.close().await.unwrap();
}

struct HeldLookup {
    first_width: AtomicUsize,
    source: Arc<dyn PkSnapshot>,
    checkpoint: u64,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}
impl PkSnapshot for HeldLookup {
    fn lookup_batch(
        &self,
        request: PkRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            if request.snapshot.checkpoint == self.checkpoint
                && self.calls.fetch_add(1, Ordering::Relaxed) == 0
            {
                self.first_width
                    .store(request.keys.len(), Ordering::Relaxed);
                self.entered.notify_one();
                self.release.notified().await;
                if self.checkpoint == 0 {
                    return Err(EngineError::MaintenanceDeadline {
                        phase: "stale foreground",
                    });
                }
            }
            self.source.lookup_batch(request).await
        })
    }
}

fn hold_lookup(t: &WriteTable, checkpoint: u64) -> Arc<HeldLookup> {
    let mut owner = t.inner.pk_source.lock().unwrap();
    let hold = Arc::new(HeldLookup {
        first_width: AtomicUsize::new(0),
        source: owner.clone(),
        checkpoint,
        entered: Default::default(),
        release: Default::default(),
        calls: AtomicUsize::new(0),
    });
    *owner = hold.clone();
    hold
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stale_lookup_cannot_fail_a_new_base() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["stale"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    build(t).await;
    let hold = hold_lookup(t, 0);
    let next = t.put(batch(vec![2, 3])).await.unwrap().commit_point();
    timeout(Duration::from_secs(5), hold.entered.notified())
        .await
        .unwrap();
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    hold.release.notify_one();
    timeout(Duration::from_secs(5), t.await_indexed(next))
        .await
        .unwrap()
        .unwrap();
    {
        let p = t.inner.publication.lock().unwrap();
        assert_eq!(p.index.sample.stale_builds, 1);
        assert_eq!(p.index.sample.failure_epoch, 0);
        assert_eq!(p.index.view.roots.winners().len(), 2);
    }
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn fixed_endpoint_keeps_foreground_live_during_private_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["during"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    build(t).await;
    let hold = hold_lookup(t, 1);
    memory.response.arm(CheckpointPhase::Publish);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| memory.response.entered.load(Ordering::Acquire)).await;
    indexed(t, vec![2]).await;
    memory.response.release.notify_one();
    timeout(Duration::from_secs(5), hold.entered.notified())
        .await
        .unwrap();
    let sample = t.checkpoint_sample().local;
    assert!(sample.directory_staged);
    assert_eq!(
        (
            sample.completed_h,
            sample.pinned_source_q,
            sample.completed_rev,
            sample.mutation_offset
        ),
        (1, 2, 1, 0)
    );
    indexed(t, vec![3]).await;
    indexed(t, vec![4]).await;
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    hold.release.notify_one();
    waiter.wait().await.unwrap();
    let sample = t.checkpoint_sample();
    assert_eq!(sample.local.completed_h, 4);
    assert_eq!(sample.local.slices, 3);
    assert_eq!(sample.advancing_index_pause_count, 0);
    assert_eq!(sample.priority_lookup_us, 0);
    assert_eq!(sample.priority_cpu_queue_us, 0);
    assert_eq!(sample.priority_rebind_us, 0);
    assert_eq!(sample.priority_release_roots_us, 0);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    println!(
        "catch-up lookup hold C=0 Q=2->4 pauses=0 {:?}",
        t.checkpoint_sample().local
    );
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn exhausted_workspace_rounds_keep_the_confirmed_owner_without_observers() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(1);
    let (_, service, tables) = fixture(&c, &["starved"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    build(t).await;
    let hook = &t.inner.publication_hooks;
    hook.arm(CheckpointPhase::Install);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| hook.entered.load(Ordering::Acquire)).await;
    let id = waiter.publication_id.clone();
    drop(waiter);
    let loan = t
        .inner
        .service
        .handoff_workspace
        .try_borrow(c.write.index_workspace_bytes)
        .unwrap();
    hook.release.notify_one();
    indexed(t, vec![5]).await;
    until(|| {
        matches!(
            t.checkpoint_sample().failure,
            Some(EngineError::LocalInstallStalled { .. })
        )
    })
    .await;
    let sample = t.checkpoint_sample().local;
    assert!(sample.directory_staged);
    assert_eq!(sample.zero_progress_rounds, 3);
    assert_eq!(sample.consecutive_io_failures, 0);
    // A resumed install must skip staging. An injected staging interruption
    // would consume this counter before it could reach the switch.
    hook.interrupts.store(1, Ordering::Release);
    drop(loan);
    t.resume_publication(&id).unwrap().wait().await.unwrap();
    assert_eq!(hook.interrupts.load(Ordering::Acquire), 1);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn small_workspace_keeps_the_first_unproven_cut_after_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.write.index_workspace_bytes = 2 << 20;
    c.checkpoint.batch_rows = 32_769;
    c.checkpoint.trigger_bytes = u64::MAX;
    c.checkpoint.interval = Duration::ZERO;
    let mut limits = AnalyticsFormatLimits::correctness_profile();
    limits.directory_page.encoded = 64 << 10;
    let (service, table, source) = analytics_tests::fixture_with_limits(&c, limits).await;
    let memory = bind(&table, &c).await;
    build(&table).await;
    // All tail keys miss the two-row base. Keep lookup independent of object I/O.
    *table.inner.pk_source.lock().unwrap() = source;
    for _ in 0..128 {
        indexed(&table, vec![3; 256]).await;
    }
    // The overwrite prefix fits both budgets. Keep the next anchor by
    // mutation count, without enumerating the distinct suffix.
    for start in (3..32_771).step_by(256) {
        indexed(&table, (start..start + 256).collect()).await;
    }
    indexed(&table, vec![4]).await;
    indexed(&table, vec![32_771]).await;
    let scans = table.read_view().unwrap().tail().enumerations.clone();
    let result = table.publish_checkpoint().unwrap().wait().await;
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(result.unwrap().csn, 1);
    assert_eq!(scans.load(Ordering::Relaxed), 0);
    {
        let p = table.inner.publication.lock().unwrap();
        assert_eq!(p.index.view.roots.winners().len(), 32_769);
        assert_eq!(p.index.anchors.len(), 1);
        assert_eq!(p.index.anchors.front().unwrap().indexed_csn, 258);
    }
    close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn catch_up_packs_distinct_keys_across_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.write.index_workspace_bytes = 128 << 20;
    c.write.index_cpu_budget = Duration::from_secs(1);
    c.analytics_tree.keys_per_chunk = 256;
    let (service, t, _) =
        analytics_tests::fixture_with_limits(&c, AnalyticsFormatLimits::correctness_profile())
            .await;
    let memory = bind(&t, &c).await;
    build(&t).await;
    memory.response.arm(CheckpointPhase::Publish);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| memory.response.entered.load(Ordering::Acquire)).await;
    indexed(&t, (1..=100).collect()).await;
    let empty = t
        .delete(Delete::new(batch(vec![999]).records.project(&[0]).unwrap()))
        .await
        .unwrap();
    t.await_indexed(empty.commit_point()).await.unwrap();
    indexed(&t, (100..=200).collect()).await;
    indexed(&t, (201..=256).collect()).await;
    let hold = hold_lookup(&t, 1);
    memory.response.release.notify_one();
    timeout(Duration::from_secs(5), hold.entered.notified())
        .await
        .unwrap();
    hold.release.notify_one();
    waiter.wait().await.unwrap();
    let view = t.read_view().unwrap();
    assert_eq!(view.roots().charged_revisions(), [2, 3, 4, 5]);
    assert_eq!(view.roots().winners().len(), 256);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    let calls = hold.calls.load(Ordering::Relaxed);
    let first = hold.first_width.load(Ordering::Relaxed);
    close(&service, &[t]).await;
    assert_eq!((calls, first), (1, 256));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn catch_up_splits_a_wide_revision_at_the_byte_limit() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use crate::api::Put;

    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.interval = Duration::ZERO;
    c.write.index_workspace_bytes = 8 << 20;
    c.analytics_tree.keys_per_chunk = 256;
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into())
        .await
        .unwrap();
    let spec = serde_json::from_value(serde_json::json!({
        "name":"wide", "columns":{"id":{"type":"utf8"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            crate::catalog::CreateOptions {
                operation_id: "create-wide".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let t = db.writer(&receipt.identity).unwrap();
    let put = |ids: Vec<String>| {
        let count = ids.len();
        let value = format!(r#"{{"message":"{}"}}"#, "y".repeat(1024));
        Put::new(
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(StringArray::from(ids)),
                    Arc::new(StringArray::from(vec![value; count])),
                ],
            )
            .unwrap(),
        )
    };
    t.await_indexed(
        t.put(put(vec!["start".into()]))
            .await
            .unwrap()
            .commit_point(),
    )
    .await
    .unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let hook = &t.inner.publication_hooks;
    hook.arm(CheckpointPhase::Install);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| hook.entered.load(Ordering::Acquire)).await;
    // The 1 MiB lookup slice holds 40 encoded keys, below the count cap.
    let prefix = "x".repeat(1000);
    let ids = (0..45).map(|i| format!("{prefix}{i:03}")).collect();
    t.await_indexed(t.put(put(ids)).await.unwrap().commit_point())
        .await
        .unwrap();
    let hold = hold_lookup(&t, 1);
    hook.release.notify_one();
    timeout(Duration::from_secs(5), hold.entered.notified())
        .await
        .unwrap();
    hold.release.notify_one();
    waiter.wait().await.unwrap();
    assert_eq!(hold.first_width.load(Ordering::Relaxed), 40);
    assert_eq!(hold.calls.load(Ordering::Relaxed), 2);
    let view = t.read_view().unwrap();
    assert_eq!(view.roots().charged_revisions(), [2]);
    assert_eq!(view.roots().winners().len(), 45);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn completion_credit_survives_pool_saturation_and_retires_with_the_reader() {
    use crate::resources::Claim;
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["active", "sibling"]).await;
    let [a, b] = &tables[..] else { unreachable!() };
    let first = bind(a, &c).await;
    let second = bind(b, &c).await;
    build(a).await;
    let hooks = &a.inner.publication_hooks;
    hooks.arm(Hold::Switch);
    let waiter = a.publish_checkpoint().unwrap();
    until(|| hooks.entered.load(Ordering::Acquire)).await;
    let pool = c.write.index_handoff_pool_bytes;
    let used = || service.resources.used("index handoff");
    let protected = used();
    assert!(protected < c.write.index_handoff_bytes);
    let rest = service
        .resources
        .reserve(
            &mut service.resources.lock(),
            vec![Claim::global("index handoff", pool - protected, pool)],
            "external readers",
        )
        .unwrap();
    build(b).await;
    assert!(matches!(
        b.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::ReservationRejected(_))
    ));
    assert!(second.attempts.lock().unwrap().is_empty());
    indexed(a, vec![1, 3]).await;
    until(|| *a.inner.index_idle.borrow()).await;
    let lookup = hold_lookup(a, 1);
    hooks.arm(Hold::RetireCatchUp);
    hooks.release.notify_one();
    timeout(Duration::from_secs(5), lookup.entered.notified())
        .await
        .unwrap();
    assert!(a.inner.publication.lock().unwrap().index.pause.is_some());
    assert_eq!(used(), pool);
    lookup.release.notify_one();
    until(|| hooks.entered.load(Ordering::Acquire)).await;
    let pinned = a.read_view().unwrap();
    let next = a.put(batch(vec![4])).await.unwrap().commit_point();
    let indexed = timeout(Duration::from_secs(5), a.await_indexed(next)).await;
    let held = a.watermarks().unwrap();
    let paused = a.inner.publication.lock().unwrap().index.pause.is_some();
    let during = a.checkpoint_sample();
    hooks.release.notify_one();
    assert_eq!(
        held.indexed().csn,
        held.committed().csn,
        "completed-root retirement held: C={} Q={} I={} paused={paused}",
        held.checkpointed().csn,
        held.indexed().csn,
        held.committed().csn
    );
    indexed.unwrap().unwrap();
    assert!(!paused);
    assert_eq!(waiter.wait().await.unwrap().csn, 1);
    assert_eq!(first.attempts.lock().unwrap().len(), 1);
    assert!(a.inner.publication.lock().unwrap().index.pause.is_none());
    assert_eq!(held.checkpointed().csn, 1);
    assert_eq!(held.indexed().csn, 3);
    let sample = a.checkpoint_sample();
    assert_eq!(during.advancing_index_pause_count, 1);
    assert_eq!(during.priority_release_roots_us, 0);
    assert_eq!(sample.advancing_index_pause_count, 1);
    assert_eq!(
        sample.advancing_index_pause_total_us,
        during.advancing_index_pause_total_us
    );
    assert_eq!(
        sample.advancing_index_pause_max_us,
        sample.advancing_index_pause_total_us
    );
    assert_eq!(sample.catch_up_switch_races, 1);
    assert_eq!(sample.priority_pool_pressure_count, 1);
    assert_eq!(sample.priority_delta_revisions_total, 1);
    assert_eq!(sample.priority_delta_revisions_max, 1);
    assert_eq!(
        a.maintenance_sample()
            .compaction
            .lifecycle
            .index_pause_count,
        0
    );
    eprintln!("held C=1 Q=I=3 CAS=1 physical pauses=0 {sample:?}");
    assert_eq!(pinned.indexed_csn(), 2);
    assert_eq!(pinned.roots().overlays().len(), 1);
    drop(rest);
    until(|| used() > 0 && used() < protected).await;
    a.request_checkpoint().unwrap().wait().await.unwrap();
    a.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(pinned.checkpoint_csn(), 1);
    assert!(used() > 0);
    drop(pinned);
    until(|| used() == 0).await;
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn historical_cut_reuses_only_the_captured_directory() {
    for replace in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.batch_rows = 64;
        c.checkpoint.trigger_bytes = u64::MAX;
        c.checkpoint.interval = Duration::ZERO;
        let (_, service, tables) = fixture(&c, &["history"]).await;
        let t = &tables[0];
        bind(t, &c).await;
        indexed(t, (0..96).collect()).await;
        t.request_checkpoint().unwrap().wait().await.unwrap();
        t.publish_checkpoint().unwrap().wait().await.unwrap();
        // The next batch must copy a shared dense tile. Its other rows
        // still leave room for the complete predecessor evidence.
        indexed(t, (0..64).collect()).await;
        indexed(t, (64..96).chain([1, 100]).collect()).await;
        if replace {
            let mut p = t.inner.publication.lock().unwrap();
            let view = Arc::make_mut(&mut p.index.view);
            view.directories = Some(Arc::new((**view.directories.as_ref().unwrap()).clone()));
        }
        let count = hold_lookup(t, 1);
        count.release.notify_one();
        let cut = t.request_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(cut.target.csn, 2);
        assert_eq!(count.calls.load(Ordering::Relaxed), usize::from(replace));
        t.publish_checkpoint().unwrap().wait().await.unwrap();
        let view = t.read_view().unwrap();
        assert_eq!(view.indexed_csn(), 3);
        assert_eq!(
            view.roots()
                .overlays()
                .map(|(_, f)| f.cardinality())
                .sum::<u64>(),
            33
        );
        drop(view);
        close(&service, &tables).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn aggregate_metadata_pressure_shrinks_an_unpublished_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(25);
    let (_, service, tables) = fixture(&c, &["pressure"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    for i in 0..4 {
        indexed(t, vec![i]).await;
    }
    let pool = c.analytics_write.footer_bytes * c.analytics_write.jobs as u64;
    let reservation = service
        .resources
        .reserve(
            &mut service.resources.lock(),
            vec![crate::resources::Claim::global("file metadata", pool, pool)],
            "test saturation",
        )
        .unwrap();
    let error = t.request_checkpoint().unwrap().wait().await.unwrap_err();
    assert!(
        matches!(error,EngineError::ReservationRejected(ref r) if r.dimension=="file metadata"),
        "{error:?}"
    );
    t.request_maintenance().unwrap();
    until(|| {
        let p = t.inner.publication.lock().unwrap();
        p.index.retry_cut.is_some_and(|(end, _)| end < 4)
    })
    .await;
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    assert!(memory.attempts.lock().unwrap().is_empty());
    drop(reservation);
    until(|| t.watermarks().unwrap().checkpointed().csn > 0).await;
    assert!(t.checkpoint_sample().builds >= 2);
    close(&service, &tables).await;
}
