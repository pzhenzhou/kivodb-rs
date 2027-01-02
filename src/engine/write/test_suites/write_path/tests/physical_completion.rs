//! Physical CAS must already own every admissible continuation through I.
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::*;
use crate::api::{CheckpointPhase, EngineError, PathEdit, UpdatePaths};
use crate::write::lanes::MaintenanceHost;
use crate::write::tests::until;

async fn physical_fixture(
    dir: &tempfile::TempDir,
    accepted: u64,
) -> (Database<Memory>, Arc<Memory>, WriteTable) {
    let mut cfg = configured(dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    cfg.compaction.deleted_percent = 1;
    cfg.write.accepted_bytes = accepted;
    cfg.write.maintenance_bytes += cfg.compaction.memory_bytes;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), cfg, "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    for chunk in 0..4 {
        let start = chunk * 256;
        let ids: Vec<i64> = (start..start + 256).collect();
        w.put(Put::new(cols(
            &ids,
            Some(&ids),
            Some(&[Some(r#"{"seed":1}"#); 256]),
        )))
        .await
        .unwrap();
    }
    checkpoint(&w).await;
    w.delete(Delete::new(cols(
        &(512..1024).collect::<Vec<_>>(),
        None,
        None,
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    until(|| w.inner.try_claim_maintenance()).await;
    w.inner.begin_maintenance_turn();
    w.set_compaction_enabled(true).unwrap();
    let built = w.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(built.compaction.unwrap().removed_dead_rows, 512);
    memory.attempts.lock().unwrap().clear();
    (db, memory, w)
}

fn edits(offset: i64, unset: bool) -> UpdatePaths {
    let ids: Vec<_> = (0..8).map(|i| i * 64 + offset).collect();
    let edits = (0..64)
        .map(|p| {
            let path = vec![format!("p{p}")];
            if unset {
                PathEdit::UnsetPath { path }
            } else {
                PathEdit::SetPath {
                    path,
                    values: Arc::new(StringArray::from(vec!["v"; 8])),
                }
            }
        })
        .collect();
    UpdatePaths {
        keys: cols(&ids, None, None),
        field: "value".into(),
        edits,
        timeout: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_and_pending_paths_refuse_before_cas() {
    for pending in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, memory, w) = physical_fixture(&dir, 1 << 20).await;
        let (result, write) = if pending {
            w.hold_write_ingest();
            let writer = w.clone();
            let task = tokio::spawn(async move { writer.update_paths(edits(0, true)).await });
            until(|| w.write_ingest_entered()).await;
            let demand = w.inner.gate.lock().unwrap().pending_remap;
            assert_eq!(demand.member_cells, 512);
            assert_eq!(demand.member_path_bytes, 8 * (10 * 24 + 54 * 32));
            let result = w.publish_checkpoint().unwrap().wait().await;
            w.release_write_ingest();
            (result, task.await.unwrap().unwrap())
        } else {
            w.inner.index_hooks.hold();
            let write = w.update_paths(edits(0, false)).await.unwrap();
            assert_eq!(write.original.affected_rows, 8);
            assert!(w.watermarks().unwrap().indexed().csn < write.original.csn);
            let result = w.publish_checkpoint().unwrap().wait().await;
            w.inner.index_hooks.release();
            (result, write)
        };
        assert_eq!(
            memory.attempts.lock().unwrap().len(),
            0,
            "unexpected physical CAS: {result:?}"
        );
        assert!(matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "physical completion"
            })
        ));
        w.await_indexed(write.commit_point()).await.unwrap();
        release_maintenance(&w).await;
        db.close().await.unwrap();
    }
}

async fn hold_publication(
    w: &WriteTable,
    memory: &Memory,
) -> (
    crate::write::PublicationWaiter,
    Arc<crate::write::lanes::PhysicalSuffix>,
    u64,
) {
    memory.response.arm(CheckpointPhase::Publish);
    let waiter = w.publish_checkpoint().unwrap();
    until(|| memory.response.entered.load(Ordering::Acquire)).await;
    let suffix = w.inner.gate.lock().unwrap().suffix.upgrade().unwrap();
    let initial = suffix.remaining.load(Ordering::Relaxed);
    (waiter, suffix, initial)
}

async fn release_maintenance(w: &WriteTable) {
    w.discard_local_checkpoint().await.unwrap();
    w.inner.release_maintenance();
}

fn check_accounting(view: &crate::visibility::ReadView) {
    let s = view.roots().remap_sample;
    assert!(s.charged > 0 && s.charged <= s.limit, "{s:?}");
    assert!(s.retained <= s.limit);
    assert_eq!(s.reserved, 2 * s.limit);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_pending_and_new_writes_survive_two_switch_losses() {
    use crate::write::publication_tests::Hold;
    let dir = tempfile::tempdir().unwrap();
    let (db, memory, w) = physical_fixture(&dir, 64 << 20).await;
    let hook = &w.inner.publication_hooks;
    let pauses = hook.pause_acquisitions.load(Ordering::Relaxed);
    w.inner.index_hooks.hold();
    let first = w.update_paths(edits(0, false)).await.unwrap();
    assert!(w.watermarks().unwrap().indexed().csn < first.original.csn);
    w.hold_write_ingest();
    let pending = w.try_submit_update_paths(edits(1, true)).unwrap();
    until(|| w.write_ingest_entered()).await;
    let (waiter, suffix, initial) = hold_publication(&w, &memory).await;
    w.release_write_ingest();
    w.inner.index_hooks.release();
    w.await_indexed(pending.wait().await.unwrap().commit_point())
        .await
        .unwrap();
    assert_eq!(initial, suffix.remaining.load(Ordering::Relaxed));
    let old = w.read_view().unwrap();
    let before = old
        .roots()
        .updates()
        .base_files()
        .next()
        .unwrap()
        .0
        .to_owned();
    hook.arm(Hold::Switch);
    memory.response.release.notify_one();
    for offset in [2, 3] {
        until(|| hook.entered.load(Ordering::Acquire)).await;
        assert!(w.checkpoint_sample().pause_age.is_none());
        let remaining = suffix.remaining.load(Ordering::Relaxed);
        let write = if offset == 2 {
            w.try_submit_update_paths(edits(offset, false))
                .unwrap()
                .wait()
                .await
                .unwrap()
        } else {
            w.update_paths(edits(offset, true)).await.unwrap()
        };
        w.await_indexed(write.commit_point()).await.unwrap();
        assert!(suffix.remaining.load(Ordering::Relaxed) < remaining);
        if offset == 2 {
            hook.arm(Hold::Switch);
        }
        hook.release.notify_one();
    }
    waiter.wait().await.unwrap();
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(hook.pause_acquisitions.load(Ordering::Relaxed), pauses);
    assert_eq!(w.checkpoint_sample().local.switch_races, 2);
    let new = w.read_view().unwrap();
    assert_eq!(new.indexed_csn(), old.indexed_csn() + 2);
    assert_eq!(old.roots().updates().base_files().next().unwrap().0, before);
    assert_ne!(new.roots().updates().base_files().next().unwrap().0, before);
    check_accounting(&new);
    drop((old, new, suffix));
    release_maintenance(&w).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn member_only_exact_limit_and_rejection_before_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let (db, memory, w) = physical_fixture(&dir, 32 << 20).await;
    let write = w.update_paths(edits(0, false)).await.unwrap();
    w.await_indexed(write.commit_point()).await.unwrap();
    let view = w.read_view().unwrap();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    let roots = view.roots();
    assert!(roots.overlays().next().is_none());
    let plan = roots.physical_plan(&files, &files, 0).unwrap();
    let lease = Arc::new(crate::write::tests::handoff_lease(
        &w,
        plan.required,
        "member-only remap",
    ));
    let short = roots.remap_overlay(
        view.schema(),
        &files,
        &files,
        |_, _| panic!("lookup before preflight"),
        lease.clone(),
        plan.required - 1,
    );
    assert!(matches!(
        short,
        Err(EngineError::ResourceExhausted {
            resource: "compaction overlay work"
        })
    ));
    let mut positions = 0;
    let (next, deleted) = roots
        .remap_overlay(
            view.schema(),
            &files,
            &files,
            |i, row| {
                positions += 1;
                Ok((i, row))
            },
            lease,
            plan.required,
        )
        .unwrap();
    assert_eq!((positions, deleted), (8, 0));
    let sample = next.remap_sample;
    assert!(sample.charged >= 512 * 1024 + 8 * (4096 + 24) + 64);
    assert!(
        sample.retained <= sample.charged && sample.charged <= plan.required,
        "{sample:?}"
    );
    drop((next, view));
    w.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    check_accounting(&w.read_view().unwrap());
    release_maintenance(&w).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_rebuilds_additive_demand_after_trim() {
    use crate::domain::record::RemapDemand;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let id = events(&db).await;
    let w = db.writer(&id).unwrap();
    w.put(Put::new(cols(
        &[0, 1, 2],
        Some(&[0, 1, 2]),
        Some(&[Some("{}"); 3]),
    )))
    .await
    .unwrap();
    checkpoint(&w).await;
    w.put(Put::new(cols(&[3], Some(&[3]), Some(&[Some("{}")]))))
        .await
        .unwrap();
    w.delete(Delete::new(cols(&[3], None, None))).await.unwrap();
    w.update(Update::new(cols(
        &[0],
        None,
        Some(&[Some(r#"{"root":7}"#)]),
    )))
    .await
    .unwrap();
    w.update(Update::new(cols(&[1], Some(&[4]), None)))
        .await
        .unwrap();
    let mut repeated = edits(0, false);
    repeated.keys = cols(&[0, 1, 1, 1, 2, 2, 2, 2], None, None);
    repeated.edits.truncate(2);
    let set = w.update_paths(repeated).await.unwrap();
    let unset = w.update_paths(edits(0, true)).await.unwrap();
    let miss = w.update_paths(edits(1000, false)).await.unwrap();
    assert_eq!(miss.original.affected_rows, 0);
    w.await_indexed(miss.commit_point()).await.unwrap();
    let verify = |w: &WriteTable| {
        let p = w.inner.publication.lock().unwrap();
        let mut runs = p.runs.clone();
        drop(p);
        let mut sum = RemapDemand::default();
        for csn in 2..=miss.original.csn {
            let d = RemapDemand::committed(&runs.run_at(csn).unwrap().record).unwrap();
            if csn < set.original.csn {
                assert_eq!((d.member_cells, d.member_path_bytes), (0, 0));
                assert!(d.fixed > 0);
            } else if csn == set.original.csn {
                assert_eq!(d.member_cells, 2 * set.original.affected_rows as u128);
                assert_eq!(d.member_path_bytes, d.member_cells * 24);
            } else if csn == unset.original.csn {
                assert_eq!(d.member_cells, 64);
            } else {
                assert_eq!(d, RemapDemand::default());
            }
            sum = sum.checked_add(d).unwrap();
        }
        assert_eq!(runs.remap_since(1), Some(sum));
        runs.trim(set.original.csn);
        assert_eq!(runs.remap_since(set.original.csn).unwrap().member_cells, 64);
        runs.trim(miss.original.csn);
        assert_eq!(
            runs.remap_since(miss.original.csn),
            Some(RemapDemand::default())
        );
        sum
    };
    let live = verify(&w);
    drop(w);
    db.close().await.unwrap();
    drop(db);
    let db = Database::open(memory, cfg, "db".into()).await.unwrap();
    assert_eq!(verify(&db.writer(&id).unwrap()), live);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_debits_exact_quote_and_installs_dynamic_roots() {
    let dir = tempfile::tempdir().unwrap();
    let (db, memory, w) = physical_fixture(&dir, 32 << 20).await;
    w.inner.index_hooks.hold();
    let committed = w.update_paths(edits(0, false)).await.unwrap();
    until(|| w.inner.gate.lock().unwrap().accepted == 0).await;
    let (waiter, suffix, initial) = hold_publication(&w, &memory).await;
    let d = w
        .inner
        .publication
        .lock()
        .unwrap()
        .runs
        .remap_since(committed.original.csn - 1)
        .unwrap();
    assert_eq!(initial + suffix.pricing.quote(d).unwrap(), 32 << 20);
    w.inner.index_hooks.release();
    w.await_indexed(committed.commit_point()).await.unwrap();
    w.hold_write_ingest();
    let ticket = w
        .submit_update(Update::new(cols(
            &[1, 2],
            None,
            Some(&[Some("one"), Some("two")]),
        )))
        .await
        .unwrap();
    until(|| w.write_ingest_entered()).await;
    let pending = w.inner.gate.lock().unwrap().pending_remap;
    assert_eq!(pending.member_cells, 0);
    assert_eq!(
        suffix.remaining.load(Ordering::Relaxed) + suffix.pricing.quote(pending).unwrap(),
        initial
    );
    w.release_write_ingest();
    let result = ticket.wait().await.unwrap();
    w.await_indexed(result.commit_point()).await.unwrap();
    let record = w
        .inner
        .publication
        .lock()
        .unwrap()
        .runs
        .run_at(result.original.csn)
        .unwrap()
        .clone();
    assert!(record.record.is_patch());
    memory.response.release.notify_one();
    waiter.wait().await.unwrap();
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    check_accounting(&w.read_view().unwrap());
    drop(suffix);
    release_maintenance(&w).await;
    assert_eq!(
        rows(&w, "WHERE id IN (1,2)").await,
        vec![(1, 1, Some("one".into())), (2, 2, Some("two".into()))]
    );
    db.close().await.unwrap();
}
