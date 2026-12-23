//! Exercise the publication protocol independently of background selection.
use super::*;
use crate::checkpoint::build::{Directory, Input};
use crate::write::analytics_checkpoint_tests::{compaction_flush_values, setup};
use crate::write::lanes::MaintenanceHost;
use crate::write::proposal::Bundle;
use crate::write::publication_tests::{Hold, Memory};

async fn stage(table: &WriteTable) -> Bundle {
    let inner = &table.inner;
    let view = inner.publication.lock().unwrap().index.view.clone();
    assert_eq!(view.indexed_csn(), view.checkpoint_csn());
    let cfg = inner.service.config.checkpoint.clone();
    let permit = inner
        .service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let directory = Directory::reserved(
        std::path::PathBuf::from(&cfg.directory).join(crate::common::identity::fresh_id()),
        permit,
    );
    let backend = inner
        .checkpoint
        .lock()
        .unwrap()
        .compaction_backend()
        .unwrap();
    let (_, bounds) = inner
        .checkpoint
        .lock()
        .unwrap()
        .recovery_head_and_bounds()
        .unwrap();
    let deadline = bounds.deadline();
    let mut bundle = backend
        .build(Input::IndexedView(view), directory, cfg, deadline)
        .await
        .map_err(|e| e.error)
        .unwrap();
    Arc::get_mut(&mut bundle.proposal)
        .unwrap()
        .stage_ordinal_fixture();
    assert_eq!(bundle.report.utilization.winners, 0);
    bundle
}

fn accept(table: &WriteTable, bundle: Bundle) {
    let inner = &table.inner;
    crate::write::table_core::compaction_update(inner, |state| {
        state.reserve_ordinal_fixture(
            &inner.service.config.compaction,
            bundle.proposal.view().directories().unwrap().generation,
        );
        Ok(())
    })
    .unwrap();
    inner.checkpoint.lock().unwrap().accept_proposal(
        inner.service.config.checkpoint.retry_round_timeout,
        &inner.checkpoint_idle,
        bundle,
    );
}

async fn seed(table: &WriteTable) {
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    compaction_flush_values(table, vec![1, 2, 3]).await;
}

fn generation(table: &WriteTable) -> u64 {
    table.read_view().unwrap().directories().unwrap().generation
}

fn pk_keys(memory: &Memory) -> std::collections::BTreeSet<String> {
    memory
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.as_str().contains("/pk-"))
        .map(|k| k.as_str().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_zero_relocation_exact_pause() {
    let dir = tempfile::tempdir().unwrap();
    let (service, table, memory, _) = setup(&configured(&dir)).await;
    seed(&table).await;
    let old = generation(&table);
    let layout = || {
        crate::write::table_core::compaction_lock(&table.inner)
            .unwrap()
            .active_catalog()
            .unwrap()
            .layout
    };
    let epoch = layout();
    let keys = pk_keys(&memory);
    assert!(!keys.is_empty());
    let pauses = &table.inner.publication_hooks.pause_acquisitions;
    pauses.store(0, Ordering::Release);
    memory.pk_puts.store(0, Ordering::Release);
    for n in 1..=2 {
        accept(&table, stage(&table).await);
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        assert_eq!(generation(&table), old + n);
        assert_eq!(pk_keys(&memory), keys);
        assert_eq!(memory.pk_puts.load(Ordering::Acquire), 0);
        let view = table.read_view().unwrap();
        let objects = memory.objects.lock().unwrap();
        let bytes = objects[&view.base_manifest().unwrap().key].bytes.as_slice();
        let json: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(
            json["pk"]["carried_generations"],
            serde_json::json!([[old + 1, old + n]])
        );
        assert_eq!(
            table.maintenance_sample().compaction.lifecycle.moved_rows,
            0
        );
        assert_eq!(layout(), epoch);
        assert_eq!(pauses.load(Ordering::Acquire), 0);
    }
    table.inner.release_maintenance();
    crate::write::tests::close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_latest_q_and_stale_parent() {
    let dir = tempfile::tempdir().unwrap();
    let (service, table, memory, _) = setup(&configured(&dir)).await;
    seed(&table).await;
    let stale = stage(&table).await;
    compaction_flush_values(&table, vec![4]).await;
    let old = generation(&table);
    memory.attempts.lock().unwrap().clear();
    accept(&table, stale);
    let result = table.publish_checkpoint().unwrap().wait().await;
    assert!(
        matches!(result, Err(EngineError::CompactionNoBenefit)),
        "{result:?}"
    );
    assert!(memory.attempts.lock().unwrap().is_empty());
    table.discard_local_checkpoint().await.unwrap();
    accept(&table, stage(&table).await);
    let hooks = &table.inner.publication_hooks;
    hooks.interrupts.store(1, Ordering::Release);
    hooks.arm(Hold::Switch);
    let observer = table.publish_checkpoint().unwrap();
    tokio::select! {
        _=until(||hooks.entered.load(Ordering::Acquire))=>{},
        result=observer.clone().wait()=>panic!("missed install {result:?}"),
    }
    assert_eq!(hooks.interrupts.load(Ordering::Acquire), 0);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(generation(&table), old);
    let suffix = table.put(batch(vec![9])).await.unwrap();
    table.await_indexed(suffix.commit_point()).await.unwrap();
    let live = || {
        let p = table.inner.publication.lock().unwrap();
        let i = &p.index;
        (
            i.view.clone(),
            (
                i.anchor_epoch,
                i.anchor_raw_bytes,
                i.anchor_rows,
                i.anchors.len(),
                i.checkpoint_raw_bytes,
            ),
        )
    };
    let (latest, anchors) = live();
    hooks.release.notify_one();
    observer.wait().await.unwrap();
    let (installed, now) = live();
    assert_eq!(generation(&table), old + 1);
    assert_eq!(installed.indexed_csn(), latest.indexed_csn());
    assert_eq!(installed.tail().interval(), latest.tail().interval());
    assert!(Arc::ptr_eq(&latest.roots, &installed.roots));
    assert_eq!(anchors, now);
    table.discard_local_checkpoint().await.unwrap();
    table.inner.release_maintenance();
    crate::write::tests::close(&service, &[table]).await;
}

pub(super) async fn crash_publish(table: &WriteTable) {
    until(|| table.inner.try_claim_maintenance()).await;
    table.inner.begin_maintenance_turn();
    accept(table, stage(table).await);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_unknown_crash_reopen_gc() {
    let dir = tempfile::tempdir().unwrap();
    let (service, table, memory, _) = setup(&configured(&dir)).await;
    seed(&table).await;
    let pinned = table.read_view().unwrap();
    let old = generation(&table);
    accept(&table, stage(&table).await);
    memory.mode.store(1, Ordering::Release);
    let observer = table.publish_checkpoint().unwrap();
    let id = observer.publication_id.clone();
    let result = observer.wait().await;
    assert!(
        matches!(result, Err(EngineError::PublicationUnknown { .. })),
        "{result:?}"
    );
    assert!(matches!(
        table.try_submit_put(batch(vec![9])),
        Err(EngineError::PublicationUnknown { .. })
    ));
    memory.mode.store(0, Ordering::Release);
    table.resume_publication(&id).unwrap().wait().await.unwrap();
    assert_eq!(generation(&table), old + 1);
    assert_eq!(pinned.directories().unwrap().generation, old);
    let children = |key: &ObjectKey| {
        let objects = memory.objects.lock().unwrap();
        crate::format::references::manifest(objects[key].bytes.as_slice()).unwrap()
    };
    let old_manifest = pinned.base_manifest().unwrap().clone();
    let head = table.read_view().unwrap().base_manifest().unwrap().clone();
    let registry = &table.inner.service.protection;
    let capture = registry.capture().unwrap();
    assert_eq!(
        capture.roots.get(old_manifest.key.as_str()),
        Some(&old_manifest)
    );
    assert_eq!(capture.heads.get(head.key.as_str()), Some(&head));
    let old_refs = children(&old_manifest.key);
    let new_refs = children(&head.key);
    assert!(old_refs.iter().any(|r| r.key.as_str().contains("/pk-")));
    for reference in old_refs.iter().filter(|r| r.key.as_str().contains("/pk-")) {
        assert!(new_refs.contains(reference));
    }
    drop(pinned);
    table.discard_local_checkpoint().await.unwrap();
    until(|| {
        !registry
            .capture()
            .unwrap()
            .roots
            .contains_key(old_manifest.key.as_str())
    })
    .await;
    table.inner.release_maintenance();
    crate::write::tests::close(&service, &[table]).await;
    let disk = tempfile::tempdir().unwrap();
    let cfg = configured(&disk);
    let db = Database::initialize(Disk::new(disk.path()), cfg.clone(), "db".into())
        .await
        .unwrap();
    let t = create(&db).await;
    seed(&t).await;
    let id = t.identity().clone();
    let first = generation(&t);
    t.inner.release_maintenance();
    db.close().await.unwrap();
    std::fs::write(disk.path().join("ordinal"), []).unwrap();
    for (point, advance) in [("before_cas", 0), ("after_cas", 1)] {
        crash_on_open(&disk, &cfg, &id, point).await;
        let db = Database::open(Disk::new(disk.path()), cfg.clone(), "db".into())
            .await
            .unwrap();
        let t = db.writer(&id).unwrap();
        assert_eq!(generation(&t), first + advance);
        assert_eq!(t.read_view().unwrap().checkpoint_csn(), 1);
        db.close().await.unwrap();
    }
}
