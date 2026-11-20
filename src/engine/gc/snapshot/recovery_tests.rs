use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures_util::poll;

use super::{Fixture, IndexCommit, Store};
use crate::common::config::GcPersistenceConfig;
use crate::domain::error::EngineError;
use crate::format::page::LeafValue;
use crate::gc::snapshot::recovery::Recovery;
use crate::gc::snapshot::{self, Recovered};
use crate::object_store::{self, ObjectBytes, ObjectError, ObjectKey};
use crate::resources::Retained;
use crate::storage::analytics::tree::{Expectation, Link, Mutation, PageSet};

fn recovery(fixture: &Fixture) -> Recovery<Store> {
    Recovery::new(
        fixture.store.clone(),
        fixture.writer.clone(),
        "database".into(),
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap()
}

async fn initial(fixture: &Fixture, count: usize) -> Recovered {
    let tree = fixture.tree();
    let mut commit = fixture.prepare(&tree, &PageSet::default(), &super::changes(count), None);
    let source = super::source_record(2);
    let job = super::graph_job_record(0);
    let sweep = super::sweep_tests::record();
    let source_change = Mutation {
        key: source.key().unwrap(),
        value: Some(LeafValue::GcSource(Arc::new(source))),
        expected: Expectation::Absent,
    };
    let job_change = Mutation {
        key: job.key(),
        value: Some(LeafValue::GcGraphJob(Arc::new(job))),
        expected: Expectation::Absent,
    };
    let sweep_change = Mutation {
        key: sweep.key(),
        value: Some(LeafValue::GcSweep(Arc::new(sweep))),
        expected: Expectation::Absent,
    };
    for (target, index, changes) in [
        (
            &mut commit.source,
            snapshot::empty_source("database", tree.limits().clone()).unwrap(),
            vec![source_change],
        ),
        (
            &mut commit.graph,
            snapshot::empty_graph("database", tree.limits().clone()).unwrap(),
            super::graph_changes(2),
        ),
        (
            &mut commit.graph_job,
            snapshot::empty_graph_job("database", tree.limits().clone()).unwrap(),
            vec![job_change],
        ),
        (
            &mut commit.sweep,
            snapshot::empty_sweep("database", tree.limits().clone()).unwrap(),
            vec![sweep_change],
        ),
    ] {
        *target = IndexCommit::new(
            index
                .apply(&changes, &PageSet::default(), 64 << 20)
                .unwrap(),
        )
        .unwrap();
    }
    commit.finish(super::deadline()).await.unwrap()
}

fn assert_same_indexes(before: &Recovered, after: &Recovered) {
    for (old, new) in [
        (before.work(), after.work()),
        (before.source(), after.source()),
        (before.graph(), after.graph()),
        (before.graph_job(), after.graph_job()),
        (before.sweep(), after.sweep()),
    ] {
        assert_eq!(old.binding(), new.binding());
        match (old.root(), new.root()) {
            (None, None) => {}
            (Some(Link::Remote(old)), Some(Link::Remote(new))) => assert_eq!(old, new),
            _ => panic!("recovery must preserve each exact persisted root"),
        }
    }
}

#[tokio::test]
async fn gc_recovery_fence_allows_cold_reopen() {
    for count in [0, 2, 256] {
        let fixture = Fixture::new();
        let old = initial(&fixture, count).await;
        let store = &fixture.store;
        let old_pack_writes = store.pack_writes.load(Ordering::SeqCst);
        let old_snapshot_writes = store.snapshot_writes.load(Ordering::SeqCst);
        let old_current_writes = store.current_writes.load(Ordering::SeqCst);
        let mut fence = recovery(&fixture);
        let fenced = fence.finish(super::deadline()).await.unwrap();
        assert_same_indexes(&old, &fenced);
        assert_ne!(fenced.current().fence(), old.current().fence());
        assert_ne!(fenced.current().snapshot(), old.current().snapshot());
        assert_eq!(
            fenced.current().revision().value(),
            old.current().revision().value() + 1
        );
        assert_eq!(store.pack_reads.load(Ordering::SeqCst), 0);
        assert_eq!(store.pack_writes.load(Ordering::SeqCst), old_pack_writes);
        assert_eq!(store.snapshot_reads.load(Ordering::SeqCst), 1);
        assert_eq!(store.current_reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.snapshot_writes.load(Ordering::SeqCst),
            old_snapshot_writes + 1
        );
        assert_eq!(
            store.current_writes.load(Ordering::SeqCst),
            old_current_writes + 1
        );
        // Repeated finish is idempotent and does not issue another request.
        let repeated = fence.finish(super::deadline()).await.unwrap();
        assert_eq!(repeated.current().snapshot(), fenced.current().snapshot());
        assert_eq!(store.current_reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.current_writes.load(Ordering::SeqCst),
            old_current_writes + 1
        );
        fence.join().await.unwrap();
        let reopened = fixture.reopen().await;
        assert_same_indexes(&old, &reopened);
        assert_eq!(reopened.current().fence(), fenced.current().fence());
        assert_eq!(reopened.current().snapshot(), fenced.current().snapshot());
        drop((fence, old, fenced, reopened, repeated));
        fixture.writer.close().await.unwrap();
        assert_eq!(fixture.ledger.used("file temporary"), 0);
        assert_eq!(fixture.ledger.used("file metadata"), 0);
    }
}

#[tokio::test]
async fn gc_recovery_old_cas_wins_before_fence_and_reload_preserves_its_work() {
    let fixture = Fixture::new();
    let mut initial = fixture.prepare(
        &fixture.tree(),
        &PageSet::default(),
        &super::changes(1),
        None,
    );
    let old = initial.finish(super::deadline()).await.unwrap();
    let mut fence = recovery(&fixture);
    fixture.store.block.store(2, Ordering::SeqCst);
    {
        let attempt = fence.finish(super::deadline());
        tokio::pin!(attempt);
        tokio::select! {
            result = &mut attempt => panic!("snapshot upload must wait: {:?}", result.err()),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    // An old owner's already prepared publication wins before our fence CAS.
    let mut old_owner = fixture.prepare(
        &fixture.tree(),
        &PageSet::default(),
        &super::changes(2),
        Some(old.current()),
    );
    let winner = old_owner.finish(super::deadline()).await.unwrap();
    fixture.store.release.add_permits(1);
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    let writes = fixture.store.snapshot_writes.load(Ordering::SeqCst);
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Conflict { .. })
    ));
    assert_eq!(
        fixture.store.snapshot_writes.load(Ordering::SeqCst),
        writes,
        "resolve the old attempt before replacing it"
    );
    let fenced = fence.finish(super::deadline()).await.unwrap();
    assert_same_indexes(&winner, &fenced);
    assert_eq!(fenced.current().revision().value(), 3);
    assert_eq!(
        fixture.reopen().await.current().snapshot(),
        fenced.current().snapshot()
    );
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_recovery_fence_excludes_delayed_old_cas() {
    let fixture = Fixture::new();
    let mut initial = fixture.prepare(
        &fixture.tree(),
        &PageSet::default(),
        &super::changes(1),
        None,
    );
    let old = initial.finish(super::deadline()).await.unwrap();
    let mut old_owner = fixture.prepare(
        &fixture.tree(),
        &PageSet::default(),
        &super::changes(2),
        Some(old.current()),
    );
    fixture.store.block.store(3, Ordering::SeqCst);
    {
        let attempt = old_owner.finish(super::deadline());
        tokio::pin!(attempt);
        tokio::select! {
            result = &mut attempt => panic!("old CURRENT must wait: {:?}", result.err()),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    let mut fence = recovery(&fixture);
    let fenced = fence.finish(super::deadline()).await.unwrap();
    assert_same_indexes(&old, &fenced);
    fixture.store.release.add_permits(1);
    assert!(matches!(
        old_owner.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    assert!(matches!(
        old_owner.finish(super::deadline()).await,
        Err(EngineError::Conflict { .. })
    ));
    assert_eq!(
        fixture.reopen().await.current().snapshot(),
        fenced.current().snapshot()
    );
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_recovery_cancelled_observer_joins_each_owned_stage() {
    for stage in [1, 2, 3] {
        let fixture = Fixture::new();
        let old = initial(&fixture, 2).await;
        let lease = Arc::new(());
        let weak = Arc::downgrade(&lease);
        let mut fence = Recovery::new(
            fixture.store.clone(),
            fixture.writer.clone(),
            "database".into(),
            GcPersistenceConfig::default(),
            Retained::from_arc(lease),
        )
        .unwrap();
        if stage == 1 {
            fixture.store.block_read.store(2, Ordering::SeqCst);
        } else {
            fixture.store.block.store(stage, Ordering::SeqCst);
        }
        {
            let attempt = fence.finish(super::deadline());
            tokio::pin!(attempt);
            tokio::select! {
                result = &mut attempt => panic!("accepted stage must wait: {:?}", result.err()),
                permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
            }
        }
        assert!(weak.upgrade().is_some());
        let writes = fixture.store.current_writes.load(Ordering::SeqCst);
        {
            let joined = fence.join();
            tokio::pin!(joined);
            assert!(
                poll!(&mut joined).is_pending(),
                "join must await actual accepted work"
            );
            fixture.store.release.add_permits(1);
            let result = joined.await;
            if stage == 3 {
                assert!(matches!(
                    result,
                    Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
                ));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(
            fixture.store.current_writes.load(Ordering::SeqCst),
            writes,
            "join never dispatches CURRENT"
        );
        let fenced = fence.finish(super::deadline()).await.unwrap();
        assert_same_indexes(&old, &fenced);
        assert_eq!(
            fixture.store.current_writes.load(Ordering::SeqCst),
            2,
            "resume reuses the original CURRENT request"
        );
        fence.join().await.unwrap();
        drop((fence, old, fenced));
        fixture.writer.close().await.unwrap();
        assert!(weak.upgrade().is_none());
        assert_eq!(fixture.ledger.used("file temporary"), 0);
        assert_eq!(fixture.ledger.used("file metadata"), 0);
    }
}

#[tokio::test]
async fn gc_recovery_lost_current_reply_retains_original_fence() {
    let fixture = Fixture::new();
    let old = initial(&fixture, 2).await;
    let mut fence = recovery(&fixture);
    // Block after read/prepare so the injected failure affects only the CAS.
    fixture.store.block.store(3, Ordering::SeqCst);
    {
        let attempt = fence.finish(super::deadline());
        tokio::pin!(attempt);
        tokio::select! {
            result = &mut attempt => panic!("CURRENT must wait: {:?}", result.err()),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    fixture.store.failure.store(3, Ordering::SeqCst);
    fixture.store.release.add_permits(1);
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
    ));
    assert!(fence.join().await.is_err());
    fixture.store.failure.store(0, Ordering::SeqCst);
    let actual = fixture.reopen().await;
    let resolved = fence.finish(super::deadline()).await.unwrap();
    assert_eq!(resolved.current().snapshot(), actual.current().snapshot());
    assert_eq!(resolved.current().fence(), actual.current().fence());
    assert_same_indexes(&old, &resolved);
    assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.store.snapshot_writes.load(Ordering::SeqCst), 2);
    fence.join().await.unwrap();
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_recovery_missing_and_corrupt_state_never_initializes_or_writes() {
    let fixture = Fixture::new();
    let mut fence = recovery(&fixture);
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::NotFound))
    ));
    assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), 0);
    let old = initial(&fixture, 2).await;
    let snapshot_key = old.current().snapshot().key.clone();
    let snapshot = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .remove(&snapshot_key)
        .unwrap();
    let writes = fixture.store.current_writes.load(Ordering::SeqCst);
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::NotFound))
    ));
    let mut damaged = snapshot.clone();
    damaged.bytes = ObjectBytes::new(vec![b'x'; damaged.bytes.len()], damaged.bytes.len()).unwrap();
    fixture
        .store
        .objects
        .lock()
        .unwrap()
        .insert(snapshot_key.clone(), damaged);
    assert!(fence.finish(super::deadline()).await.is_err());
    fixture
        .store
        .objects
        .lock()
        .unwrap()
        .insert(snapshot_key, snapshot);
    let current_key = ObjectKey::new("rust-analytics-1/gc/CURRENT.json").unwrap();
    let current = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .remove(&current_key)
        .unwrap();
    assert!(matches!(
        fence.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::NotFound))
    ));
    assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), writes);
    assert_eq!(fixture.store.snapshot_writes.load(Ordering::SeqCst), 1);
    for (field, value) in [
        ("format", "future-gc-format"),
        ("database", "other-database"),
        ("fence", "CURRENT-only-fence"),
    ] {
        let mut document: serde_json::Value =
            serde_json::from_slice(current.bytes.as_slice()).unwrap();
        document[field] = serde_json::json!(value);
        let mut invalid = current.clone();
        invalid.bytes = ObjectBytes::new(serde_json::to_vec(&document).unwrap(), 65536).unwrap();
        invalid.identity.length = invalid.bytes.len() as u64;
        invalid.identity.sha256 = object_store::digest(invalid.bytes.as_slice());
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .insert(current_key.clone(), invalid);
        assert!(
            fence.finish(super::deadline()).await.is_err(),
            "invalid {field} cannot authorize fencing"
        );
        assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), writes);
        assert_eq!(fixture.store.snapshot_writes.load(Ordering::SeqCst), 1);
    }
    fixture
        .store
        .objects
        .lock()
        .unwrap()
        .insert(current_key, current);
    assert_same_indexes(&old, &fence.finish(super::deadline()).await.unwrap());
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_recovery_snapshot_reply_loss_reuses_uploaded_identity() {
    let fixture = Fixture::new();
    let old = initial(&fixture, 2).await;
    let mut fence = recovery(&fixture);
    fixture.store.block.store(2, Ordering::SeqCst);
    {
        let attempt = fence.finish(super::deadline());
        tokio::pin!(attempt);
        tokio::select! {
            result = &mut attempt => panic!("snapshot must wait: {:?}", result.err()),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    fixture.store.failure.store(2, Ordering::SeqCst);
    fixture.store.release.add_permits(1);
    assert!(fence.finish(super::deadline()).await.is_err());
    assert_eq!(
        fixture.store.current_writes.load(Ordering::SeqCst),
        1,
        "unconfirmed snapshot cannot publish CURRENT"
    );
    let uploaded = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .values()
        .find(|object| {
            super::phase(&object.identity.key) == 2 && &object.identity != old.current().snapshot()
        })
        .unwrap()
        .identity
        .clone();
    fixture.store.failure.store(0, Ordering::SeqCst);
    let fenced = fence.finish(super::deadline()).await.unwrap();
    assert_eq!(
        fenced.current().snapshot(),
        &uploaded,
        "retry must resolve the original snapshot upload"
    );
    assert_same_indexes(&old, &fenced);
    assert_eq!(
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|key| super::phase(key) == 2)
            .count(),
        2
    );
    fence.join().await.unwrap();
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_recovery_initialization_never_adopts_existing_authority() {
    let fixture = Fixture::new();
    let old = initial(&fixture, 2).await;
    let mut create = Recovery::initialize(
        fixture.store.clone(),
        fixture.writer.clone(),
        "database".into(),
        fixture.tree().limits().clone(),
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    assert!(matches!(
        create.finish(super::deadline()).await,
        Err(EngineError::Object(ObjectError::PreconditionFailed))
    ));
    for _ in 0..3 {
        assert!(matches!(
            create.finish(super::deadline()).await,
            Err(EngineError::Conflict { .. })
        ));
    }
    create.join().await.unwrap();
    let actual = fixture.reopen().await;
    assert_eq!(actual.current().snapshot(), old.current().snapshot());
    assert_eq!(
        fixture.store.current_writes.load(Ordering::SeqCst),
        2,
        "rejected initialization cannot adopt or fence existing state"
    );
    fixture.writer.close().await.unwrap();
}
