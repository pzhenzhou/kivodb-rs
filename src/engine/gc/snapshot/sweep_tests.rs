use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{Fixture, IndexCommit, changes, deadline, loaded_tree};
use crate::common::config::GcPersistenceConfig;
use crate::domain::error::EngineError;
use crate::format::page::LeafValue;
use crate::format::page::gc_sweep::{SweepId, SweepPrefix, SweepRecord, SweepState};
use crate::format::page::gc_work::{WorkRecord, WorkSource, WorkState};
use crate::gc::snapshot::{self, Candidates, Commit, Recovered};
use crate::gc::sweep;
use crate::object_store::{ListedObject, ObjectKey, ObjectPage, ObjectVersion};
use crate::resources::Retained;
use crate::storage::analytics::tree::{Expectation, Mutation, PageSet};

pub(super) fn record() -> SweepRecord {
    SweepRecord {
        sweep: SweepId(42),
        prefix: SweepPrefix::Checkpoint,
        after_key: None,
        state: SweepState::Scanning,
        attempts: 0,
        retry_at_ms: 0,
        error_code: 0,
    }
}

fn change(record: &SweepRecord, expected: Expectation) -> Mutation {
    Mutation {
        key: record.key(),
        expected,
        value: Some(LeafValue::GcSweep(Arc::new(record.clone()))),
    }
}

async fn admit(
    fixture: &Fixture,
    old: &Recovered,
    expected: Expectation,
    next: &SweepRecord,
    objects: &[ListedObject],
) -> Recovered {
    let reader = old
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (_, work_pages) = loaded_tree(old.work(), &reader).await;
    let (_, sweep_pages) = loaded_tree(old.sweep(), &reader).await;
    let work: Vec<_> = objects
        .iter()
        .map(|object| Mutation {
            key: object.key.as_str().as_bytes().to_vec(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                object: object.clone(),
                sha256: None,
                source: WorkSource::Sweep {
                    sweep_id: next.sweep.0,
                },
                state: WorkState::Discovered,
                attempts: 0,
                retry_at_ms: 0,
                error_code: 0,
            }))),
        })
        .collect();
    let mut commit = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        Some(old.current()),
        "owner".into(),
        Candidates {
            work: old.work().apply(&work, &work_pages, 64 << 20).unwrap(),
            source: old
                .source()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph: old
                .graph()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph_job: old
                .graph_job()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            sweep: old
                .sweep()
                .apply(&[change(next, expected)], &sweep_pages, 64 << 20)
                .unwrap(),
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    let recovered = commit.finish(deadline()).await.unwrap();
    reader.close().await.unwrap();
    recovered
}

#[tokio::test]
async fn gc_sweep_cold_restart_admits_partial_page_without_skipping_tail() {
    let fixture = Fixture::new();
    let mut initial = fixture.prepare(&fixture.tree(), &PageSet::default(), &[], None);
    let old = initial.finish(deadline()).await.unwrap();
    drop(initial);
    let objects: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|name| ListedObject {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
        })
        .collect();
    let page = ObjectPage {
        objects: objects.clone(),
        after: None,
    };
    let first = sweep::advance(&record(), &page, 1).unwrap();
    drop(admit(&fixture, &old, Expectation::Absent, &first, &objects[..1]).await);
    let recovered = fixture.reopen().await;
    let reader = recovered
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let rows = loaded_tree(recovered.sweep(), &reader).await.0;
    assert_eq!(rows.len(), 1);
    let LeafValue::GcSweep(cursor) = &rows[0].value else {
        panic!("sweep record")
    };
    assert_eq!(cursor.as_ref(), &first);
    assert_eq!(loaded_tree(recovered.work(), &reader).await.0.len(), 1);
    assert!(old.sweep().root().is_none());
    // A disappeared remotely. Resume from the persisted exclusive key, not page offset 1.
    let remaining = ObjectPage {
        objects: objects[1..].to_vec(),
        after: None,
    };
    let next = sweep::advance(cursor, &remaining, 2).unwrap();
    let latest = admit(
        &fixture,
        &recovered,
        Expectation::Value(rows[0].value.clone()),
        &next,
        &remaining.objects,
    )
    .await;
    assert_eq!(loaded_tree(latest.work(), &reader).await.0.len(), 3);
    let current_rows = loaded_tree(latest.sweep(), &reader).await.0;
    assert_eq!(
        current_rows[0].value,
        LeafValue::GcSweep(Arc::new(next.clone()))
    );
    assert_eq!(next.state, SweepState::Complete);
    assert_eq!(loaded_tree(recovered.sweep(), &reader).await.0, rows);
    // The next sweep replaces this fixed namespace slot, including on a static database.
    let restarted = SweepRecord {
        sweep: SweepId(43),
        ..record()
    };
    let newest = admit(
        &fixture,
        &latest,
        Expectation::Value(current_rows[0].value.clone()),
        &restarted,
        &[],
    )
    .await;
    assert_eq!(loaded_tree(newest.sweep(), &reader).await.0.len(), 1);
    reader.close().await.unwrap();
    drop((old, recovered, latest, newest, reader, rows, current_rows));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
    assert_eq!(fixture.ledger.used("file temporary"), 0);
}

#[tokio::test]
async fn gc_sweep_cancelled_observer_retains_upload_and_original_snapshot() {
    let fixture = Fixture::new();
    let tree = fixture.tree();
    let mut commit = fixture.prepare(&tree, &PageSet::default(), &changes(1), None);
    let cursor = record();
    commit.sweep = IndexCommit::new(
        snapshot::empty_sweep("database", tree.limits().clone())
            .unwrap()
            .apply(
                &[change(&cursor, Expectation::Absent)],
                &PageSet::default(),
                64 << 20,
            )
            .unwrap(),
    )
    .unwrap();
    commit
        .work
        .finish(&fixture.writer, deadline())
        .await
        .unwrap();
    fixture.store.block.store(1, Ordering::SeqCst);
    {
        let pending = commit.finish(deadline());
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("blocked sweep upload returned {:?}", result.err()),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    assert!(fixture.ledger.used("file temporary") > 0);
    assert!(
        !fixture
            .store
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.as_str().ends_with("CURRENT.json"))
    );
    fixture.store.release.add_permits(1);
    let confirmed = commit.finish(deadline()).await.unwrap();
    let reopened = fixture.reopen().await;
    assert_eq!(
        confirmed.current().snapshot(),
        reopened.current().snapshot()
    );
    let reader = reopened
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    assert_eq!(
        loaded_tree(reopened.sweep(), &reader).await.0[0].value,
        LeafValue::GcSweep(Arc::new(cursor))
    );
    reader.close().await.unwrap();
    drop((commit, confirmed, reopened, reader));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file temporary"), 0);
    assert_eq!(fixture.ledger.used("file metadata"), 0);
}

#[tokio::test]
async fn gc_sweep_commit_rejects_foreign_binding_and_failed_expectations() {
    let fixture = Fixture::new();
    for foreign in [true, false] {
        let tree = fixture.tree();
        let sweep = snapshot::empty_sweep(
            if foreign { "other" } else { "database" },
            tree.limits().clone(),
        )
        .unwrap();
        let cursor = record();
        let expected = if foreign {
            Expectation::Absent
        } else {
            Expectation::Value(LeafValue::GcSweep(Arc::new(cursor.clone())))
        };
        let sweep = sweep
            .apply(&[change(&cursor, expected)], &PageSet::default(), 64 << 20)
            .unwrap();
        assert!(matches!(
            Commit::prepare(
                fixture.store.clone(),
                fixture.writer.clone(),
                None,
                "owner".into(),
                Candidates {
                    work: tree.apply(&[], &PageSet::default(), 64 << 20).unwrap(),
                    source: snapshot::empty_source("database", tree.limits().clone())
                        .unwrap()
                        .apply(&[], &PageSet::default(), 64 << 20)
                        .unwrap(),
                    graph: snapshot::empty_graph("database", tree.limits().clone())
                        .unwrap()
                        .apply(&[], &PageSet::default(), 64 << 20)
                        .unwrap(),
                    graph_job: fixture.empty_graph_jobs(),
                    sweep,
                },
                GcPersistenceConfig::default(),
                Retained::new(())
            ),
            Err(EngineError::Corruption { .. })
        ));
    }
    assert!(fixture.store.objects.lock().unwrap().is_empty());
    fixture.writer.close().await.unwrap();
}
