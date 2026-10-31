use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{
    ChunkSequence, Fixture, GraphValue, IndexCommit, changes, deadline, graph_changes,
    graph_job_record, loaded_tree, source_record,
};
use crate::common::config::GcPersistenceConfig;
use crate::domain::error::EngineError;
use crate::format::page::LeafValue;
use crate::format::page::gc_work::WorkSource;
use crate::gc::snapshot::{self, Candidates, Commit, empty_graph, empty_graph_job, empty_source};
use crate::object_store::ObjectVersion;
use crate::resources::Retained;
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{Expectation, Link, Mutation, PageSet};

#[tokio::test]
async fn gc_graph_job_chunk_effect_and_marker_commit_together() {
    let fixture = Fixture::new();
    let tree = fixture.tree();
    let mut node_changes = graph_changes(0);
    let Some(LeafValue::GcGraph(record)) = &mut node_changes[0].value else {
        unreachable!()
    };
    let GraphValue::Node(node) = &mut Arc::make_mut(record).value else {
        unreachable!()
    };
    node.roots = 0;
    let mut pending = graph_job_record(0);
    pending.applied_chunk = ChunkSequence(0);
    let job_change = Mutation {
        key: pending.key(),
        expected: Expectation::Absent,
        value: Some(LeafValue::GcGraphJob(Arc::new(pending))),
    };
    let mut initial = fixture.prepare(&tree, &PageSet::default(), &[], None);
    initial.graph = IndexCommit::new(
        empty_graph("database", tree.limits().clone())
            .unwrap()
            .apply(&node_changes, &PageSet::default(), 64 << 20)
            .unwrap(),
    )
    .unwrap();
    initial.graph_job = IndexCommit::new(
        empty_graph_job("database", tree.limits().clone())
            .unwrap()
            .apply(&[job_change], &PageSet::default(), 64 << 20)
            .unwrap(),
    )
    .unwrap();
    initial.finish(deadline()).await.unwrap();
    drop(initial);
    let old = fixture.reopen().await;
    let reader = old
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (old_graph, graph_pages) = loaded_tree(old.graph(), &reader).await;
    let (old_jobs, job_pages) = loaded_tree(old.graph_job(), &reader).await;
    let mut node_value = old_graph[0].value.clone();
    let LeafValue::GcGraph(record) = &mut node_value else {
        unreachable!()
    };
    let GraphValue::Node(node) = &mut Arc::make_mut(record).value else {
        unreachable!()
    };
    node.roots = 1;
    let effect = Mutation {
        key: old_graph[0].key.clone(),
        expected: Expectation::Value(old_graph[0].value.clone()),
        value: Some(node_value.clone()),
    };
    let marker = Mutation {
        key: old_jobs[0].key.clone(),
        expected: Expectation::Value(old_jobs[0].value.clone()),
        value: Some(LeafValue::GcGraphJob(Arc::new(graph_job_record(0)))),
    };
    let mut commit = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        Some(old.current()),
        "owner".into(),
        Candidates {
            sweep: fixture.empty_sweeps(),
            work: old
                .work()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            source: old
                .source()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph: old
                .graph()
                .apply(&[effect], &graph_pages, 64 << 20)
                .unwrap(),
            graph_job: old
                .graph_job()
                .apply(std::slice::from_ref(&marker), &job_pages, 64 << 20)
                .unwrap(),
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    commit
        .graph
        .finish(&fixture.writer, deadline())
        .await
        .unwrap();
    fixture.store.failure.store(1, Ordering::SeqCst);
    assert!(commit.finish(deadline()).await.is_err());
    fixture.store.failure.store(0, Ordering::SeqCst);
    let before = fixture.reopen().await;
    assert_eq!(loaded_tree(before.graph(), &reader).await.0, old_graph);
    assert_eq!(loaded_tree(before.graph_job(), &reader).await.0, old_jobs);
    fixture.store.failure.store(3, Ordering::SeqCst);
    assert!(
        commit.finish(deadline()).await.is_err(),
        "lost CURRENT response remains unresolved"
    );
    fixture.store.failure.store(0, Ordering::SeqCst);
    let published = fixture.reopen().await;
    let (new_graph, new_graph_pages) = loaded_tree(published.graph(), &reader).await;
    let (new_jobs, new_job_pages) = loaded_tree(published.graph_job(), &reader).await;
    assert_eq!(new_graph[0].value, node_value);
    assert_eq!(Some(&new_jobs[0].value), marker.value.as_ref());
    let resolved = commit.finish(deadline()).await.unwrap();
    assert_eq!(
        resolved.current().snapshot(),
        published.current().snapshot()
    );
    assert_eq!(
        resolved.current().revision().value(),
        old.current().revision().value() + 1
    );
    // A repeated conditional marker update cannot publish another graph effect.
    let replay = published
        .graph_job()
        .apply(&[marker], &new_job_pages, 64 << 20)
        .unwrap();
    assert_eq!(replay.mismatches.len(), 1);
    assert!(matches!(
        Commit::prepare(
            fixture.store.clone(),
            fixture.writer.clone(),
            Some(published.current()),
            "owner".into(),
            Candidates {
                sweep: fixture.empty_sweeps(),
                work: published
                    .work()
                    .apply(&[], &PageSet::default(), 64 << 20)
                    .unwrap(),
                source: published
                    .source()
                    .apply(&[], &PageSet::default(), 64 << 20)
                    .unwrap(),
                graph: published
                    .graph()
                    .apply(&[], &new_graph_pages, 64 << 20)
                    .unwrap(),
                graph_job: replay,
            },
            GcPersistenceConfig::default(),
            Retained::new(())
        ),
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(
        fixture.reopen().await.current().revision(),
        published.current().revision()
    );
    reader.close().await.unwrap();
    drop((
        commit,
        old,
        before,
        published,
        resolved,
        reader,
        graph_pages,
        job_pages,
        new_graph_pages,
        new_job_pages,
    ));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
    assert_eq!(fixture.ledger.used("file temporary"), 0);
}

#[tokio::test]
async fn gc_graph_job_multilevel_reopen_removal_and_old_root_retention() {
    let fixture = Fixture::new();
    let mutations: Vec<_> = (0..160)
        .map(|ordinal| {
            let record = graph_job_record(ordinal);
            Mutation {
                key: record.key(),
                expected: Expectation::Absent,
                value: Some(LeafValue::GcGraphJob(Arc::new(record))),
            }
        })
        .collect();
    let graph_job = empty_graph_job("database", fixture.tree().limits().clone())
        .unwrap()
        .apply(&mutations, &PageSet::default(), 64 << 20)
        .unwrap();
    assert!(graph_job.tree.binding().level > 0);
    let mut commit = fixture.prepare(&fixture.tree(), &PageSet::default(), &[], None);
    commit.graph_job = IndexCommit::new(graph_job).unwrap();
    commit.finish(deadline()).await.unwrap();
    drop(commit);
    let old = fixture.reopen().await;
    let reader = old
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (rows, pages) = loaded_tree(old.graph_job(), &reader).await;
    assert_eq!(rows.len(), mutations.len());
    for (row, mutation) in rows.iter().zip(&mutations) {
        assert_eq!(row.key, mutation.key);
        assert_eq!(Some(&row.value), mutation.value.as_ref());
    }
    let removals: Vec<_> = rows
        .iter()
        .map(|row| Mutation {
            key: row.key.clone(),
            expected: Expectation::Value(row.value.clone()),
            value: None,
        })
        .collect();
    let graph_job = old.graph_job().apply(&removals, &pages, 64 << 20).unwrap();
    let mut cleanup = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        Some(old.current()),
        "owner".into(),
        Candidates {
            sweep: fixture.empty_sweeps(),
            work: old
                .work()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            source: old
                .source()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph: old
                .graph()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph_job,
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    cleanup.finish(deadline()).await.unwrap();
    drop(cleanup);
    let latest = fixture.reopen().await;
    assert!(latest.graph_job().root().is_none());
    assert_eq!(loaded_tree(old.graph_job(), &reader).await.0, rows);
    assert!(
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .keys()
            .all(|key| key.as_str().starts_with("rust-analytics-1/gc/"))
    );
    reader.close().await.unwrap();
    drop((old, latest, pages, reader));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
    assert_eq!(fixture.ledger.used("file temporary"), 0);
}

#[tokio::test]
async fn gc_graph_commit_rejects_wrong_binding_and_failed_expectations() {
    let fixture = Fixture::new();
    let work = fixture.tree();
    for case in 0..3 {
        let graph = match case {
            0 => empty_source("database", work.limits().clone())
                .unwrap()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            1 => empty_graph("other-database", work.limits().clone())
                .unwrap()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            2 => {
                let mut change = graph_changes(0).remove(0);
                change.expected = Expectation::Value(change.value.clone().unwrap());
                empty_graph("database", work.limits().clone())
                    .unwrap()
                    .apply(&[change], &PageSet::default(), 64 << 20)
                    .unwrap()
            }
            _ => unreachable!(),
        };
        assert!(matches!(
            Commit::prepare(
                fixture.store.clone(),
                fixture.writer.clone(),
                None,
                "owner".into(),
                Candidates {
                    sweep: fixture.empty_sweeps(),
                    graph_job: fixture.empty_graph_jobs(),
                    work: work.apply(&[], &PageSet::default(), 64 << 20).unwrap(),
                    source: empty_source("database", work.limits().clone())
                        .unwrap()
                        .apply(&[], &PageSet::default(), 64 << 20)
                        .unwrap(),
                    graph,
                },
                GcPersistenceConfig::default(),
                Retained::new(()),
            ),
            Err(EngineError::Corruption { .. })
        ));
    }
    assert!(fixture.store.objects.lock().unwrap().is_empty());
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_graph_multilevel_reopen_update_and_old_root_retention() {
    let fixture = Fixture::new();
    let work_tree = fixture.tree();
    let mutations = graph_changes(160);
    let graph = empty_graph("database", work_tree.limits().clone())
        .unwrap()
        .apply(&mutations, &PageSet::default(), 64 << 20)
        .unwrap();
    assert!(
        graph.tree.binding().level > 0,
        "edges must span multiple pages"
    );
    let mut commit = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        None,
        "owner".into(),
        Candidates {
            sweep: fixture.empty_sweeps(),
            graph_job: fixture.empty_graph_jobs(),
            work: work_tree.apply(&[], &PageSet::default(), 64 << 20).unwrap(),
            source: empty_source("database", work_tree.limits().clone())
                .unwrap()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph,
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    commit.finish(deadline()).await.unwrap();
    drop(commit);
    let old = fixture.reopen().await;
    let reader = old
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (rows, pages) = loaded_tree(old.graph(), &reader).await;
    assert_eq!(rows.len(), mutations.len());
    for (row, mutation) in rows.iter().zip(&mutations) {
        assert_eq!(row.key, mutation.key);
        assert_eq!(Some(&row.value), mutation.value.as_ref());
    }
    let removals: Vec<_> = rows
        .iter()
        .map(|row| Mutation {
            key: row.key.clone(),
            expected: Expectation::Value(row.value.clone()),
            value: None,
        })
        .collect();
    let graph = old.graph().apply(&removals, &pages, 64 << 20).unwrap();
    let mut cleanup = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        Some(old.current()),
        "owner".into(),
        Candidates {
            sweep: fixture.empty_sweeps(),
            graph_job: fixture.empty_graph_jobs(),
            work: old
                .work()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            source: old
                .source()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
            graph,
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    cleanup.finish(deadline()).await.unwrap();
    drop(cleanup);
    let latest = fixture.reopen().await;
    assert!(latest.graph().root().is_none());
    assert_eq!(
        loaded_tree(old.graph(), &reader).await.0,
        rows,
        "old graph stays immutable"
    );
    assert!(
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .keys()
            .all(|key| key.as_str().starts_with("rust-analytics-1/gc/"))
    );
    reader.close().await.unwrap();
    drop((old, latest, pages, reader));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
    assert_eq!(fixture.ledger.used("file temporary"), 0);
}

#[tokio::test]
async fn gc_indexes_publish_atomically_across_failures() {
    for failed_phase in 1..=7 {
        let fixture = Fixture::new();
        let work_tree = fixture.tree();
        let source_tree = empty_source("database", work_tree.limits().clone()).unwrap();
        let mut initial = fixture.prepare(&work_tree, &PageSet::default(), &[], None);
        let old = initial.finish(deadline()).await.unwrap();
        drop(initial);
        let record = source_record(2);
        let source = source_tree
            .apply(
                &[Mutation {
                    key: record.key().unwrap(),
                    expected: Expectation::Absent,
                    value: Some(LeafValue::GcSource(Arc::new(record.clone()))),
                }],
                &PageSet::default(),
                64 << 20,
            )
            .unwrap();
        let graph_changes = graph_changes(2);
        let graph = empty_graph("database", work_tree.limits().clone())
            .unwrap()
            .apply(&graph_changes, &PageSet::default(), 64 << 20)
            .unwrap();
        let job_record = graph_job_record(0);
        let job_changes = vec![Mutation {
            key: job_record.key(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcGraphJob(Arc::new(job_record.clone()))),
        }];
        let graph_job = empty_graph_job("database", work_tree.limits().clone())
            .unwrap()
            .apply(&job_changes, &PageSet::default(), 64 << 20)
            .unwrap();
        let sweep_record = super::sweep_tests::record();
        let sweep = snapshot::empty_sweep("database", work_tree.limits().clone())
            .unwrap()
            .apply(
                &[Mutation {
                    key: sweep_record.key(),
                    expected: Expectation::Absent,
                    value: Some(LeafValue::GcSweep(Arc::new(sweep_record.clone()))),
                }],
                &PageSet::default(),
                64 << 20,
            )
            .unwrap();
        let mut work_changes = changes(2);
        for (ordinal, change) in work_changes.iter_mut().enumerate() {
            let Some(LeafValue::GcWork(work)) = &mut change.value else {
                unreachable!()
            };
            Arc::make_mut(work).source = WorkSource::Manifest {
                manifest: record.traversal.as_ref().unwrap().current.clone(),
                ordinal: crate::format::page::gc_work::CandidateOrdinal(ordinal as u64),
            };
        }
        let work = work_tree
            .apply(&work_changes, &PageSet::default(), 64 << 20)
            .unwrap();
        let mut commit = Commit::prepare(
            fixture.store.clone(),
            fixture.writer.clone(),
            Some(old.current()),
            "owner".into(),
            Candidates {
                sweep,
                graph_job,
                work,
                source,
                graph,
            },
            GcPersistenceConfig::default(),
            Retained::new(()),
        )
        .unwrap();
        if failed_phase >= 4 {
            commit
                .work
                .finish(&fixture.writer, deadline())
                .await
                .unwrap();
        }
        if failed_phase >= 5 {
            commit
                .source
                .finish(&fixture.writer, deadline())
                .await
                .unwrap();
        }
        if failed_phase >= 6 {
            commit
                .graph
                .finish(&fixture.writer, deadline())
                .await
                .unwrap();
        }
        if failed_phase == 7 {
            commit
                .graph_job
                .finish(&fixture.writer, deadline())
                .await
                .unwrap();
        }
        fixture.store.failure.store(
            if failed_phase >= 4 { 1 } else { failed_phase },
            Ordering::SeqCst,
        );
        assert!(commit.finish(deadline()).await.is_err());
        fixture.store.failure.store(0, Ordering::SeqCst);
        let observed = fixture.reopen().await;
        let reader = observed
            .reader(fixture.writer.clone(), GcPersistenceConfig::default())
            .unwrap();
        let work_rows = loaded_tree(observed.work(), &reader).await.0;
        let source_rows = loaded_tree(observed.source(), &reader).await.0;
        let graph_rows = loaded_tree(observed.graph(), &reader).await.0;
        let job_rows = loaded_tree(observed.graph_job(), &reader).await.0;
        let sweep_rows = loaded_tree(observed.sweep(), &reader).await.0;
        if failed_phase != 3 {
            assert!(
                work_rows.is_empty()
                    && source_rows.is_empty()
                    && graph_rows.is_empty()
                    && job_rows.is_empty()
                    && sweep_rows.is_empty(),
                "unconfirmed dependency cannot advance any index"
            );
            assert_eq!(observed.current().revision(), old.current().revision());
        } else {
            assert_eq!(work_rows.len(), 2);
            assert_eq!(source_rows.len(), 1);
            assert_eq!(graph_rows.len(), graph_changes.len());
            assert_eq!(job_rows.len(), 1);
            assert_eq!(sweep_rows.len(), 1);
        }
        let confirmed = commit.finish(deadline()).await.unwrap();
        drop(commit);
        let reopened = fixture.reopen().await;
        assert_eq!(
            confirmed.current().snapshot(),
            reopened.current().snapshot()
        );
        let (source_rows, source_pages) = loaded_tree(reopened.source(), &reader).await;
        assert_eq!(
            source_rows[0].value,
            LeafValue::GcSource(Arc::new(record.clone()))
        );
        let (work_rows, work_pages) = loaded_tree(reopened.work(), &reader).await;
        assert_eq!(work_rows.len(), 2);
        assert!(old.work().root().is_none() && old.source().root().is_none());
        let (graph_rows, graph_pages) = loaded_tree(reopened.graph(), &reader).await;
        for (row, change) in graph_rows.iter().zip(&graph_changes) {
            assert_eq!(Some(&row.value), change.value.as_ref());
        }
        let (job_rows, job_pages) = loaded_tree(reopened.graph_job(), &reader).await;
        assert_eq!(
            job_rows[0].value,
            LeafValue::GcGraphJob(Arc::new(job_record))
        );
        let (sweep_rows, sweep_pages) = loaded_tree(reopened.sweep(), &reader).await;
        assert_eq!(
            sweep_rows[0].value,
            LeafValue::GcSweep(Arc::new(sweep_record))
        );
        // A work-only update must carry all unchanged roots explicitly.
        let work = reopened
            .work()
            .apply(
                &[Mutation {
                    key: work_rows[0].key.clone(),
                    expected: Expectation::Value(work_rows[0].value.clone()),
                    value: None,
                }],
                &work_pages,
                64 << 20,
            )
            .unwrap();
        let source = reopened
            .source()
            .apply(&[], &source_pages, 64 << 20)
            .unwrap();
        let graph = reopened.graph().apply(&[], &graph_pages, 64 << 20).unwrap();
        let graph_job = reopened
            .graph_job()
            .apply(&[], &job_pages, 64 << 20)
            .unwrap();
        let mut completion = Commit::prepare(
            fixture.store.clone(),
            fixture.writer.clone(),
            Some(reopened.current()),
            "owner".into(),
            Candidates {
                sweep: reopened.sweep().apply(&[], &sweep_pages, 64 << 20).unwrap(),
                graph_job,
                work,
                source,
                graph,
            },
            GcPersistenceConfig::default(),
            Retained::new(()),
        )
        .unwrap();
        let completed = completion.finish(deadline()).await.unwrap();
        let crate::storage::analytics::tree::Link::Remote(completed_root) =
            completed.source().root().unwrap()
        else {
            panic!("source root must be remote")
        };
        let crate::storage::analytics::tree::Link::Remote(reference) =
            reopened.source().root().unwrap()
        else {
            panic!("source root must be remote")
        };
        assert_eq!(completed_root, reference);
        let Link::Remote(graph_root) = completed.graph().root().unwrap() else {
            panic!("graph root must be remote")
        };
        let Link::Remote(old_graph_root) = reopened.graph().root().unwrap() else {
            panic!("graph root must be remote")
        };
        assert_eq!(graph_root, old_graph_root);
        let Link::Remote(job_root) = completed.graph_job().root().unwrap() else {
            panic!("remote job root")
        };
        let Link::Remote(old_job_root) = reopened.graph_job().root().unwrap() else {
            panic!("remote job root")
        };
        assert_eq!(job_root, old_job_root);
        let Link::Remote(sweep_root) = completed.sweep().root().unwrap() else {
            panic!("remote sweep root")
        };
        let Link::Remote(old_sweep_root) = reopened.sweep().root().unwrap() else {
            panic!("remote sweep root")
        };
        assert_eq!(sweep_root, old_sweep_root);
        assert!(
            reader
                .load(PageRequest {
                    references: vec![job_root.clone()],
                    binding: reopened.graph().binding().clone(),
                    decoded_bytes: job_root.decoded_bytes(),
                    deadline: deadline(),
                    cancellation: ReadCancellation::default(),
                    lease: Retained::new(()),
                })
                .await
                .is_err(),
            "graph reader must reject a graph job pack"
        );
        assert!(
            reader
                .load(PageRequest {
                    references: vec![graph_root.clone()],
                    binding: reopened.source().binding().clone(),
                    decoded_bytes: graph_root.decoded_bytes(),
                    deadline: deadline(),
                    cancellation: ReadCancellation::default(),
                    lease: Retained::new(()),
                })
                .await
                .is_err(),
            "a source request cannot load a graph pack"
        );
        assert_eq!(loaded_tree(completed.work(), &reader).await.0.len(), 1);

        assert!(
            reader
                .load(PageRequest {
                    references: vec![reference.clone()],
                    binding: reopened.work().binding().clone(),
                    decoded_bytes: reference.decoded_bytes(),
                    deadline: deadline(),
                    cancellation: ReadCancellation::default(),
                    lease: Retained::new(()),
                })
                .await
                .is_err(),
            "a work request cannot load a source pack"
        );
        reader.close().await.unwrap();
        drop((
            completion,
            completed,
            confirmed,
            reopened,
            observed,
            old,
            reader,
            source_pages,
            work_pages,
            graph_pages,
            job_pages,
            sweep_pages,
        ));
        fixture.writer.close().await.unwrap();
        assert_eq!(fixture.ledger.used("file metadata"), 0);
        assert_eq!(fixture.ledger.used("file temporary"), 0);
    }
}

#[tokio::test]
async fn gc_source_multilevel_cold_reopen_uses_dedicated_packs() {
    let fixture = Fixture::new();
    let work_tree = fixture.tree();
    let source_tree = empty_source("database", work_tree.limits().clone()).unwrap();
    let mut mutations: Vec<_> = (0..160)
        .map(|index| {
            let mut source = source_record(index);
            source.history.history_epoch = format!("history-{index:04}");
            let active = source.traversal.as_mut().unwrap();
            active.current.version = ObjectVersion("v".repeat(4096));
            active.target_head = active.current.clone();
            Mutation {
                key: source.key().unwrap(),
                expected: Expectation::Absent,
                value: Some(LeafValue::GcSource(Arc::new(source))),
            }
        })
        .collect();
    mutations.sort_by(|a, b| a.key.cmp(&b.key));
    let source = source_tree
        .apply(&mutations, &PageSet::default(), 64 << 20)
        .unwrap();
    assert!(source.tree.binding().level > 0);
    let work = work_tree.apply(&[], &PageSet::default(), 64 << 20).unwrap();
    let mut commit = Commit::prepare(
        fixture.store.clone(),
        fixture.writer.clone(),
        None,
        "owner".into(),
        Candidates {
            sweep: fixture.empty_sweeps(),
            graph_job: fixture.empty_graph_jobs(),
            work,
            source,
            graph: empty_graph("database", work_tree.limits().clone())
                .unwrap()
                .apply(&[], &PageSet::default(), 64 << 20)
                .unwrap(),
        },
        GcPersistenceConfig::default(),
        Retained::new(()),
    )
    .unwrap();
    commit.finish(deadline()).await.unwrap();
    drop(commit);
    let recovered = fixture.reopen().await;
    let reader = recovered
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (rows, pages) = loaded_tree(recovered.source(), &reader).await;
    assert_eq!(rows.len(), mutations.len());
    for (row, mutation) in rows.iter().zip(&mutations) {
        assert_eq!(row.key, mutation.key);
        assert_eq!(Some(&row.value), mutation.value.as_ref());
    }
    assert!(recovered.work().root().is_none());
    assert!(
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .keys()
            .all(|key| key.as_str().starts_with("rust-analytics-1/gc/"))
    );
    reader.close().await.unwrap();
    drop((recovered, reader, pages));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
}
