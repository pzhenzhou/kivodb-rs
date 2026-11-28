//! Real persisted graph transitions, with restart at each chunk boundary.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{
    Coverage, Expectation, Fixture, GcPersistenceConfig, GraphRecord, GraphValue, JobPhase,
    LeafValue, MetadataObjects, Mutation, Node, ObjectBytes, ObjectError, ObjectIdentity,
    ObjectKey, ObjectVersion, PageSet, Recovered, Store, WriteCondition, deadline,
};
use crate::common::config::GcConfig;
use crate::gc::transaction::Transaction;
use crate::gc::{graph, source};

async fn initialize(fixture: &Fixture) -> Recovered {
    fixture
        .prepare(&fixture.tree(), &PageSet::default(), &[], None)
        .finish(deadline())
        .await
        .unwrap()
}
fn transaction(fixture: &Fixture, current: Recovered) -> Transaction<Store> {
    let config = GcConfig {
        list_page: 1,
        scan_bytes: 8 << 20,
        ..GcConfig::default()
    };
    let lease = crate::protection::Registry::with_ledger(fixture.ledger.clone(), config.clone())
        .reserve_workspace(config.scan_bytes)
        .unwrap();
    Transaction::new(
        current,
        fixture.writer.clone(),
        fixture.store.clone(),
        lease,
        config,
    )
    .unwrap()
}
pub(super) async fn object(
    fixture: &Fixture,
    name: &str,
    value: serde_json::Value,
) -> ObjectIdentity {
    let bytes = serde_json::to_vec(&value).unwrap();
    fixture
        .store
        .put(
            ObjectKey::new(name).unwrap(),
            ObjectBytes::new(bytes.clone(), bytes.len()).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap()
}
fn reference(object: &ObjectIdentity) -> serde_json::Value {
    serde_json::json!({"key":object.key.as_str(), "version":object.version.0,"length":object.length,"sha256":object.sha256})
}
pub(super) async fn root(
    fixture: &Fixture,
    publication: &str,
    schema: &ObjectIdentity,
    parent: Option<&ObjectIdentity>,
    retired: &[ObjectIdentity],
    generation: u64,
) -> ObjectIdentity {
    object(fixture, &format!("rust-analytics-1/checkpoint/{publication}/manifest.json"), serde_json::json!({
        "format":"kivodb.manifest/analytics-1", "table":"table", "history":"history", "generation":generation,"publication":publication,
        "parent":parent,"retired":retired, "schema":reference(schema),"primary":null,"files":null,"operations":null,"revisions":null
    })).await
}
#[tokio::test]
async fn graph_restart_each_chunk_preserves_shared_counts_and_removes_completed_jobs() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let first = root(&fixture, "a", &leaf, None, &[], 2).await;
    let second = root(&fixture, "b", &leaf, None, &[], 3).await;
    let mut transaction = transaction(&fixture, initial);
    for root in [&first, &second] {
        graph::begin(&mut transaction, root.clone(), JobPhase::Add)
            .await
            .unwrap();
        while graph::step(&mut transaction).await.unwrap() {
            transaction.close().await.unwrap();
            drop(transaction);
            transaction = self::transaction(&fixture, fixture.reopen().await);
        }
    }
    let reader = transaction
        .current
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (rows, _) = super::loaded_tree(transaction.current.graph(), &reader).await;
    assert_eq!(rows.iter().filter(|row| matches!(&row.value,LeafValue::GcGraph(record) if matches!(&record.value,GraphValue::Node(node) if record.object == leaf && node.incoming == 2))).count(),1);
    for root in [&first, &second] {
        graph::begin(&mut transaction, root.clone(), JobPhase::Remove)
            .await
            .unwrap();
        while graph::step(&mut transaction).await.unwrap() {
            transaction.close().await.unwrap();
            drop(transaction);
            transaction = self::transaction(&fixture, fixture.reopen().await);
        }
    }
    assert!(transaction.current.graph().root().is_none());
    assert!(transaction.current.graph_job().root().is_none());
    reader.close().await.unwrap();
    transaction.close().await.unwrap();
    drop(transaction);
    assert_eq!(fixture.ledger.used("GC graph workspace"), 0);
}
#[tokio::test]
async fn graph_lost_chunk_reply_resolves_original_effect_once() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let head = root(&fixture, "a", &leaf, None, &[], 2).await;
    let mut transaction = transaction(&fixture, initial);
    graph::begin(&mut transaction, head, JobPhase::Add)
        .await
        .unwrap();
    fixture.store.failure.store(3, Ordering::SeqCst);
    assert!(graph::step(&mut transaction).await.is_err());
    fixture.store.failure.store(0, Ordering::SeqCst);
    transaction.resolve().await.unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    let rows = transaction
        .scan(transaction.current.graph(), None, 100)
        .await
        .unwrap();
    for row in rows {
        if let LeafValue::GcGraph(record) = row.value
            && let GraphValue::Node(node) = &record.value
        {
            assert_eq!(node.incoming + node.roots, 1);
            assert!(matches!(node.coverage, Coverage::Complete { .. }));
        }
    }
    transaction.close().await.unwrap();
}
#[tokio::test]
async fn source_lost_reply_and_restart_import_each_candidate_once() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let parent = object(&fixture,"rust-v1/initial",serde_json::json!({"format":1,"generation":1,"checkpoint":0,"history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]})).await;
    let candidates: Vec<_> = (0..3)
        .map(|index| ObjectIdentity {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/old/data-{index}")).unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
            sha256: [0; 32],
        })
        .collect();
    let head = root(&fixture, "a", &leaf, Some(&parent), &candidates, 2).await;
    let mut transaction = transaction(&fixture, initial);
    fixture.store.failure.store(3, Ordering::SeqCst);
    assert!(source::import(&mut transaction, &head).await.is_err());
    assert!(matches!(
        transaction.close().await,
        Err(crate::domain::error::EngineError::Object(
            ObjectError::OutcomeUnknown(_)
        ))
    ));
    drop(transaction);
    fixture.store.failure.store(0, Ordering::SeqCst);
    let mut transaction = self::transaction(&fixture, fixture.reopen().await);
    source::import(&mut transaction, &head).await.unwrap();
    let revision = transaction.current.current().revision();
    source::import(&mut transaction, &head).await.unwrap();
    assert_eq!(transaction.current.current().revision(), revision);
    let rows = transaction
        .scan(transaction.current.work(), None, 100)
        .await
        .unwrap();
    assert_eq!(rows.len(), candidates.len());
    let sources = transaction
        .scan(transaction.current.source(), None, 100)
        .await
        .unwrap();
    assert!(
        matches!(&sources[0].value,LeafValue::GcSource(record) if record.completed_through.as_ref()==Some(&head) && record.traversal.is_none())
    );
    transaction.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_graph_chunk_keeps_original_commit_owner() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let head = root(&fixture, "a", &leaf, None, &[], 2).await;
    let mut transaction = transaction(&fixture, initial);
    graph::begin(&mut transaction, head, JobPhase::Add)
        .await
        .unwrap();
    fixture.store.block.store(3, Ordering::SeqCst);
    {
        let step = graph::step(&mut transaction);
        tokio::pin!(step);
        tokio::select! {
            result = &mut step => panic!("chunk returned before barrier: {result:?}"),
            permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
        }
    }
    assert!(transaction.has_pending());
    assert!(fixture.ledger.used("GC graph workspace") > 0);
    fixture.store.release.add_permits(1);
    transaction.resolve().await.unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    assert!(transaction.current.graph_job().root().is_none());
    transaction.close().await.unwrap();
    drop(transaction);
    assert_eq!(fixture.ledger.used("GC graph workspace"), 0);
}

#[tokio::test]
async fn graph_rejects_conflicting_immutable_identity_without_losing_pending_job() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let head = root(&fixture, "a", &leaf, None, &[], 2).await;
    let mut transaction = transaction(&fixture, initial);
    graph::begin(&mut transaction, head.clone(), JobPhase::Add)
        .await
        .unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    let forged = ObjectIdentity {
        version: ObjectVersion("other-version".into()),
        ..head
    };
    graph::begin(&mut transaction, forged, JobPhase::Add)
        .await
        .unwrap();
    assert!(matches!(
        graph::step(&mut transaction).await,
        Err(crate::domain::error::EngineError::Corruption { .. })
    ));
    assert!(transaction.current.graph_job().root().is_some());
    transaction.close().await.unwrap();
}

#[tokio::test]
async fn fixed_delta_graph_cost_does_not_scan_unrelated_live_objects() {
    let mut observed = Vec::new();
    for unrelated in [0, 200] {
        let fixture = Fixture::new();
        let initial = initialize(&fixture).await;
        let mut transaction = transaction(&fixture, initial);
        // Use existing persisted nodes, as after bootstrap. The delta must not
        // read their objects or visit their edges during ordinary maintenance.
        let changes: Vec<_> = (0..unrelated)
            .map(|index| {
                let record = GraphRecord {
                    object: ObjectIdentity {
                        key: ObjectKey::new(format!(
                            "rust-analytics-1/checkpoint/unrelated-{index:04}/schema"
                        ))
                        .unwrap(),
                        version: ObjectVersion("v".into()),
                        length: 1,
                        sha256: [0; 32],
                    },
                    value: GraphValue::Node(Node {
                        incoming: 0,
                        roots: 1,
                        coverage: Coverage::Complete { edges: 0 },
                    }),
                };
                Mutation {
                    key: record.key().unwrap(),
                    expected: Expectation::Absent,
                    value: Some(LeafValue::GcGraph(Arc::new(record))),
                }
            })
            .collect();
        transaction
            .commit(crate::gc::transaction::Changes {
                graph: changes,
                ..Default::default()
            })
            .await
            .unwrap();
        let leaf = object(
            &fixture,
            "rust-analytics-1/checkpoint/a/schema",
            serde_json::json!({}),
        )
        .await;
        let parent = object(&fixture,"rust-v1/initial",serde_json::json!({"format":1,"generation":1,"checkpoint":0,"history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]})).await;
        let head = root(&fixture, "a", &leaf, Some(&parent), &[], 2).await;
        let before = fixture.store.current_writes.load(Ordering::SeqCst);
        let reads = fixture.store.pack_reads.load(Ordering::SeqCst);
        let artifacts = fixture.store.artifact_reads.load(Ordering::SeqCst);
        let operations = transaction.evaluations.load(Ordering::SeqCst);
        graph::begin(&mut transaction, head.clone(), JobPhase::Add)
            .await
            .unwrap();
        let mut chunks = 0;
        while graph::step(&mut transaction).await.unwrap() {
            chunks += 1;
        }
        source::import(&mut transaction, &head).await.unwrap();
        graph::begin(&mut transaction, head, JobPhase::Remove)
            .await
            .unwrap();
        while graph::step(&mut transaction).await.unwrap() {
            chunks += 1;
        }
        observed.push((
            chunks,
            fixture.store.current_writes.load(Ordering::SeqCst) - before,
            fixture.store.artifact_reads.load(Ordering::SeqCst) - artifacts,
            transaction.evaluations.load(Ordering::SeqCst) - operations,
        ));
        assert_eq!(
            fixture.store.artifact_reads.load(Ordering::SeqCst) - artifacts,
            3
        );
        eprintln!(
            "GC_DELTA operations={} artifact_reads={}",
            transaction.evaluations.load(Ordering::SeqCst) - operations,
            fixture.store.artifact_reads.load(Ordering::SeqCst) - artifacts
        );
        eprintln!(
            "GC_DELTA unrelated={unrelated} chunks={chunks} metadata_pack_reads={}",
            fixture.store.pack_reads.load(Ordering::SeqCst) - reads
        );
        transaction.close().await.unwrap();
    }
    assert_eq!(
        observed[0], observed[1],
        "logical index transactions depend on the fixed delta"
    );
}

#[tokio::test]
async fn retirement_capacity_preserves_cursor_and_resumes_without_losing_candidates() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let leaf = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let parent=object(&fixture,"rust-v1/initial",serde_json::json!({"format":1,"generation":1,"checkpoint":0,"history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]})).await;
    let candidates: Vec<_> = (0..3)
        .map(|index| ObjectIdentity {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/old/data-{index}")).unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
            sha256: [0; 32],
        })
        .collect();
    let head = root(&fixture, "a", &leaf, Some(&parent), &candidates, 2).await;
    let mut transaction = transaction(&fixture, initial);
    transaction.config.durable_objects = 2;
    let result = source::import(&mut transaction, &head).await;
    assert!(
        matches!(
            result,
            Err(crate::domain::error::EngineError::CheckpointCapacity { .. })
        ),
        "{result:?}"
    );
    let sources = transaction
        .scan(transaction.current.source(), None, 2)
        .await
        .unwrap();
    assert!(
        matches!(&sources[0].value,LeafValue::GcSource(record) if record.traversal.as_ref().unwrap().next_candidate.0==2)
    );
    transaction.close().await.unwrap();
    drop(transaction);
    let mut transaction = self::transaction(&fixture, fixture.reopen().await);
    source::import(&mut transaction, &head).await.unwrap();
    assert_eq!(
        transaction
            .scan(transaction.current.work(), None, 4)
            .await
            .unwrap()
            .len(),
        3
    );
    transaction.close().await.unwrap();
}

#[tokio::test]
async fn graph_chunks_recover_across_pack_snapshot_and_current_faults() {
    for phase in [1, 2, 3] {
        let fixture = Fixture::new();
        let initial = initialize(&fixture).await;
        let leaf = object(
            &fixture,
            "rust-analytics-1/checkpoint/a/schema",
            serde_json::json!({}),
        )
        .await;
        let head = root(&fixture, "a", &leaf, None, &[], 2).await;
        let reopen = |current| {
            let config = GcConfig {
                scan_bytes: 1 << 20,
                list_page: 1,
                ..GcConfig::default()
            };
            let lease =
                crate::protection::Registry::with_ledger(fixture.ledger.clone(), config.clone())
                    .reserve_workspace(config.scan_bytes)
                    .unwrap();
            Transaction::new(
                current,
                fixture.writer.clone(),
                fixture.store.clone(),
                lease,
                config,
            )
            .unwrap()
        };
        let mut transaction = reopen(initial);
        graph::begin(&mut transaction, head, JobPhase::Add)
            .await
            .unwrap();
        while transaction.current.graph_job().root().is_some() {
            fixture.store.failure.store(phase, Ordering::SeqCst);
            assert!(graph::step(&mut transaction).await.is_err());
            fixture.store.failure.store(0, Ordering::SeqCst);
            transaction.resolve().await.unwrap();
            graph::step(&mut transaction).await.unwrap();
            transaction.close().await.unwrap();
            drop(transaction);
            transaction = reopen(fixture.reopen().await);
        }
        let rows = transaction
            .scan(transaction.current.graph(), None, 10)
            .await
            .unwrap();
        assert_eq!(rows.iter().filter(|row|matches!(&row.value,LeafValue::GcGraph(record) if matches!(&record.value,GraphValue::Node(node) if node.incoming+node.roots==1 && matches!(node.coverage,Coverage::Complete{..})))).count(),2);
        transaction.close().await.unwrap();
    }
}

#[tokio::test]
async fn bootstrap_rejects_missing_covered_edges() {
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let root = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let record = GraphRecord {
        object: root,
        value: GraphValue::Node(Node {
            roots: 1,
            incoming: 0,
            coverage: Coverage::Complete { edges: 1 },
        }),
    };
    let mut transaction = transaction(&fixture, initial);
    transaction
        .commit(crate::gc::transaction::Changes {
            graph: vec![Mutation {
                key: record.key().unwrap(),
                expected: Expectation::Absent,
                value: Some(LeafValue::GcGraph(Arc::new(record))),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    let current = transaction.current.clone();
    transaction.close().await.unwrap();
    drop(transaction);
    let registry = Arc::new(crate::protection::Registry::with_ledger(
        fixture.ledger.clone(),
        GcConfig::default(),
    ));
    assert!(matches!(
        crate::gc::owner::start(
            current,
            fixture.writer.clone(),
            fixture.store.clone(),
            registry,
            Arc::new(crate::gc::Client::default()),
            GcConfig::default()
        )
        .await,
        Err(crate::domain::error::EngineError::Corruption { .. })
    ));
    assert_eq!(fixture.ledger.used("GC graph workspace"), 0);
}

#[tokio::test]
async fn cyclic_persisted_graph_stops_release_with_recoverable_jobs() {
    use crate::format::page::gc_graph::EdgeOrdinal;
    use crate::format::page::gc_graph_job::{
        ChunkSequence, GraphJobRecord, JobOrdinal, TransitionId,
    };
    use crate::gc::transaction::Changes;
    let fixture = Fixture::new();
    let initial = initialize(&fixture).await;
    let first = object(
        &fixture,
        "rust-analytics-1/checkpoint/a/schema",
        serde_json::json!({}),
    )
    .await;
    let second = object(
        &fixture,
        "rust-analytics-1/checkpoint/b/schema",
        serde_json::json!({}),
    )
    .await;
    let records = vec![
        GraphRecord {
            object: first.clone(),
            value: GraphValue::Node(Node {
                roots: 0,
                incoming: 0,
                coverage: Coverage::Complete { edges: 1 },
            }),
        },
        GraphRecord {
            object: first.clone(),
            value: GraphValue::Edge {
                ordinal: EdgeOrdinal(0),
                child: second.clone(),
            },
        },
        GraphRecord {
            object: second.clone(),
            value: GraphValue::Node(Node {
                roots: 0,
                incoming: 1,
                coverage: Coverage::Complete { edges: 1 },
            }),
        },
        GraphRecord {
            object: second,
            value: GraphValue::Edge {
                ordinal: EdgeOrdinal(0),
                child: first.clone(),
            },
        },
    ];
    let job = GraphJobRecord {
        transition: TransitionId::new("cycle-fixture".into()).unwrap(),
        job: JobOrdinal(0),
        phase: JobPhase::Remove,
        root: first.clone(),
        retained_root: None,
        object: first,
        next_edge: EdgeOrdinal(0),
        applied_chunk: ChunkSequence(1),
    };
    let mut transaction = transaction(&fixture, initial);
    transaction
        .commit(Changes {
            graph: records
                .into_iter()
                .map(|record| Mutation {
                    key: record.key().unwrap(),
                    expected: Expectation::Absent,
                    value: Some(LeafValue::GcGraph(Arc::new(record))),
                })
                .collect(),
            jobs: vec![Mutation {
                key: job.key(),
                expected: Expectation::Absent,
                value: Some(LeafValue::GcGraphJob(Arc::new(job))),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(graph::step(&mut transaction).await.unwrap());
    assert!(graph::step(&mut transaction).await.unwrap());
    assert!(matches!(
        graph::step(&mut transaction).await,
        Err(crate::domain::error::EngineError::Corruption { .. })
    ));
    assert!(transaction.current.graph_job().root().is_some());
    transaction.close().await.unwrap();
}

#[tokio::test]
async fn every_source_chunk_restarts_before_and_after_current_commit() {
    for chunk in 0..3 {
        for after_commit in [false, true] {
            let fixture = Fixture::new();
            let initial = initialize(&fixture).await;
            let leaf = object(
                &fixture,
                "rust-analytics-1/checkpoint/a/schema",
                serde_json::json!({}),
            )
            .await;
            let parent=object(&fixture,"rust-v1/initial",serde_json::json!({"format":1,"generation":1,"checkpoint":0,"history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]})).await;
            let candidates: Vec<_> = (0..3)
                .map(|index| ObjectIdentity {
                    key: ObjectKey::new(format!("rust-analytics-1/checkpoint/old/data-{index}"))
                        .unwrap(),
                    version: ObjectVersion("v".into()),
                    length: 1,
                    sha256: [0; 32],
                })
                .collect();
            let head = root(&fixture, "a", &leaf, Some(&parent), &candidates, 2).await;
            let mut transaction = transaction(&fixture, initial);
            let attempt = fixture.store.current_writes.load(Ordering::SeqCst) + chunk + 1;
            if after_commit {
                fixture
                    .store
                    .fail_current_after
                    .store(attempt, Ordering::SeqCst);
            } else {
                fixture
                    .store
                    .fail_current_before
                    .store(attempt, Ordering::SeqCst);
            }
            assert!(source::import(&mut transaction, &head).await.is_err());
            fixture.store.fail_current_before.store(0, Ordering::SeqCst);
            fixture.store.fail_current_after.store(0, Ordering::SeqCst);
            let joined = transaction.close().await;
            assert!(
                joined.is_ok()
                    || matches!(
                        joined,
                        Err(crate::domain::error::EngineError::Object(
                            ObjectError::OutcomeUnknown(_)
                        ))
                    )
            );
            drop(transaction);
            let mut transaction = self::transaction(&fixture, fixture.reopen().await);
            let durable = transaction
                .scan(transaction.current.work(), None, 10)
                .await
                .unwrap()
                .len();
            assert_eq!(durable, chunk + usize::from(after_commit));
            source::import(&mut transaction, &head).await.unwrap();
            assert_eq!(
                transaction
                    .scan(transaction.current.work(), None, 10)
                    .await
                    .unwrap()
                    .len(),
                3
            );
            transaction.close().await.unwrap();
        }
    }
}
