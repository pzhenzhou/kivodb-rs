//! Shared binary packs and manifests written before retirement lists existed.
use std::sync::Arc;

use super::Fixture;
use super::collector_budget_tests::change;
use super::collector_tests::{config, initialize, object, run, transaction};
use super::owner_tests::object as metadata;
use crate::format::page::LeafValue;
use crate::format::page::gc_graph_job::JobPhase;
use crate::gc::collector::Collector;
use crate::gc::{Registry, discovery, graph, source};
use crate::storage::analytics::pack::PackProposal;
use crate::storage::analytics::tree::{Expectation, Mutation, PageSet, Tree};
use crate::storage::analytics::{DirectoryKind, PageSchema};

#[tokio::test]
async fn legacy_manifest_sweep_preserves_shared_pack_until_last_root_release() {
    let fixture = Fixture::new();
    let schema = object(&fixture, "legacy/schema").await;
    use crate::object_store::{MetadataObjects, ObjectBytes, ObjectKey, WriteCondition};
    use crate::storage::analytics::{
        ObjectKind, ObjectRef, OriginalResult, RevisionRecord, records,
    };
    let reference = |object: &crate::object_store::ObjectIdentity, kind| {
        Arc::new(
            ObjectRef::new(
                object.key.as_str().into(),
                object.version.0.clone(),
                object.length,
                object.sha256,
                kind,
            )
            .unwrap(),
        )
    };
    let caps = crate::common::config::AnalyticsFormatLimits::correctness_profile().result_segment;
    let record = RevisionRecord::new(
        1,
        [1; 32],
        OriginalResult::Schema {
            definition: reference(&schema, ObjectKind::Schema),
        },
        caps,
    )
    .unwrap();
    let batch = records::batch(&[record], caps).unwrap();
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let segment = fixture
        .store
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/legacy/results-shared").unwrap(),
            ObjectBytes::new(bytes, caps.encoded as usize).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let tree = Tree::empty(
        PageSchema {
            directory: DirectoryKind::Operation,
            level: 0,
            table: "table".into(),
            history: "history".into(),
            comparator: [1; 32],
        },
        fixture.tree().limits().clone(),
    )
    .unwrap();
    let candidate = tree
        .apply(
            &[Mutation {
                key: vec![1],
                expected: Expectation::Absent,
                value: Some(LeafValue::Operation {
                    segment: reference(&segment, ObjectKind::Results),
                    record_index: 0,
                    csn: 1,
                }),
            }],
            &PageSet::default(),
            1 << 20,
        )
        .unwrap();
    let packed = PackProposal::new(candidate)
        .unwrap()
        .finish(&fixture.writer)
        .await
        .unwrap();
    let pack = crate::gc::edges::identity(packed.root.as_ref().unwrap().pack().object()).unwrap();

    let mut parent = metadata(
        &fixture,
        "rust-v1/initial",
        serde_json::json!({"format":1,"generation":1,"checkpoint":0,
            "history":{"table_id":"table","history_epoch":"history"},
            "data":[],"indexes":[]}),
    )
    .await;
    let mut roots = Vec::new();
    for (name, generation) in [("a", 2), ("b", 3)] {
        parent = metadata(
            &fixture,
            &format!("rust-analytics-1/checkpoint/{name}/manifest.json"),
            serde_json::json!({"format":"kivodb.manifest/analytics-1",
                "table":"table","history":"history","publication":name,
                "generation":generation,"parent":parent,"schema":schema,
                "operations":{"pack":{"object":pack}},
                "revisions":null}),
        )
        .await;
        roots.push(parent.clone());
    }
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    for root in &roots {
        graph::begin(&mut transaction, root.clone(), JobPhase::Add)
            .await
            .unwrap();
        while graph::step(&mut transaction).await.unwrap() {}
    }
    // Both manifests omit `retired`. Import completes without inventing events.
    source::import(&mut transaction, &parent).await.unwrap();
    assert!(transaction.current.work().root().is_none());
    let orphan = object(&fixture, "orphan/data-old").await;
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    // The namespace sweep discovers the old object without a retirement event.
    for _ in 0..3 {
        discovery::step(
            &mut transaction,
            fixture.store.clone(),
            &registry,
            registry.epoch(),
            0,
            [false; 2],
        )
        .await
        .unwrap();
    }
    let mut collector = Collector::default();
    assert_eq!(
        run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap()
            .deleted,
        1
    );
    assert!(
        !fixture
            .store
            .objects
            .lock()
            .unwrap()
            .contains_key(&orphan.key)
    );
    transaction.commit(change(&pack)).await.unwrap();
    for (index, root) in roots.into_iter().enumerate() {
        graph::begin(&mut transaction, root, JobPhase::Remove)
            .await
            .unwrap();
        while graph::step(&mut transaction).await.unwrap() {}
        assert_eq!(
            run(&mut collector, &mut transaction, &registry, &fixture)
                .await
                .unwrap()
                .deleted,
            index
        );
        assert_eq!(
            fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&pack.key),
            index == 0
        );
    }
    assert!(transaction.current.work().root().is_none());
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
    assert_eq!(fixture.ledger.used("GC completion"), 0);
}
