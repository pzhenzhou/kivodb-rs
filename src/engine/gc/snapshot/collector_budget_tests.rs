//! A full durable queue retains completion capacity across cold recovery.
use std::sync::Arc;

use super::Fixture;
use super::collector_tests::{config, initialize, object, run, transaction};
use crate::api::EngineError;
use crate::gc::Registry;
use crate::gc::collector::Collector;
use crate::gc::transaction::Changes;
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::page::gc_work::{WorkRecord, WorkSource, WorkState};
use crate::storage::analytics::tree::{Expectation, Mutation};

pub(super) fn change(object: &ObjectIdentity) -> Changes {
    Changes {
        work: vec![Mutation {
            key: object.key.as_str().as_bytes().to_vec(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                object: ListedObject {
                    key: object.key.clone(),
                    version: object.version.clone(),
                    length: object.length,
                },
                sha256: Some(object.sha256),
                source: WorkSource::Sweep { sweep_id: 1 },
                state: WorkState::Discovered,
                attempts: 0,
                retry_at_ms: 0,
                error_code: 0,
            }))),
        }],
        ..Changes::default()
    }
}

#[tokio::test]
async fn durable_byte_cap_reopens_and_completes_without_raising_limits() {
    let fixture = Fixture::new();
    let mut settings = config();
    settings.durable_objects = 100;
    settings.durable_record_bytes = 65536;
    settings.validate().unwrap();
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, settings.clone());
    let mut admitted = 0;
    let mut rejected = None;
    for index in 0..100 {
        let object = object(&fixture, &format!("{index:03}/{}", "k".repeat(800))).await;
        match transaction.commit(change(&object)).await {
            Ok(()) => admitted += 1,
            Err(EngineError::CheckpointCapacity {
                resource: "GC durable records",
                ..
            }) => {
                rejected = Some(object);
                break;
            }
            Err(error) => panic!("unexpected admission error: {error}"),
        }
    }
    let rejected = rejected.expect("byte capacity must be enforced before object count capacity");
    assert!(admitted > settings.max_objects);
    transaction.close().await.unwrap();
    drop(transaction);
    let mut transaction = self::transaction(&fixture, fixture.reopen().await, settings);
    let mut collector = Collector::default();
    let mut deleted = 0;
    while transaction.current.work().root().is_some() {
        deleted += run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap()
            .deleted;
    }
    assert_eq!(deleted, admitted);
    transaction.commit(change(&rejected)).await.unwrap();
    assert_eq!(
        run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap()
            .deleted,
        1
    );
    assert_eq!(fixture.ledger.used("GC completion"), 0);
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
}

#[tokio::test]
async fn request_exhaustion_finishes_already_reserved_items() {
    use crate::resources::Claim;
    let fixture = Fixture::new();
    let settings = config();
    let occupied_bytes = settings.request_bytes - 17000;
    let occupied = fixture
        .ledger
        .reserve(
            &mut fixture.ledger.lock(),
            vec![Claim::global(
                "GC retirement metadata",
                occupied_bytes,
                settings.request_bytes,
            )],
            "other accepted request",
        )
        .unwrap();
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, settings);
    for key in ["a/data", "b/data"] {
        transaction
            .commit(change(&object(&fixture, key).await))
            .await
            .unwrap();
    }
    let mut collector = Collector::default();
    assert!(matches!(
        run(&mut collector, &mut transaction, &registry, &fixture).await,
        Err(EngineError::ReservationRejected(_))
    ));
    assert_eq!(
        transaction
            .scan(transaction.current.work(), None, 4)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        fixture.ledger.used("GC retirement metadata"),
        occupied_bytes
    );
    assert_eq!(fixture.ledger.used("GC completion"), 0);
    drop(occupied);
    assert_eq!(
        run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap()
            .deleted,
        1
    );
    assert!(transaction.current.work().root().is_none());
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
}
