//! Lineage protection, durable admission and restart at GC publication boundaries.
use std::slice;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::collector_budget_tests::change;
use super::collector_tests::{self, CachedGraph, admit, config, initialize, object, transaction};
use super::{
    Fixture, JobPhase, LeafValue, Mutation, ObjectIdentity, Store, TableHistory, WorkState,
    owner_tests,
};
use crate::common::config::GcConfig;
use crate::domain::error::EngineError;
use crate::format::page::gc_source::{SourceRecord, Traversal};
use crate::format::page::gc_sweep::{SweepId, SweepPrefix, SweepRecord, SweepState};
use crate::format::page::gc_work::CandidateOrdinal;
use crate::gc::collector::Collector;
use crate::gc::transaction::{Changes, Transaction};
use crate::gc::{Client, Registry, discovery, graph, owner, source};
use crate::object_store::ObjectError;
use crate::protection::Output;
use crate::resources::Retained;
use crate::storage::analytics::tree::Expectation;

fn history() -> TableHistory {
    TableHistory {
        table_id: "table".into(),
        history_id: "history".into(),
    }
}

async fn initial(fixture: &Fixture) -> ObjectIdentity {
    owner_tests::object(
        fixture,
        "rust-v1/initial",
        serde_json::json!({
            "format":1,"generation":1,"checkpoint":0,
            "history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]
        }),
    )
    .await
}

async fn position(tx: &Transaction<Store>) -> Arc<SourceRecord> {
    let rows = tx.scan(tx.current.source(), None, 2).await.unwrap();
    assert_eq!(rows.len(), 1);
    let LeafValue::GcSource(record) = &rows[0].value else {
        panic!("source row")
    };
    record.clone()
}

async fn seed_source(
    tx: &mut Transaction<Store>,
    completed: Option<ObjectIdentity>,
    traversal: Option<Traversal>,
) {
    let record = SourceRecord {
        history: history(),
        completed_through: completed,
        traversal,
    };
    tx.commit(Changes {
        source: vec![Mutation {
            key: record.key().unwrap(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcSource(Arc::new(record))),
        }],
        ..Changes::default()
    })
    .await
    .unwrap();
}

fn active(head: &ObjectIdentity) -> Traversal {
    Traversal {
        target_head: head.clone(),
        current: head.clone(),
        next_parent: None,
        next_candidate: CandidateOrdinal(0),
    }
}

fn work(object: &ObjectIdentity, state: WorkState) -> Mutation {
    let mut row = change(object).work.pop().unwrap();
    let Some(LeafValue::GcWork(record)) = &mut row.value else {
        unreachable!()
    };
    let record = Arc::make_mut(record);
    record.state = state;
    if !matches!(state, WorkState::Discovered | WorkState::Protected) {
        record.attempts = 1;
        record.error_code = 3;
    }
    row
}

#[tokio::test]
async fn stable_output_pack_and_root_pins_skip_discovery_until_next_round() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::default());
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let output = Output::open(&registry).unwrap();
    let manifest = object(&fixture, &format!("{}/manifest.json", output.publication())).await;
    let pack = owner_tests::object(
        &fixture,
        output.new_pack().unwrap().as_str(),
        serde_json::json!({}),
    )
    .await;
    let root = object(&fixture, "held/schema").await;
    let pin = registry.root(root.clone()).unwrap();
    let scan = discovery::step(
        &mut tx,
        fixture.store.clone(),
        &registry,
        registry.epoch(),
        0,
        [false; 2],
    )
    .await
    .unwrap();
    assert_eq!(scan.skipped_in_flight, [true, true]);
    assert!(tx.current.work().root().is_none());
    drop((output, pin));
    discovery::step(
        &mut tx,
        fixture.store.clone(),
        &registry,
        registry.epoch(),
        u64::MAX,
        [false; 2],
    )
    .await
    .unwrap();
    for item in [manifest, pack, root] {
        assert!(
            tx.lookup(tx.current.work(), item.key.as_str().as_bytes().to_vec())
                .await
                .unwrap()
                .is_some()
        );
    }
    tx.close().await.unwrap();
}

#[tokio::test]
async fn conservative_deferral_preserves_attempts_and_checks_hard_conflicts() {
    for ready in [false, true] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let head = object(&fixture, "head/manifest.json").await;
        if ready {
            seed_source(&mut tx, None, Some(active(&head))).await;
        }
        let mut changes = Changes::default();
        for state in [
            WorkState::DeleteIntent,
            WorkState::Unknown,
            WorkState::CompletionPending,
            WorkState::Paused,
        ] {
            changes.work.push(work(
                &object(&fixture, &format!("{state:?}/manifest.json")).await,
                state,
            ));
        }
        tx.commit(changes).await.unwrap();
        let before = tx.scan(tx.current.work(), None, 4).await.unwrap();
        let mut collector = Collector::default();
        collector
            .turn(&mut tx, &registry, fixture.store.clone(), 0, ready)
            .await
            .unwrap();
        assert_eq!(before, tx.scan(tx.current.work(), None, 4).await.unwrap());
        assert_eq!(registry.retirement_count(), 0);
        assert_eq!(fixture.store.maintenance.probes.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
        tx.close().await.unwrap();
    }
    for state in [
        WorkState::DeleteIntent,
        WorkState::Unknown,
        WorkState::CompletionPending,
    ] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let head = object(&fixture, "head/manifest.json").await;
        seed_source(&mut tx, Some(head.clone()), None).await;
        tx.commit(Changes {
            work: vec![work(&head, state)],
            ..Changes::default()
        })
        .await
        .unwrap();
        assert!(matches!(
            Collector::default()
                .turn(&mut tx, &registry, fixture.store.clone(), 0, false)
                .await,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(fixture.store.maintenance.probes.load(Ordering::SeqCst), 0);
        tx.close().await.unwrap();
    }
}

async fn sweep(tx: &Transaction<Store>) -> Option<Arc<SweepRecord>> {
    match tx
        .lookup(tx.current.sweep(), vec![SweepPrefix::Checkpoint as u8])
        .await
        .unwrap()
    {
        Some(LeafValue::GcSweep(record)) => Some(record),
        None => None,
        _ => panic!("checkpoint sweep row"),
    }
}

async fn seed_sweep(tx: &mut Transaction<Store>, state: SweepState, key: &ObjectIdentity) {
    let record = SweepRecord {
        sweep: SweepId(7),
        prefix: SweepPrefix::Checkpoint,
        after_key: Some(key.key.clone()),
        state,
        attempts: 0,
        retry_at_ms: 0,
        error_code: 0,
    };
    tx.commit(Changes {
        sweep: vec![Mutation {
            key: record.key(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcSweep(Arc::new(record))),
        }],
        ..Changes::default()
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stale_list_including_eof_and_final_work_lookup_discard_the_page() {
    for (eof, during_list) in [(true, true), (false, true), (false, false)] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let first = object(&fixture, "a/data-old").await;
        admit(&mut tx, slice::from_ref(&first)).await;
        if !eof {
            object(&fixture, "b/data-new").await;
        }
        if during_list {
            seed_sweep(&mut tx, SweepState::Scanning, &first).await;
            fixture.store.block.store(4, Ordering::SeqCst);
        } else {
            // No sweep or graph root. The first pack read is the final work
            // lookup, after the per-item registry check.
            fixture.store.objects.lock().unwrap().remove(&first.key);
            fixture.store.block_read.store(1, Ordering::SeqCst);
        }
        let writes = fixture.store.current_writes.load(Ordering::SeqCst);
        let change_epoch = async {
            fixture.store.entered.acquire().await.unwrap().forget();
            drop(Output::open(&registry).unwrap());
            fixture.store.release.add_permits(1);
        };
        let (scan, ()) = tokio::join!(
            discovery::step(&mut tx, fixture.store.clone(), &registry, 0, 0, [false; 2]),
            change_epoch
        );
        let scan = scan.unwrap();
        assert!(scan.epoch_changed);
        assert_eq!(scan.scanned, 0);
        assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), writes);
        assert_eq!(tx.work_count().unwrap(), 1);
        assert_eq!(
            sweep(&tx).await.and_then(|record| record.after_key.clone()),
            during_list.then_some(first.key)
        );
        tx.close().await.unwrap();
    }
}

#[tokio::test]
async fn discovery_fits_work_and_cursor_together() {
    for by_bytes in [false, true] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let first = object(&fixture, "a/data-first").await;
        object(&fixture, "b/data-second").await;
        if by_bytes {
            tx.config.durable_record_bytes = 350;
        } else {
            tx.config.durable_objects = 1;
        }
        discovery::step(&mut tx, fixture.store.clone(), &registry, 0, 0, [false; 2])
            .await
            .unwrap();
        assert_eq!(tx.work_count().unwrap(), 1);
        let cursor = sweep(&tx).await.unwrap();
        assert_eq!(cursor.after_key.as_ref(), Some(&first.key));
        assert_eq!(cursor.state, SweepState::Scanning);
        assert!(tx.durable_bytes().await.unwrap() <= tx.config.durable_record_bytes);
        assert_eq!(tx.take_source_scans(), 0);
        tx.close().await.unwrap();
    }
}

#[tokio::test]
async fn page_proof_scans_sources_once_and_protects_unseen_ancestors() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::default());
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let data = object(&fixture, "a/schema").await;
    let output = Output::open(&registry).unwrap();
    let pinned = object(&fixture, &format!("{}/schema", output.publication())).await;
    admit(&mut tx, slice::from_ref(&pinned)).await;
    let mut collector = Collector::default();
    let held = collector_tests::run(&mut collector, &mut tx, &registry, &fixture)
        .await
        .unwrap();
    assert!(!held.epoch_changed);
    assert_eq!(held.deleted, 0);
    assert_eq!(tx.take_source_scans(), 0);
    drop(output);
    collector_tests::run(&mut collector, &mut tx, &registry, &fixture)
        .await
        .unwrap();
    let mut chain = Vec::new();
    let mut previous = initial(&fixture).await;
    for generation in 2..=6 {
        previous = owner_tests::root(
            &fixture,
            &generation.to_string(),
            &data,
            Some(&previous),
            &[],
            generation,
        )
        .await;
        chain.push(previous.clone());
    }
    let traversal = Traversal {
        target_head: chain[4].clone(),
        current: chain[3].clone(),
        next_parent: Some(chain[2].clone()),
        next_candidate: CandidateOrdinal(0),
    };
    seed_source(&mut tx, Some(chain[0].clone()), Some(traversal)).await;
    tx.config.delete_concurrency = 1;
    admit(&mut tx, &chain[..4]).await;
    let report = collector_tests::run(&mut Collector::default(), &mut tx, &registry, &fixture)
        .await
        .unwrap();
    assert_eq!(report.candidates, 4);
    assert_eq!(report.deleted, 0);
    assert_eq!(tx.take_source_scans(), 1);
    discovery::step(
        &mut tx,
        fixture.store.clone(),
        &registry,
        registry.epoch(),
        0,
        [false; 2],
    )
    .await
    .unwrap();
    assert_eq!(tx.take_source_scans(), 1);
    assert_eq!(tx.work_count().unwrap(), 4);
    for item in &chain {
        assert!(
            fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&item.key)
        );
    }
    eprintln!("source scan starts: data=0, collector=1 (4 manifests, concurrency=1), discovery=1");
    tx.close().await.unwrap();
}

#[tokio::test]
async fn transfer_crash_boundaries_and_paused_sweep_preserve_responsibility() {
    for fault in ["before", "after", "lost", "paused", "success"] {
        let fixture = Fixture::new();
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let item = object(&fixture, "x/manifest.json").await;
        seed_sweep(
            &mut tx,
            if fault == "paused" {
                SweepState::Paused
            } else {
                SweepState::Complete
            },
            &item,
        )
        .await;
        tx.commit(Changes {
            work: vec![work(&item, WorkState::Protected)],
            ..Changes::default()
        })
        .await
        .unwrap();
        let used = tx.durable_bytes().await.unwrap();
        let rows = tx.scan(tx.current.work(), None, 4).await.unwrap();
        let attempt = fixture.store.current_writes.load(Ordering::SeqCst) + 1;
        match fault {
            "before" => fixture
                .store
                .fail_current_before
                .store(attempt, Ordering::SeqCst),
            "after" | "lost" => fixture
                .store
                .fail_current_after
                .store(attempt, Ordering::SeqCst),
            _ => {}
        }
        let collector = Collector::default();
        let result = owner::transfer(&mut tx, &collector, &rows).await;
        match fault {
            "success" => assert_eq!(result.unwrap(), 1),
            "paused" => assert_eq!(result.unwrap(), 0),
            _ => {
                assert!(result.is_err());
                assert!(tx.has_pending());
                assert_eq!(
                    owner::transfer(&mut tx, &collector, &rows).await.unwrap(),
                    0
                );
            }
        }
        fixture.store.fail_current_before.store(0, Ordering::SeqCst);
        fixture.store.fail_current_after.store(0, Ordering::SeqCst);
        if fault == "lost" {
            tx.resolve().await.unwrap();
        }
        let joined = tx.close().await;
        assert!(
            joined.is_ok()
                || matches!(
                    joined,
                    Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
                )
        );
        drop(tx);
        let mut tx = transaction(&fixture, fixture.reopen().await, config());
        let cursor = sweep(&tx).await.unwrap();
        if matches!(fault, "before" | "paused") {
            assert_eq!(tx.work_count().unwrap(), 1);
            assert_eq!(cursor.sweep, SweepId(7));
            assert_eq!(tx.durable_bytes().await.unwrap(), used);
        } else {
            assert_eq!(tx.work_count().unwrap(), 0);
            assert_eq!(cursor.sweep, SweepId(8));
            assert_eq!(cursor.state, SweepState::Scanning);
            assert_eq!(cursor.after_key, None);
            assert_eq!(cursor.retry_at_ms, 0);
            assert!(tx.durable_bytes().await.unwrap() < used);
            admit(&mut tx, slice::from_ref(&item)).await;
            let rows = tx.scan(tx.current.work(), None, 4).await.unwrap();
            assert_eq!(
                owner::transfer(&mut tx, &collector, &rows).await.unwrap(),
                1
            );
            assert_eq!(sweep(&tx).await.unwrap(), cursor);
        }
        assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
        tx.close().await.unwrap();
    }
}

#[tokio::test]
async fn import_advances_duplicate_prefix_and_reopens_partial_byte_cursor() {
    let fixture = Fixture::new();
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let data = object(&fixture, "a/schema").await;
    let mut retired = Vec::new();
    for index in 0..4 {
        retired.push(object(&fixture, &format!("a/data-{index}")).await);
    }
    let head = owner_tests::root(
        &fixture,
        "a",
        &data,
        Some(&initial(&fixture).await),
        &retired,
        2,
    )
    .await;
    admit(&mut tx, &retired[1..2]).await;
    tx.config.durable_record_bytes = tx.durable_bytes().await.unwrap() + 600;
    assert!(matches!(
        source::import(&mut tx, &head).await,
        Err(EngineError::CheckpointCapacity {
            resource: "GC durable records",
            ..
        })
    ));
    assert_eq!(
        position(&tx)
            .await
            .traversal
            .as_ref()
            .unwrap()
            .next_candidate,
        CandidateOrdinal(2)
    );
    assert_eq!(tx.work_count().unwrap(), 2);
    let writes = fixture.store.current_writes.load(Ordering::SeqCst);
    assert!(matches!(
        source::import(&mut tx, &head).await,
        Err(EngineError::CheckpointCapacity { .. })
    ));
    assert_eq!(fixture.store.current_writes.load(Ordering::SeqCst), writes);
    let settings = tx.config.clone();
    tx.close().await.unwrap();
    drop(tx);
    let mut tx = transaction(&fixture, fixture.reopen().await, settings);
    let registry = Arc::new(Registry::default());
    let mut collector = Collector::default();
    for _ in 0..2 {
        collector
            .turn(&mut tx, &registry, fixture.store.clone(), 0, false)
            .await
            .unwrap();
        match source::import(&mut tx, &head).await {
            Ok(()) => break,
            Err(EngineError::CheckpointCapacity { .. }) => {}
            Err(error) => panic!("{error:?}"),
        }
    }
    assert_eq!(position(&tx).await.completed_through.as_ref(), Some(&head));
    tx.close().await.unwrap();
}

#[tokio::test]
async fn terminal_cursor_shrink_can_fit_when_intermediate_cursor_cannot() {
    let fixture = Fixture::new();
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let data = object(&fixture, "a/schema").await;
    let retired = [
        object(&fixture, "a/data-1").await,
        object(&fixture, "a/data-2").await,
    ];
    let head = owner_tests::root(
        &fixture,
        "a",
        &data,
        Some(&initial(&fixture).await),
        &retired,
        2,
    )
    .await;
    admit(&mut tx, &retired[1..]).await;
    tx.config.durable_record_bytes = tx.durable_bytes().await.unwrap() + 450;
    let writes = fixture.store.current_writes.load(Ordering::SeqCst);
    source::import(&mut tx, &head).await.unwrap();
    assert_eq!(
        fixture.store.current_writes.load(Ordering::SeqCst),
        writes + 1
    );
    assert_eq!(tx.work_count().unwrap(), 2);
    let record = position(&tx).await;
    assert_eq!(record.completed_through.as_ref(), Some(&head));
    assert!(record.traversal.is_none());
    tx.close().await.unwrap();
}

async fn start(
    fixture: &Fixture,
    registry: &Arc<Registry>,
    settings: &GcConfig,
) -> (owner::Owner, Arc<Client>) {
    let client = Arc::new(Client::default());
    let owner = owner::start(
        fixture.reopen().await,
        fixture.writer.clone(),
        fixture.store.clone(),
        fixture.ledger.clone(),
        registry.clone(),
        client.clone(),
        settings.clone(),
    )
    .await
    .unwrap();
    (owner, client)
}

fn leases_released(fixture: &Fixture) {
    for name in [
        "GC graph workspace",
        "GC retirement metadata",
        "GC completion",
    ] {
        assert_eq!(fixture.ledger.used(name), 0, "{name}");
    }
}

async fn collect(
    client: &Client,
    registry: &Registry,
    fixture: &Fixture,
    settings: &GcConfig,
) -> Result<crate::gc::GcReport, EngineError> {
    client
        .collect(
            registry,
            fixture.store.clone(),
            Arc::new(CachedGraph),
            settings.clone(),
            Retained::new(()),
        )
        .await
}

async fn retired_history(
    fixture: &Fixture,
    tx: &mut Transaction<Store>,
    retired: &[ObjectIdentity],
) -> ObjectIdentity {
    let schema = object(fixture, "history/schema").await;
    let parent = initial(fixture).await;
    let head = owner_tests::root(fixture, "history", &schema, Some(&parent), retired, 2).await;
    seed_source(tx, None, Some(active(&head))).await;
    head
}

#[tokio::test]
async fn source_pressure_drains_data_before_transfer_and_close_preempts_follow_up() {
    use futures_util::FutureExt;

    let fixture = Fixture::new();
    let settings = config();
    let registry = Arc::new(Registry::default());
    let mut tx = transaction(&fixture, initialize(&fixture).await, settings.clone());
    let free = object(&fixture, "a/data-free").await;
    let pinned = object(&fixture, "b/schema").await;
    let _pin = registry.root(pinned.clone()).unwrap();
    let ancestor = object(&fixture, "c/manifest.json").await;
    let mut retired = Vec::new();
    for index in 0..8 {
        retired.push(object(&fixture, &format!("z/data-{index}")).await);
    }
    let head = retired_history(&fixture, &mut tx, &retired).await;
    admit(
        &mut tx,
        &[free.clone(), pinned.clone(), ancestor.clone(), head.clone()],
    )
    .await;
    tx.close().await.unwrap();
    drop(tx);
    let (owner, client) = start(&fixture, &registry, &settings).await;
    let maintenance = &fixture.store.maintenance;
    maintenance.block.store(true, Ordering::SeqCst);
    let stop = async {
        maintenance.entered.acquire().await.unwrap().forget();
        assert!(owner.close().now_or_never().is_none());
        maintenance.block.store(false, Ordering::SeqCst);
        maintenance.release.add_permits(1);
        owner.close().await.unwrap();
    };
    let (result, ()) = tokio::join!(collect(&client, &registry, &fixture, &settings), stop);
    let report = result.unwrap();
    assert_eq!(report.deleted, 1);
    assert_eq!(report.scanned, 0);
    assert!(!report.epoch_changed);
    assert_eq!(maintenance.lists.load(Ordering::SeqCst), 0);
    assert_eq!(maintenance.deletes.load(Ordering::SeqCst), 1);
    leases_released(&fixture);
    let mut tx = transaction(&fixture, fixture.reopen().await, settings);
    assert!(sweep(&tx).await.is_none());
    assert_eq!(tx.work_count().unwrap(), 3);
    assert!(position(&tx).await.traversal.is_some());
    for item in [pinned, ancestor, head] {
        assert!(
            fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&item.key)
        );
        assert!(
            tx.lookup(tx.current.work(), item.key.as_str().as_bytes().to_vec())
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(
        !fixture
            .store
            .objects
            .lock()
            .unwrap()
            .contains_key(&free.key)
    );
    tx.close().await.unwrap();
}

/// Fill a manifest-only queue. For byte pressure use enough rows to exercise
/// the real 64 KiB configuration floor, then reopen at exactly the used bytes.
async fn fill_manifests(fixture: &Fixture, tx: &mut Transaction<Store>, bytes: bool) -> GcConfig {
    let count = if bytes { 40 } else { 4 };
    let padding = if bytes {
        "p".repeat(800)
    } else {
        String::new()
    };
    tx.config.max_objects = 64;
    tx.config.durable_objects = if bytes { 64 } else { count };
    let mut rows = Vec::new();
    for index in 0..count {
        rows.push(object(fixture, &format!("m{index:02}{padding}/manifest.json")).await);
    }
    admit(tx, &rows).await;
    if bytes {
        tx.config.durable_record_bytes = tx.durable_bytes().await.unwrap();
    }
    tx.config.validate().unwrap();
    tx.config.clone()
}

#[tokio::test]
async fn full_manifest_queue_resumes_retired_history_after_cold_reopen_at_both_limits() {
    for bytes in [false, true] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let item = object(&fixture, "a/data-old").await;
        let head = retired_history(&fixture, &mut tx, slice::from_ref(&item)).await;
        let settings = fill_manifests(&fixture, &mut tx, bytes).await;
        let resource = if bytes {
            "GC durable records"
        } else {
            "GC retirement candidates"
        };
        assert!(
            matches!(source::import(&mut tx,&head).await,Err(EngineError::CheckpointCapacity{resource:r,..}) if r==resource)
        );
        tx.close().await.unwrap();
        drop(tx);
        let (owner, client) = start(&fixture, &registry, &settings).await;
        let maintenance = &fixture.store.maintenance;
        maintenance.block.store(true, Ordering::SeqCst);
        let report = collect(&client, &registry, &fixture, &settings)
            .await
            .unwrap();
        assert_eq!(report.deleted, 0);
        assert_eq!(report.scanned, 0);
        assert!(!report.epoch_changed);
        // The owner follows the transfer with a turn of its own. No new request,
        // notification or tick is needed to reach the imported data.
        maintenance.entered.acquire().await.unwrap().forget();
        assert_eq!(maintenance.lists.load(Ordering::SeqCst), 0);
        assert!(
            fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&head.key)
        );
        maintenance.block.store(false, Ordering::SeqCst);
        maintenance.release.add_permits(settings.delete_concurrency);
        // The byte-limited queue has more than one page. The cursor must
        // finish the remaining pages before it wraps to the imported key.
        for _ in 0..=settings.durable_objects.div_ceil(settings.list_page) {
            if !fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&item.key)
            {
                break;
            }
            collect(&client, &registry, &fixture, &settings)
                .await
                .unwrap();
        }
        owner.close().await.unwrap();
        leases_released(&fixture);
        assert!(
            !fixture
                .store
                .objects
                .lock()
                .unwrap()
                .contains_key(&item.key)
        );
        let mut tx = transaction(&fixture, fixture.reopen().await, settings);
        assert!(sweep(&tx).await.is_some());
        assert!(tx.durable_bytes().await.unwrap() <= tx.config.durable_record_bytes);
        assert!(tx.current.source().root().is_none() || position(&tx).await.traversal.is_none());
        tx.close().await.unwrap();
    }
}

#[tokio::test]
async fn pre_epoch_graph_begin_and_bootstrap_preserve_retirement_capacity() {
    for begun in [false, true] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut tx = transaction(&fixture, initialize(&fixture).await, config());
        let root = object(&fixture, "live/schema").await;
        let _pin = registry.root(root.clone()).unwrap();
        if begun {
            graph::begin(&mut tx, root.clone(), JobPhase::Add)
                .await
                .unwrap();
        }
        let settings = fill_manifests(&fixture, &mut tx, true).await;
        if begun {
            assert!(graph::step(&mut tx).await.unwrap());
        } else {
            graph::begin(&mut tx, root, JobPhase::Add).await.unwrap();
        }
        tx.close().await.unwrap();
        drop(tx);
        let (owner, _) = start(&fixture, &registry, &settings).await;
        owner.close().await.unwrap();
        leases_released(&fixture);
        let mut tx = transaction(&fixture, fixture.reopen().await, settings);
        assert!(tx.current.graph_job().root().is_none());
        assert!(tx.current.graph().root().is_some());
        assert_eq!(
            tx.durable_bytes().await.unwrap(),
            tx.config.durable_record_bytes
        );
        assert!(sweep(&tx).await.is_none());
        assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
        tx.close().await.unwrap();
    }
}

#[tokio::test]
async fn saturated_accepted_intents_surface_original_capacity_without_discovery() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::default());
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let item = object(&fixture, "data/data-old").await;
    retired_history(&fixture, &mut tx, &[item]).await;
    let mut changes = Changes::default();
    for index in 0..4 {
        changes.work.push(work(
            &object(&fixture, &format!("{index}/manifest.json")).await,
            WorkState::DeleteIntent,
        ));
    }
    tx.commit(changes).await.unwrap();
    tx.close().await.unwrap();
    drop(tx);
    let (owner, client) = start(&fixture, &registry, &config()).await;
    let result = collect(&client, &registry, &fixture, &config()).await;
    assert!(matches!(
        result,
        Err(EngineError::CheckpointCapacity {
            resource: "GC retirement candidates",
            required: 5,
            limit: 4
        })
    ));
    owner.close().await.unwrap();
    leases_released(&fixture);
    let maintenance = &fixture.store.maintenance;
    assert_eq!(maintenance.lists.load(Ordering::SeqCst), 0);
    assert_eq!(maintenance.probes.load(Ordering::SeqCst), 0);
    assert_eq!(maintenance.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn idle_retired_head_returns_to_sweep_before_pruning() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::default());
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let head = object(&fixture, "idle/manifest.json").await;
    seed_source(&mut tx, Some(head.clone()), None).await;
    admit(&mut tx, slice::from_ref(&head)).await;
    let held = collector_tests::run(&mut Collector::default(), &mut tx, &registry, &fixture)
        .await
        .unwrap();
    assert_eq!(held.deleted, 0);
    assert_eq!(tx.work_count().unwrap(), 1);
    tx.close().await.unwrap();
    drop(tx);
    let (owner, client) = start(&fixture, &registry, &config()).await;
    let first = collect(&client, &registry, &fixture, &config())
        .await
        .unwrap();
    assert_eq!(first.deleted, 0);
    assert!(
        fixture
            .store
            .objects
            .lock()
            .unwrap()
            .contains_key(&head.key)
    );
    let second = collect(&client, &registry, &fixture, &config())
        .await
        .unwrap();
    assert_eq!(second.deleted, 1);
    owner.close().await.unwrap();
    leases_released(&fixture);
    let current = fixture.reopen().await;
    assert!(current.source().root().is_none());
    assert!(current.work().root().is_none());
}

#[tokio::test]
async fn missing_required_parent_remains_an_error() {
    let fixture = Fixture::new();
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let schema = object(&fixture, "a/schema").await;
    let parent = owner_tests::root(
        &fixture,
        "a",
        &schema,
        Some(&initial(&fixture).await),
        &[],
        2,
    )
    .await;
    let head = owner_tests::root(&fixture, "b", &schema, Some(&parent), &[], 3).await;
    fixture.store.objects.lock().unwrap().remove(&parent.key);
    assert!(matches!(
        source::import(&mut tx, &head).await,
        Err(EngineError::Object(ObjectError::NotFound))
    ));
    assert!(tx.current.source().root().is_none());
    tx.close().await.unwrap();
}

#[tokio::test]
async fn discovery_skips_retiring_keys_but_a_second_owner_is_corruption() {
    use crate::protection::{DiscoveryProtection, RetirementReservation};

    let fixture = Fixture::new();
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let item = collector_tests::listed(&object(&fixture, "key/data-old").await);
    let RetirementReservation::Reserved(reservation) =
        registry.reserve_retirement(&item, 0).unwrap()
    else {
        panic!("first retirement must own its key")
    };
    assert!(matches!(
        registry.discovery_protection(&item, 0),
        Ok(DiscoveryProtection::Protected)
    ));
    assert!(
        matches!(registry.reserve_retirement(&item,0),Err(EngineError::Corruption {reason}) if reason == "duplicate retirement owner")
    );
    for epoch in [1, u64::MAX] {
        assert!(matches!(
            registry.discovery_protection(&item, epoch),
            Ok(DiscoveryProtection::Stale)
        ));
        assert!(matches!(
            registry.reserve_retirement(&item, epoch),
            Ok(RetirementReservation::Stale)
        ));
    }
    assert_eq!(registry.retirement_count(), 1);
    drop(reservation);
    assert_eq!(registry.retirement_count(), 0);
    leases_released(&fixture);
}

#[tokio::test]
async fn released_outputs_restart_completed_sweeps_after_the_last_page() {
    for page_size in [1, 4] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::default());
        let mut settings = config();
        settings.list_page = page_size;
        let output = Output::open(&registry).unwrap();
        let data = object(
            &fixture,
            &format!("{}/data-abandoned", output.publication()),
        )
        .await;
        let pack = owner_tests::object(
            &fixture,
            output.new_pack().unwrap().as_str(),
            serde_json::json!({}),
        )
        .await;
        // The graph-protected key sorts after the output on a separate page at quota one.
        let live = object(&fixture, "z/schema").await;
        let _pin = registry.root(live.clone()).unwrap();
        initialize(&fixture).await;
        let (owner, client) = start(&fixture, &registry, &settings).await;
        collect(&client, &registry, &fixture, &settings)
            .await
            .unwrap();
        let current = fixture.reopen().await;
        assert!(current.work().root().is_none());
        let reader = current
            .reader(fixture.writer.clone(), settings.persistence.clone())
            .unwrap();
        let (sweeps, _) = super::loaded_tree(current.sweep(), &reader).await;
        reader.close().await.unwrap();
        let expected = if page_size == 1 {
            SweepState::Scanning
        } else {
            SweepState::Complete
        };
        assert!(
            sweeps
                .iter()
                .any(|row| matches!(&row.value, LeafValue::GcSweep(cursor)
            if cursor.prefix == SweepPrefix::Checkpoint && cursor.state == expected))
        );
        drop(output);
        // Finish the original sweep, restart at the beginning, then collect.
        for _ in 0..4 {
            collect(&client, &registry, &fixture, &settings)
                .await
                .unwrap();
        }
        owner.close().await.unwrap();
        leases_released(&fixture);
        let objects = fixture.store.objects.lock().unwrap();
        assert!(
            !objects.contains_key(&data.key),
            "checkpoint page size {page_size}"
        );
        assert!(
            !objects.contains_key(&pack.key),
            "pack page size {page_size}"
        );
        assert!(objects.contains_key(&live.key));
    }
}

#[tokio::test]
async fn graph_roots_do_not_request_rescans_on_unrelated_epoch_changes() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::default());
    let settings = GcConfig {
        list_page: 64,
        max_objects: 64,
        durable_objects: 64,
        ..config()
    };
    let _pin = registry
        .root(object(&fixture, "live/schema").await)
        .unwrap();
    initialize(&fixture).await;
    let (owner, client) = start(&fixture, &registry, &settings).await;
    collect(&client, &registry, &fixture, &settings)
        .await
        .unwrap();
    let lists = &fixture.store.maintenance.lists;
    assert_eq!(lists.load(Ordering::SeqCst), 4);
    drop(Output::open(&registry).unwrap());
    collect(&client, &registry, &fixture, &settings)
        .await
        .unwrap();
    owner.close().await.unwrap();
    assert_eq!(lists.load(Ordering::SeqCst), 4);
    leases_released(&fixture);
}

#[tokio::test]
async fn media_capacity_root_swap_at_capture_limit_keeps_shared_child() {
    let fixture = Fixture::new();
    let mut settings = config();
    settings.max_objects = 1;
    settings.list_page = 1;
    settings.delete_concurrency = 1;
    settings.validate().unwrap();
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let child = object(&fixture, "old/schema").await;
    let first = owner_tests::root(&fixture, "old", &child, None, &[], 2).await;
    let second = owner_tests::root(&fixture, "new", &child, None, &[], 3).await;
    let mut tx = transaction(&fixture, initialize(&fixture).await, settings.clone());
    graph::begin(&mut tx, first.clone(), JobPhase::Add)
        .await
        .unwrap();
    while graph::step(&mut tx).await.unwrap() {}
    tx.close().await.unwrap();
    drop(tx);
    let _pin = registry.root(second.clone()).unwrap();
    let (owner, _) = start(&fixture, &registry, &settings).await;
    owner.close().await.unwrap();
    leases_released(&fixture);
    let mut tx = transaction(&fixture, fixture.reopen().await, settings);
    graph::check_child(&tx, &child).await.unwrap();
    for (root, live) in [(first, false), (second, true)] {
        assert_eq!(
            tx.lookup(tx.current.graph(), graph::node_key(&root).unwrap())
                .await
                .unwrap()
                .is_some(),
            live
        );
    }
    assert!(tx.current.graph_job().root().is_none());
    tx.close().await.unwrap();
}

#[tokio::test]
async fn media_capacity_graph_preserves_full_retirement_queue() {
    let fixture = Fixture::new();
    let mut tx = transaction(&fixture, initialize(&fixture).await, config());
    let settings = fill_manifests(&fixture, &mut tx, true).await;
    let count = tx.work_count().unwrap();
    let root = object(&fixture, "next/schema").await;
    graph::begin(&mut tx, root, JobPhase::Add).await.unwrap();
    while graph::step(&mut tx).await.unwrap() {}
    tx.close().await.unwrap();
    drop(tx);
    let mut tx = transaction(&fixture, fixture.reopen().await, settings.clone());
    assert_eq!(tx.work_count().unwrap(), count);
    assert_eq!(
        tx.durable_bytes().await.unwrap(),
        settings.durable_record_bytes
    );
    assert!(tx.current.graph().root().is_some());
    tx.close().await.unwrap();
}
