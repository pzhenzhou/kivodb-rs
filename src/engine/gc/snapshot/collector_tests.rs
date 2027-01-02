//! Physical collector tests use the same five-index object fixture as recovery.
use std::collections::BTreeMap;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;

use super::{
    Fixture, MetadataObjects, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, PageSet,
    ReadTarget, Recovered, Store, WriteCondition, deadline,
};
use crate::common::config::GcConfig;
use crate::domain::error::EngineError;
use crate::format::page::LeafValue;
use crate::format::page::gc_graph_job::JobPhase;
use crate::format::page::gc_work::{WorkRecord, WorkSource, WorkState};
use crate::gc::collector::Collector;
use crate::gc::transaction::{Changes, Transaction};
use crate::gc::{Registry, discovery, graph};
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectPage, Presence};
use crate::resources::Retained;
use crate::storage::analytics::tree::{Expectation, Mutation};

pub(super) struct Maintenance {
    overlap: AtomicBool,
    read_entered: Semaphore,
    read_release: Semaphore,
    unsupported: AtomicBool,
    errors: Mutex<BTreeMap<String, u8>>,
    pub(super) block: AtomicBool,
    block_key: Mutex<Option<ObjectKey>>,
    blocked_keys: Mutex<Vec<ObjectKey>>,
    pub(super) entered: Semaphore,
    pub(super) release: Semaphore,
    active: AtomicUsize,
    peak: AtomicUsize,
    pub(super) deletes: AtomicUsize,
    pub(super) lists: AtomicUsize,
    pub(super) probes: AtomicUsize,
}
impl Default for Maintenance {
    fn default() -> Self {
        Self {
            overlap: AtomicBool::new(false),
            read_entered: Semaphore::new(0),
            read_release: Semaphore::new(0),
            unsupported: AtomicBool::new(false),
            errors: Mutex::new(BTreeMap::new()),
            block: AtomicBool::new(false),
            block_key: Mutex::new(None),
            blocked_keys: Mutex::new(Vec::new()),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
            lists: AtomicUsize::new(0),
            probes: AtomicUsize::new(0),
        }
    }
}
impl Maintenance {
    pub(super) async fn overlap_read(&self) {
        if self.active.load(Ordering::SeqCst) > 0 && self.overlap.swap(false, Ordering::SeqCst) {
            self.read_entered.add_permits(1);
            self.read_release.acquire().await.unwrap().forget();
        }
    }
}
impl MaintenanceObjects for Store {
    fn check_delete_capability(&self) -> BoxFuture<'_, Result<(), ObjectError>> {
        Box::pin(async {
            if self.maintenance.unsupported.load(Ordering::SeqCst) {
                Err(ObjectError::Unsupported("versioned fixture".into()))
            } else {
                Ok(())
            }
        })
    }

    fn probe(
        &self,
        object: ListedObject,
        _: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<Presence, ObjectError>> {
        Box::pin(async move {
            self.maintenance.probes.fetch_add(1, Ordering::SeqCst);
            match self.objects.lock().unwrap().get(&object.key) {
                None => Ok(Presence::Absent),
                Some(value)
                    if value.identity.version == object.version
                        && value.identity.length == object.length =>
                {
                    Ok(Presence::Present)
                }
                _ => Err(ObjectError::Conflict("probe identity".into())),
            }
        })
    }

    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            self.maintenance.lists.fetch_add(1, Ordering::SeqCst);
            if self
                .block
                .compare_exchange(4, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            let mut objects: Vec<_> = self
                .objects
                .lock()
                .unwrap()
                .values()
                .filter(|value| {
                    value
                        .identity
                        .key
                        .as_str()
                        .starts_with(&format!("{}/", prefix.as_str()))
                        && after
                            .as_ref()
                            .is_none_or(|after| after.as_str() < value.identity.key.as_str())
                })
                .map(|value| listed(&value.identity))
                .collect();
            objects.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
            objects.truncate(limit);
            let after = (objects.len() == limit).then(|| objects.last().unwrap().key.clone());
            Ok(ObjectPage { objects, after })
        })
    }

    fn delete(
        self: Arc<Self>,
        object: ListedObject,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'static, Result<(), ObjectError>> {
        Box::pin(async move {
            self.check_delete_capability().await?;
            let active = self.maintenance.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.maintenance.peak.fetch_max(active, Ordering::SeqCst);
            self.maintenance.deletes.fetch_add(1, Ordering::SeqCst);
            let selected = self
                .maintenance
                .block_key
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|key| key == &object.key);
            if self.maintenance.block.load(Ordering::SeqCst) && selected {
                self.maintenance
                    .blocked_keys
                    .lock()
                    .unwrap()
                    .push(object.key.clone());
                self.maintenance.entered.add_permits(1);
                self.maintenance.release.acquire().await.unwrap().forget();
            }
            self.maintenance.active.fetch_sub(1, Ordering::SeqCst);
            let error = self
                .maintenance
                .errors
                .lock()
                .unwrap()
                .remove(object.key.as_str())
                .unwrap_or(0);
            if error == 1 {
                return Err(ObjectError::OutcomeUnknown("before dispatch".into()));
            }
            if error == 3 {
                return Err(ObjectError::Transient("before dispatch".into()));
            }
            self.probe(object.clone(), deadline).await?;
            self.objects.lock().unwrap().remove(&object.key);
            if error == 2 {
                return Err(ObjectError::OutcomeUnknown("lost delete response".into()));
            }
            Ok(())
        })
    }
}
pub(super) fn listed(object: &ObjectIdentity) -> ListedObject {
    ListedObject {
        key: object.key.clone(),
        version: object.version.clone(),
        length: object.length,
    }
}
pub(super) fn config() -> GcConfig {
    GcConfig {
        enabled: true,
        list_page: 4,
        max_objects: 4,
        durable_objects: 4,
        scan_bytes: 8 << 20,
        delete_concurrency: 2,
        ..GcConfig::default()
    }
}
pub(super) async fn initialize(fixture: &Fixture) -> Recovered {
    fixture
        .prepare(&fixture.tree(), &PageSet::default(), &[], None)
        .finish(deadline())
        .await
        .unwrap()
}
pub(super) fn transaction(
    fixture: &Fixture,
    current: Recovered,
    config: GcConfig,
) -> Transaction<Store> {
    Transaction::new(
        current,
        fixture.writer.clone(),
        fixture.store.clone(),
        fixture.ledger.clone(),
        config,
    )
    .unwrap()
}
pub(super) async fn object(fixture: &Fixture, name: &str) -> ObjectIdentity {
    fixture
        .store
        .put(
            ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
            ObjectBytes::new(b"{}".to_vec(), 2).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap()
}
pub(super) async fn admit(transaction: &mut Transaction<Store>, objects: &[ObjectIdentity]) {
    let changes = objects
        .iter()
        .map(|object| Mutation {
            key: object.key.as_str().as_bytes().to_vec(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                object: listed(object),
                sha256: Some(object.sha256),
                source: WorkSource::Sweep { sweep_id: 1 },
                state: WorkState::Discovered,
                attempts: 0,
                retry_at_ms: 0,
                error_code: 0,
            }))),
        })
        .collect();
    transaction
        .commit(Changes {
            work: changes,
            ..Changes::default()
        })
        .await
        .unwrap();
}
pub(super) async fn run(
    collector: &mut Collector,
    transaction: &mut Transaction<Store>,
    registry: &Arc<Registry>,
    fixture: &Fixture,
) -> Result<crate::gc::GcReport, EngineError> {
    let epoch = registry.epoch();
    collector
        .turn(transaction, registry, fixture.store.clone(), epoch, true)
        .await
        .map(|collection| collection.report)
}

#[tokio::test]
async fn completed_deletions_do_not_consume_lifetime_capacity() {
    let fixture = Fixture::new();
    let settings = config();
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, settings.clone());
    let mut collector = Collector::default();
    let mut deleted = 0;
    for round in 0..3 * settings.max_objects {
        let object = object(&fixture, &format!("round-{round}/data")).await;
        admit(&mut transaction, &[object]).await;
        for _ in 0..2 {
            deleted += run(&mut collector, &mut transaction, &registry, &fixture)
                .await
                .unwrap()
                .deleted;
        }
        assert!(transaction.current.work().root().is_none());
        assert!(registry.retirement_count() == 0);
        assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
        assert_eq!(fixture.ledger.used("GC completion"), 0);
    }
    assert_eq!(deleted, 3 * settings.max_objects);
    assert_eq!(fixture.store.maintenance.lists.load(Ordering::SeqCst), 0);
    transaction.close().await.unwrap();
}

#[tokio::test]
async fn unknown_and_partial_failure_keep_exact_identity_and_release_successes() {
    for mode in [1, 2] {
        let fixture = Fixture::new();
        let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
        let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
        let first = object(&fixture, "a/data").await;
        let second = object(&fixture, "b/data").await;
        admit(&mut transaction, &[first.clone(), second.clone()]).await;
        fixture
            .store
            .maintenance
            .errors
            .lock()
            .unwrap()
            .insert(first.key.as_str().into(), mode);
        let mut collector = Collector::default();
        assert!(matches!(
            run(&mut collector, &mut transaction, &registry, &fixture).await,
            Err(EngineError::GcRetirementUnknown { .. })
        ));
        let rows = transaction
            .scan(transaction.current.work(), None, 4)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(
            matches!(&rows[0].value, LeafValue::GcWork(record) if record.state == WorkState::Unknown && record.object == listed(&first))
        );
        assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
        transaction.close().await.unwrap();
        drop((transaction, collector));
        let mut transaction = self::transaction(&fixture, fixture.reopen().await, config());
        let mut collector = Collector::default();
        assert_eq!(
            run(&mut collector, &mut transaction, &registry, &fixture)
                .await
                .unwrap()
                .deleted,
            1
        );
        assert!(transaction.current.work().root().is_none());
        assert_eq!(
            fixture.store.maintenance.deletes.load(Ordering::SeqCst),
            if mode == 1 { 3 } else { 2 }
        );
        assert_eq!(fixture.ledger.used("GC completion"), 0);
    }
}
#[tokio::test]
async fn version_conflict_and_unsupported_backend_never_become_absence() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    let original = object(&fixture, "changed/data").await;
    admit(&mut transaction, slice::from_ref(&original)).await;
    fixture
        .store
        .maintenance
        .unsupported
        .store(true, Ordering::SeqCst);
    let mut collector = Collector::default();
    assert!(matches!(
        run(&mut collector, &mut transaction, &registry, &fixture).await,
        Err(EngineError::Object(ObjectError::Unsupported(_)))
    ));
    assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
    fixture
        .store
        .maintenance
        .unsupported
        .store(false, Ordering::SeqCst);
    fixture
        .store
        .put(
            original.key.clone(),
            ObjectBytes::new(b"{}".to_vec(), 2).unwrap(),
            WriteCondition::IfVersion(original.version.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(
        run(&mut collector, &mut transaction, &registry, &fixture).await,
        Err(EngineError::Object(ObjectError::Conflict(_)))
    ));
    let rows = transaction
        .scan(transaction.current.work(), None, 4)
        .await
        .unwrap();
    assert!(
        matches!(&rows[0].value, LeafValue::GcWork(record) if record.state == WorkState::Paused && record.object == listed(&original))
    );
    assert!(
        fixture
            .store
            .read(ReadTarget::Latest(original.key), 1024)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn stale_epoch_output_and_graph_protection_prevent_retirement() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    let output = crate::protection::Output::open(&registry).unwrap();
    let protected = object(&fixture, &format!("{}/schema", output.publication())).await;
    admit(&mut transaction, slice::from_ref(&protected)).await;
    let epoch = registry.epoch();
    let pin = registry.root(protected.clone()).unwrap();
    let mut collector = Collector::default();
    assert!(
        collector
            .turn(
                &mut transaction,
                &registry,
                fixture.store.clone(),
                epoch,
                true
            )
            .await
            .unwrap()
            .report
            .epoch_changed
    );
    graph::begin(&mut transaction, protected.clone(), JobPhase::Add)
        .await
        .unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    drop(pin);
    for _ in 0..2 {
        assert_eq!(
            run(&mut collector, &mut transaction, &registry, &fixture)
                .await
                .unwrap()
                .deleted,
            0
        );
    }
    graph::begin(&mut transaction, protected.clone(), JobPhase::Remove)
        .await
        .unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    for _ in 0..2 {
        assert_eq!(
            run(&mut collector, &mut transaction, &registry, &fixture)
                .await
                .unwrap()
                .deleted,
            0
        );
    }
    drop(output);
    let mut deleted = 0;
    for _ in 0..2 {
        deleted += run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap()
            .deleted;
    }
    assert_eq!(deleted, 1);
}

#[tokio::test]
async fn exhausted_completion_reserve_admits_no_intent_or_delete() {
    let fixture = Fixture::new();
    let settings = config();
    let _occupied = fixture
        .ledger
        .reserve(
            &mut fixture.ledger.lock(),
            vec![crate::resources::Claim::global(
                "GC completion",
                settings.completion_bytes,
                settings.completion_bytes,
            )],
            "completion exhaustion fixture",
        )
        .unwrap();
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, settings);
    admit(&mut transaction, &[object(&fixture, "capacity/data").await]).await;
    assert!(matches!(
        run(
            &mut Collector::default(),
            &mut transaction,
            &registry,
            &fixture
        )
        .await,
        Err(EngineError::ReservationRejected(_))
    ));
    assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
    assert!(registry.retirement_count() == 0);
}

#[tokio::test]
async fn intent_and_completion_crash_windows_resume_original_work() {
    // The first update installs intent. The second removes completed work.
    for offset in [1, 2] {
        for after in [false, true] {
            let fixture = Fixture::new();
            let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
            let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
            let candidate = object(&fixture, "fault/data").await;
            admit(&mut transaction, slice::from_ref(&candidate)).await;
            let fail = fixture.store.current_writes.load(Ordering::SeqCst) + offset;
            if after {
                fixture
                    .store
                    .fail_current_after
                    .store(fail, Ordering::SeqCst);
            } else {
                fixture
                    .store
                    .fail_current_before
                    .store(fail, Ordering::SeqCst);
            }
            let mut collector = Collector::default();
            assert!(
                run(&mut collector, &mut transaction, &registry, &fixture)
                    .await
                    .is_err()
            );
            if offset == 1 {
                assert_eq!(fixture.store.maintenance.deletes.load(Ordering::SeqCst), 0);
            }
            // Simulated process loss discards local owners only after admitted
            // metadata operations have joined. The durable CURRENT decides.
            let _ = transaction.close().await;
            drop((transaction, collector));
            fixture.store.fail_current_before.store(0, Ordering::SeqCst);
            fixture.store.fail_current_after.store(0, Ordering::SeqCst);
            let mut transaction = self::transaction(&fixture, fixture.reopen().await, config());
            let mut collector = Collector::default();
            for _ in 0..3 {
                run(&mut collector, &mut transaction, &registry, &fixture)
                    .await
                    .unwrap();
            }
            assert!(transaction.current.work().root().is_none());
            assert!(matches!(
                fixture
                    .store
                    .read(ReadTarget::Latest(candidate.key), 1024)
                    .await,
                Err(ObjectError::NotFound)
            ));
            assert!(registry.retirement_count() == 0);
            assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
            assert_eq!(fixture.ledger.used("GC completion"), 0);
        }
    }
}

#[tokio::test]
async fn bounded_delete_concurrency_retains_completion_through_barrier() {
    let fixture = Fixture::new();
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    let live = object(&fixture, "kept/schema").await;
    graph::begin(&mut transaction, live, JobPhase::Add)
        .await
        .unwrap();
    while graph::step(&mut transaction).await.unwrap() {}
    let mut candidates = Vec::new();
    for index in 0..4 {
        candidates.push(object(&fixture, &format!("parallel-{index}/data")).await);
    }
    admit(&mut transaction, &candidates).await;
    fixture
        .store
        .maintenance
        .block
        .store(true, Ordering::SeqCst);
    fixture
        .store
        .maintenance
        .overlap
        .store(true, Ordering::SeqCst);
    let owned_registry = registry.clone();
    let store = fixture.store.clone();
    let task = tokio::spawn(async move {
        let mut collector = Collector::default();
        let report = collector
            .turn(&mut transaction, &owned_registry, store, 0, true)
            .await;
        (report, transaction, collector)
    });
    fixture
        .store
        .maintenance
        .entered
        .acquire_many(2)
        .await
        .unwrap()
        .forget();
    assert_eq!(fixture.store.maintenance.active.load(Ordering::SeqCst), 2);
    fixture
        .store
        .maintenance
        .read_entered
        .acquire()
        .await
        .unwrap()
        .forget();
    assert_eq!(
        fixture.store.maintenance.active.load(Ordering::SeqCst),
        2,
        "graph read overlaps actual DELETE calls"
    );
    fixture.store.maintenance.read_release.add_permits(1);
    assert!(fixture.ledger.used("GC retirement metadata") > 0);
    assert!(fixture.ledger.used("GC retirement metadata") <= config().request_bytes);
    assert_eq!(
        fixture.ledger.used("GC completion"),
        config().scan_bytes / 4
    );
    assert!(registry.root(candidates[0].clone()).is_err());
    fixture.store.maintenance.release.add_permits(2);
    fixture
        .store
        .maintenance
        .entered
        .acquire_many(2)
        .await
        .unwrap()
        .forget();
    assert_eq!(fixture.store.maintenance.peak.load(Ordering::SeqCst), 2);
    fixture.store.maintenance.release.add_permits(2);
    let (report, transaction, _) = task.await.unwrap();
    assert_eq!(report.unwrap().report.deleted, 4);
    assert!(transaction.current.work().root().is_none());
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
    assert_eq!(fixture.ledger.used("GC completion"), 0);
}

#[tokio::test]
async fn tiny_sweep_pages_resume_and_later_round_finds_earlier_upload() {
    use crate::format::page::gc_sweep::{SweepPrefix, SweepState};
    let fixture = Fixture::new();
    let mut settings = config();
    settings.list_page = 1;
    // Zero interval is used only in this deterministic fixture to request a
    // next round without relying on wall-clock elapsed time.
    settings.sweep_interval = std::time::Duration::ZERO;
    let registry = Arc::new(Registry::with_ledger(
        fixture.ledger.clone(),
        settings.clone(),
    ));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, settings.clone());
    let pack = fixture
        .store
        .put(
            ObjectKey::new("rust-analytics-1/pack/orphan.arrow").unwrap(),
            ObjectBytes::new(vec![0], 1).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let middle = object(&fixture, "m/data").await;
    let last = object(&fixture, "z/data").await;
    let mut collector = Collector::default();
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
    let early = object(&fixture, "a/data").await;
    let mut completed = std::collections::BTreeSet::new();
    for _ in 0..80 {
        run(&mut collector, &mut transaction, &registry, &fixture)
            .await
            .unwrap();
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
        for prefix in [
            SweepPrefix::Checkpoint,
            SweepPrefix::DataPack,
            SweepPrefix::GcSnapshot,
            SweepPrefix::GcPack,
        ] {
            let row = transaction
                .lookup(transaction.current.sweep(), vec![prefix as u8])
                .await
                .unwrap();
            if matches!(row, Some(LeafValue::GcSweep(record)) if record.sweep.0 >= 2 && record.state == SweepState::Complete)
            {
                completed.insert(prefix as u8);
            }
        }
        transaction.close().await.unwrap();
        drop(transaction);
        transaction = self::transaction(&fixture, fixture.reopen().await, settings.clone());
        if completed.len() == 4 && transaction.current.work().root().is_none() {
            break;
        }
    }
    assert_eq!(completed.len(), 4);
    // Cursor rewrites must not grow their own metadata backlog at quota one.
    let metadata = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|key| key.as_str().contains("/gc/"))
        .count();
    assert!(
        metadata <= 24,
        "small-quota metadata retained {metadata} objects"
    );
    for object in [early, middle, last, pack] {
        assert!(matches!(
            fixture
                .store
                .read(ReadTarget::Latest(object.key), 1024)
                .await,
            Err(ObjectError::NotFound)
        ));
    }
}

pub(super) struct CachedGraph;

#[tokio::test]
async fn regular_turn_performs_no_namespace_list_before_next_sweep() {
    let registry = Arc::new(Registry::default());
    let fixture = Fixture::new();
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    discovery::step(
        &mut transaction,
        fixture.store.clone(),
        &registry,
        registry.epoch(),
        100,
        [false; 2],
    )
    .await
    .unwrap();
    let listed = fixture.store.maintenance.lists.load(Ordering::SeqCst);
    assert_eq!(listed, 4);
    for _ in 0..4 {
        discovery::step(
            &mut transaction,
            fixture.store.clone(),
            &registry,
            registry.epoch(),
            100,
            [false; 2],
        )
        .await
        .unwrap();
    }
    assert_eq!(
        fixture.store.maintenance.lists.load(Ordering::SeqCst),
        listed
    );
}
impl crate::gc::GraphSource for CachedGraph {
    fn children(
        &self,
        _: crate::gc::GraphRequest,
    ) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
        Box::pin(async { panic!("collector uses the durable graph, not a full retrace") })
    }
}

#[tokio::test]
async fn cancelled_observer_queue_capacity_and_close_keep_actual_owner() {
    use crate::gc::owner;
    let fixture = Fixture::new();
    let client = Arc::new(crate::gc::Client::default());
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    let candidate = object(&fixture, "cancel/data").await;
    admit(&mut transaction, slice::from_ref(&candidate)).await;
    let current = transaction.current.clone();
    transaction.close().await.unwrap();
    drop(transaction);
    let owner = Arc::new(
        owner::start(
            current,
            fixture.writer.clone(),
            fixture.store.clone(),
            fixture.ledger.clone(),
            registry.clone(),
            client.clone(),
            config(),
        )
        .await
        .unwrap(),
    );
    fixture
        .store
        .maintenance
        .block
        .store(true, Ordering::SeqCst);
    let request_registry = registry.clone();
    let request_client = client.clone();
    let store = fixture.store.clone();
    let observer = tokio::spawn(async move {
        request_client
            .collect(
                &request_registry,
                store,
                Arc::new(CachedGraph),
                config(),
                Retained::new(()),
            )
            .await
    });
    fixture
        .store
        .maintenance
        .entered
        .acquire()
        .await
        .unwrap()
        .forget();
    observer.abort();
    assert!(observer.await.unwrap_err().is_cancelled());
    assert_eq!(fixture.store.maintenance.active.load(Ordering::SeqCst), 1);
    assert!(fixture.ledger.used("GC completion") > 0);
    let sender = client.sender.lock().unwrap().clone().unwrap();
    let (send, receive) = tokio::sync::oneshot::channel();
    sender
        .try_send(owner::Request {
            inspect: None,
            objects: fixture.store.clone(),
            completion: send,
        })
        .unwrap();
    let (send, _) = tokio::sync::oneshot::channel();
    assert!(
        sender
            .try_send(owner::Request {
                inspect: None,
                objects: fixture.store.clone(),
                completion: send
            })
            .is_err()
    );
    let closing = owner.clone();
    let close = tokio::spawn(async move { closing.close().await });
    // Close has been requested while the accepted backend call is still held.
    tokio::task::yield_now().await;
    assert!(!close.is_finished());
    assert!(registry.root(candidate.clone()).is_err());
    fixture
        .store
        .maintenance
        .block
        .store(false, Ordering::SeqCst);
    fixture.store.maintenance.release.add_permits(1);
    receive.await.unwrap().unwrap();
    close.await.unwrap().unwrap();
    assert_eq!(fixture.store.maintenance.active.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
    assert_eq!(fixture.ledger.used("GC completion"), 0);
    assert_eq!(fixture.ledger.used("GC graph workspace"), 0);
    assert!(
        owner
            .current
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .work()
            .root()
            .is_none()
    );
}

#[tokio::test]
async fn static_history_final_reader_release_wakes_database_owner() {
    use crate::gc::owner;
    let fixture = Fixture::new();
    let client = Arc::new(crate::gc::Client::default());
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let mut transaction = transaction(&fixture, initialize(&fixture).await, config());
    let candidate = object(&fixture, "held/schema").await;
    admit(&mut transaction, slice::from_ref(&candidate)).await;
    let pin = registry.root(candidate.clone()).unwrap();
    let current = transaction.current.clone();
    transaction.close().await.unwrap();
    drop(transaction);
    let owner = owner::start(
        current,
        fixture.writer.clone(),
        fixture.store.clone(),
        fixture.ledger.clone(),
        registry.clone(),
        client.clone(),
        config(),
    )
    .await
    .unwrap();
    client
        .collect(
            &registry,
            fixture.store.clone(),
            Arc::new(CachedGraph),
            config(),
            Retained::new(()),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .store
            .read(ReadTarget::Latest(candidate.key.clone()), 1024)
            .await
            .is_ok()
    );
    fixture
        .store
        .maintenance
        .block
        .store(true, Ordering::SeqCst);
    drop(pin);
    // Root release is the only event. No Put, generation or explicit turn.
    fixture
        .store
        .maintenance
        .entered
        .acquire()
        .await
        .unwrap()
        .forget();
    fixture
        .store
        .maintenance
        .block
        .store(false, Ordering::SeqCst);
    fixture.store.maintenance.release.add_permits(1);
    owner.close().await.unwrap();
    assert!(matches!(
        fixture
            .store
            .read(ReadTarget::Latest(candidate.key), 1024)
            .await,
        Err(ObjectError::NotFound)
    ));
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
}

#[tokio::test]
async fn dropped_history_retains_reader_then_service_finishes_without_table() {
    use futures_util::FutureExt;

    use crate::common::identity::TableHistory;
    use crate::gc::owner;
    let fixture = Fixture::new();
    let client = Arc::new(crate::gc::Client::default());
    let registry = Arc::new(Registry::with_ledger(fixture.ledger.clone(), config()));
    let initial = initialize(&fixture).await;
    let leaf = object(&fixture, "drop/schema").await;
    let parent = super::owner_tests::object(&fixture, "rust-v1/initial", serde_json::json!({"format":1,"generation":1,"checkpoint":0,"history":{"table_id":"table","history_epoch":"history"},"data":[],"indexes":[]})).await;
    let head = super::owner_tests::root(
        &fixture,
        "drop",
        &leaf,
        Some(&parent),
        slice::from_ref(&leaf),
        2,
    )
    .await;
    let root = registry
        .constructed_for_test(head, vec![leaf.clone()])
        .unwrap();
    let history = TableHistory {
        table_id: "table".into(),
        history_id: "history".into(),
    };
    registry.authority(&history, &root).unwrap();
    let reader = root.clone();
    let owner = owner::start(
        initial,
        fixture.writer.clone(),
        fixture.store.clone(),
        fixture.ledger.clone(),
        registry.clone(),
        client.clone(),
        config(),
    )
    .await
    .unwrap();
    client
        .collect(
            &registry,
            fixture.store.clone(),
            Arc::new(CachedGraph),
            config(),
            Retained::new(()),
        )
        .await
        .unwrap();
    registry.retired(&history);
    drop(root);
    client
        .collect(
            &registry,
            fixture.store.clone(),
            Arc::new(CachedGraph),
            config(),
            Retained::new(()),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .store
            .read(ReadTarget::Latest(leaf.key.clone()), 1024)
            .await
            .is_ok()
    );
    // Metadata cleanup can still be in flight after an explicit turn replies.
    // Wait for this history's data DELETE, not an unrelated metadata DELETE.
    *fixture.store.maintenance.block_key.lock().unwrap() = Some(leaf.key.clone());
    fixture
        .store
        .maintenance
        .block
        .store(true, Ordering::SeqCst);
    // Force an unrelated DELETE while the data barrier is armed. The hook
    // must not report it as the final reader's data reclamation.
    let unrelated = object(&fixture, "unrelated/delete-hook").await;
    assert!(matches!(
        fixture
            .store
            .clone()
            .delete(listed(&unrelated), deadline())
            .now_or_never(),
        Some(Ok(()))
    ));
    drop(reader);
    fixture
        .store
        .maintenance
        .entered
        .acquire()
        .await
        .unwrap()
        .forget();
    assert_eq!(
        *fixture.store.maintenance.blocked_keys.lock().unwrap(),
        vec![leaf.key.clone()]
    );
    fixture
        .store
        .maintenance
        .block
        .store(false, Ordering::SeqCst);
    fixture
        .store
        .maintenance
        .release
        .add_permits(config().delete_concurrency);
    owner.close().await.unwrap();
    let current = owner.current.lock().unwrap().clone().unwrap();
    assert!(current.source().root().is_none());
    assert!(current.graph().root().is_none());
    assert!(current.work().root().is_none());
    assert!(matches!(
        fixture.store.read(ReadTarget::Latest(leaf.key), 1024).await,
        Err(ObjectError::NotFound)
    ));
    assert_eq!(fixture.ledger.used("GC retirement metadata"), 0);
}
