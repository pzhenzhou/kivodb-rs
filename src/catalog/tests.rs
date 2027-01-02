//! Faults at the Catalog-owned commit and activation boundaries.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::persistence::{self as disk, CURRENT, Limits};
use super::*;
use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
use crate::object_store::*;

#[derive(Clone, Copy, Default, PartialEq)]
enum CurrentFault {
    #[default]
    None,
    HiddenCommit,
    Foreign,
    LostBeforeCommit,
    LostThenFenced,
}

#[derive(Default)]
struct Objects {
    values: Mutex<HashMap<ObjectKey, Object>>,
    csn: AtomicUsize,
    reject_current: AtomicBool,
    current_fault: Mutex<CurrentFault>,
    current_puts: AtomicUsize,
    current_reads: AtomicUsize,
}
impl MetadataObjects for Objects {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read_bounded(target, limit).await?.into_object()
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        if target.key().as_str() == CURRENT {
            self.current_reads.fetch_add(1, Ordering::SeqCst);
            if *self.current_fault.lock().unwrap() == CurrentFault::HiddenCommit {
                return Err(ObjectError::Transient("hidden CURRENT".into()));
            }
        }
        let object = self
            .values
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if object.bytes.len() > limit {
            return Ok(BoundedRead::ExceedsLimit);
        }
        if let ReadTarget::Pinned(pin) = target
            && pin != object.identity
        {
            return Err(ObjectError::PreconditionFailed);
        }
        Ok(BoundedRead::Object(object))
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let fault = if key.as_str() == CURRENT {
            self.current_puts.fetch_add(1, Ordering::SeqCst);
            if self.reject_current.load(Ordering::SeqCst) {
                return Err(ObjectError::PreconditionFailed);
            }
            *self.current_fault.lock().unwrap()
        } else {
            CurrentFault::None
        };
        if fault == CurrentFault::LostBeforeCommit
            || (fault == CurrentFault::LostThenFenced
                && self.current_puts.load(Ordering::SeqCst) == 1)
        {
            return Err(ObjectError::OutcomeUnknown("not dispatched".into()));
        }
        let mut values = self.values.lock().unwrap();
        let current = values.get(&key);
        let matches = match condition {
            WriteCondition::IfAbsent => current.is_none(),
            WriteCondition::IfVersion(version) => {
                current.is_some_and(|o| o.identity.version == version)
            }
        };
        if !matches {
            return Err(ObjectError::PreconditionFailed);
        }
        let bytes = if matches!(fault, CurrentFault::Foreign | CurrentFault::LostThenFenced) {
            let mut pointer: disk::Pointer = disk::decode(bytes.as_slice(), 4096).unwrap();
            pointer.fence = "another owner".into();
            disk::encode(&pointer, 4096).unwrap()
        } else {
            bytes
        };
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(self.csn.fetch_add(1, Ordering::SeqCst).to_string()),
            length: bytes.len() as u64,
            sha256: digest(bytes.as_slice()),
        };
        values.insert(
            key,
            Object {
                identity: identity.clone(),
                bytes,
            },
        );
        if fault == CurrentFault::LostThenFenced {
            return Err(ObjectError::PreconditionFailed);
        }
        if fault != CurrentFault::None {
            return Err(ObjectError::OutcomeUnknown("lost response".into()));
        }
        Ok(identity)
    }

    async fn close(&self) {}
}
#[derive(Default)]
struct Lifecycle {
    fail_preparation: AtomicBool,
    prepared: AtomicUsize,
    activated: AtomicUsize,
    aborted: AtomicUsize,
    fail_activation: AtomicBool,
    fail_drop: AtomicBool,
    dropped: AtomicUsize,
}
impl TableLifecycle for Lifecycle {
    type Prepared = (Arc<TableDef>, String);

    async fn prepare(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> Result<Self::Prepared, CatalogError> {
        if self.fail_preparation.load(Ordering::SeqCst) {
            return Err(CatalogError::OutcomeUnknown {
                operation: "initial manifest".into(),
            });
        }
        self.prepared.fetch_add(1, Ordering::SeqCst);
        Ok((definition, operation))
    }

    async fn restore(
        &self,
        definition: Arc<TableDef>,
        operation: String,
    ) -> Result<Self::Prepared, CatalogError> {
        self.prepare(definition, operation).await
    }

    async fn activate(
        &self,
        prepared: &Self::Prepared,
        proof: ActivationProof,
    ) -> Result<(), CatalogError> {
        assert_eq!(prepared.0.identity(), proof.identity());
        assert_eq!(prepared.1, proof.operation());
        if self.fail_activation.load(Ordering::SeqCst) {
            return Err(CatalogError::Lifecycle(
                "injected activation failure".into(),
            ));
        }
        self.activated.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn abort(
        &self,
        prepared: &Self::Prepared,
        proof: RejectedDdl,
    ) -> Result<(), CatalogError> {
        assert_eq!(prepared.0.identity(), proof.identity());
        assert_eq!(prepared.1, proof.operation());
        self.aborted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn begin_drop(&self, _: TableHistory, _: String) -> Result<(), CatalogError> {
        Ok(())
    }

    async fn commit_drop(&self, _: RetiredHistory) -> Result<(), CatalogError> {
        if self.fail_drop.load(Ordering::SeqCst) {
            return Err(CatalogError::Lifecycle("injected DROP failure".into()));
        }
        self.dropped.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn restore_retired(&self, _: Vec<RetiredHistory>) -> Result<(), CatalogError> {
        Ok(())
    }

    async fn check_histories(&self, _: Vec<TableHistory>) -> Result<(), CatalogError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), CatalogError> {
        Ok(())
    }
}

#[test]
fn rejection_aborts_preparation_but_activation_failure_preserves_committed_authority() {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let objects = Arc::new(Objects::default());
        let lifecycle = Arc::new(Lifecycle::default());
        let limits = Limits { catalog: Default::default(), objects: Default::default(), schema: Default::default() };
        let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"})).unwrap();
        disk::initialize(objects.as_ref(), "db", &limits).await.unwrap();
        let catalog = Catalog::start(objects.clone(), lifecycle.clone(), "db", limits.clone()).await.unwrap();
        lifecycle.fail_preparation.store(true, Ordering::SeqCst);
        assert!(matches!(catalog.create_table(spec.clone(), CreateOptions { operation_id: "preparation".into(), if_not_exists: false }).await, Err(CatalogError::PreparationUncertain(_))));
        assert!(matches!(catalog.resolve_ddl("preparation".into()).await, Err(CatalogError::NotFound)));
        lifecycle.fail_preparation.store(false, Ordering::SeqCst);
        objects.reject_current.store(true, Ordering::SeqCst);
        assert!(matches!(catalog.create_table(spec.clone(), CreateOptions { operation_id: "rejected".into(), if_not_exists: false }).await, Err(CatalogError::Object(ObjectError::PreconditionFailed))));
        assert_eq!(lifecycle.prepared.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.aborted.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.activated.load(Ordering::SeqCst), 0);
        assert!(catalog.close().await.unwrap().unresolved_operation.is_none());

        objects.reject_current.store(false, Ordering::SeqCst);
        let catalog = Catalog::start(objects.clone(), lifecycle.clone(), "db", limits.clone()).await.unwrap();
        lifecycle.fail_activation.store(true, Ordering::SeqCst);
        assert!(matches!(catalog.create_table(spec, CreateOptions { operation_id: "committed".into(), if_not_exists: false }).await, Err(CatalogError::RecoveryRequired(_))));
        assert_eq!(lifecycle.aborted.load(Ordering::SeqCst), 1, "remote commit cannot be aborted");
        assert!(matches!(catalog.open_table("events").await, Err(CatalogError::Fenced)));
        let view = disk::load(objects.as_ref(), "db", &limits, limits.deadline()).await.unwrap();
        assert_eq!(view.definitions.len(), 1);
        assert_eq!(view.snapshot.receipts[0].operation_id, "committed");
        assert_eq!(catalog.close().await.unwrap().unresolved_operation.as_deref(), Some("committed"));

        lifecycle.fail_activation.store(false, Ordering::SeqCst);
        let catalog = Catalog::start(objects, lifecycle.clone(), "db", limits).await.unwrap();
        assert_eq!(catalog.resolve_ddl("committed".into()).await.unwrap(), view.snapshot.receipts[0]);
        assert_eq!(catalog.open_table("events").await.unwrap().identity(), view.definitions[0].identity());
        assert_eq!(lifecycle.activated.load(Ordering::SeqCst), 1);
        catalog.close().await.unwrap();
    });
}

#[test]
fn metadata_capacity_and_object_configuration_fail_before_publication() {
    assert!(matches!(
        disk::encode(&vec!["entry"; 10], 16),
        Err(CatalogError::ResourceExhausted)
    ));
    let mut config = crate::common::config::KivoConfig::default();
    config.s3.bucket = "test-bucket".into();
    config.objects.max_object_bytes = 1 << 20;
    assert!(config.validate().is_err());
    config.catalog.max_snapshot_bytes = 1 << 20;
    config.validate().unwrap();
}

#[tokio::test]
async fn analytics_history_control_is_catalog_authority_and_survives_reopen() {
    let objects = Arc::new(Objects::default());
    let lifecycle = Arc::new(Lifecycle::default());
    let limits = Limits {
        catalog: Default::default(),
        objects: Default::default(),
        schema: Default::default(),
    };
    disk::initialize(objects.as_ref(), "analytics", &limits)
        .await
        .unwrap();
    let catalog = Catalog::start(
        objects.clone(),
        lifecycle.clone(),
        "analytics",
        limits.clone(),
    )
    .await
    .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events", "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]}, "primary_key":"pk"})).unwrap();
    spec.analytics = Some(AnalyticsSpec {
        layout: PhysicalLayoutSpec::default(),
        limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    });
    catalog
        .create_table(
            spec.clone(),
            CreateOptions {
                operation_id: "analytics-create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let before = catalog.open_table("events").await.unwrap();
    let format = crate::storage::analytics::HistoryFormat::from_definition(&before)
        .unwrap()
        .unwrap();
    assert!(format.layout().matches(&before));
    catalog.close().await.unwrap();
    let reopened = Catalog::start(objects.clone(), lifecycle, "analytics", limits.clone())
        .await
        .unwrap();
    let after = reopened.open_table("events").await.unwrap();
    assert_eq!(
        before.history_format_control(),
        after.history_format_control()
    );
    assert_eq!(before.limits(), after.limits());
    // A DDL ID cannot silently switch the physical history choices.
    spec.analytics.as_mut().unwrap().limits.ordinary_fill_bps -= 1;
    assert!(matches!(
        reopened
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "analytics-create".into(),
                    if_not_exists: false
                }
            )
            .await,
        Err(CatalogError::Conflict(_))
    ));
    let mut snapshot = disk::load(objects.as_ref(), "analytics", &limits, limits.deadline())
        .await
        .unwrap()
        .snapshot;
    let mut unsupported = snapshot.clone();
    unsupported.tables[0].history_format.as_mut().unwrap()["payload"]["limits"]["zonemap"]["decoded"] =
        serde_json::json!("33554433");
    let original = serde_json::to_vec(&unsupported).unwrap();
    assert!(matches!(
        disk::definitions(&unsupported, &limits),
        Err(CatalogError::Unsupported(_))
    ));
    assert_eq!(serde_json::to_vec(&unsupported).unwrap(), original);
    snapshot.tables[0].history_format.as_mut().unwrap()["history"] =
        serde_json::json!("another-history");
    assert!(disk::definitions(&snapshot, &limits).is_err());
    reopened.close().await.unwrap();
}

fn events() -> TableSpec {
    serde_json::from_value(serde_json::json!({
        "name":"events", "columns":{"id":{"type":"int64"}},
        "keys":{"pk":["id"]}, "primary_key":"pk"
    }))
    .unwrap()
}

fn create(id: &str) -> CreateOptions {
    CreateOptions {
        operation_id: id.into(),
        if_not_exists: false,
    }
}

fn drop_options(id: &str) -> DropOptions {
    DropOptions {
        operation_id: id.into(),
        if_exists: false,
    }
}

#[derive(Default)]
struct Fixture {
    objects: Arc<Objects>,
    lifecycle: Arc<Lifecycle>,
}

impl Fixture {
    fn limits() -> Limits {
        Limits {
            catalog: Default::default(),
            schema: Default::default(),
            objects: crate::common::config::ObjectLimits {
                resolution_attempts: 1,
                ..Default::default()
            },
        }
    }

    async fn start(&self) -> Catalog {
        disk::initialize(self.objects.as_ref(), "db", &Self::limits())
            .await
            .unwrap();
        self.reopen().await
    }

    async fn reopen(&self) -> Catalog {
        Catalog::start(
            self.objects.clone(),
            self.lifecycle.clone(),
            "db",
            Self::limits(),
        )
        .await
        .unwrap()
    }

    async fn view(&self) -> disk::View {
        let limits = Self::limits();
        disk::load(self.objects.as_ref(), "db", &limits, limits.deadline())
            .await
            .unwrap()
    }

    // Install a new immutable fixture snapshot with an explicit receipt window.
    async fn snapshot(&self, edit: impl FnOnce(&mut disk::Snapshot)) {
        let mut view = self.view().await;
        edit(&mut view.snapshot);
        view.pointer.publication = crate::common::identity::fresh_id();
        let key = disk::key(format!(
            "rust-v1/catalog/snapshots/{}.json",
            view.pointer.publication
        ))
        .unwrap();
        view.pointer.snapshot = self
            .objects
            .put(
                key,
                disk::encode(&view.snapshot, Self::limits().max()).unwrap(),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        self.objects
            .put(
                disk::key(CURRENT).unwrap(),
                disk::encode(&view.pointer, 4096).unwrap(),
                WriteCondition::IfVersion(view.version),
            )
            .await
            .unwrap();
    }

    fn fault(&self, fault: CurrentFault) {
        *self.objects.current_fault.lock().unwrap() = fault;
        self.objects.current_reads.store(0, Ordering::SeqCst);
        self.objects.current_puts.store(0, Ordering::SeqCst);
    }

    fn requests(&self) -> (usize, usize) {
        (
            self.objects.current_puts.load(Ordering::SeqCst),
            self.objects.current_reads.load(Ordering::SeqCst),
        )
    }

    async fn hidden_create(&self) -> Catalog {
        let catalog = self.start().await;
        self.fault(CurrentFault::HiddenCommit);
        assert!(
            matches!(catalog.create_table(events(),create("c")).await,Err(CatalogError::OutcomeUnknown{operation}) if operation == "c")
        );
        assert_eq!(self.requests(), (1, 1));
        catalog
    }

    async fn expired_drop(&self) -> Catalog {
        let catalog = self.start().await;
        catalog
            .create_table(events(), create("create"))
            .await
            .unwrap();
        let drop = catalog
            .drop_table("events", drop_options("drop"))
            .await
            .unwrap();
        assert_eq!(catalog.resolve_drop("drop".into()).await.unwrap(), drop);
        assert!(matches!(
            catalog.resolve_ddl("drop".into()).await,
            Err(CatalogError::Conflict(_))
        ));
        assert!(matches!(
            catalog.create_table(events(), create("drop")).await,
            Err(CatalogError::Conflict(_))
        ));
        catalog.close().await.unwrap();
        self.snapshot(|s| s.drops[0].expires_at_ms = 1).await;
        self.reopen().await
    }
}

#[tokio::test]
async fn expired_drop_allows_create_and_preserves_retirement() {
    let fixture = Fixture::default();
    let catalog = fixture.expired_drop().await;
    assert!(matches!(
        catalog.resolve_drop("drop".into()).await,
        Err(CatalogError::NotFound)
    ));
    let result = catalog.resolve_ddl("drop".into()).await;
    assert!(matches!(result, Err(CatalogError::NotFound)), "{result:?}");
    let receipt = catalog
        .create_table(events(), create("drop"))
        .await
        .unwrap();
    catalog.close().await.unwrap();
    let reopened = fixture.reopen().await;
    assert_eq!(reopened.resolve_ddl("drop".into()).await.unwrap(), receipt);
    let view = fixture.view().await;
    assert!(view.snapshot.drops.is_empty());
    assert_eq!(view.snapshot.retired.len(), 1);
    assert_ne!(
        view.snapshot.retired[0].definition.identity,
        receipt.identity
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn create_receipt_expiry_allows_drop() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    let receipt = catalog.create_table(events(), create("x")).await.unwrap();
    assert_eq!(catalog.resolve_ddl("x".into()).await.unwrap(), receipt);
    assert!(matches!(
        catalog.drop_table("events", drop_options("x")).await,
        Err(CatalogError::Conflict(_))
    ));
    let wrong_kind = catalog.resolve_drop("x".into()).await;
    catalog.close().await.unwrap();
    fixture.snapshot(|s| s.receipts[0].expires_at_ms = 1).await;
    let catalog = fixture.reopen().await;
    assert!(matches!(
        catalog.resolve_ddl("x".into()).await,
        Err(CatalogError::NotFound)
    ));
    assert!(matches!(
        catalog.resolve_drop("x".into()).await,
        Err(CatalogError::NotFound)
    ));
    let drop = catalog
        .drop_table("events", drop_options("x"))
        .await
        .unwrap();
    assert_eq!(catalog.resolve_drop("x".into()).await.unwrap(), drop);
    catalog.close().await.unwrap();
    assert!(
        matches!(wrong_kind, Err(CatalogError::Conflict(_))),
        "{wrong_kind:?}"
    );
}

#[tokio::test]
async fn duplicate_persisted_receipts_are_corruption_even_if_expired() {
    let fixture = Fixture::default();
    fixture.expired_drop().await.close().await.unwrap();
    fixture
        .snapshot(|s| s.drops[0].operation_id = s.receipts[0].operation_id.clone())
        .await;
    assert!(matches!(
        Catalog::start(fixture.objects, fixture.lifecycle, "db", Fixture::limits()).await,
        Err(CatalogError::Corruption(_))
    ));
}

#[tokio::test]
async fn uncertain_create_protects_its_name_and_other_resolutions() {
    let fixture = Fixture::default();
    let catalog = fixture.hidden_create().await;
    let open = catalog.open_table("EVENTS").await;
    let other = catalog.resolve_drop("other".into()).await;
    let same = catalog.resolve_drop("c".into()).await;
    assert!(matches!(
        catalog.open_table("unrelated").await,
        Err(CatalogError::NotFound)
    ));
    fixture.fault(CurrentFault::None);
    let receipt = catalog.resolve_ddl("c".into()).await.unwrap();
    assert_eq!(fixture.requests(), (0, 1));
    assert_eq!(fixture.lifecycle.activated.load(Ordering::SeqCst), 1);
    assert_eq!(
        catalog.open_table("events").await.unwrap().identity(),
        &receipt.identity
    );
    catalog.close().await.unwrap();
    assert!(matches!(open, Err(CatalogError::OutcomeUnknown{operation}) if operation == "c"));
    assert!(matches!(other, Err(CatalogError::OutcomeUnknown{operation}) if operation == "c"));
    assert!(matches!(same, Err(CatalogError::Conflict(_))));
}

#[tokio::test]
async fn uncertain_noop_keeps_installed_name_visible() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    let existing = catalog
        .create_table(events(), create("first"))
        .await
        .unwrap();
    fixture.fault(CurrentFault::HiddenCommit);
    let options = CreateOptions {
        if_not_exists: true,
        ..create("noop")
    };
    assert!(matches!(
        catalog.create_table(events(), options).await,
        Err(CatalogError::OutcomeUnknown { .. })
    ));
    assert_eq!(
        catalog.open_table("events").await.unwrap().identity(),
        &existing.identity
    );
    fixture.fault(CurrentFault::None);
    assert!(!catalog.resolve_ddl("noop".into()).await.unwrap().created);
    assert_eq!(fixture.lifecycle.activated.load(Ordering::SeqCst), 1);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn uncertain_drop_confirms_before_retry() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    catalog.create_table(events(), create("c")).await.unwrap();
    fixture.fault(CurrentFault::HiddenCommit);
    assert!(matches!(
        catalog.drop_table("events", drop_options("d")).await,
        Err(CatalogError::OutcomeUnknown { .. })
    ));
    assert!(
        matches!(catalog.open_table("events").await, Err(CatalogError::OutcomeUnknown {operation}) if operation == "d")
    );
    fixture.fault(CurrentFault::None);
    let receipt = catalog.resolve_drop("d".into()).await.unwrap();
    assert_eq!(catalog.resolve_drop("d".into()).await.unwrap(), receipt);
    assert_eq!(fixture.lifecycle.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests(), (0, 1));
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn installation_failure_requires_recovery_for_both_resolvers() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    fixture
        .lifecycle
        .fail_activation
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        catalog.create_table(events(), create("c")).await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    assert!(matches!(
        catalog.resolve_ddl("c".into()).await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    catalog.close().await.unwrap();
    fixture
        .lifecycle
        .fail_activation
        .store(false, Ordering::SeqCst);
    let catalog = fixture.reopen().await;
    fixture.lifecycle.fail_drop.store(true, Ordering::SeqCst);
    assert!(matches!(
        catalog.drop_table("events", drop_options("d")).await,
        Err(CatalogError::RecoveryRequired(_))
    ));
    let result = catalog.resolve_drop("d".into()).await;
    assert_eq!(
        catalog
            .close()
            .await
            .unwrap()
            .unresolved_operation
            .as_deref(),
        Some("d")
    );
    let reopened = fixture.reopen().await;
    assert!(reopened.resolve_drop("d".into()).await.is_ok());
    reopened.close().await.unwrap();
    assert!(
        matches!(result, Err(CatalogError::RecoveryRequired(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn foreign_current_fences_an_uncertain_owner() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    fixture.fault(CurrentFault::Foreign);
    assert!(
        matches!(catalog.create_table(events(), create("c")).await, Err(CatalogError::OutcomeUnknown {operation}) if operation=="c")
    );
    let open = catalog.open_table("events").await;
    let resolve = catalog.resolve_ddl("c".into()).await;
    assert_eq!(fixture.lifecycle.aborted.load(Ordering::SeqCst), 0);
    assert_eq!(
        catalog
            .close()
            .await
            .unwrap()
            .unresolved_operation
            .as_deref(),
        Some("c")
    );
    assert!(matches!(open, Err(CatalogError::Fenced)));
    assert!(matches!(resolve, Err(CatalogError::Fenced)));
    assert_eq!(fixture.requests(), (1, 1));
}

#[tokio::test]
async fn foreign_current_on_resolution_stops_before_another_put() {
    let fixture = Fixture::default();
    let catalog = fixture.hidden_create().await;
    fixture.fault(CurrentFault::None);
    disk::fence(fixture.objects.as_ref(), "db", &Fixture::limits())
        .await
        .unwrap();
    fixture.fault(CurrentFault::None);
    assert!(
        matches!(catalog.resolve_ddl("c".into()).await, Err(CatalogError::OutcomeUnknown {operation}) if operation=="c")
    );
    assert_eq!(fixture.requests(), (0, 1));
    assert!(matches!(
        catalog.open_table("events").await,
        Err(CatalogError::Fenced)
    ));
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn old_current_allows_original_conditional_retry() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    fixture.fault(CurrentFault::LostBeforeCommit);
    assert!(matches!(
        catalog.create_table(events(), create("c")).await,
        Err(CatalogError::OutcomeUnknown { .. })
    ));
    fixture.fault(CurrentFault::None);
    assert_eq!(
        catalog.resolve_ddl("c".into()).await.unwrap().operation_id,
        "c"
    );
    assert_eq!(fixture.requests(), (1, 1));
    assert_eq!(fixture.lifecycle.prepared.load(Ordering::SeqCst), 1);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn cluster_names_normalize_before_fingerprint_and_retry() {
    let fixture = Fixture::default();
    let catalog = fixture.start().await;
    let spec = |field: &str| {
        let mut spec = events();
        spec.analytics = Some(AnalyticsSpec {
            layout: PhysicalLayoutSpec {
                cluster_by: Some(vec![field.into()]),
                bloom_keys: vec![],
            },
            limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        });
        spec
    };
    let receipt = catalog.create_table(spec("id"), create("c")).await.unwrap();
    let compiled = catalog.open_table("events").await.unwrap();
    let upper = spec("ID")
        .compile(receipt.identity.clone(), &Default::default())
        .unwrap();
    assert_eq!(compiled.fingerprint(), upper.fingerprint());
    let layout = |table: &TableDef| {
        crate::format::HistoryFormat::from_definition(table)
            .unwrap()
            .unwrap()
            .layout()
            .clone()
    };
    assert_eq!(layout(&compiled), layout(&upper));
    assert_eq!(
        compiled.history_format_control(),
        upper.history_format_control()
    );
    assert_eq!(
        catalog.create_table(spec("ID"), create("c")).await.unwrap(),
        receipt
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn rejected_second_attempt_cannot_abort_an_uncertain_create() {
    let fixture = Fixture::default();
    let mut limits = Fixture::limits();
    limits.objects.resolution_attempts = 2;
    disk::initialize(fixture.objects.as_ref(), "db", &limits)
        .await
        .unwrap();
    let catalog = Catalog::start(
        fixture.objects.clone(),
        fixture.lifecycle.clone(),
        "db",
        limits,
    )
    .await
    .unwrap();
    fixture.fault(CurrentFault::LostThenFenced);
    assert!(
        matches!(catalog.create_table(events(),create("c")).await,Err(CatalogError::OutcomeUnknown{operation}) if operation=="c")
    );
    assert!(matches!(
        catalog.resolve_ddl("c".into()).await,
        Err(CatalogError::Fenced)
    ));
    assert_eq!(fixture.requests(), (2, 2));
    assert_eq!(fixture.lifecycle.aborted.load(Ordering::SeqCst), 0);
    assert_eq!(
        catalog
            .close()
            .await
            .unwrap()
            .unresolved_operation
            .as_deref(),
        Some("c")
    );
}

#[derive(Clone, Copy, Debug)]
enum Action {
    Create,
    Drop,
}

impl Action {
    async fn submit(self, catalog: &Catalog) -> Result<(u64, String), CatalogError> {
        match self {
            Self::Create => catalog
                .create_table(
                    events(),
                    CreateOptions {
                        if_not_exists: true,
                        ..create("reuse")
                    },
                )
                .await
                .map(|r| (r.generation, r.publication_id)),
            Self::Drop => catalog
                .drop_table(
                    "events",
                    DropOptions {
                        if_exists: true,
                        ..drop_options("reuse")
                    },
                )
                .await
                .map(|r| (r.generation, r.publication_id)),
        }
    }

    async fn resolve(self, catalog: &Catalog) -> Result<(u64, String), CatalogError> {
        match self {
            Self::Create => catalog
                .resolve_ddl("reuse".into())
                .await
                .map(|r| (r.generation, r.publication_id)),
            Self::Drop => catalog
                .resolve_drop("reuse".into())
                .await
                .map(|r| (r.generation, r.publication_id)),
        }
    }
}

async fn rollback(old: Action, new: Action) {
    let expiry = 1_000 + Fixture::limits().catalog.receipt_ttl.as_millis() as u64;
    for retry in [false, true] {
        let fixture = Fixture::default();
        let catalog = fixture.start().await;
        catalog.set_time(1_000);
        let (generation, publication) = old.submit(&catalog).await.unwrap();
        catalog.set_time(1_001);
        let mut other = events();
        other.name = "other".into();
        let unrelated = catalog.create_table(other, create("other")).await.unwrap();
        catalog.set_time(expiry);
        fixture.fault(CurrentFault::HiddenCommit);
        assert!(matches!(
            new.submit(&catalog).await,
            Err(CatalogError::OutcomeUnknown { .. })
        ));
        assert_eq!(fixture.requests(), (1, 1));
        catalog.set_time(expiry - 1);
        fixture.fault(CurrentFault::None);
        assert_eq!(
            catalog.resolve_ddl("other".into()).await.unwrap(),
            unrelated
        );
        let wrong = match new {
            Action::Create => Action::Drop,
            Action::Drop => Action::Create,
        };
        assert!(matches!(
            wrong.resolve(&catalog).await,
            Err(CatalogError::Conflict(_))
        ));
        let changed = match new {
            Action::Create => catalog
                .create_table(events(), create("reuse"))
                .await
                .map(|_| ()),
            Action::Drop => catalog
                .drop_table("events", drop_options("reuse"))
                .await
                .map(|_| ()),
        };
        assert!(matches!(changed, Err(CatalogError::Conflict(_))));
        assert_eq!(fixture.requests(), (0, 0));
        let current = if retry {
            new.submit(&catalog).await
        } else {
            new.resolve(&catalog).await
        }
        .unwrap();
        assert!(current.0 > generation, "{old:?} -> {new:?}: {current:?}");
        assert_ne!(current.1, publication);
        assert_eq!(fixture.requests(), (0, 1));
        catalog.close().await.unwrap();
        let reopened = fixture.reopen().await;
        reopened.set_time(expiry);
        assert_eq!(new.resolve(&reopened).await.unwrap(), current);
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn rollback_create_create() {
    rollback(Action::Create, Action::Create).await;
}
#[tokio::test]
async fn rollback_create_drop() {
    rollback(Action::Create, Action::Drop).await;
}
#[tokio::test]
async fn rollback_drop_create() {
    rollback(Action::Drop, Action::Create).await;
}
#[tokio::test]
async fn rollback_drop_drop() {
    rollback(Action::Drop, Action::Drop).await;
}

#[derive(Clone, Copy)]
enum PoisonAt {
    Prepare,
    Abort,
    Drained,
}

async fn poisoned_history(at: PoisonAt) {
    use crate::database::Database;
    use crate::write::publication_tests::{Memory, configured};

    let dir = tempfile::tempdir().unwrap();
    let cfg = configured(&dir);
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg, "db".into())
        .await
        .unwrap();
    let lifecycle = db.test_lifecycle();
    let probe = &lifecycle.probe;
    let identity = TableHistory {
        table_id: crate::common::identity::fresh_id(),
        history_id: crate::common::identity::fresh_id(),
    };
    let definition = Arc::new(
        events()
            .compile(identity.clone(), &Fixture::limits().schema)
            .unwrap(),
    );
    let prepare = lifecycle.prepare(definition, "create".into());
    let outcome = match at {
        PoisonAt::Prepare => {
            let pause = &probe.prepare_history;
            pause.armed.store(true, Ordering::Release);
            let (result, ()) = tokio::join!(prepare, async {
                pause.entered.notified().await;
                lifecycle.poison_tables();
                *objects.upload_failure.lock().unwrap() =
                    Some(ObjectError::Authorization("prepare".into()));
                pause.release.notify_one();
            });
            result.map(|_| ())
        }
        PoisonAt::Abort | PoisonAt::Drained => {
            let prepared = prepare.await.unwrap();
            let abort = lifecycle.abort(
                &prepared,
                RejectedDdl {
                    operation: "create".into(),
                    identity,
                },
            );
            if matches!(at, PoisonAt::Abort) {
                lifecycle.poison_tables();
                abort.await
            } else {
                let pause = &probe.drained_history;
                pause.armed.store(true, Ordering::Release);
                tokio::join!(abort, async {
                    pause.entered.notified().await;
                    lifecycle.poison_tables();
                    pause.release.notify_one();
                })
                .0
            }
        }
    };
    let calls = probe.abandons.load(Ordering::Acquire);
    assert!(db.close().await.is_err());
    assert_eq!(calls, 0, "{outcome:?}");
    assert!(matches!(outcome, Err(CatalogError::RecoveryRequired(_))));
}

#[tokio::test]
async fn poison_before_abort() {
    poisoned_history(PoisonAt::Abort).await;
}
#[tokio::test]
async fn poison_during_prepare_failure() {
    poisoned_history(PoisonAt::Prepare).await;
}
#[tokio::test]
async fn poison_after_drain() {
    poisoned_history(PoisonAt::Drained).await;
}
