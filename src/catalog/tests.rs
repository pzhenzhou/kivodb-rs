//! Faults at the Catalog-owned commit and activation boundaries.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::persistence::{self as disk, CURRENT, Limits};
use super::*;
use crate::common::identity::LogIdentity;
use crate::common::schema::TableDef;
use crate::object_store::*;

#[derive(Default)]
struct Objects {
    values: Mutex<HashMap<ObjectKey, Object>>,
    revision: AtomicUsize,
    reject_current: AtomicBool,
}
impl MetadataObjects for Objects {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let object = self
            .values
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if object.bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        if let ReadTarget::Pinned(pin) = target
            && pin != object.identity
        {
            return Err(ObjectError::PreconditionFailed);
        }
        Ok(object)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        if key.as_str() == CURRENT && self.reject_current.load(Ordering::SeqCst) {
            return Err(ObjectError::PreconditionFailed);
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
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(self.revision.fetch_add(1, Ordering::SeqCst).to_string()),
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

    async fn check_histories(&self, _: Vec<LogIdentity>) -> Result<(), CatalogError> {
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
    snapshot.tables[0].history_format.as_mut().unwrap()["history"] =
        serde_json::json!("another-history");
    assert!(disk::definitions(&snapshot, &limits).is_err());
    reopened.close().await.unwrap();
}
