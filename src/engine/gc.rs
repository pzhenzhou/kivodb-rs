//! Single-writer object protection. Listing is discovery, never deletion proof.
mod artifact;
pub mod control;
pub(crate) use crate::storage::analytics::references as edges;
mod graph;
mod output;
pub(crate) mod owner;
pub(crate) mod provenance;
mod root;
mod source;
mod transaction;
pub(crate) use root::Root;
pub mod snapshot;
pub mod sweep;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

use futures_util::future::BoxFuture;
pub(crate) use output::Output;

use crate::api::EngineError;
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectIdentity, ObjectKey};

/// The source authenticates outgoing references of exactly one immutable
/// object. A data object may have no children; unavailable readers return an
/// error. All pages of a referenced pack remain protected as one S3 object.
pub struct GraphRequest {
    pub object: ObjectIdentity,
    pub max_children: usize,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Arc<dyn Send + Sync>,
}
pub trait GraphSource: Send + Sync {
    fn available(&self) -> bool {
        true
    }
    fn children(
        &self,
        request: GraphRequest,
    ) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>>;
}
pub struct UnavailableGraphSource;
impl GraphSource for UnavailableGraphSource {
    fn available(&self) -> bool {
        false
    }

    fn children(&self, _: GraphRequest) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "GC graph reader",
            })
        })
    }
}
#[derive(Clone)]
enum Protection {
    Root(Arc<ObjectIdentity>),
    Prefix(String),
    Key(String),
}
#[derive(Default)]
struct State {
    epoch: u64,
    next: u64,
    ready: bool,
    pins: BTreeMap<u64, Protection>,
    authorities: BTreeMap<String, Arc<ObjectIdentity>>,
    retiring: BTreeMap<String, ListedObject>,
    deleted: BTreeSet<String>,
    retirement_leases: BTreeMap<String, Arc<crate::resources::Lease>>,
}
#[derive(Default)]
pub(crate) struct Registry {
    state: Mutex<State>,
    owner: tokio::sync::Mutex<()>,
    ledger: Arc<crate::resources::Ledger>,
    limits: crate::common::config::GcConfig,
    changed: tokio::sync::Notify,
}
#[must_use]
pub(crate) struct Pin {
    registry: Weak<Registry>,
    id: u64,
}
impl Drop for Pin {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let removed = {
                let Ok(mut state) = registry.state.lock() else {
                    return;
                };
                let removed = state.pins.remove(&self.id);
                state.epoch = state.epoch.wrapping_add(1);
                removed
            };
            drop(removed);
            registry.changed.notify_one();
        }
    }
}
impl Registry {
    /// Reject before accepting a maintenance owner when startup has not yet
    /// established complete protection. Rejection creates no retry debt.
    pub(crate) fn check_ready(&self) -> Result<(), EngineError> {
        let ready = self
            .state
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "GC protection",
                reason: "poisoned registry".into(),
            })?
            .ready;
        if !ready {
            return Err(EngineError::Unsupported {
                operation: "GC before complete recovery",
            });
        }
        Ok(())
    }

    pub(crate) fn with_ledger(
        ledger: Arc<crate::resources::Ledger>,
        limits: crate::common::config::GcConfig,
    ) -> Self {
        Self {
            ledger,
            limits,
            ..Self::default()
        }
    }

    fn protect(self: &Arc<Self>, protection: Protection) -> Result<Arc<Pin>, EngineError> {
        let mut state = self.state.lock().map_err(output::poisoned)?;
        let key = match &protection {
            Protection::Root(o) => o.key.as_str(),
            Protection::Prefix(p) | Protection::Key(p) => p,
        };
        if state.retiring.contains_key(key)
            || state.deleted.contains(key)
            || matches!(&protection, Protection::Prefix(prefix) if state.retiring.keys().chain(state.deleted.iter()).any(|key| key.starts_with(prefix)))
        {
            return Err(EngineError::Conflict {
                reason: "object retirement forbids new pin".into(),
            });
        }
        let id = state
            .next
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted {
                resource: "GC pin identity",
            })?;
        state.next = id;
        state.pins.insert(id, protection);
        state.epoch = state.epoch.wrapping_add(1);
        drop(state);
        self.changed.notify_one();
        Ok(Arc::new(Pin {
            registry: Arc::downgrade(self),
            id,
        }))
    }

    /// Only authenticated startup authority or an already protected publication
    /// can introduce a root. This is intentionally not a public bare-ID API.
    #[cfg(test)]
    pub(crate) fn root(self: &Arc<Self>, object: ObjectIdentity) -> Result<Arc<Pin>, EngineError> {
        self.protect(Protection::Root(Arc::new(object)))
    }

    pub(crate) fn authority(
        self: &Arc<Self>,
        history: &crate::common::identity::LogIdentity,
        root: &Root,
    ) -> Result<(), EngineError> {
        if !root.belongs_to(self) {
            return Err(crate::checkpoint::corrupt("foreign root authority"));
        }
        let key = format!("{}/{}", history.table_id, history.history_epoch);
        let object = Arc::new(root.object().clone());
        let mut state = self.state.lock().map_err(output::poisoned)?;
        let previous = state.authorities.insert(key, object);
        state.epoch = state.epoch.wrapping_add(1);
        drop(state);
        drop(previous);
        self.changed.notify_one();
        Ok(())
    }

    /// Legacy checkpoints have no analytics object graph. Only the confirmed
    /// publication owner calls this after resolving CURRENT.
    pub(crate) fn legacy_authority(
        &self,
        head: &crate::authority::Head,
    ) -> Result<(), EngineError> {
        if head.current.index_format.is_some() {
            return Err(crate::checkpoint::corrupt(
                "analytics authority requires root capability",
            ));
        }
        let key = format!(
            "{}/{}",
            head.current.history.table_id, head.current.history.history_epoch
        );
        let object = Arc::new(head.current.manifest.clone());
        let mut state = self.state.lock().map_err(output::poisoned)?;
        let previous = state.authorities.insert(key, object);
        state.epoch = state.epoch.wrapping_add(1);
        drop(state);
        drop(previous);
        self.changed.notify_one();
        Ok(())
    }

    /// Called only after Catalog recovery registered every managed history.
    pub(crate) fn recovered(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).ready = true;
    }

    /// Catalog retirement and local-owner drain have both completed.
    pub(crate) fn retired(&self, history: &crate::common::identity::LogIdentity) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .authorities
            .remove(&format!("{}/{}", history.table_id, history.history_epoch));
        state.epoch = state.epoch.wrapping_add(1);
        drop(state);
        self.changed.notify_one();
    }
}
#[derive(Default, Clone, Debug)]
pub struct GcReport {
    pub scanned: usize,
    pub candidates: usize,
    pub deleted: usize,
    pub epoch_changed: bool,
}

impl Registry {
    pub(crate) async fn collect(
        self: &Arc<Self>,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
        config: crate::common::config::GcConfig,
        lease: Arc<dyn Send + Sync>,
    ) -> Result<GcReport, EngineError> {
        if !graph.available() {
            return Err(EngineError::Unsupported {
                operation: "GC graph reader",
            });
        }
        let _owner = self
            .owner
            .try_lock()
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "GC owner",
            })?;
        let deadline = tokio::time::Instant::now() + config.timeout;
        let (epoch, mut pending, protected) = {
            let state = self.state.lock().map_err(output::poisoned)?;
            if !state.ready {
                return Err(EngineError::Unsupported {
                    operation: "GC before complete recovery",
                });
            }
            let root_bytes = state
                .authorities
                .values()
                .map(|object| identity_bytes(object))
                .sum::<u64>();
            let pin_bytes = state
                .pins
                .values()
                .map(|p| match p {
                    Protection::Root(o) => identity_bytes(o),
                    Protection::Prefix(k) | Protection::Key(k) => k.len() as u64 + 128,
                })
                .sum::<u64>();
            crate::checkpoint::bound(
                "GC protection capture",
                root_bytes.saturating_add(pin_bytes).saturating_mul(2),
                config.scan_bytes / 2,
            )?;
            let mut roots: Vec<_> = state
                .authorities
                .values()
                .map(|object| object.as_ref().clone())
                .collect();
            for p in state.pins.values() {
                if let Protection::Root(root) = p {
                    roots.push(root.as_ref().clone());
                }
            }
            (
                state.epoch,
                roots,
                state.pins.values().cloned().collect::<Vec<_>>(),
            )
        };
        let mut reachable = BTreeMap::<String, ObjectIdentity>::new();
        let mut used = protected
            .iter()
            .map(|p| match p {
                Protection::Root(o) => identity_bytes(o),
                Protection::Prefix(k) | Protection::Key(k) => k.len() as u64 + 128,
            })
            .sum::<u64>();
        while let Some(object) = pending.pop() {
            if tokio::time::Instant::now() >= deadline {
                return Err(EngineError::MaintenanceDeadline { phase: "GC graph" });
            }
            if let Some(old) = reachable.get(object.key.as_str()) {
                if old != &object {
                    return Err(crate::checkpoint::corrupt("GC immutable identity conflict"));
                }
                continue;
            }
            if reachable.len() + pending.len() >= config.max_objects {
                return Err(EngineError::ResourceExhausted {
                    resource: "GC graph objects",
                });
            }
            used = used.saturating_add(
                object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256,
            );
            crate::checkpoint::bound("GC graph bytes", used, config.scan_bytes)?;
            let children = tokio::time::timeout_at(
                deadline,
                graph.children(GraphRequest {
                    object: object.clone(),
                    max_children: config.max_objects - reachable.len() - pending.len(),
                    output_bytes: config.scan_bytes - used,
                    deadline,
                    lease: lease.clone(),
                }),
            )
            .await
            .map_err(|_| EngineError::MaintenanceDeadline { phase: "GC graph" })??;
            if children.len() + reachable.len() + pending.len() > config.max_objects {
                return Err(crate::checkpoint::corrupt("GC graph reader count"));
            }
            let queued = pending
                .iter()
                .chain(&children)
                .map(|o| o.key.as_str().len() as u64 + o.version.0.len() as u64 + 256)
                .sum::<u64>();
            crate::checkpoint::bound(
                "GC pending graph bytes",
                used.saturating_add(queued),
                config.scan_bytes,
            )?;
            reachable.insert(object.key.as_str().into(), object);
            pending.extend(children);
        }
        let mut report = GcReport {
            scanned: reachable.len(),
            ..Default::default()
        };
        // A dispatched DELETE may succeed while its response is lost. Such an
        // object no longer appears in LIST. Retry the retained immutable
        // identity; absence confirms completion. Retirement never reopens pins.
        let retired = {
            self.state
                .lock()
                .map_err(output::poisoned)?
                .retiring
                .values()
                .cloned()
                .collect::<Vec<_>>()
        };
        for object in retired {
            if tokio::time::Instant::now() >= deadline {
                return Err(EngineError::MaintenanceDeadline {
                    phase: "GC retirement",
                });
            }
            objects
                .clone()
                .delete(object.clone(), deadline)
                .await
                .map_err(|error| delete_error(&object, error))?;
            let mut state = self.state.lock().map_err(output::poisoned)?;
            state.retiring.remove(object.key.as_str());
            state.deleted.insert(object.key.as_str().into());
            report.deleted += 1;
        }
        for prefix in ["rust-analytics-1/checkpoint", "rust-analytics-1/pack"] {
            let mut after = None;
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return Err(EngineError::MaintenanceDeadline {
                        phase: "GC listing",
                    });
                }
                let page = tokio::time::timeout_at(
                    deadline,
                    objects.list(ObjectKey::new(prefix)?, after.clone(), config.list_page),
                )
                .await
                .map_err(|_| EngineError::MaintenanceDeadline {
                    phase: "GC listing",
                })??;
                if page.objects.len() > config.list_page {
                    return Err(crate::checkpoint::corrupt("GC list bound"));
                }
                for object in page.objects {
                    let key = object.key.as_str();
                    if !key.starts_with(&format!("{prefix}/"))
                        || after
                            .as_ref()
                            .is_some_and(|a: &ObjectKey| key <= a.as_str())
                    {
                        return Err(crate::checkpoint::corrupt("GC list scope or continuation"));
                    }
                    report.candidates += 1;
                    if report.candidates > config.max_objects {
                        return Err(EngineError::ResourceExhausted {
                            resource: "GC candidate count",
                        });
                    }
                    if reachable.contains_key(key)
                        || protected.iter().any(|p| match p {
                            Protection::Root(root) => root.key == object.key,
                            Protection::Key(k) => k == key,
                            Protection::Prefix(p) => key.starts_with(p),
                        })
                    {
                        continue;
                    }
                    let needs_charge = !self
                        .state
                        .lock()
                        .map_err(output::poisoned)?
                        .retirement_leases
                        .contains_key(key);
                    let charge = if needs_charge {
                        Some(Arc::new(self.ledger.reserve(
                            &mut self.ledger.lock(),
                            vec![crate::resources::Claim::global(
                                "GC retirement metadata",
                                (key.len() * 3 + object.version.0.len() + 512) as u64,
                                config.scan_bytes,
                            )],
                            "GC retirement",
                        )?))
                    } else {
                        None
                    };
                    {
                        let mut state = self.state.lock().map_err(output::poisoned)?;
                        if state.epoch != epoch {
                            report.epoch_changed = true;
                            return Ok(report);
                        }
                        if state.retiring.len() + state.deleted.len() >= config.max_objects {
                            return Err(EngineError::ResourceExhausted {
                                resource: "GC retirement records",
                            });
                        }
                        if let Some(old) = state.retiring.get(key)
                            && old != &object
                        {
                            return Err(crate::checkpoint::corrupt("retiring identity changed"));
                        }
                        if let Some(charge) = charge {
                            state.retirement_leases.insert(key.into(), charge);
                        }
                        state.retiring.insert(key.into(), object.clone());
                    }
                    // Retirement remains installed on every error or uncertain response.
                    objects
                        .clone()
                        .delete(object.clone(), deadline)
                        .await
                        .map_err(|error| delete_error(&object, error))?;
                    let mut state = self.state.lock().map_err(output::poisoned)?;
                    state.retiring.remove(key);
                    state.deleted.insert(key.into());
                    report.deleted += 1;
                }
                match page.after {
                    Some(next)
                        if after
                            .as_ref()
                            .is_none_or(|old| next.as_str() > old.as_str()) =>
                    {
                        after = Some(next)
                    }
                    Some(_) => return Err(crate::checkpoint::corrupt("GC list did not advance")),
                    None => break,
                }
            }
        }
        Ok(report)
    }
}

fn identity_bytes(object: &ObjectIdentity) -> u64 {
    object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256
}
fn delete_error(object: &ListedObject, source: crate::object_store::ObjectError) -> EngineError {
    if matches!(source, crate::object_store::ObjectError::OutcomeUnknown(_)) {
        EngineError::GcRetirementUnknown {
            key: object.key.as_str().into(),
            source,
        }
    } else {
        EngineError::Object(source)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::object_store::{ObjectError, ObjectPage, ObjectVersion};
    fn object(name: &str) -> ObjectIdentity {
        ObjectIdentity {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
            version: ObjectVersion("fixed".into()),
            length: 1,
            sha256: [1; 32],
        }
    }
    #[derive(Default)]
    struct Store {
        values: Mutex<BTreeMap<String, ListedObject>>,
        unknown: AtomicBool,
        removed_unknown: AtomicBool,
    }
    impl Store {
        fn insert(&self, identity: &ObjectIdentity) {
            self.values.lock().unwrap().insert(
                identity.key.as_str().into(),
                ListedObject {
                    key: identity.key.clone(),
                    version: identity.version.clone(),
                    length: identity.length,
                },
            );
        }
    }
    impl MaintenanceObjects for Store {
        fn list(
            &self,
            prefix: ObjectKey,
            after: Option<ObjectKey>,
            limit: usize,
        ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
            Box::pin(async move {
                let objects: Vec<_> = self
                    .values
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|o| {
                        o.key.as_str().starts_with(&format!("{}/", prefix.as_str()))
                            && after.as_ref().is_none_or(|a| o.key.as_str() > a.as_str())
                    })
                    .take(limit)
                    .cloned()
                    .collect();
                let after = (objects.len() == limit).then(|| objects.last().unwrap().key.clone());
                Ok(ObjectPage { objects, after })
            })
        }

        fn delete(
            self: Arc<Self>,
            object: ListedObject,
            _deadline: tokio::time::Instant,
        ) -> BoxFuture<'static, Result<(), ObjectError>> {
            Box::pin(async move {
                if self.unknown.load(Ordering::Acquire) {
                    return Err(ObjectError::OutcomeUnknown("injected".into()));
                }
                self.values.lock().unwrap().remove(object.key.as_str());
                if self.removed_unknown.swap(false, Ordering::AcqRel) {
                    return Err(ObjectError::OutcomeUnknown(
                        "response lost after deletion".into(),
                    ));
                }
                Ok(())
            })
        }
    }
    struct Graph(BTreeMap<String, Vec<ObjectIdentity>>);
    impl GraphSource for Graph {
        fn children(
            &self,
            r: GraphRequest,
        ) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
            Box::pin(async move {
                self.0
                    .get(r.object.key.as_str())
                    .cloned()
                    .ok_or_else(|| crate::checkpoint::corrupt("missing graph object"))
            })
        }
    }
    fn config() -> crate::common::config::GcConfig {
        crate::common::config::GcConfig {
            enabled: true,
            list_page: 1,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn gc_old_roots_outputs_and_retiring_unknown_are_protected() {
        let registry = Arc::new(Registry::default());
        registry.recovered();
        let store = Arc::new(Store::default());
        let root = object("p/manifest.json");
        let child = object("p/data-file");
        let orphan = object("q/orphan");
        let pending = registry.output().unwrap();
        let late = object(&format!("{}/data", pending.publication()));
        for o in [&root, &child, &orphan, &late] {
            store.insert(o);
        }
        let graph = Arc::new(Graph(BTreeMap::from([
            (root.key.as_str().into(), vec![child.clone()]),
            (child.key.as_str().into(), vec![]),
        ])));
        let pin = registry.root(root.clone()).unwrap();
        let result = registry
            .collect(store.clone(), graph.clone(), config(), Arc::new(()))
            .await
            .unwrap();
        assert_eq!(result.deleted, 1);
        assert!(
            store
                .values
                .lock()
                .unwrap()
                .contains_key(child.key.as_str())
        );
        assert!(store.values.lock().unwrap().contains_key(late.key.as_str()));
        drop(pin);
        drop(pending);
        store.unknown.store(true, Ordering::Release);
        assert!(
            registry
                .collect(store.clone(), graph.clone(), config(), Arc::new(()))
                .await
                .is_err()
        );
        let retiring = registry
            .state
            .lock()
            .unwrap()
            .retiring
            .values()
            .next()
            .unwrap()
            .clone();
        let mut identity = root.clone();
        identity.key = retiring.key;
        assert!(registry.root(identity).is_err());
        store.unknown.store(false, Ordering::Release);
        registry
            .collect(store.clone(), graph, config(), Arc::new(()))
            .await
            .unwrap();
        assert!(store.values.lock().unwrap().is_empty());
        // A late dispatch can appear after an earlier completed enumeration.
        let later = object("later/data");
        store.insert(&later);
        registry
            .collect(
                store.clone(),
                Arc::new(Graph(BTreeMap::new())),
                config(),
                Arc::new(()),
            )
            .await
            .unwrap();
        assert!(store.values.lock().unwrap().is_empty());
    }

    struct PausedGraph {
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }
    impl GraphSource for PausedGraph {
        fn children(
            &self,
            _: GraphRequest,
        ) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
            Box::pin(async {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                Ok(vec![])
            })
        }
    }
    #[tokio::test]
    async fn gc_epoch_change_and_unavailable_reader_never_authorize_delete() {
        let registry = Arc::new(Registry::default());
        registry.recovered();
        let store = Arc::new(Store::default());
        let root = object("p/root");
        let candidate = object("q/data");
        store.insert(&root);
        store.insert(&candidate);
        let _root = registry.root(root).unwrap();
        assert!(matches!(
            registry
                .collect(
                    store.clone(),
                    Arc::new(UnavailableGraphSource),
                    config(),
                    Arc::new(())
                )
                .await,
            Err(EngineError::Unsupported { .. })
        ));
        let graph = Arc::new(PausedGraph {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        let r = registry.clone();
        let s = store.clone();
        let g = graph.clone();
        let owner = tokio::spawn(async move { r.collect(s, g, config(), Arc::new(())).await });
        graph.entered.acquire().await.unwrap().forget();
        let _new = registry.root(candidate).unwrap();
        graph.release.add_permits(1);
        assert!(owner.await.unwrap().unwrap().epoch_changed);
        assert_eq!(store.values.lock().unwrap().len(), 2);
    }

    struct PausedDelete {
        store: Arc<Store>,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }
    impl MaintenanceObjects for PausedDelete {
        fn list(
            &self,
            prefix: ObjectKey,
            after: Option<ObjectKey>,
            limit: usize,
        ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
            self.store.list(prefix, after, limit)
        }

        fn delete(
            self: Arc<Self>,
            object: ListedObject,
            deadline: tokio::time::Instant,
        ) -> BoxFuture<'static, Result<(), ObjectError>> {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                self.store.clone().delete(object, deadline).await
            })
        }
    }
    #[tokio::test]
    async fn gc_retiring_linearizes_before_delete_and_lost_reply_is_resolved_without_list() {
        let registry = Arc::new(Registry::default());
        registry.recovered();
        let values = Arc::new(Store::default());
        let candidate = object("orphan/file");
        values.insert(&candidate);
        values.removed_unknown.store(true, Ordering::Release);
        let paused = Arc::new(PausedDelete {
            store: values.clone(),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        let r = registry.clone();
        let store = paused.clone();
        let task = tokio::spawn(async move {
            r.collect(
                store,
                Arc::new(Graph(BTreeMap::new())),
                config(),
                Arc::new(()),
            )
            .await
        });
        paused.entered.acquire().await.unwrap().forget();
        assert!(registry.root(candidate.clone()).is_err());
        // The production output API cannot reopen this retired prefix.
        assert!(
            registry
                .protect(Protection::Prefix(
                    "rust-analytics-1/checkpoint/orphan/".into()
                ))
                .is_err()
        );
        assert!(
            values
                .values
                .lock()
                .unwrap()
                .contains_key(candidate.key.as_str())
        );
        paused.release.add_permits(1);
        assert!(matches!(
            task.await.unwrap(),
            Err(EngineError::GcRetirementUnknown { .. })
        ));
        assert!(values.values.lock().unwrap().is_empty());
        assert_eq!(registry.state.lock().unwrap().retiring.len(), 1);
        let result = registry
            .collect(
                values,
                Arc::new(Graph(BTreeMap::new())),
                config(),
                Arc::new(()),
            )
            .await
            .unwrap();
        assert_eq!(result.deleted, 1);
        assert!(registry.state.lock().unwrap().retiring.is_empty());
        assert!(registry.root(candidate).is_err());
    }
    #[tokio::test]
    async fn gc_shared_pack_survives_one_root_replacement_and_restart_requires_new_proof() {
        let registry = Arc::new(Registry::default());
        let store = Arc::new(Store::default());
        let first = object("first/manifest");
        let second = object("second/manifest");
        let mut pack = object("unused");
        pack.key = ObjectKey::new("rust-analytics-1/pack/shared.arrow").unwrap();
        for object in [&first, &second, &pack] {
            store.insert(object);
        }
        let graph = Arc::new(Graph(BTreeMap::from([
            (first.key.as_str().into(), vec![pack.clone()]),
            (second.key.as_str().into(), vec![pack.clone()]),
            (pack.key.as_str().into(), vec![]),
        ])));
        assert!(matches!(
            registry
                .collect(store.clone(), graph.clone(), config(), Arc::new(()))
                .await,
            Err(EngineError::Unsupported { .. })
        ));
        let first_pin = registry.root(first).unwrap();
        let _second_pin = registry.root(second.clone()).unwrap();
        registry.recovered();
        drop(first_pin);
        assert_eq!(
            registry
                .collect(store.clone(), graph.clone(), config(), Arc::new(()))
                .await
                .unwrap()
                .deleted,
            1
        );
        assert!(store.values.lock().unwrap().contains_key(pack.key.as_str()));
        // A new process has no in-memory diagnostic ledger. Register its fenced
        // authority before enabling GC. Missing graph capability forbids DELETE.
        let restarted = Arc::new(Registry::default());
        let _pin = restarted.root(second).unwrap();
        restarted.recovered();
        let orphan = object("crashed/no-diagnostic");
        store.insert(&orphan);
        assert!(
            restarted
                .collect(
                    store.clone(),
                    Arc::new(UnavailableGraphSource),
                    config(),
                    Arc::new(())
                )
                .await
                .is_err()
        );
        assert!(
            store
                .values
                .lock()
                .unwrap()
                .contains_key(orphan.key.as_str())
        );
        assert_eq!(
            restarted
                .collect(store.clone(), graph, config(), Arc::new(()))
                .await
                .unwrap()
                .deleted,
            1
        );
        assert!(store.values.lock().unwrap().contains_key(pack.key.as_str()));
    }
}

#[cfg(test)]
mod output_tests;

#[cfg(test)]
mod provenance_tests;
