//! Pin ownership, root capabilities, and retirement exclusion, independent of collector execution.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use crate::authority::BootstrapRoot;
use crate::domain::error::EngineError;
use crate::domain::failure;
pub(crate) use crate::format::references as edges;
use crate::object_store::{self, ListedObject, ObjectIdentity};
use crate::resources::{Claim, Lease};
pub(crate) mod provenance;
pub(crate) use provenance::Output;

pub(crate) fn poisoned<T>(_: PoisonError<T>) -> EngineError {
    EngineError::ComponentFailed {
        component: "GC protection",
        reason: "poisoned registry or output owner".into(),
    }
}

#[derive(Clone)]
pub(super) enum Protection {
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
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiscoveryProtection {
    Unprotected,
    Protected,
    Stale,
}

pub(crate) enum RetirementReservation {
    Reserved(Reservation),
    Protected,
    Stale,
}

impl State {
    fn epoch_matches(&self, epoch: u64) -> bool {
        epoch != u64::MAX && self.epoch == epoch
    }

    fn pinned(&self, object: &ListedObject) -> bool {
        let key = object.key.as_str();
        self.authorities.values().any(|root| root.key == object.key)
            || self.pins.values().any(|pin| match pin {
                Protection::Root(root) => root.key == object.key,
                Protection::Key(pinned) => pinned == key,
                Protection::Prefix(prefix) => key.starts_with(prefix),
            })
    }
}

fn authority_key(history: &crate::common::identity::TableHistory) -> String {
    format!("{}/{}", history.table_id, history.history_id)
}

pub(crate) struct PreparedAuthority {
    key: String,
    object: Arc<ObjectIdentity>,
}

#[derive(Default)]
pub(crate) struct Registry {
    state: Mutex<State>,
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
                state.epoch = state.epoch.saturating_add(1);
                removed
            };
            drop(removed);
            registry.changed.notify_one();
        }
    }
}

/// A clone retains the original pin. A saved identity cannot create this value.
#[must_use]
pub(crate) struct Root {
    object: ObjectIdentity,
    children: OnceLock<Vec<ObjectIdentity>>,
    _pin: Arc<Pin>,
}
impl Root {
    pub(super) fn belongs_to(&self, registry: &Arc<Registry>) -> bool {
        self._pin
            .registry
            .upgrade()
            .is_some_and(|owner| Arc::ptr_eq(&owner, registry))
    }

    pub(crate) fn matches_manifest(&self, manifest: &ObjectIdentity) -> bool {
        &self.object == manifest
    }

    /// The bootstrap authority pins identity before remote bytes are read.
    /// Authenticate those bytes before using their outgoing references as proof.
    pub(crate) fn authenticate(&self, bytes: &[u8]) -> Result<(), EngineError> {
        if bytes.len() as u64 != self.object.length
            || object_store::digest(bytes) != self.object.sha256
        {
            return Err(failure::corrupt("root capability manifest identity"));
        }
        let children = edges::manifest(bytes)?;
        if let Some(old) = self.children.get() {
            if old != &children {
                return Err(failure::corrupt("root edges changed"));
            }
        } else {
            let _ = self.children.set(children);
        }
        Ok(())
    }

    pub(super) fn children(&self) -> Result<&[ObjectIdentity], EngineError> {
        self.children
            .get()
            .map(Vec::as_slice)
            .ok_or_else(|| failure::corrupt("unauthenticated root edges"))
    }
}

/// An accepted attempt keeps its key closed and its completion capacity until
/// its durable result is confirmed. It never creates a permanent tombstone.
#[must_use]
pub(crate) struct Reservation {
    registry: Arc<Registry>,
    object: ListedObject,
    pub lease: Arc<Lease>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let removed = self
            .registry
            .state
            .lock()
            .ok()
            .and_then(|mut state| state.retiring.remove(self.object.key.as_str()));
        drop(removed);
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

    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.changed.notified()
    }

    pub(super) fn check_healthy(&self) -> Result<(), EngineError> {
        drop(self.state.lock().map_err(poisoned)?);
        Ok(())
    }

    pub(super) fn reserve_proof(
        &self,
        compaction: bool,
        bytes: u64,
        phase: &'static str,
    ) -> Result<Lease, EngineError> {
        self.ledger.reserve(
            &mut self.ledger.lock(),
            vec![Claim::global(
                "GC construction proof",
                bytes,
                if compaction {
                    self.limits.scan_bytes / 2
                } else {
                    self.limits.scan_bytes
                },
            )],
            phase,
        )
    }

    pub(super) fn protect(
        self: &Arc<Self>,
        protection: Protection,
    ) -> Result<Arc<Pin>, EngineError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        let key = match &protection {
            Protection::Root(o) => o.key.as_str(),
            Protection::Prefix(p) | Protection::Key(p) => p,
        };
        if state.retiring.contains_key(key)
            || matches!(&protection, Protection::Prefix(prefix) if state.retiring.keys().any(|key| key.starts_with(prefix)))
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
        state.epoch = state.epoch.saturating_add(1);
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

    /// The authority module alone issues BootstrapRoot after confirmed creation
    /// or fencing. No bare identity API exists on the production path.
    pub(crate) fn bootstrap(
        self: &Arc<Self>,
        authority: &BootstrapRoot,
    ) -> Result<Arc<Root>, EngineError> {
        let object = authority.object().clone();
        if !object.key.as_str().starts_with("rust-v1/")
            && self.state.lock().map_err(poisoned)?.ready
        {
            return Err(failure::corrupt(
                "bootstrap requires deletion-disabled recovery",
            ));
        }
        let pin = self.protect(Protection::Root(Arc::new(object.clone())))?;
        let children = OnceLock::new();
        if object.key.as_str().starts_with("rust-v1/") {
            // Initial C=0 manifests have no external owning references. The
            // authority module validates the empty initial manifest on reopen.
            let _ = children.set(Vec::new());
        }
        Ok(Arc::new(Root {
            object,
            children,
            _pin: pin,
        }))
    }

    pub(super) fn constructed(
        self: &Arc<Self>,
        object: ObjectIdentity,
        children: Vec<ObjectIdentity>,
    ) -> Result<Arc<Root>, EngineError> {
        let pin = self.protect(Protection::Root(Arc::new(object.clone())))?;
        Ok(Arc::new(Root {
            object,
            children: OnceLock::from(children),
            _pin: pin,
        }))
    }

    pub(crate) fn epoch_matches(&self, epoch: u64) -> Result<bool, EngineError> {
        Ok(self.state.lock().map_err(poisoned)?.epoch_matches(epoch))
    }

    pub(crate) fn discovery_protection(
        &self,
        object: &ListedObject,
        epoch: u64,
    ) -> Result<DiscoveryProtection, EngineError> {
        let state = self.state.lock().map_err(poisoned)?;
        Ok(if !state.epoch_matches(epoch) {
            DiscoveryProtection::Stale
        } else if state.retiring.contains_key(object.key.as_str()) || state.pinned(object) {
            DiscoveryProtection::Protected
        } else {
            DiscoveryProtection::Unprotected
        })
    }

    pub(crate) fn reserve_retirement(
        self: &Arc<Self>,
        object: &ListedObject,
        epoch: u64,
    ) -> Result<RetirementReservation, EngineError> {
        // One bounded single-object request/response plus its exact identity.
        let bytes = object.key.as_str().len() as u64 + object.version.0.len() as u64 + 512 + 16384;
        let lease = Arc::new(self.ledger.reserve(
            &mut self.ledger.lock(),
            vec![Claim::global(
                "GC retirement metadata",
                bytes,
                self.limits.request_bytes,
            )],
            "GC retirement",
        )?);
        let owned = object.clone();
        let mut state = self.state.lock().map_err(poisoned)?;
        // Linearizes against all root and output admission. A stale graph
        // capture cannot authorize even a previously discovered candidate.
        if !state.epoch_matches(epoch) {
            return Ok(RetirementReservation::Stale);
        }
        if state.pinned(object) {
            return Ok(RetirementReservation::Protected);
        }
        if state.retiring.contains_key(object.key.as_str()) {
            return Err(failure::corrupt("duplicate retirement owner"));
        }
        state.retiring.insert(object.key.as_str().into(), owned);
        drop(state);
        Ok(RetirementReservation::Reserved(Reservation {
            registry: self.clone(),
            object: object.clone(),
            lease,
        }))
    }

    pub(crate) fn authority(
        self: &Arc<Self>,
        history: &crate::common::identity::TableHistory,
        root: &Root,
    ) -> Result<(), EngineError> {
        if !root.belongs_to(self) {
            return Err(crate::domain::failure::corrupt("foreign root authority"));
        }
        let key = authority_key(history);
        let object = Arc::new(root.object.clone());
        let mut state = self.state.lock().map_err(poisoned)?;
        let previous = state.authorities.insert(key, object);
        state.epoch = state.epoch.saturating_add(1);
        drop(state);
        drop(previous);
        self.changed.notify_one();
        Ok(())
    }

    /// Only a drained, definitively rejected CREATE can release its bootstrap.
    pub(crate) fn withdraw_bootstrap(
        &self,
        history: &crate::common::identity::TableHistory,
        manifest: &ObjectIdentity,
    ) -> Result<(), EngineError> {
        let key = authority_key(history);
        let mut state = self.state.lock().map_err(poisoned)?;
        if !manifest.key.as_str().starts_with("rust-v1/")
            || state.authorities.get(&key).map(Arc::as_ref) != Some(manifest)
        {
            return Err(failure::corrupt("bootstrap authority changed"));
        }
        let previous = state.authorities.remove(&key);
        state.epoch = state.epoch.saturating_add(1);
        drop(state);
        drop(previous);
        self.changed.notify_one();
        Ok(())
    }

    /// Prepare all owned metadata before acquiring the publication locks.
    pub(crate) fn prepare_authority(
        self: &Arc<Self>,
        current: &crate::authority::Current,
        root: Option<&Root>,
    ) -> Result<PreparedAuthority, EngineError> {
        if current.index_format.is_some() {
            let root = root.ok_or_else(|| failure::corrupt("missing analytics capability"))?;
            if !root.belongs_to(self) || !root.matches_manifest(&current.manifest) {
                return Err(failure::corrupt(
                    "foreign or mismatched analytics authority",
                ));
            }
        } else if root.is_some() {
            return Err(failure::corrupt(
                "legacy authority has analytics capability",
            ));
        }
        let key = authority_key(&current.history);
        if !self
            .state
            .lock()
            .map_err(poisoned)?
            .authorities
            .contains_key(&key)
        {
            return Err(failure::corrupt("missing authority slot"));
        }
        Ok(PreparedAuthority {
            key,
            object: Arc::new(current.manifest.clone()),
        })
    }

    /// Last fallible step. Only an existing, unchanged parent can transfer.
    pub(crate) fn transfer<T>(
        &self,
        prepared: &PreparedAuthority,
        parent: &ObjectIdentity,
        commit: impl FnOnce() -> T,
    ) -> Result<(Arc<ObjectIdentity>, T), EngineError> {
        let mut state = self.state.lock().map_err(poisoned)?;
        let slot = state
            .authorities
            .get_mut(&prepared.key)
            .filter(|v| v.as_ref() == parent)
            .ok_or_else(|| failure::corrupt("authority parent changed"))?;
        let retired = std::mem::replace(slot, prepared.object.clone());
        state.epoch = state.epoch.saturating_add(1);
        Ok((retired, commit()))
    }

    pub(crate) fn notify_transfer(&self) {
        self.changed.notify_one();
    }

    /// Called only after Catalog recovery registered every managed history.
    pub(crate) fn recovered(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.ready = true;
        }
    }

    /// Catalog retirement and local-owner drain have both completed.
    pub(crate) fn retired(&self, history: &crate::common::identity::TableHistory) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.authorities.remove(&authority_key(history));
        state.epoch = state.epoch.saturating_add(1);
        drop(state);
        self.changed.notify_one();
    }
}
pub(crate) struct Capture {
    pub(crate) epoch: u64,
    pub(crate) roots: BTreeMap<String, ObjectIdentity>,
    pub(crate) heads: BTreeMap<String, ObjectIdentity>,
}
enum Captured {
    Head(Arc<ObjectIdentity>),
    Pin(Arc<ObjectIdentity>),
}
impl Registry {
    pub(crate) fn capture(&self) -> Result<Capture, EngineError> {
        for _ in 0..3 {
            let count = {
                let state = self.state.lock().map_err(poisoned)?;
                state.authorities.len().saturating_add(state.pins.len())
            };
            failure::bound(
                "GC capture handles",
                count as u64,
                self.limits.max_objects as u64,
            )?;
            let mut captured = Vec::with_capacity(count);
            let epoch;
            {
                let state = self.state.lock().map_err(poisoned)?;
                epoch = state.epoch;
                if state.authorities.len().saturating_add(state.pins.len()) > captured.capacity() {
                    continue;
                }
                let mut bytes = 0u64;
                for object in state.authorities.values() {
                    bytes = bytes.saturating_add(identity_bytes(object) + 256);
                    captured.push(Captured::Head(object.clone()));
                }
                for pin in state.pins.values() {
                    if let Protection::Root(object) = pin {
                        bytes = bytes.saturating_add(identity_bytes(object) + 256);
                        captured.push(Captured::Pin(object.clone()));
                    }
                }
                failure::bound("GC root capture", bytes, self.limits.scan_bytes / 4)?;
            }
            let mut roots = BTreeMap::new();
            let mut heads = BTreeMap::new();
            for captured in captured {
                let object = match captured {
                    Captured::Head(object) => {
                        if object.key.as_str().starts_with("rust-analytics-1/") {
                            heads.insert(object.key.as_str().to_owned(), object.as_ref().clone());
                        }
                        object
                    }
                    Captured::Pin(object) => object,
                };
                if object.key.as_str().starts_with("rust-analytics-1/")
                    && let Some(old) =
                        roots.insert(object.key.as_str().to_owned(), object.as_ref().clone())
                    && old != *object
                {
                    return Err(failure::corrupt("captured root identity conflict"));
                }
            }
            return Ok(Capture {
                epoch,
                roots,
                heads,
            });
        }
        Err(EngineError::ResourceExhausted {
            resource: "GC root capture changed",
        })
    }
}

fn identity_bytes(object: &ObjectIdentity) -> u64 {
    object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256
}
#[cfg(test)]
mod output_tests;
#[cfg(test)]
mod provenance_tests;

#[cfg(test)]
impl Registry {
    pub(crate) fn test_authorities(&self) -> usize {
        self.state.lock().unwrap().authorities.len()
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.state.lock().unwrap().epoch
    }

    pub(crate) fn retirement_count(&self) -> usize {
        self.state.lock().unwrap().retiring.len()
    }

    pub(crate) fn constructed_for_test(
        self: &Arc<Self>,
        object: ObjectIdentity,
        children: Vec<ObjectIdentity>,
    ) -> Result<Arc<Root>, EngineError> {
        self.constructed(object, children)
    }
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_gc_proofs_leave_checkpoint_capacity() {
    let limits = crate::common::config::GcConfig::default();
    let half = limits.scan_bytes / 2;
    let ledger = Arc::new(crate::resources::Ledger::default());
    let registry = Registry::with_ledger(ledger.clone(), limits);
    let parked = registry.reserve_proof(true, half, "test").unwrap();
    assert!(registry.reserve_proof(true, 1, "test").is_err());
    let cut = registry.reserve_proof(false, half, "test").unwrap();
    drop((parked, cut));
    assert_eq!(ledger.used("GC construction proof"), 0);
}
