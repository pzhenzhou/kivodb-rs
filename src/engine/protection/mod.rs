//! Pin ownership and retirement exclusion, independent of collector execution.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use crate::domain::error::EngineError;
use crate::domain::failure;
pub(crate) use crate::format::references as edges;
use crate::object_store::{ListedObject, ObjectIdentity};
pub(crate) mod output;
pub(crate) mod provenance;
pub(crate) mod retirement;
mod root;
pub(crate) use output::Output;
pub(crate) use root::Root;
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
}
#[derive(Default)]
pub(crate) struct Registry {
    state: Mutex<State>,
    pub(crate) ledger: Arc<crate::resources::Ledger>,
    limits: crate::common::config::GcConfig,
    pub(crate) changed: tokio::sync::Notify,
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

    pub(crate) fn authority(
        self: &Arc<Self>,
        history: &crate::common::identity::LogIdentity,
        root: &Root,
    ) -> Result<(), EngineError> {
        if !root.belongs_to(self) {
            return Err(crate::domain::failure::corrupt("foreign root authority"));
        }
        let key = format!("{}/{}", history.table_id, history.history_epoch);
        let object = Arc::new(root.object().clone());
        let mut state = self.state.lock().map_err(output::poisoned)?;
        let previous = state.authorities.insert(key, object);
        state.epoch = state.epoch.saturating_add(1);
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
            return Err(crate::domain::failure::corrupt(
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
        state.epoch = state.epoch.saturating_add(1);
        drop(state);
        drop(previous);
        self.changed.notify_one();
        Ok(())
    }

    /// Called only after Catalog recovery registered every managed history.
    pub(crate) fn recovered(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.ready = true;
        }
    }

    /// Catalog retirement and local-owner drain have both completed.
    pub(crate) fn retired(&self, history: &crate::common::identity::LogIdentity) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state
            .authorities
            .remove(&format!("{}/{}", history.table_id, history.history_epoch));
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
                let state = self.state.lock().map_err(output::poisoned)?;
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
                let state = self.state.lock().map_err(output::poisoned)?;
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
