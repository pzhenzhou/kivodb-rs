//! Single-writer object protection. Listing is discovery, never deletion proof.
mod accounting;
mod artifact;
mod collector;
pub mod control;
mod discovery;
mod retirement;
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
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use futures_util::future::BoxFuture;
pub(crate) use output::Output;

use crate::api::EngineError;
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectIdentity};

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
}
#[derive(Default)]
pub(crate) struct Registry {
    state: Mutex<State>,
    collector: Mutex<Option<tokio::sync::mpsc::Sender<owner::Request>>>,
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
            return Err(crate::checkpoint::corrupt("foreign root authority"));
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
        _config: crate::common::config::GcConfig,
        _lease: Arc<dyn Send + Sync>,
    ) -> Result<GcReport, EngineError> {
        if !graph.available() {
            return Err(EngineError::Unsupported {
                operation: "GC graph reader",
            });
        }
        self.check_ready()?;
        let sender = self
            .collector
            .lock()
            .map_err(output::poisoned)?
            .clone()
            .ok_or(EngineError::Unsupported {
                operation: "durable GC owner",
            })?;
        let (send, receive) = tokio::sync::oneshot::channel();
        sender
            .try_send(owner::Request {
                objects,
                completion: send,
            })
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "GC request queue",
            })?;
        receive.await.map_err(crate::checkpoint::worker_error)?
    }
}

fn identity_bytes(object: &ObjectIdentity) -> u64 {
    object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256
}
#[cfg(test)]
mod output_tests;
#[cfg(test)]
mod provenance_tests;
