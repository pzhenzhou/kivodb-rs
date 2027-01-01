//! Single-writer object protection. Listing is discovery, never deletion proof.
mod accounting;
mod artifact;
mod collector;
pub mod control;
mod discovery;

pub(crate) use crate::format::references as edges;
mod graph;

pub(crate) mod owner;

mod source;
mod transaction;

pub mod snapshot;
pub mod sweep;

use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::control::ControlError;
use crate::object_store::{MaintenanceObjects, ObjectIdentity};
use crate::resources::Retained;

/// The source authenticates outgoing references of exactly one immutable
/// object. A data object may have no children; unavailable readers return an
/// error. All pages of a referenced pack remain protected as one S3 object.
pub struct GraphRequest {
    pub object: ObjectIdentity,
    pub max_children: usize,
    pub output_bytes: u64,
    pub deadline: tokio::time::Instant,
    pub lease: Retained,
}
pub trait GraphSource: Send + Sync {
    #[cfg(test)]
    fn inspect(&self) -> Option<ObjectIdentity> {
        None
    }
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
#[derive(Default, Clone, Debug)]
pub struct GcReport {
    pub scanned: usize,
    pub candidates: usize,
    pub deleted: usize,
    pub epoch_changed: bool,
    #[cfg(test)]
    pub(crate) graph_and_work: Option<(bool, bool)>,
}

#[derive(Default)]
pub(crate) struct Client {
    sender: Mutex<Option<tokio::sync::mpsc::Sender<owner::Request>>>,
}
impl Client {
    pub(crate) async fn collect(
        &self,
        registry: &Registry,
        objects: Arc<dyn MaintenanceObjects>,
        graph: Arc<dyn GraphSource>,
        _config: crate::common::config::GcConfig,
        _lease: Retained,
    ) -> Result<GcReport, EngineError> {
        if !graph.available() {
            return Err(EngineError::Unsupported {
                operation: "GC graph reader",
            });
        }
        registry.check_ready()?;
        let sender =
            self.sender
                .lock()
                .map_err(poisoned)?
                .clone()
                .ok_or(EngineError::Unsupported {
                    operation: "durable GC owner",
                })?;
        let (send, receive) = tokio::sync::oneshot::channel();
        sender
            .try_send(owner::Request {
                objects,
                completion: send,
                #[cfg(test)]
                inspect: graph.inspect(),
            })
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "GC request queue",
            })?;
        receive
            .await
            .map_err(crate::domain::failure::worker_error)?
    }
}

pub(crate) use crate::protection::{Registry, Reservation, poisoned};

/// Map a GC control-object codec outcome. `resource` names the bounded bytes.
pub(crate) fn metadata_error(resource: &'static str, error: ControlError) -> EngineError {
    match error {
        ControlError::ResourceExhausted => EngineError::ResourceExhausted { resource },
        error => failure::corrupt(error),
    }
}
