//! The registry linearization point for a durable deletion intent.
use std::sync::Arc;

use super::{Protection, Registry, output};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::ListedObject;
use crate::resources::{Claim, Lease};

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
    pub(crate) fn reserve_retirement(
        self: &Arc<Self>,
        object: &ListedObject,
        epoch: u64,
    ) -> Result<Option<Reservation>, EngineError> {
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
        let mut state = self.state.lock().map_err(output::poisoned)?;
        // Linearizes against all root and output admission. A stale graph
        // capture cannot authorize even a previously discovered candidate.
        if epoch == u64::MAX || state.epoch != epoch {
            return Ok(None);
        }
        if state.pins.values().any(|pin| match pin {
            Protection::Root(root) => root.key == object.key,
            Protection::Key(key) => key == object.key.as_str(),
            Protection::Prefix(prefix) => object.key.as_str().starts_with(prefix),
        }) {
            return Ok(None);
        }
        if state.retiring.contains_key(object.key.as_str()) {
            return Err(failure::corrupt("duplicate retirement owner"));
        }
        state.retiring.insert(object.key.as_str().into(), owned);
        drop(state);
        Ok(Some(Reservation {
            registry: self.clone(),
            object: object.clone(),
            lease,
        }))
    }
}
