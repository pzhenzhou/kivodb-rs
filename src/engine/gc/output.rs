//! Fresh producer identities and protection retained by actual upload owners.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::{Pin, Protection, Registry};
use crate::api::EngineError;
use crate::common::identity;
use crate::object_store::{ObjectBytes, ObjectKey};
use crate::storage::analytics::PACK_KEY_PREFIX;

/// One producer's namespace. Only this owner can allocate its pack keys.
/// Clones share protection; callers cannot recreate it from a saved string.
#[must_use]
pub(crate) struct Output {
    publication: String,
    pub(super) registry: Arc<Registry>,
    pub(super) evidence: Mutex<Option<super::provenance::Evidence>>,
    _prefix_pin: Arc<Pin>,
    // No registry lock is held with this lock. Pins are acquired first, then
    // inserted. The temporary pin protects the key during that handoff.
    packs: Mutex<BTreeMap<String, Arc<Pin>>>,
}

impl Registry {
    pub(crate) fn output(self: &Arc<Self>) -> Result<Arc<Output>, EngineError> {
        let publication = identity::fresh_id();
        let prefix = format!("rust-analytics-1/checkpoint/{publication}/");
        let pin = self.protect(Protection::Prefix(prefix.clone()))?;
        Ok(Arc::new(Output {
            publication,
            registry: self.clone(),
            evidence: Mutex::new(Some(super::provenance::Evidence::default())),
            _prefix_pin: pin,
            packs: Mutex::new(BTreeMap::new()),
        }))
    }
}

impl Output {
    /// Transport clones retain protection even after the publication observer
    /// ends. The wrapper shares the original bytes without copying or hashing.
    pub(crate) fn hold_bytes(
        self: &Arc<Self>,
        bytes: ObjectBytes,
    ) -> Result<ObjectBytes, EngineError> {
        let length = bytes.len();
        Ok(ObjectBytes::from_bytes(
            bytes::Bytes::from_owner(ProtectedBytes {
                bytes,
                _output: self.clone(),
            }),
            length,
        )?)
    }

    pub(crate) fn publication(&self) -> &str {
        &self.publication
    }

    /// Allocate and protect before admitting encoding or upload. Retry owners
    /// retain the returned key; they do not allocate another key on retry.
    pub(crate) fn new_pack(&self) -> Result<ObjectKey, EngineError> {
        let key = ObjectKey::new(format!("{PACK_KEY_PREFIX}{}", identity::fresh_id()))?;
        let pin = self
            .registry
            .protect(Protection::Key(key.as_str().into()))?;
        self.packs
            .lock()
            .map_err(poisoned)?
            .insert(key.as_str().into(), pin);
        Ok(key)
    }

    /// A saved key alone is insufficient upload authority. This check requires
    /// the original live producer and rejects keys owned by another producer.
    pub(crate) fn check_key(&self, key: &ObjectKey) -> Result<(), EngineError> {
        drop(self.registry.state.lock().map_err(poisoned)?);
        let own_prefix = key
            .as_str()
            .strip_prefix("rust-analytics-1/checkpoint/")
            .and_then(|suffix| suffix.strip_prefix(&self.publication))
            .is_some_and(|suffix| suffix.starts_with('/'));
        if own_prefix
            || self
                .packs
                .lock()
                .map_err(poisoned)?
                .contains_key(key.as_str())
        {
            Ok(())
        } else {
            Err(EngineError::Conflict {
                reason: "upload key is outside its output capability".into(),
            })
        }
    }
}

pub(super) fn poisoned<T>(_: PoisonError<T>) -> EngineError {
    EngineError::ComponentFailed {
        component: "GC protection",
        reason: "poisoned registry or output owner".into(),
    }
}

struct ProtectedBytes {
    bytes: ObjectBytes,
    _output: Arc<Output>,
}
impl AsRef<[u8]> for ProtectedBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl std::fmt::Debug for Output {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Output")
            .field("publication", &self.publication)
            .finish_non_exhaustive()
    }
}
