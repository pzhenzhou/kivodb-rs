//! Root capabilities issued by fenced recovery or verified construction.
use std::sync::{Arc, OnceLock};

use super::{Pin, Protection, Registry, edges};
use crate::authority::BootstrapRoot;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::{self, ObjectIdentity};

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

    pub(crate) fn object(&self) -> &ObjectIdentity {
        &self.object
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
impl Registry {
    /// The authority module alone issues BootstrapRoot after confirmed creation
    /// or fencing. No bare identity API exists on the production path.
    pub(crate) fn bootstrap(
        self: &Arc<Self>,
        authority: &BootstrapRoot,
    ) -> Result<Arc<Root>, EngineError> {
        let object = authority.object().clone();
        if !object.key.as_str().starts_with("rust-v1/")
            && self.state.lock().map_err(super::output::poisoned)?.ready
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
}
