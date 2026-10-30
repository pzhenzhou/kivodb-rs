//! Conditional GC control publication with retained original request identity.
//! The caller owns exclusive database access and authenticates snapshot roots.
//! Confirmation here proves metadata durability, not object deletion authority.
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::catalog::{CatalogError, MetadataObjects, persistence};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::object_store::{
    self, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ReadTarget, WriteCondition,
};

const CURRENT: &str = "rust-analytics-1/gc/CURRENT.json";
const FORMAT: &str = "kivodb.gc-current/1";

/// GC revisions are independent of table revisions and generations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GcRevision(#[serde(with = "decimal")] u64);
impl GcRevision {
    pub(super) fn next(parent: Option<&ConfirmedRoot>) -> Result<Self, EngineError> {
        parent
            .map_or(0, |root| root.revision().value())
            .checked_add(1)
            .map(Self)
            .ok_or(EngineError::ResourceExhausted {
                resource: "GC revision",
            })
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    format: String,
    database: String,
    fence: String,
    revision: GcRevision,
    snapshot: ObjectIdentity,
}
impl Root {
    fn validate(&self, database: &str) -> Result<(), EngineError> {
        if self.format != FORMAT {
            return Err(EngineError::Unsupported {
                operation: "GC control format",
            });
        }
        if self.database != database
            || database.is_empty()
            || database.len() > 256
            || self.fence.is_empty()
            || self.fence.len() > 256
            || self.revision.0 == 0
            || !self
                .snapshot
                .key
                .as_str()
                .starts_with("rust-analytics-1/gc/snapshot/")
            || self.snapshot.version.0.is_empty()
            || self.snapshot.version.0.len() > 4096
            || self.snapshot.length == 0
        {
            return Err(failure::corrupt("GC control identity"));
        }
        Ok(())
    }
}

/// A confirmed CURRENT and its exact condition token. Loading a root does not
/// authorize deletion: startup must still fence it and rebuild protection.
#[derive(Clone, Debug)]
pub struct ConfirmedRoot {
    root: Root,
    identity: ObjectIdentity,
}
impl ConfirmedRoot {
    pub fn database(&self) -> &str {
        &self.root.database
    }

    pub fn revision(&self) -> GcRevision {
        self.root.revision
    }

    pub fn snapshot(&self) -> &ObjectIdentity {
        &self.root.snapshot
    }

    pub fn fence(&self) -> &str {
        &self.root.fence
    }
}

/// Read existing state. NotFound stays an error; recovery must not silently
/// initialize an empty collector after metadata loss.
pub async fn load<S: MetadataObjects>(
    objects: &S,
    database: &str,
    max_bytes: usize,
    deadline: Instant,
) -> Result<ConfirmedRoot, EngineError> {
    let key = ObjectKey::new(CURRENT)?;
    let object =
        tokio::time::timeout_at(deadline, objects.read(ReadTarget::Latest(key), max_bytes))
            .await
            .map_err(|_| EngineError::MaintenanceDeadline {
                phase: "GC control read",
            })??;
    decode(object, database, max_bytes)
}

fn decode(object: Object, database: &str, max_bytes: usize) -> Result<ConfirmedRoot, EngineError> {
    if object.bytes.len() > max_bytes {
        return Err(EngineError::ResourceExhausted {
            resource: "GC control bytes",
        });
    }
    if object.identity.key.as_str() != CURRENT
        || object.identity.version.0.is_empty()
        || object.identity.version.0.len() > 4096
        || object.identity.length != object.bytes.len() as u64
        || object.identity.sha256 != object_store::digest(object.bytes.as_slice())
    {
        return Err(failure::corrupt("GC control response identity"));
    }
    #[derive(Deserialize)]
    struct Header {
        format: String,
    }
    let header: Header =
        persistence::decode(object.bytes.as_slice(), max_bytes).map_err(metadata_error)?;
    if header.format != FORMAT {
        return Err(EngineError::Unsupported {
            operation: "GC control format",
        });
    }
    let root: Root =
        persistence::decode(object.bytes.as_slice(), max_bytes).map_err(metadata_error)?;
    root.validate(database)?;
    Ok(ConfirmedRoot {
        root,
        identity: object.identity,
    })
}
fn metadata_error(error: CatalogError) -> EngineError {
    match error {
        CatalogError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "GC control bytes",
        },
        error => failure::corrupt(error),
    }
}

/// One original conditional request. A cancelled observer leaves its task and
/// charged buffers here. The service owner must retain this value and call
/// `finish` again. It cannot replace it with another proposal after uncertainty.
#[must_use]
pub struct Publication<S: MetadataObjects> {
    objects: Arc<S>,
    root: Root,
    bytes: ObjectBytes,
    digest: [u8; 32],
    condition: WriteCondition,
    parent: Option<ObjectIdentity>,
    active: Option<JoinHandle<Result<ObjectIdentity, ObjectError>>>,
    uncertain: bool,
    confirmed: Option<ConfirmedRoot>,
    max_bytes: usize,
    lease: Arc<dyn Send + Sync>,
}
impl<S: MetadataObjects> Publication<S> {
    /// Explicit initialization uses IfAbsent. Replacement uses the exact loaded
    /// version. The supplied fence must come from exclusive process ownership;
    /// a CURRENT CAS alone does not fence data DELETE operations.
    pub fn prepare(
        objects: Arc<S>,
        parent: Option<&ConfirmedRoot>,
        database: String,
        fence: String,
        snapshot: ObjectIdentity,
        max_bytes: usize,
        lease: Arc<dyn Send + Sync>,
    ) -> Result<Self, EngineError> {
        if let Some(parent) = parent {
            parent.root.validate(&database)?;
        }
        let revision = parent
            .map_or(0, |parent| parent.root.revision.0)
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted {
                resource: "GC revision",
            })?;
        let root = Root {
            format: FORMAT.into(),
            database,
            fence,
            revision: GcRevision(revision),
            snapshot,
        };
        root.validate(&root.database)?;
        let bytes = persistence::encode(&root, max_bytes).map_err(metadata_error)?;
        let digest = object_store::digest(bytes.as_slice());
        Ok(Self {
            objects,
            root,
            bytes,
            digest,
            condition: parent.map_or(WriteCondition::IfAbsent, |parent| {
                WriteCondition::IfVersion(parent.identity.version.clone())
            }),
            parent: parent.map(|parent| parent.identity.clone()),
            active: None,
            uncertain: false,
            confirmed: None,
            max_bytes,
            lease,
        })
    }

    /// One bounded resolution/dispatch attempt. Callers own retry count and
    /// total retry duration. No DELETE may depend on this proposal until Ok.
    pub async fn finish(&mut self, deadline: Instant) -> Result<ConfirmedRoot, EngineError> {
        if let Some(confirmed) = &self.confirmed {
            return Ok(confirmed.clone());
        }
        if self.active.is_none() && self.uncertain {
            match load(
                self.objects.as_ref(),
                &self.root.database,
                self.max_bytes,
                deadline,
            )
            .await
            {
                Ok(observed)
                    if observed.root == self.root && observed.identity.sha256 == self.digest =>
                {
                    self.confirmed = Some(observed.clone());
                    return Ok(observed);
                }
                Ok(observed) if self.parent.as_ref() == Some(&observed.identity) => {}
                Ok(_) => {
                    return Err(EngineError::Conflict {
                        reason: "GC control changed during unresolved publication".into(),
                    });
                }
                Err(EngineError::Object(ObjectError::NotFound)) if self.parent.is_none() => {}
                Err(error) => return Err(error),
            }
        }
        if self.active.is_none() {
            if Instant::now() >= deadline {
                return Err(EngineError::MaintenanceDeadline {
                    phase: "GC control dispatch",
                });
            }
            let objects = self.objects.clone();
            let bytes = self.bytes.clone();
            let condition = self.condition.clone();
            let lease = self.lease.clone();
            let key = ObjectKey::new(CURRENT)?;
            // The owner records uncertainty before dispatch, including observer cancellation.
            self.uncertain = true;
            self.active = Some(tokio::spawn(async move {
                let _lease = lease;
                objects.put(key, bytes, condition).await
            }));
        }
        let active = self
            .active
            .as_mut()
            .expect("dispatch installs the owned task");
        let result = tokio::time::timeout_at(deadline, active)
            .await
            .map_err(|_| {
                EngineError::Object(ObjectError::OutcomeUnknown("GC control deadline".into()))
            })?;
        self.active = None;
        let identity = result.map_err(|error| EngineError::ComponentFailed {
            component: "GC control publisher",
            reason: error.to_string(),
        })??;
        if identity.key.as_str() != CURRENT
            || identity.length != self.bytes.len() as u64
            || identity.sha256 != self.digest
            || identity.version.0.is_empty()
            || identity.version.0.len() > 4096
        {
            return Err(failure::corrupt("GC control write receipt"));
        }
        let confirmed = ConfirmedRoot {
            root: self.root.clone(),
            identity,
        };
        self.confirmed = Some(confirmed.clone());
        Ok(confirmed)
    }

    /// Join locally accepted work before shutdown. Unknown remote outcomes
    /// remain errors; the caller retains responsibility and cannot report a
    /// successful Close until finish resolves the original publication.
    pub async fn join(&mut self) -> Result<(), EngineError> {
        if let Some(active) = self.active.as_mut() {
            let result = active.await;
            self.active = None;
            // Resolution re-reads CURRENT even for a successful receipt.
            result.map_err(|error| EngineError::ComponentFailed {
                component: "GC control publisher",
                reason: error.to_string(),
            })??;
        }
        if self.uncertain && self.confirmed.is_none() {
            return Err(ObjectError::OutcomeUnknown("GC control needs resolution".into()).into());
        }
        Ok(())
    }
}

pub(super) mod decimal {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.is_empty()
            || (value.len() > 1 && value.starts_with('0'))
            || !value.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(serde::de::Error::custom("noncanonical GC revision"));
        }
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests;
