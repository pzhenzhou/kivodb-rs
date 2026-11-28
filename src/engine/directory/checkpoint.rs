//! Exact-directory checkpoint construction and backend-specific persistence.
//! The caller owns uploads and publication. This module owns representation,
//! rewrite selection, retained children, and local installation.
use std::any::Any;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use super::bbtree::{BbtreeDirectory, ExactResources, persist};
use super::{DirectorySnapshot, ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::key::EncodedKey;
use crate::format::ObjectRef;

pub(crate) struct Build {
    base: BbtreeDirectory,
    generation: Generation,
    parent: Generation,
    mutations: Vec<ExactMutation>,
}
impl Build {
    pub(crate) fn capture(
        previous: &DirectorySnapshot,
        changes: &BTreeMap<Vec<u8>, Option<ExactLocation>>,
        path: PathBuf,
        resources: Arc<ExactResources>,
    ) -> Result<Self, EngineError> {
        let generation = Generation(
            previous
                .generation
                .checked_add(1)
                .ok_or_else(|| failure::corrupt("PK generation exhausted"))?,
        );
        let parent = Generation(previous.generation);
        let mut mutations = Vec::with_capacity(changes.len());
        for (key, value) in changes {
            mutations.push(ExactMutation {
                key: EncodedKey::from_record(key)?,
                value: value.clone(),
            });
        }
        let base = match &previous.exact {
            Some(base) => (base.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .ok_or(EngineError::Unsupported {
                    operation: "checkpoint exact backend",
                })?
                .clone(),
            None if previous.checkpoint == 0 => {
                BbtreeDirectory::empty(previous.identity.clone(), parent, path, resources)
            }
            None => {
                return Err(EngineError::Unsupported {
                    operation: "checkpoint requires recovered PK directory",
                });
            }
        };
        Ok(Self {
            base,
            generation,
            parent,
            mutations,
        })
    }

    pub(crate) fn prepare(
        self,
        cached: Option<Arc<PendingVersion>>,
        requested: bool,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> Result<(Arc<PendingVersion>, Vec<u8>), EngineError> {
        let Self {
            base,
            generation,
            parent,
            mutations,
        } = self;
        let identity = base.identity().clone();
        let delta = persist::delta(&identity, parent, generation, checkpoint, &mutations, caps)?;
        let directory = if let Some(cached) = cached {
            cached
        } else {
            let over_download =
                base.recovery_bytes().saturating_add(delta.len() as u64) > persist::RECOVERY_BYTES;
            let candidate = if over_download || requested {
                base.rewrite_updated(generation, &mutations)?.directory
            } else {
                match base.batch_upsert(generation, &mutations) {
                    Ok(directory) => (directory.as_ref() as &dyn Any)
                        .downcast_ref::<BbtreeDirectory>()
                        .ok_or_else(|| failure::corrupt("PK update backend changed"))?
                        .clone(),
                    Err(EngineError::ReservationRejected(rejection))
                        if rejection.dimension == "exact memory layers"
                            && rejection.history.as_ref() == Some(&identity) =>
                    {
                        base.rewrite_updated(generation, &mutations)?.directory
                    }
                    Err(error) => return Err(error),
                }
            };
            Arc::new(PendingVersion(candidate))
        };
        Ok((directory, delta))
    }
}

#[derive(Clone)]
pub(crate) struct PendingVersion(BbtreeDirectory);
impl PendingVersion {
    pub(crate) fn requires_snapshot(&self) -> bool {
        self.0.layer_counts() == (0, 0)
    }

    pub(crate) fn shard_payload(&self, index: usize) -> &[u8] {
        self.0.shard_payload(index)
    }

    pub(crate) fn shard_objects(&self) -> impl Iterator<Item = (usize, Option<Arc<ObjectRef>>)> {
        self.0.shard_objects()
    }

    pub(crate) fn bind_shards(&mut self, objects: Vec<Arc<ObjectRef>>) -> Result<(), EngineError> {
        self.0.bind_shards(objects)
    }

    pub(crate) fn snapshot_bytes(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, EngineError> {
        self.0.snapshot_bytes(checkpoint, caps)
    }

    pub(crate) fn snapshot_children(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.0.snapshot_children()
    }

    pub(crate) fn snapshot_uploaded(&mut self, index: Arc<ObjectRef>, delta: Arc<ObjectRef>) {
        self.0.snapshot_uploaded(index, delta);
    }

    pub(crate) fn delta_uploaded(&mut self, delta: Arc<ObjectRef>) {
        self.0.delta_uploaded(delta);
    }

    pub(crate) fn finish(
        self,
        previous: &DirectorySnapshot,
        mut retire: impl FnMut(&ObjectRef) -> Result<(), EngineError>,
    ) -> Result<Completed, EngineError> {
        failure::bound(
            "PK recovery download",
            self.0.recovery_bytes(),
            persist::RECOVERY_BYTES,
        )?;
        if let Some(previous) = &previous.exact {
            let previous = (previous.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .ok_or_else(|| failure::corrupt("PK checkpoint backend changed"))?;
            let retained = self
                .0
                .remote_references()
                .map(|object| object.key())
                .collect::<std::collections::HashSet<_>>();
            for object in previous.remote_references() {
                if !retained.contains(object.key()) {
                    retire(object)?;
                }
            }
        }
        Ok(Completed { directory: self.0 })
    }
}
/// Confirmed artifact references awaiting the caller's manifest publication.
pub(crate) struct Completed {
    directory: BbtreeDirectory,
}
impl Completed {
    pub(crate) fn metadata(&self) -> &persist::Remote {
        self.directory.remote_metadata()
    }

    pub(crate) fn into_version(self) -> Arc<dyn ExactDirectory> {
        Arc::new(self.directory)
    }
}

pub(crate) fn fully_rewritten(directory: &dyn ExactDirectory) -> bool {
    (directory as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .is_some_and(|directory| directory.layer_counts() == (0, 0))
}
/// Validate the backend before the caller waits for its blocking-work permit.
pub(crate) fn installation(
    directory: &dyn ExactDirectory,
) -> Result<impl FnOnce() -> Result<(), EngineError> + Send + 'static, EngineError> {
    let directory = (directory as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .ok_or_else(|| failure::corrupt("installed exact backend"))?
        .clone();
    Ok(move || directory.install_local())
}
pub(crate) fn base_snapshot(
    previous: &DirectorySnapshot,
) -> Result<Option<Arc<ObjectRef>>, EngineError> {
    previous
        .exact
        .as_ref()
        .map(|base| {
            (base.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .map(BbtreeDirectory::remote_snapshot)
                .ok_or_else(|| failure::corrupt("PK checkpoint backend changed"))
        })
        .transpose()
        .map(Option::flatten)
}
