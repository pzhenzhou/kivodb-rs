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
            let over_download = base
                .remote
                .recovery_bytes()
                .saturating_add(delta.len() as u64)
                > persist::RECOVERY_BYTES;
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
            Arc::new(candidate)
        };
        Ok((directory, delta))
    }
}

pub(crate) use super::bbtree::BbtreeDirectory as PendingVersion;
impl PendingVersion {
    pub(crate) fn requires_snapshot(&self) -> bool {
        self.layer_counts() == (0, 0)
    }

    pub(crate) fn snapshot_children(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.remote.shards.iter().map(|shard| &shard.object)
    }

    pub(crate) fn snapshot_uploaded(&mut self, index: Arc<ObjectRef>, delta: Arc<ObjectRef>) {
        self.remote.snapshot = Some(index);
        self.remote.snapshot_generation = self.generation().0;
        self.remote.deltas.clear();
        self.remote.covered_delta = Some(delta);
    }

    pub(crate) fn delta_uploaded(&mut self, delta: Arc<ObjectRef>) {
        self.remote.covered_delta = None;
        self.remote.deltas.push(delta);
    }

    pub(crate) fn finish(
        self,
        previous: &DirectorySnapshot,
        mut retire: impl FnMut(&ObjectRef) -> Result<(), EngineError>,
    ) -> Result<Completed, EngineError> {
        failure::bound(
            "PK recovery download",
            self.remote.recovery_bytes(),
            persist::RECOVERY_BYTES,
        )?;
        if let Some(previous) = &previous.exact {
            let previous = (previous.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .ok_or_else(|| failure::corrupt("PK checkpoint backend changed"))?;
            let retained = self
                .remote
                .references()
                .map(|object| object.key())
                .collect::<std::collections::HashSet<_>>();
            for object in previous.remote.references() {
                if !retained.contains(object.key()) {
                    retire(object)?;
                }
            }
        }
        Ok(Completed { directory: self })
    }
}
/// Confirmed artifact references awaiting the caller's manifest publication.
pub(crate) struct Completed {
    directory: BbtreeDirectory,
}
impl Completed {
    pub(crate) fn metadata(&self) -> &persist::Remote {
        &self.directory.remote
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
                .map(|directory| directory.remote.snapshot.clone())
                .ok_or_else(|| failure::corrupt("PK checkpoint backend changed"))
        })
        .transpose()
        .map(Option::flatten)
}

#[cfg(test)]
impl PendingVersion {
    pub(crate) fn remote_for_test(&self) -> &persist::Remote {
        &self.remote
    }
}
