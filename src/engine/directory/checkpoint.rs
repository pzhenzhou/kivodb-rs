//! Exact-directory checkpoint construction and backend-specific persistence.
//! The caller owns uploads and publication. This module owns representation,
//! rewrite selection, retained children, and local installation.
use std::any::Any;
use std::path::PathBuf;
use std::sync::Arc;

use super::bbtree::{BbtreeDirectory, ExactResources, persist};
use super::change_run::PkChangeRun;
use super::{DirectorySnapshot, ExactDirectory, Generation};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::ObjectRef;

/// Ranking only. A rollover may also result from memory pressure at freeze.
#[derive(Clone, Copy, Default)]
pub(crate) struct RelocationCost {
    replay: u64,
    snapshot: u64,
    requested: bool,
}

impl RelocationCost {
    pub(crate) fn capture(previous: &DirectorySnapshot, requested: bool) -> Self {
        let Some(base) = previous
            .exact
            .as_ref()
            .and_then(|base| (base.as_ref() as &dyn Any).downcast_ref::<BbtreeDirectory>())
        else {
            return Self::default();
        };
        let remote = base.remote_metadata();
        Self {
            replay: remote.replay_bytes(),
            snapshot: remote
                .recovery_bytes()
                .saturating_sub(remote.replay_bytes()),
            requested,
        }
    }

    pub(crate) fn bytes(self, delta: f64) -> f64 {
        if self.requested || self.replay as f64 + delta > persist::MAX_REPLAY_BYTES as f64 {
            // Before the first snapshot, retained deltas are the only size sample.
            delta
                + if self.snapshot == 0 {
                    self.replay
                } else {
                    self.snapshot
                } as f64
        } else {
            delta
        }
    }
}

#[cfg(test)]
pub(crate) enum Rollover {
    Recovery,
    Layers(Option<crate::common::identity::TableHistory>),
}

pub(crate) struct Build {
    base: BbtreeDirectory,
    generation: Generation,
    parent: Generation,
    mutations: PkChangeRun,
    files: Option<Arc<crate::format::zonemap::Snapshot>>,
}
impl Build {
    pub(crate) fn capture_run(
        previous: &DirectorySnapshot,
        mutations: PkChangeRun,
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
            files: previous.files.clone(),
        })
    }

    pub(crate) fn metadata(&self) -> &persist::Remote {
        self.base.remote_metadata()
    }

    pub(crate) fn prepare(
        self,
        cached: Option<Arc<PendingVersion>>,
        requested: bool,
        checkpoint: u64,
        caps: ArtifactCaps,
        checkpoint_reserve: u64,
        #[cfg(test)] fault: Option<Rollover>,
    ) -> Result<(Arc<PendingVersion>, Vec<u8>), EngineError> {
        let Self {
            base,
            generation,
            parent,
            mutations,
            files,
        } = self;
        let identity = base.identity().clone();
        let delta = persist::delta_stream(
            &identity,
            parent,
            generation,
            checkpoint,
            mutations.iter()?,
            caps,
        )?;
        let replay = base
            .remote_metadata()
            .replay_bytes()
            .saturating_add(delta.len() as u64);
        let limit = base.replay_limit();
        let directory = if let Some(cached) = cached {
            if !cached.requires_snapshot() {
                failure::bound("PK delta replay", replay, limit)?;
            }
            cached
        } else {
            let rollover_needed = replay > limit || requested;
            #[cfg(test)]
            let rollover_needed = rollover_needed || matches!(fault, Some(Rollover::Recovery));
            // Physical moves cannot monopolize the lane with snapshot work.
            // The advancing exact owner performs rollover under its own budget.
            let rollover = || EngineError::ResourceExhausted {
                resource: "physical exact rollover",
            };
            let mut candidate = if rollover_needed {
                if checkpoint_reserve != 0 {
                    return Err(rollover());
                }
                base.rewrite_updated_stream(generation, &mutations)?
                    .directory
            } else {
                let update = || {
                    #[cfg(test)]
                    if let Some(Rollover::Layers(history)) = fault {
                        return Err(EngineError::ReservationRejected(Arc::new(
                            crate::domain::error::ResourceRejection {
                                dimension: "exact memory layers",
                                history,
                                required: 1,
                                available: 0,
                                limit: 1,
                                phase: "exact largest-tier rewrite",
                            },
                        )));
                    }
                    base.updated_stream(generation, checkpoint_reserve, &mutations)
                };
                match update() {
                    Ok(directory) => directory,
                    // Return physical refusals intact. The publication owner
                    // needs both the local identity and any remote victim.
                    Err(EngineError::ReservationRejected(rejection))
                        if checkpoint_reserve == 0
                            && rejection.dimension == "exact memory layers"
                            && rejection.history.as_ref() == Some(&identity) =>
                    {
                        base.rewrite_updated_stream(generation, &mutations)?
                            .directory
                    }
                    Err(error) => return Err(error),
                }
            };
            if candidate.layer_counts() == (0, 0) {
                candidate.freeze_dictionary(&base, files.as_deref())?;
            }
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

    pub(crate) fn shard_mapping(&self, index: usize) -> super::bbtree::MappedShard {
        self.0.shard_mapping(index)
    }

    #[cfg(test)]
    pub(crate) fn test_multi_shard(path: &std::path::Path, shard_count: usize) -> Arc<Self> {
        Arc::new(Self(BbtreeDirectory::test_multi_shard(path, shard_count)))
    }

    pub(crate) fn shard_objects(&self) -> impl Iterator<Item = (usize, Option<Arc<ObjectRef>>)> {
        self.0.shard_objects()
    }

    pub(crate) fn bind_shards(&mut self, objects: Vec<Arc<ObjectRef>>) -> Result<(), EngineError> {
        self.0.bind_shards(objects)
    }

    pub(crate) fn metadata(&self) -> &persist::Remote {
        self.0.remote_metadata()
    }

    pub(crate) fn index_pages(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> super::bbtree::pages::IndexPages<'_> {
        self.0.index_pages(checkpoint, caps)
    }

    pub(crate) fn set_pages(&mut self, pages: super::bbtree::page_index::Pages) {
        self.0.set_pages(pages);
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
            if previous.remote_metadata().snapshot != self.metadata().snapshot {
                for shard in previous.remote_metadata().replaced_shards(self.metadata()) {
                    retire(shard)?;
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
    pub(crate) fn carry(previous: &DirectorySnapshot) -> Result<Self, EngineError> {
        previous.validate_pk_coverage()?;
        let base = previous
            .exact
            .as_deref()
            .and_then(|base| (base as &dyn Any).downcast_ref::<BbtreeDirectory>())
            .ok_or(EngineError::Unsupported {
                operation: "carry exact directory",
            })?;
        Ok(Self {
            directory: base.carried()?,
        })
    }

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
/// Stage immutable routing before dispatching the manifest CAS.
pub(crate) fn installation(
    directory: &dyn ExactDirectory,
) -> Result<super::bbtree::local::Installation, EngineError> {
    (directory as &dyn Any)
        .downcast_ref::<BbtreeDirectory>()
        .ok_or_else(|| failure::corrupt("installed exact backend"))?
        .stage_local()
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
