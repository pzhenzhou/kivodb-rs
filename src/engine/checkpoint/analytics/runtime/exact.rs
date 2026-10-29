//! PK artifacts use the same output identity, receipt cache and CAS as data.
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::task;

use super::{FreezeState, Ready, RetirementCandidates};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::common::identity::VersionStamp;
use crate::index::EncodedKey;
use crate::index::base::DirectorySnapshot;
use crate::index::exact::{ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::storage::analytics::exact::{BbtreeDirectory, persist};
use crate::storage::analytics::file_write::{ArtifactBytes, DataObjects};
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::tree::Expectation;
use crate::storage::analytics::{ObjectKind, ObjectRef, references};

impl<S: DataObjects + 'static> Ready<S> {
    // Freeze runs under the publication CPU permit. Bound each lookup batch
    // independently of the number of compaction output rows.
    pub(super) fn check_exact_origins(
        &self,
        previous: &DirectorySnapshot,
        expectations: &BTreeMap<Vec<u8>, Expectation>,
        expected_skips: &BTreeSet<Vec<u8>>,
    ) -> Result<(), EngineError> {
        if expectations.is_empty() {
            return Ok(());
        }
        let exact = previous
            .exact
            .as_ref()
            .ok_or_else(|| checkpoint::corrupt("compaction exact directory absent"))?;
        let mut inputs = expectations.iter().peekable();
        while inputs.peek().is_some() {
            let batch: Vec<_> = inputs.by_ref().take(128).collect();
            let keys = batch
                .iter()
                .map(|(key, _)| EncodedKey::from_record(key))
                .collect::<Result<Vec<_>, _>>()?;
            let values = exact.lookup_batch(&keys, self.config.memory_bytes)?;
            if values.len() != batch.len() {
                return Err(checkpoint::corrupt("compaction PK result association"));
            }
            for ((key, expected), value) in batch.into_iter().zip(values) {
                let Expectation::Value(LeafValue::Primary(expected)) = expected else {
                    return Err(checkpoint::corrupt("compaction PK expectation kind"));
                };
                let matches = value.as_ref().is_some_and(|value| {
                    value.stamp.revision == expected.revision
                        && value.stamp.mutation_ordinal == expected.mutation_ordinal
                        && value.file == expected.location.0
                        && value.ordinal == expected.location.1
                });
                if matches == expected_skips.contains(key) {
                    return Err(checkpoint::corrupt(
                        "compaction exact PK mismatch outside D_new",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn exact_directory(
        &self,
        state: &mut FreezeState,
        previous: &DirectorySnapshot,
        checkpoint: u64,
        changes: &BTreeMap<Vec<u8>, Option<LeafValue>>,
        retired: &mut RetirementCandidates,
    ) -> Result<Arc<BbtreeDirectory>, EngineError> {
        let generation = Generation(
            previous
                .generation
                .checked_add(1)
                .ok_or_else(|| checkpoint::corrupt("PK generation exhausted"))?,
        );
        let parent = Generation(previous.generation);
        let mut mutations = Vec::with_capacity(changes.len());
        for (key, value) in changes {
            let value = match value {
                Some(LeafValue::Primary(value)) => Some(ExactLocation {
                    stamp: VersionStamp {
                        revision: value.revision,
                        mutation_ordinal: value.mutation_ordinal,
                    },
                    file: value.location.0.clone(),
                    ordinal: value.location.1,
                }),
                None => None,
                _ => return Err(checkpoint::corrupt("PK mutation kind")),
            };
            mutations.push(ExactMutation {
                key: EncodedKey::from_record(key)?,
                value,
            });
        }
        let base = match &previous.exact {
            Some(base) => (base.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .ok_or(EngineError::Unsupported {
                    operation: "checkpoint exact backend",
                })?
                .clone(),
            None if previous.checkpoint == 0 => BbtreeDirectory::empty(
                previous.identity.clone(),
                parent,
                self.exact_directory.clone(),
                self.exact_resources.clone(),
            ),
            None => {
                return Err(EngineError::Unsupported {
                    operation: "checkpoint requires recovered PK directory",
                });
            }
        };
        let caps = ArtifactCaps {
            encoded: self.config.memory_bytes / 4,
            decoded: self.config.memory_bytes / 2,
        };
        let identity = previous.identity.clone();
        let permit = self
            .exact_work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        let cached = state.exact.clone();
        let requested = self.table()?.exact_rewrite_requested()?;
        let prepared = task::spawn_blocking(move || {
            let _permit = permit;
            let delta =
                persist::delta(&identity, parent, generation, checkpoint, &mutations, caps)?;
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
                            .ok_or_else(|| checkpoint::corrupt("PK update backend changed"))?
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
            Ok::<_, EngineError>((directory, delta))
        })
        .await
        .map_err(checkpoint::worker_error)?;
        let prepared = match prepared {
            Err(EngineError::ReservationRejected(rejection))
                if rejection.dimension == "exact memory layers" =>
            {
                if let Some(history) = &rejection.history {
                    self.table()?.request_exact_rewrite(history)?;
                }
                return Err(EngineError::ReservationRejected(rejection));
            }
            result => result?,
        };
        let (candidate, bytes) = prepared;
        state.exact = Some(candidate.clone());
        let encoded = encoded_caps(bytes.len());
        let delta = self
            .object(
                state,
                &format!("pk-delta-{}", generation.0),
                ObjectKind::PkDelta,
                bytes,
                encoded,
            )
            .await?;
        let mut directory = (*candidate).clone();
        if directory.layer_counts() == (0, 0) {
            // Authentication of the old index proves that reused children were
            // reachable from the captured input root before construction began.
            if let Some(index) = &base_snapshot(previous)? {
                let identity = references::identity(index)?;
                let bytes = self
                    .writer
                    .read_metadata_before(
                        identity.clone(),
                        caps.encoded as usize,
                        state
                            .deadline
                            .ok_or_else(|| checkpoint::corrupt("PK publication deadline"))?,
                    )
                    .await?;
                self.output.borrowed_metadata(identity, &bytes, caps)?;
            }
            let mut objects = Vec::new();
            for (index, reused) in directory.shard_objects() {
                let object = if let Some(object) = reused {
                    object
                } else {
                    self.exact_shard(state, index, candidate.clone()).await?
                };
                objects.push(object);
            }
            directory.bind_shards(objects)?;
            let snapshot = directory.clone();
            let permit = self
                .exact_work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?;
            let bytes = task::spawn_blocking(move || {
                let _permit = permit;
                snapshot.snapshot_bytes(checkpoint, caps)
            })
            .await
            .map_err(checkpoint::worker_error)??;
            let encoded = encoded_caps(bytes.len());
            let index = self
                .object(state, "pk-index", ObjectKind::PkIndex, bytes, encoded)
                .await?;
            self.output.confirmed(
                references::identity(&index)?,
                directory
                    .remote
                    .shards
                    .iter()
                    .map(|shard| references::identity(&shard.object))
                    .collect::<Result<_, _>>()?,
            )?;
            directory.remote.snapshot = Some(index);
            directory.remote.snapshot_generation = generation.0;
            directory.remote.deltas.clear();
            directory.remote.covered_delta = Some(delta);
        } else {
            directory.remote.covered_delta = None;
            directory.remote.deltas.push(delta);
        }
        checkpoint::bound(
            "PK recovery download",
            directory.remote.recovery_bytes(),
            persist::RECOVERY_BYTES,
        )?;
        if let Some(previous) = &previous.exact {
            let previous = (previous.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .ok_or_else(|| checkpoint::corrupt("PK checkpoint backend changed"))?;
            let retained = directory
                .remote
                .references()
                .map(|object| object.key())
                .collect::<std::collections::HashSet<_>>();
            for object in previous.remote.references() {
                if !retained.contains(object.key()) {
                    retired.push(&self.writer, object)?;
                }
            }
        }
        Ok(Arc::new(directory))
    }

    async fn exact_shard(
        &self,
        state: &mut FreezeState,
        index: usize,
        directory: Arc<BbtreeDirectory>,
    ) -> Result<Arc<ObjectRef>, EngineError> {
        let name = format!("pk-shard-{index}");
        if let Some(object) = state.objects.get(&name) {
            return Ok(object.clone());
        }
        let encoded = if let Some(encoded) = state.artifacts.get(&name) {
            encoded.clone()
        } else {
            let bound = directory.shard_payload(index).len() as u64;
            let encoded = self
                .writer
                .encode_artifact(bound, 4096, move || {
                    Ok(ArtifactBytes {
                        bytes: directory.shard_payload(index).to_vec(),
                        metadata: (),
                    })
                })?
                .wait()
                .await?
                .file;
            state.artifacts.insert(name.clone(), encoded.clone());
            encoded
        };
        let object = self
            .writer
            .upload_object_owned(
                encoded,
                self.key(&name)?,
                ObjectKind::PkShard,
                state.deadline,
                Some(self.output.clone()),
            )?
            .wait()
            .await?;
        state.objects.insert(name, object.clone());
        Ok(object)
    }
}

fn base_snapshot(previous: &DirectorySnapshot) -> Result<Option<Arc<ObjectRef>>, EngineError> {
    previous
        .exact
        .as_ref()
        .map(|base| {
            (base.as_ref() as &dyn Any)
                .downcast_ref::<BbtreeDirectory>()
                .map(|directory| directory.remote.snapshot.clone())
                .ok_or_else(|| checkpoint::corrupt("PK checkpoint backend changed"))
        })
        .transpose()
        .map(Option::flatten)
}

// IPC construction has finished. The file writer only writes and hashes bytes;
// it does not need a second full decoded workspace for this step.
fn encoded_caps(bytes: usize) -> ArtifactCaps {
    ArtifactCaps {
        encoded: bytes as u64,
        decoded: 4096,
    }
}
