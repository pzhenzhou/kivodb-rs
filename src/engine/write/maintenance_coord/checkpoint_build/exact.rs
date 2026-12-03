//! PK artifacts use the same output identity, receipt cache and CAS as data.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::task;

use super::{FreezeState, Ready, RetirementCandidates};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::common::metrics::ElapsedMicros;
use crate::directory::checkpoint::base_snapshot;
use crate::directory::{DirectorySnapshot, ExactLocation, Generation};
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::storage::analytics::file_write::{ArtifactBytes, DataObjects};
use crate::storage::analytics::{ObjectKind, ObjectRef, references};

impl<S: DataObjects + 'static> Ready<S> {
    // Freeze runs under the publication CPU permit. Bound each lookup batch
    // independently of the number of compaction output rows.
    pub(super) fn check_exact_origins(
        &self,
        previous: &DirectorySnapshot,
        expectations: &BTreeMap<Vec<u8>, ExactLocation>,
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
                let matches = value.as_ref() == Some(expected);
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
        changes: crate::directory::change_run::PkChangeRun,
        retired: &mut RetirementCandidates,
    ) -> Result<crate::directory::checkpoint::Completed, EngineError> {
        let build = crate::directory::checkpoint::Build::capture_run(
            previous,
            changes,
            self.exact_directory.clone(),
            self.exact_resources.clone(),
        )?;
        let generation = Generation(previous.generation + 1);
        let object_bytes = self.table()?.service.config.objects.max_object_bytes as u64;
        // Size PK artifacts against the object limit (matching recovery) rather than
        // checkpoint.memory_bytes so a valid single-object delta is not rejected early.
        let caps = ArtifactCaps {
            encoded: object_bytes,
            decoded: object_bytes.saturating_mul(3),
        };
        let table_ref = self.table().ok();
        let prepare_timer = table_ref
            .as_ref()
            .map(|table| ElapsedMicros::start(&table.checkpoint_timings.exact_prepare_us));
        let permit = self
            .exact_work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        let cached = state.exact.clone();
        let requested = crate::write::table_core::exact_rewrite_requested(self.table()?.as_ref())?;
        let prepared = task::spawn_blocking(move || {
            let _permit = permit;
            build.prepare(cached, requested, checkpoint, caps)
        })
        .await
        .map_err(checkpoint::worker_error)?;
        drop(prepare_timer);
        let prepared = match prepared {
            Err(EngineError::ReservationRejected(rejection))
                if rejection.dimension == "exact memory layers" =>
            {
                if let Some(history) = &rejection.history {
                    crate::write::table_core::request_exact_rewrite(
                        self.table()?.as_ref(),
                        history,
                    )?;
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
        if directory.requires_snapshot() {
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
            let objects = {
                let table_ref = self.table().ok();
                let _timer = table_ref.as_ref().map(|table| {
                    ElapsedMicros::start(&table.checkpoint_timings.exact_shard_upload_us)
                });
                let mut objects = Vec::new();
                for (index, reused) in directory.shard_objects() {
                    let object = if let Some(object) = reused {
                        object
                    } else {
                        self.exact_shard(state, index, candidate.clone()).await?
                    };
                    objects.push(object);
                }
                objects
            };
            directory.bind_shards(objects)?;
            let snapshot = directory.clone();
            let permit = self
                .exact_work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?;
            let bytes = snapshot.snapshot_bytes(checkpoint, caps);
            drop(permit);
            let bytes = bytes?;
            let encoded = encoded_caps(bytes.len());
            let index = self
                .object(state, "pk-index", ObjectKind::PkIndex, bytes, encoded)
                .await?;
            self.output.confirmed(
                references::identity(&index)?,
                directory
                    .snapshot_children()
                    .map(|object| references::identity(object))
                    .collect::<Result<_, _>>()?,
            )?;
            directory.snapshot_uploaded(index, delta);
        } else {
            directory.delta_uploaded(delta);
        }
        directory.finish(previous, |object| retired.push(&self.writer, object))
    }

    async fn exact_shard(
        &self,
        state: &mut FreezeState,
        index: usize,
        directory: Arc<crate::directory::checkpoint::PendingVersion>,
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
        state.objects.insert(name.clone(), object.clone());
        state.artifacts.remove(&name);
        Ok(object)
    }
}

// IPC construction has finished. The file writer only writes and hashes bytes;
// it does not need a second full decoded workspace for this step.
fn encoded_caps(bytes: usize) -> ArtifactCaps {
    ArtifactCaps {
        encoded: bytes as u64,
        decoded: 4096,
    }
}
