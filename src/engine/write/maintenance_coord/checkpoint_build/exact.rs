//! PK artifacts use the same output identity, receipt cache and CAS as data.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::task;

use super::{FreezeState, Ready, RetirementCandidates};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::common::metrics::ElapsedMicros;
use crate::directory::checkpoint::base_snapshot;
use crate::directory::{DirectorySnapshot, ExactLocation, Generation};
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::storage::analytics::file_write::{ArtifactBytes, DataObjects, EncodedFile};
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
                self.upload_exact_shards(state, &directory, &candidate, table_ref.as_deref())
                    .await?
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

    async fn upload_exact_shards(
        &self,
        state: &mut FreezeState,
        directory: &crate::directory::checkpoint::PendingVersion,
        candidate: &Arc<crate::directory::checkpoint::PendingVersion>,
        table: Option<&crate::write::table_core::Table>,
    ) -> Result<Vec<Arc<ObjectRef>>, EngineError> {
        let mut objects: Vec<Option<Arc<ObjectRef>>> = Vec::new();
        let mut pending: Vec<(usize, String, Option<Arc<EncodedFile>>)> = Vec::new();
        for (index, reused) in directory.shard_objects() {
            if let Some(object) = reused {
                objects.push(Some(object));
                continue;
            }
            let name = format!("pk-shard-{index}");
            if let Some(object) = state.objects.get(&name) {
                objects.push(Some(object.clone()));
                continue;
            }
            let cached = state.artifacts.get(&name).cloned();
            objects.push(None);
            pending.push((index, name, cached));
        }
        if let Some(table) = table {
            table
                .checkpoint_timings
                .exact_shards_rewritten
                .fetch_add(pending.len() as u64, Ordering::Relaxed);
        }
        let limit = self.config.upload_concurrency.max(1);
        let mut jobs = pending.into_iter();
        let mut inflight = FuturesUnordered::new();
        let deadline = state.deadline;
        let launch = |index: usize, name: String, cached: Option<Arc<EncodedFile>>| {
            let key = self.key(&name);
            let writer = self.writer.clone();
            let output = self.output.clone();
            let candidate = candidate.clone();
            async move {
                let started = Instant::now();
                let key = match key {
                    Ok(key) => key,
                    Err(error) => return Err((name, None, error)),
                };
                let (encoded, newly_encoded) = if let Some(encoded) = cached {
                    (encoded, None)
                } else {
                    let bound = candidate.shard_payload(index).len() as u64;
                    let encoded = match writer.encode_artifact(bound, 4096, move || {
                        Ok(ArtifactBytes {
                            bytes: candidate.shard_payload(index).to_vec(),
                            metadata: (),
                        })
                    }) {
                        Ok(ticket) => match ticket.wait().await {
                            Ok(encoded) => encoded.file,
                            Err(error) => return Err((name, None, error)),
                        },
                        Err(error) => return Err((name, None, error)),
                    };
                    (encoded.clone(), Some(encoded))
                };
                let uploaded = match writer.upload_object_owned(
                    encoded,
                    key,
                    ObjectKind::PkShard,
                    deadline,
                    Some(output),
                ) {
                    Ok(ticket) => ticket.wait().await,
                    Err(error) => Err(error),
                };
                let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                match uploaded {
                    Ok(object) => Ok((index, name, object, elapsed_us)),
                    Err(error) => Err((name, newly_encoded, error)),
                }
            }
        };
        for (index, name, cached) in jobs.by_ref().take(limit) {
            inflight.push(launch(index, name, cached));
        }
        let mut failure = None;
        while let Some(result) = inflight.next().await {
            match result {
                Ok((index, name, object, elapsed_us)) => {
                    state.objects.insert(name.clone(), object.clone());
                    state.artifacts.remove(&name);
                    if let Some(slot) = objects.get_mut(index) {
                        *slot = Some(object);
                    }
                    if let Some(table) = table {
                        table
                            .checkpoint_timings
                            .exact_shard_max_upload_us
                            .fetch_max(elapsed_us, Ordering::Relaxed);
                    }
                    if failure.is_none()
                        && let Some((next_index, next_name, next_cached)) = jobs.next()
                    {
                        inflight.push(launch(next_index, next_name, next_cached));
                    }
                }
                Err((name, newly_encoded, error)) => {
                    if let Some(encoded) = newly_encoded {
                        state.artifacts.insert(name, encoded);
                    }
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        objects
            .into_iter()
            .map(|object| object.ok_or_else(|| checkpoint::corrupt("missing uploaded PK shard")))
            .collect()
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
