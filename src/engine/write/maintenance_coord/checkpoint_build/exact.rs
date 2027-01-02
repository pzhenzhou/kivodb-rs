//! PK artifacts use the same output identity, receipt cache and CAS as data.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use super::{FreezeState, Ready, RetirementCandidates};
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::common::metrics::ElapsedMicros;
use crate::directory::checkpoint::base_snapshot;
use crate::directory::{DirectorySnapshot, Generation};
use crate::domain::error::EngineError;
use crate::storage::analytics::file_write::{DataObjects, EncodedFile};
use crate::storage::analytics::{ObjectKind, ObjectRef, references};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn exact_directory(
        &self,
        state: &mut FreezeState,
        previous: &DirectorySnapshot,
        checkpoint: u64,
        changes: crate::directory::change_run::PkChangeRun,
        retired: &mut RetirementCandidates,
    ) -> Result<crate::directory::checkpoint::Completed, EngineError> {
        let table = self.table()?;
        let limits = table.service.config.exact_limits();
        let caps = limits.write_ipc;
        let page_caps = table.service.config.gc.graph_write_caps(caps);
        let build = crate::directory::checkpoint::Build::capture_run(
            previous,
            changes,
            self.exact_directory.clone(),
            self.exact_resources.clone(),
        )?;
        let generation = Generation(previous.generation + 1);
        let prepare_timer = ElapsedMicros::start(&table.checkpoint_timings.exact_prepare_us);
        let permit = self
            .exact_work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        let cached = state.exact.clone();
        let requested = crate::write::table_core::exact_rewrite_requested(&table)?;
        let remaining = retired.limit.saturating_sub(retired.encoded);
        // Protect one ordinary bounded L0 layer, in addition to the tier rebuild allowance.
        let reserve = if self.mapping.is_some() {
            crate::common::config::EXACT_MIN_MEMORY_BYTES
                / crate::common::config::EXACT_L0_LAYERS as u64
        } else {
            0
        };
        #[cfg(test)]
        let fault = self
            .table()?
            .publication_hooks
            .exact_fault
            .lock()
            .unwrap()
            .take();
        let prepared = crate::resources::pressure::blocking(move || {
            let _permit = permit;
            let remote = build.metadata();
            // Reserve one share for history, one for retirement identities and
            // one for the other roots. Include a sample of the next delta.
            let mut history = super::SerializedLength(0);
            serde_json::to_writer(
                &mut history,
                &(
                    &remote.deltas,
                    &remote.carried_generations,
                    remote.deltas.last(),
                ),
            )
            .map_err(checkpoint::corrupt)?;
            let rollover = !remote.deltas.is_empty() && history.0 >= remaining / 3;
            build.prepare(
                cached,
                requested || rollover,
                checkpoint,
                caps,
                reserve,
                #[cfg(test)]
                fault,
            )
        })
        .await
        .map_err(checkpoint::worker_error)?;
        drop(prepare_timer);
        let prepared = match prepared {
            Err(
                e @ EngineError::ResourceExhausted {
                    resource: "physical exact rollover",
                },
            ) => {
                crate::write::table_core::request_exact_rewrite(
                    self.table()?.as_ref(),
                    &previous.identity,
                )?;
                return Err(e);
            }
            Err(EngineError::ReservationRejected(rejection))
                if rejection.dimension == "exact memory layers" =>
            {
                use crate::write::table_core::request_exact_rewrite;
                let table = self.table()?;
                if self.mapping.is_some() {
                    request_exact_rewrite(&table, &previous.identity)?;
                    if let Some(other) = rejection
                        .history
                        .as_ref()
                        .filter(|h| **h != previous.identity)
                    {
                        // A victim can disappear between admission and routing.
                        match request_exact_rewrite(&table, other) {
                            Ok(()) | Err(EngineError::Closed) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    return Err(EngineError::ResourceExhausted {
                        resource: "physical exact rollover",
                    });
                }
                if let Some(history) = &rejection.history {
                    request_exact_rewrite(&table, history)?;
                }
                return Err(EngineError::ReservationRejected(rejection));
            }
            result => result?,
        };
        let (candidate, bytes) = prepared;
        let deadline = state
            .deadline
            .ok_or_else(|| checkpoint::corrupt("exact deadline"))?;
        if candidate.requires_snapshot() {
            check_new_shards(&candidate, limits.shard)?;
            // Authentication of the old index proves that reused children were
            // reachable from the captured input root before construction began.
            if let Some(index) = &base_snapshot(previous)? {
                let identity = references::identity(index)?;
                let bytes = self
                    .writer
                    .read_metadata_before(identity.clone(), caps.encoded as usize, deadline)
                    .await?;
                self.output.borrowed_metadata(identity, &bytes, caps)?;
            }
        }
        state.exact = Some(candidate.clone());
        let encoded = encoded_caps(bytes.len());
        let patches = if self.mapping.is_some() {
            std::mem::take(&mut state.columns)
        } else {
            BTreeMap::new()
        };
        let delta_name = format!("pk-delta-{}", generation.0);
        let delta = self.object(state, &delta_name, ObjectKind::PkDelta, bytes, encoded);
        // One patch ticket beside the parent-bound PK ticket. Join both on
        // failure, so no accepted upload outlives the proposal.
        let upload = async {
            let mut receipts = Vec::new();
            for (name, file) in patches {
                let object = self
                    .writer
                    .upload_before(
                        crate::storage::analytics::file_write::DataRole::Patch,
                        file,
                        self.key(&name)?,
                        deadline,
                        Some(self.output.clone()),
                    )?
                    .wait()
                    .await?
                    .data;
                receipts.push((name, object));
            }
            Ok::<_, EngineError>(receipts)
        };
        let (delta, receipts) = tokio::join!(delta, upload);
        state.objects.extend(receipts?);
        let delta = delta?;
        let mut directory = (*candidate).clone();
        if directory.requires_snapshot() {
            let objects = {
                let table_ref = self.table().ok();
                let _timer = table_ref.as_ref().map(|table| {
                    ElapsedMicros::start(&table.checkpoint_timings.exact_shard_upload_us)
                });
                self.upload_exact_shards(state, &directory, &candidate, table_ref.as_deref())
                    .await?
            };
            directory.bind_shards(objects)?;
            let mut tree = directory.index_pages(checkpoint, page_caps);
            let index = loop {
                let permit = self
                    .exact_work
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| EngineError::Closed)?;
                let page = tree.next_page()?;
                drop(permit);
                let encoded = encoded_caps(page.bytes.len());
                let object = self
                    .object(state, &page.name, ObjectKind::PkIndex, page.bytes, encoded)
                    .await?;
                self.output.confirmed(
                    references::identity(&object)?,
                    page.children
                        .iter()
                        .map(|o| references::identity(o))
                        .collect::<Result<_, _>>()?,
                )?;
                if page.root {
                    break object;
                }
                tree.accept(page.digest, object)?;
            };
            // Only replaced ancestors need an edge proof. A reused subtree
            // remains protected by the authenticated reference to its root.
            let pages = tree.finish()?;
            for prior in candidate.metadata().pages.iter() {
                let (digest, prior) = prior?;
                if !pages.contains_key(&digest) {
                    let identity = references::identity(&prior)?;
                    let bytes = self
                        .writer
                        .read_metadata_before(identity.clone(), caps.encoded as usize, deadline)
                        .await?;
                    self.output.borrowed_metadata(identity, &bytes, caps)?;
                }
            }
            directory.set_pages(pages);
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
        upload_exact_shards_inner(
            &self.writer,
            &self.output,
            self.config.upload_concurrency,
            &mut state.artifacts,
            &mut state.objects,
            state.deadline,
            directory,
            candidate,
            table,
        )
        .await
    }
}

// Check every new mapping before the first PUT. A reused shard keeps
// its published identity and remains eligible for local restore.
fn check_new_shards(
    candidate: &crate::directory::checkpoint::PendingVersion,
    limit: u64,
) -> Result<(), EngineError> {
    for (index, reused) in candidate.shard_objects() {
        if reused.is_none() {
            checkpoint::bound(
                "PK shard bytes",
                candidate.shard_mapping(index).len() as u64,
                limit,
            )?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn upload_exact_shards_inner<S: DataObjects + 'static>(
    writer: &Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    output: &Arc<crate::protection::Output>,
    upload_concurrency: usize,
    artifacts: &mut BTreeMap<String, Arc<EncodedFile>>,
    objects_cache: &mut BTreeMap<String, Arc<ObjectRef>>,
    deadline: Option<tokio::time::Instant>,
    directory: &crate::directory::checkpoint::PendingVersion,
    candidate: &Arc<crate::directory::checkpoint::PendingVersion>,
    table: Option<&crate::write::table_core::Table>,
) -> Result<Vec<Arc<ObjectRef>>, EngineError> {
    let key_for = |name: &str| {
        crate::object_store::ObjectKey::new(format!(
            "rust-analytics-1/checkpoint/{}/{name}",
            output.publication()
        ))
        .map_err(checkpoint::corrupt)
    };
    let mut objects: Vec<Option<Arc<ObjectRef>>> = Vec::new();
    let mut pending: Vec<(usize, String)> = Vec::new();
    for (index, reused) in directory.shard_objects() {
        if let Some(object) = reused {
            objects.push(Some(object));
            continue;
        }
        let name = format!("pk-shard-{index}");
        if let Some(object) = objects_cache.get(&name) {
            objects.push(Some(object.clone()));
            continue;
        }
        objects.push(None);
        pending.push((index, name));
    }
    let mut shard_total_bytes = 0_u64;
    let mut shard_max_bytes = 0_u64;
    for (index, _) in &pending {
        let len = candidate.shard_mapping(*index).len() as u64;
        shard_total_bytes = shard_total_bytes.saturating_add(len);
        shard_max_bytes = shard_max_bytes.max(len);
    }
    if let Some(table) = table {
        table
            .checkpoint_timings
            .exact_shards_rewritten
            .fetch_add(pending.len() as u64, Ordering::Relaxed);
        table
            .checkpoint_timings
            .exact_shard_total_bytes
            .fetch_add(shard_total_bytes, Ordering::Relaxed);
        table
            .checkpoint_timings
            .exact_shard_max_bytes
            .fetch_max(shard_max_bytes, Ordering::Relaxed);
    }
    let limit = upload_concurrency.max(1);
    let mut inflight = FuturesUnordered::new();
    let mut failure: Option<EngineError> = None;

    // Upload already-synced immutable PK shard mappings directly under bounded
    // concurrency without copying into a second local temporary file or hashing twice.
    for (index, name) in pending {
        while inflight.len() >= limit {
            if let Some(result) = inflight.next().await {
                record_shard_completion(
                    result,
                    objects_cache,
                    artifacts,
                    &mut objects,
                    table,
                    &mut failure,
                );
            }
        }
        if failure.is_some() {
            break;
        }
        let key = match key_for(&name) {
            Ok(key) => key,
            Err(error) => {
                failure.get_or_insert(error);
                break;
            }
        };
        let waiter = match writer.upload_mapped_object(
            candidate.shard_mapping(index),
            key,
            ObjectKind::PkShard,
            deadline,
            Some(output.clone()),
        ) {
            Ok(waiter) => waiter,
            Err(error) => {
                failure.get_or_insert(error);
                break;
            }
        };
        let started = Instant::now();
        inflight.push(async move {
            let result = waiter.wait().await;
            let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
            result.map(|object| (index, name, object, elapsed_us))
        });
    }

    // Drain every accepted upload before returning so confirmed objects enter
    // `objects_cache` and failed uploads retain their cached `artifacts`.
    while let Some(result) = inflight.next().await {
        record_shard_completion(
            result,
            objects_cache,
            artifacts,
            &mut objects,
            table,
            &mut failure,
        );
    }
    if let Some(error) = failure {
        return Err(error);
    }
    objects
        .into_iter()
        .map(|object| object.ok_or_else(|| checkpoint::corrupt("missing uploaded PK shard")))
        .collect()
}

fn record_shard_completion(
    result: Result<(usize, String, Arc<ObjectRef>, u64), EngineError>,
    objects_cache: &mut BTreeMap<String, Arc<ObjectRef>>,
    artifacts: &mut BTreeMap<String, Arc<EncodedFile>>,
    objects: &mut [Option<Arc<ObjectRef>>],
    table: Option<&crate::write::table_core::Table>,
    failure: &mut Option<EngineError>,
) {
    match result {
        Ok((index, name, object, elapsed_us)) => {
            objects_cache.insert(name.clone(), object.clone());
            artifacts.remove(&name);
            if let Some(slot) = objects.get_mut(index) {
                *slot = Some(object);
            }
            if let Some(table) = table {
                table
                    .checkpoint_timings
                    .exact_shard_max_upload_us
                    .fetch_max(elapsed_us, Ordering::Relaxed);
            }
        }
        Err(error) => {
            failure.get_or_insert(error);
        }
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use tokio::sync::Semaphore;

    use super::*;
    use crate::common::config::FileWriteConfig;
    use crate::common::identity::TableHistory;
    use crate::directory::checkpoint::PendingVersion;
    use crate::object_store::{
        MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey,
        ObjectVersion, ReadTarget, VerifiedBytes, WriteCondition,
    };
    use crate::protection::{Output, Registry};
    use crate::resources::Ledger;
    use crate::resources::encoding::EncodingRound;
    use crate::storage::analytics::file_write::FileWriter;

    #[test]
    fn m9_exact_recovery_new_shard_limit() {
        let dir = tempfile::tempdir().unwrap();
        let candidate = PendingVersion::test_multi_shard(dir.path(), 4);
        let largest = (0..4)
            .map(|i| candidate.shard_mapping(i).len() as u64)
            .max()
            .unwrap();
        check_new_shards(&candidate, largest).unwrap();
        assert!(
            matches!(check_new_shards(&candidate, largest-1),Err(EngineError::CheckpointCapacity{resource:"PK shard bytes",required,..}) if required==largest)
        );
    }

    struct HoldingStore {
        entered: Semaphore,
        release: Semaphore,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    impl HoldingStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Semaphore::new(0),
                release: Semaphore::new(0),
                active: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            })
        }
    }

    impl MetadataObjects for HoldingStore {
        async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
            Err(ObjectError::Unsupported("holding store".into()))
        }

        async fn put(
            &self,
            _: ObjectKey,
            _: ObjectBytes,
            _: WriteCondition,
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::Unsupported("holding store".into()))
        }

        async fn close(&self) {}
    }

    impl DataObjects for HoldingStore {
        async fn put_data(
            &self,
            key: ObjectKey,
            bytes: VerifiedBytes,
        ) -> Result<ObjectIdentity, ObjectError> {
            let now = self.active.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak.fetch_max(now, Ordering::AcqRel);
            self.entered.add_permits(1);
            let permit = self.release.acquire().await.unwrap();
            permit.forget();
            self.active.fetch_sub(1, Ordering::AcqRel);
            Ok(ObjectIdentity {
                key,
                version: ObjectVersion("v1".into()),
                length: bytes.bytes().len() as u64,
                sha256: bytes.sha256(),
            })
        }

        async fn verify_data(
            &self,
            _: ObjectKey,
            _: u64,
            _: [u8; 32],
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::NotFound)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t1_upload_exact_shards_four_shards_single_encoder_overlaps_puts() {
        let dir = tempfile::tempdir().unwrap();
        let candidate = PendingVersion::test_multi_shard(dir.path(), 4);
        let directory = (*candidate).clone();
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let registry = Arc::new(Registry::with_ledger(ledger.clone(), Default::default()));
        let output = Output::open(&registry).unwrap();
        let store = HoldingStore::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let round = EncodingRound::new(deadline);
        let writer = FileWriter::new(
            store.clone(),
            ledger.clone(),
            FileWriteConfig {
                jobs: 1,
                ..Default::default()
            },
            dir.path().join("files"),
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
        )
        .unwrap()
        .for_round(round);
        let mut artifacts = BTreeMap::new();
        let mut objects_cache = BTreeMap::new();
        let releaser = store.clone();
        let release_task = tokio::spawn(async move {
            // Wait for at least 2 concurrent shard PUTs to prove overlapping uploads.
            tokio::time::timeout(Duration::from_secs(5), releaser.entered.acquire_many(2))
                .await
                .expect("at least two PK shard uploads must overlap")
                .unwrap()
                .forget();
            releaser.release.add_permits(4);
        });
        let uploaded = upload_exact_shards_inner(
            &writer,
            &output,
            4,
            &mut artifacts,
            &mut objects_cache,
            Some(deadline),
            &directory,
            &candidate,
            None,
        )
        .await
        .expect("four PK shards must encode serially and upload concurrently without encoding waiters exhaustion");
        release_task.await.unwrap();
        assert_eq!(uploaded.len(), 4);
        for (index, obj) in uploaded.iter().enumerate() {
            assert!(
                obj.key().ends_with(&format!("/pk-shard-{index}")),
                "unexpected shard order: {}",
                obj.key()
            );
        }
        assert!(store.peak.load(Ordering::Acquire) >= 2);
        assert!(artifacts.is_empty());
        writer.close().await.unwrap();
        assert_eq!(ledger.used("file encoding jobs"), 0);
        assert_eq!(ledger.used("file upload"), 0);
        assert_eq!(ledger.used("file upload metadata"), 0);
        assert_eq!(ledger.used("file temporary"), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t5_upload_exact_shards_partial_failure_drains_and_resumes_idempotently() {
        use std::sync::Mutex;

        struct FailOnceStore {
            fail_key: String,
            failed: std::sync::atomic::AtomicBool,
            put_counts: Mutex<BTreeMap<String, usize>>,
        }

        impl MetadataObjects for FailOnceStore {
            async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
                Err(ObjectError::Unsupported("fail-once".into()))
            }

            async fn put(
                &self,
                _: ObjectKey,
                _: ObjectBytes,
                _: WriteCondition,
            ) -> Result<ObjectIdentity, ObjectError> {
                Err(ObjectError::Unsupported("fail-once".into()))
            }

            async fn close(&self) {}
        }

        impl DataObjects for FailOnceStore {
            async fn put_data(
                &self,
                key: ObjectKey,
                bytes: VerifiedBytes,
            ) -> Result<ObjectIdentity, ObjectError> {
                *self
                    .put_counts
                    .lock()
                    .unwrap()
                    .entry(key.as_str().to_owned())
                    .or_default() += 1;
                if key.as_str().ends_with(&self.fail_key)
                    && !self.failed.swap(true, Ordering::AcqRel)
                {
                    return Err(ObjectError::Transient("injected shard failure".into()));
                }
                Ok(ObjectIdentity {
                    key,
                    version: ObjectVersion("v1".into()),
                    length: bytes.bytes().len() as u64,
                    sha256: bytes.sha256(),
                })
            }

            async fn verify_data(
                &self,
                _: ObjectKey,
                _: u64,
                _: [u8; 32],
            ) -> Result<ObjectIdentity, ObjectError> {
                Err(ObjectError::NotFound)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let candidate = PendingVersion::test_multi_shard(dir.path(), 4);
        let directory = (*candidate).clone();
        let ledger = Arc::new(Ledger::with_encoding_wait_limit(2));
        let registry = Arc::new(Registry::with_ledger(ledger.clone(), Default::default()));
        let output = Output::open(&registry).unwrap();
        let store = Arc::new(FailOnceStore {
            fail_key: "/pk-shard-1".into(),
            failed: std::sync::atomic::AtomicBool::new(false),
            put_counts: Mutex::new(BTreeMap::new()),
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let round = EncodingRound::new(deadline);
        let writer = FileWriter::new(
            store.clone(),
            ledger.clone(),
            FileWriteConfig {
                jobs: 1,
                retry_attempts: 1,
                ..Default::default()
            },
            dir.path().join("files"),
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
        )
        .unwrap()
        .for_round(round);
        let mut artifacts = BTreeMap::new();
        let mut objects_cache = BTreeMap::new();

        // First attempt fails on pk-shard-1 while draining other accepted uploads.
        let first = upload_exact_shards_inner(
            &writer,
            &output,
            4,
            &mut artifacts,
            &mut objects_cache,
            Some(deadline),
            &directory,
            &candidate,
            None,
        )
        .await;
        assert!(matches!(first, Err(EngineError::Object(_))));
        assert!(
            artifacts.is_empty(),
            "zero-copy mapped shard upload must not create redundant temporary artifacts"
        );
        let confirmed_before = objects_cache.len();
        assert!(confirmed_before >= 1);

        // Resume on the same publication: previously confirmed shards must not be re-uploaded,
        // and pk-shard-1 reuses its cached artifact without re-encoding.
        let resumed = upload_exact_shards_inner(
            &writer,
            &output,
            4,
            &mut artifacts,
            &mut objects_cache,
            Some(deadline),
            &directory,
            &candidate,
            None,
        )
        .await
        .unwrap();
        assert_eq!(resumed.len(), 4);
        for (index, obj) in resumed.iter().enumerate() {
            assert!(obj.key().ends_with(&format!("/pk-shard-{index}")));
        }
        assert!(artifacts.is_empty());
        {
            let counts = store.put_counts.lock().unwrap();
            for index in 0..4 {
                let suffix = format!("/pk-shard-{index}");
                let count = counts
                    .iter()
                    .find(|(k, _)| k.ends_with(&suffix))
                    .map(|(_, &c)| c)
                    .unwrap_or(0);
                let expected = if index == 1 { 2 } else { 1 };
                assert_eq!(count, expected, "shard {index} put count");
            }
        }
        writer.close().await.unwrap();
        assert_eq!(ledger.used("file encoding jobs"), 0);
        assert_eq!(ledger.used("file upload"), 0);
        assert_eq!(ledger.used("file upload metadata"), 0);
        assert_eq!(ledger.used("file temporary"), 0);
    }
}
