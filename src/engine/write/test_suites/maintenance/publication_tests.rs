use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

#[path = "publication_tests/nonblocking.rs"]
mod nonblocking;
#[path = "publication_tests/resolution.rs"]
mod resolution;

use bytes::Bytes;

use super::publication_range_tests::{RangeRead, RangeReads};
use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{
    CheckpointPhase, CheckpointTracker, IndexTracker, OperationState, OperationTracker,
    ServiceLifecycle, Writer,
};
use crate::catalog::persistence::Limits;
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::lifecycle;
use crate::object_store::{MetadataObjects, *};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::write) enum Hold {
    Phase(CheckpointPhase),
    Switch,
    RetireCatchUp,
}
impl From<CheckpointPhase> for Hold {
    fn from(phase: CheckpointPhase) -> Self {
        Self::Phase(phase)
    }
}

#[derive(Default)]
pub(super) struct Hooks {
    phase: Mutex<Option<Hold>>,
    pub(super) pause_acquisitions: AtomicUsize,
    pub(super) exact_fault: Mutex<Option<crate::directory::checkpoint::Rollover>>,
    pub(super) physical_seals: AtomicUsize,
    pub(super) physical_preparations: AtomicUsize,
    pub(super) busy: AtomicUsize,
    pub(super) advisory: AtomicBool,
    pub(super) expire: AtomicBool,
    pub(super) interrupts: AtomicUsize,
    pub(super) entered: AtomicBool,
    pub(super) release: Notify,
}
impl Hooks {
    pub async fn at(&self, phase: impl Into<Hold>) {
        let phase = phase.into();
        let held = {
            let mut target = self.phase.lock().unwrap();
            if *target == Some(phase) {
                target.take();
                true
            } else {
                false
            }
        };
        if held {
            self.entered.store(true, Ordering::Release);
            self.release.notified().await;
        }
    }

    pub(super) fn arm(&self, phase: impl Into<Hold>) {
        let phase = phase.into();
        *self.phase.lock().unwrap() = Some(phase);
        self.entered.store(false, Ordering::Release);
    }
}
#[derive(Default)]
pub(crate) struct Memory {
    pub(in crate::write) pk_puts: AtomicUsize,
    pub(crate) patch_uploads: Mutex<Vec<(ObjectKey, usize)>>,
    pub(super) response: Hooks,
    pub(super) upload_hold: Mutex<Option<Arc<UploadHold>>>,
    pub(super) delay_ms: std::sync::atomic::AtomicU64,
    pub(crate) objects: Mutex<HashMap<ObjectKey, Object>>,
    pub(super) reads: Mutex<Vec<ObjectKey>>,
    pub(crate) ranges: Mutex<RangeReads>,
    pub(super) mode: std::sync::atomic::AtomicU8,
    pub(super) hide_publication: AtomicBool,
    pub(crate) upload_failure: Mutex<Option<ObjectError>>,
    // Transient failures remaining and bytes observed at the object store.
    pub(super) manifest_fault: Mutex<Option<(usize, u64)>>,
    pub(super) attempts: Mutex<Vec<(ObjectBytes, WriteCondition)>>,
    previous: Mutex<Option<Object>>,
    current_read_error: Mutex<Option<ObjectError>>,
    current_put_error: Mutex<Option<ObjectError>>,
    before_current: Hooks,
}
pub(super) struct UploadHold {
    pub entered: tokio::sync::Semaphore,
    pub release: tokio::sync::Semaphore,
    pub active: std::sync::atomic::AtomicUsize,
    pub peak: std::sync::atomic::AtomicUsize,
}
impl UploadHold {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            active: std::sync::atomic::AtomicUsize::new(0),
            peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}
impl Memory {
    fn current_mode(&self, key: &ObjectKey) -> u8 {
        // A concurrent GC graph commit has its own CURRENT and must stay visible.
        if self.hide_publication.load(Ordering::Acquire)
            && key.as_str().starts_with("rust-v1/tables/")
        {
            return 1;
        }
        self.mode.load(Ordering::Acquire)
    }

    fn write(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        // The remote fixture owns a copy, not the caller's upload-buffer lease.
        let bytes = ObjectBytes::new(bytes.as_slice().to_vec(), usize::MAX)?;
        let mut objects = self.objects.lock().unwrap();
        let valid = match &condition {
            WriteCondition::IfAbsent => !objects.contains_key(&key),
            WriteCondition::IfVersion(v) => {
                objects.get(&key).is_some_and(|o| &o.identity.version == v)
            }
        };
        if !valid {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(crate::common::identity::fresh_id()),
            length: bytes.len() as u64,
            sha256: digest(bytes.as_slice()),
        };
        objects.insert(
            key,
            Object {
                identity: identity.clone(),
                bytes,
            },
        );
        Ok(identity)
    }
}
impl MetadataObjects for Memory {
    fn supports_pinned_range(&self) -> bool {
        true
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        if start >= end || end > pin.length {
            return Err(ObjectError::InvalidInput(
                "range exceeds pinned object".into(),
            ));
        }
        let length = usize::try_from(end - start).map_err(|_| ObjectError::ResourceExhausted)?;
        if length > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        let flip = {
            let mut reads = self.ranges.lock().unwrap();
            reads.requests.push(RangeRead {
                key: pin.key.clone(),
                range: start..end,
            });
            let flip = reads.flip_next > 0;
            reads.flip_next = reads.flip_next.saturating_sub(1);
            flip
        };
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(&pin.key)
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if object.identity.version != pin.version {
            return Err(ObjectError::PreconditionFailed);
        }
        if object.identity.length != pin.length || object.bytes.len() as u64 != pin.length {
            return Err(ObjectError::Corruption(
                "range object length differs from pin".into(),
            ));
        }
        let start = usize::try_from(start).map_err(|_| ObjectError::ResourceExhausted)?;
        let end = usize::try_from(end).map_err(|_| ObjectError::ResourceExhausted)?;
        let mut bytes = object.bytes.as_slice()[start..end].to_vec();
        if flip {
            bytes[0] ^= 1;
        }
        Ok(bytes.into())
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.read_bounded(target, limit).await?.into_object()
    }

    async fn read_bounded(
        &self,
        target: ReadTarget,
        limit: usize,
    ) -> Result<BoundedRead, ObjectError> {
        self.reads.lock().unwrap().push(target.key().clone());
        if !target.key().as_str().ends_with("CURRENT.json")
            && self.upload_failure.lock().unwrap().is_some()
        {
            return Err(ObjectError::Transient("confirmation unavailable".into()));
        }
        if target.key().as_str().ends_with("CURRENT.json") {
            if let Some(error) = self.current_read_error.lock().unwrap().take() {
                return Err(error);
            }
            match self.current_mode(target.key()) {
                1 => return Err(ObjectError::Transient("hidden CURRENT".into())),
                2 | 3 => {
                    return Ok(BoundedRead::Object(
                        self.previous.lock().unwrap().clone().unwrap(),
                    ));
                }
                _ => {}
            }
        }
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if let ReadTarget::Pinned(expected) = target
            && expected != object.identity
        {
            return Err(ObjectError::PreconditionFailed);
        }
        if object.bytes.len() > limit {
            return Ok(BoundedRead::ExceedsLimit);
        }
        Ok(BoundedRead::Object(object))
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        if key.as_str().ends_with("/manifest.json")
            && let Some((remaining, attempted)) = self.manifest_fault.lock().unwrap().as_mut()
        {
            *attempted += bytes.len() as u64;
            if *remaining > 0 {
                *remaining -= 1;
                return Err(ObjectError::Transient("manifest retry".into()));
            }
        }
        if key.as_str().contains("/pk-") {
            self.pk_puts.fetch_add(1, Ordering::Relaxed);
        }
        if key.as_str().contains("/data-block-") {
            self.patch_uploads
                .lock()
                .unwrap()
                .push((key.clone(), bytes.len()));
        }
        if !key.as_str().ends_with("CURRENT.json")
            && let Some(e) = self.upload_failure.lock().unwrap().clone()
        {
            return Err(e);
        }
        let delay = self.delay_ms.load(Ordering::Acquire);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if key.as_str().ends_with("CURRENT.json")
            && matches!(condition, WriteCondition::IfVersion(_))
        {
            self.attempts
                .lock()
                .unwrap()
                .push((bytes.clone(), condition.clone()));
            self.before_current.at(CheckpointPhase::Publish).await;
            if let Some(error) = self.current_put_error.lock().unwrap().take() {
                return Err(error);
            }
            match self.current_mode(&key) {
                1 | 3 => {
                    self.write(key, bytes, condition)?;
                    return Err(ObjectError::OutcomeUnknown("response lost".into()));
                }
                6 => return Err(ObjectError::ResourceExhausted),
                5 => {
                    return Err(ObjectError::Unclassified {
                        writing: true,
                        reason: "unknown transport".into(),
                    });
                }
                4 => {
                    return Err(ObjectError::Authorization(
                        "injected definite rejection".into(),
                    ));
                }
                2 => {
                    return if self.attempts.lock().unwrap().len() == 1 {
                        Err(ObjectError::OutcomeUnknown("delayed dispatch".into()))
                    } else {
                        Err(ObjectError::PreconditionFailed)
                    };
                }
                _ => {}
            }
            let response = self.write(key, bytes, condition);
            self.response.at(CheckpointPhase::Publish).await;
            return response;
        }
        self.write(key, bytes, condition)
    }

    async fn close(&self) {}
}
pub(super) async fn bind_authority(table: &WriteTable, c: &KivoConfig) -> Arc<Memory> {
    let memory = Arc::new(Memory::default());
    let limits = Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: Default::default(),
    };
    let head = crate::authority::initialize(memory.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    *memory.previous.lock().unwrap() = Some(
        memory
            .read(
                ReadTarget::Latest(crate::authority::current_key(table.identity()).unwrap()),
                65536,
            )
            .await
            .unwrap(),
    );
    table.bind_base(&head).unwrap();
    table.bind_remote(memory.clone(), lifecycle::remote_bounds(&limits), head);
    memory
}
pub(super) async fn bind(table: &WriteTable, c: &KivoConfig) -> Arc<Memory> {
    let memory = bind_authority(table, c).await;
    let reader = Arc::new(super::analytics_checkpoint_tests::Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(memory.clone()).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader,
        )
        .unwrap();
    memory
}
async fn local_proposal(
    table: &WriteTable,
    config: &KivoConfig,
) -> (Arc<Memory>, crate::common::identity::CommitPoint, String) {
    let memory = bind(table, config).await;
    let point = table.put(batch(vec![1])).await.unwrap().commit_point();
    table.await_indexed(point.clone()).await.unwrap();
    let id = table
        .request_checkpoint()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .publication
        .unwrap();
    (memory, point, id)
}

pub(super) async fn create_table(db: &crate::database::Database<Memory>, name: &str) -> WriteTable {
    db.writer(&super::maintenance_tests::create_identity(db.catalog(), name).await)
        .unwrap()
}

/// Repeated range reads pay for packing the small, disjoint checkpoint
/// files used to exercise the build and publication protocols.
pub(super) fn packing_config(dir: &tempfile::TempDir) -> KivoConfig {
    let mut c = configured(dir);
    c.compaction.reference_ranges = 256;
    c
}

pub(crate) fn compaction_charge(table: &WriteTable) -> u64 {
    table.inner.service.resources.used("compaction state")
}

pub(crate) async fn clear_read_cache(table: &WriteTable) {
    crate::query::cache_tests::clear(&table.inner.service.queries).await;
}

pub(crate) fn configured(dir: &tempfile::TempDir) -> KivoConfig {
    let mut c = config(dir);
    c.s3.bucket = "checkpoint-test".into();
    c.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_keeps_original_and_accepted_results_then_installs_survivors() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["publish"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    let first = t.put(batch(vec![9, 9])).await.unwrap();
    t.await_indexed(first.commit_point()).await.unwrap();
    let ready = t.request_checkpoint().unwrap().wait().await.unwrap();
    let second = t.put(batch(vec![7])).await.unwrap();
    t.await_indexed(second.commit_point()).await.unwrap();
    let old = t.read_view().unwrap();
    t.inner.hooks.pause_ingest.store(true, Ordering::Release);
    let accepted = t.try_submit_put(batch(vec![11])).unwrap();
    until(|| t.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    memory.mode.store(1, Ordering::Release);
    let publication = t.publish_checkpoint().unwrap();
    let result = publication.wait().await;
    assert!(t.inner.checkpoint.lock().unwrap().test_has_pending());
    assert!(
        matches!(result, Err(EngineError::PublicationUnknown { .. })),
        "{result:?}"
    );
    assert!(matches!(
        t.try_submit_put(batch(vec![13])),
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    assert!(matches!(
        t.discard_local_checkpoint().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    t.hold_index_builds();
    t.inner.hooks.release();
    let accepted = accepted.wait().await.unwrap();
    assert_eq!(t.watermarks().unwrap().committed().csn, 3);
    assert_eq!(t.watermarks().unwrap().indexed().csn, 2);
    assert!(matches!(
        t.resolve_operation(accepted.operation.clone())
            .await
            .unwrap()
            .state,
        OperationState::Committed(_)
    ));
    assert!(matches!(
        t.await_indexed(accepted.commit_point()).await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert!(matches!(
        t.await_checkpointed(first.commit_point()).await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    t.await_indexed(second.commit_point()).await.unwrap();
    t.release_index_builds();
    until(|| t.watermarks().unwrap().indexed().csn == 3).await;
    t.await_indexed(accepted.commit_point()).await.unwrap();
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    assert!(matches!(
        t.try_submit_put(batch(vec![13])),
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert!(t.resume_publication("wrong-id").is_err());
    let id = ready.publication.unwrap();
    memory.mode.store(3, Ordering::Release);
    assert!(
        matches!(
            t.resume_publication(&id).unwrap().wait().await,
            Err(EngineError::PublicationUnknown { .. })
        ),
        "old CURRENT after a committed CAS is not rejection"
    );
    memory.mode.store(0, Ordering::Release);
    t.inner.publication_hooks.arm(CheckpointPhase::Install);
    let resume = t.resume_publication(&id).unwrap();
    until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    assert_eq!(
        t.watermarks().unwrap().checkpointed().csn,
        0,
        "remote confirmation alone cannot advance C"
    );
    t.inner.publication_hooks.release.notify_one();
    assert_eq!(resume.wait().await.unwrap(), first.commit_point());
    t.await_indexed(accepted.commit_point()).await.unwrap();
    t.await_checkpointed(first.commit_point()).await.unwrap();
    let view = t.read_view().unwrap();
    assert_eq!(view.checkpoint_csn(), 1);
    assert_eq!(view.tail().interval(), (1, 3));
    assert_eq!(view.roots().winners().len(), 2);
    let base = super::tests::base_values(&view);
    assert_eq!(base.len(), 1);
    assert_eq!(base[0].stamp.mutation_ordinal, 1);
    assert_eq!(old.checkpoint_csn(), 0);
    assert_eq!(old.roots().winners().len(), 2);
    {
        let attempts = memory.attempts.lock().unwrap();
        let (original, condition) = &attempts[0];
        for (b, c) in &*attempts {
            assert_eq!(b.as_slice(), original.as_slice());
            assert_eq!(format!("{c:?}"), format!("{condition:?}"));
        }
    }
    t.discard_local_checkpoint().await.unwrap();
    let after_install = t.put(batch(vec![7])).await.unwrap();
    assert_eq!(after_install.original.observed_checkpoint, 1);
    t.await_indexed(after_install.commit_point()).await.unwrap();
    let next = t.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(next.target, after_install.commit_point());
    assert_eq!(t.read_view().unwrap().directories().unwrap().generation, 2);
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(super::tests::base_values(&t.read_view().unwrap()).len(), 3);
    t.discard_local_checkpoint().await.unwrap();
    assert!(
        t.request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .publication
            .is_none()
    );
    close(&service, &tables).await;
    assert_eq!(base.len(), 1);
    assert_eq!(old.roots().winners().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_current_and_retry_precondition_are_unknown_until_confirmed_fence() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["fence"]).await;
    let t = &tables[0];
    let (memory, _, id) = local_proposal(t, &c).await;
    let key = crate::authority::current_key(t.identity()).unwrap();
    memory.mode.store(2, Ordering::Release);
    assert!(matches!(
        t.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert!(matches!(
        t.resume_publication(&id).unwrap().wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    assert!(t.inner.checkpoint.lock().unwrap().test_has_pending());
    memory.mode.store(0, Ordering::Release);
    assert!(matches!(
        t.recover_publication(&id).unwrap().wait().await,
        Err(EngineError::PublicationExcluded { .. })
    ));
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    let (bytes, condition) = memory.attempts.lock().unwrap()[0].clone();
    assert!(matches!(
        memory.write(key, bytes, condition),
        Err(ObjectError::PreconditionFailed)
    ));
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    let later = t.put(batch(vec![2])).await.unwrap();
    t.await_indexed(later.commit_point()).await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publication_phases_are_service_owned_through_observer_cancellation_and_close() {
    for phase in [
        Hold::Phase(CheckpointPhase::Upload),
        Hold::Phase(CheckpointPhase::PrepareInstall),
        Hold::Phase(CheckpointPhase::Publish),
        Hold::Phase(CheckpointPhase::Install),
        Hold::Switch,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = configured(&dir);
        let (_, service, tables) = fixture(&c, &["close"]).await;
        let t = &tables[0];
        bind(t, &c).await;
        let put = t.put(batch(vec![1])).await.unwrap();
        t.await_indexed(put.commit_point()).await.unwrap();
        t.request_checkpoint().unwrap().wait().await.unwrap();
        t.inner.publication_hooks.arm(phase);
        let waiter = t.publish_checkpoint().unwrap();
        until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
        drop(waiter);
        let owner = t.clone();
        let close = tokio::spawn(async move { owner.close().await });
        until(|| t.inner.closing.load(Ordering::Acquire)).await;
        assert!(!close.is_finished());
        close.abort();
        t.inner.publication_hooks.release.notify_one();
        let report = t.close().await.unwrap();
        assert!(
            report.failures.is_empty(),
            "{phase:?}: {:?}",
            report.failures
        );
        assert_eq!(t.watermarks().unwrap().checkpointed().csn, put.original.csn);
        assert!(matches!(
            t.resolve_operation(put.operation).await.unwrap().state,
            OperationState::Committed(_)
        ));
        service.wal.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_retains_unknown_sources_and_reports_original_identity() {
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["unknown_close"]).await;
    let t = &tables[0];
    let (memory, _, id) = local_proposal(t, &c).await;
    memory.mode.store(1, Ordering::Release);
    assert!(t.publish_checkpoint().unwrap().wait().await.is_err());
    let report = t.close().await.unwrap();
    assert!(report.failures.iter().any(|e| matches!(e, EngineError::PublicationUnknown { publication_id, .. } if publication_id == &id)));
    assert!(t.checkpoint_sample().local_directory.unwrap().exists());
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_cas_handoff_failure_never_publishes_and_epoch_advance_retries() {
    use crate::write::lanes::MaintenanceHost;

    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let (_, service, tables) = fixture(&c, &["handoff"]).await;
    let t = &tables[0];
    let memory = bind(t, &c).await;
    let put = t.put(batch(vec![1])).await.unwrap();
    t.await_indexed(put.commit_point()).await.unwrap();
    // Own the manual rounds. Releasing the handoff reservation also enables
    // automatic maintenance to discard the failed proposal and retry.
    until(|| t.inner.try_claim_maintenance()).await;
    t.inner.begin_maintenance_turn();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let key = crate::authority::current_key(t.identity()).unwrap();
    let old = memory
        .read(ReadTarget::Latest(key.clone()), 65536)
        .await
        .unwrap();
    // A failed marker sync must leave CURRENT and the locally visible base unchanged.
    let directory = crate::directory::bbtree::local::directory(
        std::path::Path::new(&c.checkpoint.directory),
        t.identity(),
    );
    let blocked = directory.join("installed.tmp");
    std::fs::create_dir_all(&blocked).unwrap();
    assert!(matches!(
        t.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::LocalIo(_))
    ));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert!(!directory.join("installed.json").exists());
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    std::fs::remove_dir(blocked).unwrap();
    t.discard_local_checkpoint().await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let reservation = crate::write::tests::handoff_lease(
        t,
        c.write.index_handoff_pool_bytes,
        "test handoff exhaustion",
    );
    assert!(matches!(
        t.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::ReservationRejected(e)) if e.dimension == "index handoff"
    ));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert_eq!(
        memory
            .read(ReadTarget::Latest(key.clone()), 65536)
            .await
            .unwrap()
            .identity,
        old.identity
    );
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    drop(reservation);
    t.discard_local_checkpoint().await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    t.inner.publication_hooks.arm(CheckpointPhase::Install);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    {
        let mut p = t.inner.publication.lock().unwrap();
        let mut view = (*p.index.view).clone();
        view.view_generation += 1;
        p.index.view = Arc::new(view);
    }
    t.inner.publication_hooks.release.notify_one();
    assert_eq!(waiter.wait().await.unwrap(), put.commit_point());
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 1);
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    t.inner.release_maintenance();
    t.put(batch(vec![2])).await.unwrap();
    assert!(matches!(
        t.resolve_operation(put.operation).await.unwrap().state,
        OperationState::Committed(_)
    ));
    assert!(t.close().await.unwrap().failures.is_empty());
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uploaded_orphans_do_not_change_fenced_restart_authority() {
    use super::analytics_checkpoint_tests::database::Database;
    use crate::catalog::{CreateOptions, TableSpec};
    let dir = tempfile::tempdir().unwrap();
    let c = configured(&dir);
    let memory = Arc::new(Memory::default());
    let db = Database::initialize(memory.clone(), c.clone(), "db".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"orphan","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let writer = db.writer(&receipt.identity).unwrap();
    let put = writer.put(batch(vec![8, 8])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    let local = writer.request_checkpoint().unwrap().wait().await.unwrap();
    memory.mode.store(4, Ordering::Release);
    assert!(writer.publish_checkpoint().unwrap().wait().await.is_err());
    assert!(
        memory
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.as_str().contains(local.publication.as_ref().unwrap()))
    );
    memory.mode.store(0, Ordering::Release);
    assert!(db.close().await.is_err());
    let reopened = Database::open(memory, c, "db".into()).await.unwrap();
    let recovered = reopened.writer(&receipt.identity).unwrap();
    assert_eq!(recovered.watermarks().unwrap().checkpointed().csn, 0);
    recovered.await_indexed(put.commit_point()).await.unwrap();
    assert_eq!(recovered.read_view().unwrap().roots().winners().len(), 1);
    assert!(
        matches!(recovered.resolve_operation(put.operation).await.unwrap().state, OperationState::Committed(r) if r.result.original.affected_rows == 2)
    );
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_resolution_rejects_divergence_and_lost_install_owner() {
    for lost_owner in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = configured(&dir);
        c.checkpoint.retry_interval = Duration::from_millis(20);
        let (_, service, tables) = fixture(&c, &["fence_guard"]).await;
        let t = &tables[0];
        let (memory, _, _) = local_proposal(t, &c).await;
        memory.mode.store(2, Ordering::Release);
        assert!(matches!(
            t.publish_checkpoint().unwrap().wait().await,
            Err(EngineError::PublicationUnknown { .. })
        ));
        let attempts = memory.attempts.lock().unwrap().len();
        if lost_owner {
            let mut publication = t.inner.publication.lock().unwrap();
            Arc::make_mut(&mut publication.index.view).base = None;
        } else {
            let key = crate::authority::current_key(t.identity()).unwrap();
            let object = memory.objects.lock().unwrap()[&key].clone();
            let mut current: crate::authority::Current =
                serde_json::from_slice(object.bytes.as_slice()).unwrap();
            current.publication = "foreign".into();
            memory
                .write(
                    key,
                    crate::catalog::persistence::encode(&current, 65536).unwrap(),
                    WriteCondition::IfVersion(object.identity.version),
                )
                .unwrap();
        }
        memory.mode.store(0, Ordering::Release);
        until(|| {
            t.maintenance_sample().checkpoint_retry.class == Some(crate::api::RetryClass::Terminal)
        })
        .await;
        assert_eq!(
            memory.attempts.lock().unwrap().len(),
            attempts,
            "invalid authority must not start a fence"
        );
        assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
        let report = t.close().await.unwrap();
        assert!(!report.failures.is_empty());
        service.wal.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_and_automatic_resolution_share_active_round_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(20);
    c.checkpoint.retry_attempts = 128;
    // The round must cover the artifact uploads under parallel test load, so
    // the explicit publication reaches its CAS. A CURRENT write takes longer
    // than half a round (below), so one round makes at most two CAS attempts.
    c.checkpoint.retry_round_timeout = Duration::from_secs(2);
    let (_, service, tables) = fixture(&c, &["join_resolution"]).await;
    let t = &tables[0];
    let (memory, _, id) = local_proposal(t, &c).await;
    t.inner.publication_hooks.arm(CheckpointPhase::Resolve);
    memory.mode.store(2, Ordering::Release);
    let error = t.publish_checkpoint().unwrap().wait().await.unwrap_err();
    assert!(
        matches!(error, EngineError::PublicationUnknown { .. }),
        "the explicit CAS must be dispatched: {error:?}"
    );
    memory.delay_ms.store(1_000, Ordering::Release);
    until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    let first = t.resume_publication(&id).unwrap();
    let before = memory.attempts.lock().unwrap().len();
    for _ in 0..20 {
        let joined = t.recover_publication(&id).unwrap();
        assert_eq!(first.publication_id, joined.publication_id);
    }
    t.inner.publication_hooks.release.notify_one();
    first.wait().await.unwrap_err();
    assert!(memory.attempts.lock().unwrap().len() - before <= 2);
    assert!(
        t.checkpoint_sample().attempts < c.checkpoint.retry_attempts as u64,
        "absolute deadline ends the round before its count limit"
    );
    memory.delay_ms.store(0, Ordering::Release);
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_cleanup_failure_keeps_debt_and_stops_new_rounds() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(10);
    let (_, service, tables) = fixture(&c, &["cleanup_debt"]).await;
    let t = &tables[0];
    bind(t, &c).await;
    let put = t.put(batch(vec![1])).await.unwrap();
    t.await_indexed(put.commit_point()).await.unwrap();
    t.request_checkpoint().unwrap().wait().await.unwrap();
    let path = t.checkpoint_sample().local_directory.unwrap();
    t.inner.publication_hooks.arm(CheckpointPhase::Publish);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    let saved = path.with_extension("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::write(&path, b"cleanup obstruction").unwrap();
    t.inner.publication_hooks.release.notify_one();
    waiter.wait().await.unwrap();
    until(|| {
        t.maintenance_sample().checkpoint_retry.class == Some(crate::api::RetryClass::Terminal)
    })
    .await;
    assert!(matches!(
        t.checkpoint_sample().cleanup_failure,
        Some(EngineError::LocalIo(_))
    ));
    assert!(t.checkpoint_sample().cleanup_debt_bytes > 0);
    assert_eq!(t.checkpoint_sample().builds, 1);
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 1);
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(saved, path).unwrap();
    close(&service, &tables).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unclassified_cas_failure_retains_authority_obligation_without_auto_retry() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_interval = Duration::from_millis(10);
    let (_, service, tables) = fixture(&c, &["unclassified"]).await;
    let t = &tables[0];
    let (memory, _, _) = local_proposal(t, &c).await;
    memory.mode.store(5, Ordering::Release);
    assert!(matches!(
        t.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Object(ObjectError::Unclassified {
            writing: true,
            ..
        }))
    ));
    assert!(t.inner.checkpoint.lock().unwrap().test_has_pending());
    assert_eq!(
        t.maintenance_sample().checkpoint_retry.class,
        Some(crate::api::RetryClass::Terminal)
    );
    let turns = t.maintenance_sample().turns;
    until(|| t.maintenance_sample().turns >= turns + 3).await;
    assert_eq!(memory.attempts.lock().unwrap().len(), 1);
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    assert!(!t.close().await.unwrap().failures.is_empty());
    service.wal.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deadline_before_first_cas_does_not_create_unknown_publication() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(2);
    let (_, service, tables) = fixture(&c, &["before_cas_deadline"]).await;
    let t = &tables[0];
    let (memory, _, _) = local_proposal(t, &c).await;
    t.inner.publication_hooks.arm(CheckpointPhase::Publish);
    let waiter = t.publish_checkpoint().unwrap();
    until(|| t.inner.publication_hooks.entered.load(Ordering::Acquire)).await;
    let deadline = t
        .inner
        .checkpoint
        .lock()
        .unwrap()
        .require_round_deadline()
        .unwrap();
    tokio::time::sleep_until(deadline).await;
    t.inner.publication_hooks.release.notify_one();
    assert!(matches!(
        waiter.wait().await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert!(!t.inner.checkpoint.lock().unwrap().test_has_pending());
    assert!(t.inner.publication.lock().unwrap().index.pause.is_none());
    assert_eq!(t.watermarks().unwrap().checkpointed().csn, 0);
    close(&service, &tables).await;
}

/// Every control-object outcome keeps the `EngineError` category that the
/// Catalog-error path produced before checkpoint publication used
/// `object_store::control` directly.
#[test]
fn control_errors_keep_checkpoint_error_categories() {
    use crate::object_store::control::ControlError;
    let map = super::publication::remote_error;
    assert!(matches!(
        map(ControlError::Object(ObjectError::Transient("t".into()))),
        EngineError::Object(ObjectError::Transient(reason)) if reason == "t"
    ));
    assert!(matches!(
        map(ControlError::ResourceExhausted),
        EngineError::ResourceExhausted {
            resource: "checkpoint remote metadata"
        }
    ));
    assert!(matches!(
        map(ControlError::InvalidInput("i".into())),
        EngineError::InvalidInput { reason } if reason == "i"
    ));
    assert!(matches!(
        map(ControlError::Corruption("c".into())),
        EngineError::Corruption { reason } if reason == "c"
    ));
    assert!(matches!(
        map(ControlError::Conflict("x".into())),
        EngineError::Conflict { reason } if reason == "x"
    ));
    assert!(matches!(
        map(ControlError::OutcomeUnknown { key: "k".into() }),
        EngineError::Object(ObjectError::OutcomeUnknown(key)) if key == "k"
    ));
}

#[path = "publication_tests/histories.rs"]
mod histories;
