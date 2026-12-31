use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Semaphore;

use super::*;
use crate::common::config::{ArtifactCaps, FileWriteConfig};
use crate::common::identity::TableHistory;
use crate::format::page::gc_graph::{Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node};
use crate::format::page::gc_graph_job::{
    ChunkSequence, GraphJobRecord, JobOrdinal, JobPhase, TransitionId,
};
use crate::format::page::gc_work::{WorkRecord, WorkSource, WorkState};
use crate::format::page::{LeafEntry, LeafValue};
use crate::object_store::{
    self, ListedObject, MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity,
    ObjectKey, ObjectVersion, ReadTarget, VerifiedBytes, WriteCondition,
};
use crate::resources::Ledger;
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{BuildError, Expectation, Mutation, PageSet};

struct Store {
    maintenance: collector_tests::Maintenance,
    objects: Mutex<HashMap<ObjectKey, Object>>,
    version: AtomicUsize,
    failure: AtomicU8,
    block: AtomicU8,
    block_read: AtomicU8,
    pack_reads: AtomicUsize,
    artifact_reads: AtomicUsize,
    snapshot_reads: AtomicUsize,
    current_reads: AtomicUsize,
    pack_writes: AtomicUsize,
    snapshot_writes: AtomicUsize,
    current_writes: AtomicUsize,
    fail_current_before: AtomicUsize,
    fail_current_after: AtomicUsize,
    entered: Semaphore,
    release: Semaphore,
}
impl Default for Store {
    fn default() -> Self {
        Self {
            maintenance: collector_tests::Maintenance::default(),
            objects: Mutex::new(HashMap::new()),
            version: AtomicUsize::new(0),
            failure: AtomicU8::new(0),
            block: AtomicU8::new(0),
            block_read: AtomicU8::new(0),
            pack_reads: AtomicUsize::new(0),
            artifact_reads: AtomicUsize::new(0),
            snapshot_reads: AtomicUsize::new(0),
            current_reads: AtomicUsize::new(0),
            pack_writes: AtomicUsize::new(0),
            snapshot_writes: AtomicUsize::new(0),
            current_writes: AtomicUsize::new(0),
            fail_current_before: AtomicUsize::new(0),
            fail_current_after: AtomicUsize::new(0),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}
fn phase(key: &ObjectKey) -> u8 {
    if key.as_str().contains("/gc/pack/") {
        1
    } else if key.as_str().contains("/gc/snapshot/") {
        2
    } else if key.as_str().ends_with("/gc/CURRENT.json") {
        3
    } else {
        0
    }
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let stage = phase(target.key());
        if stage == 0 {
            self.artifact_reads.fetch_add(1, Ordering::SeqCst);
        }
        if stage != 0
            && self
                .block_read
                .compare_exchange(stage, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if stage == 1 {
            self.maintenance.overlap_read().await;
            self.pack_reads.fetch_add(1, Ordering::SeqCst);
        } else if stage == 2 {
            self.snapshot_reads.fetch_add(1, Ordering::SeqCst);
        } else if stage == 3 {
            self.current_reads.fetch_add(1, Ordering::SeqCst);
        }
        if stage != 0 && self.failure.load(Ordering::SeqCst) == stage {
            return Err(ObjectError::Transient("injected read outage".into()));
        }
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        if object.bytes.len() > limit {
            return Err(ObjectError::ResourceExhausted);
        }
        if let ReadTarget::Pinned(expected) = target
            && object.identity != expected
        {
            return Err(ObjectError::PreconditionFailed);
        }
        Ok(object)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let stage = phase(&key);
        match stage {
            1 => {
                self.pack_writes.fetch_add(1, Ordering::SeqCst);
            }
            2 => {
                self.snapshot_writes.fetch_add(1, Ordering::SeqCst);
            }
            3 => {
                self.current_writes.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
        if stage != 0
            && self
                .block
                .compare_exchange(stage, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if stage == 3
            && self.fail_current_before.load(Ordering::SeqCst)
                == self.current_writes.load(Ordering::SeqCst)
        {
            return Err(ObjectError::Transient("before CURRENT publication".into()));
        }
        let mut objects = self.objects.lock().unwrap();
        let matches = match condition {
            WriteCondition::IfAbsent => !objects.contains_key(&key),
            WriteCondition::IfVersion(version) => objects
                .get(&key)
                .is_some_and(|object| object.identity.version == version),
        };
        if !matches {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(self.version.fetch_add(1, Ordering::SeqCst).to_string()),
            length: bytes.len() as u64,
            sha256: object_store::digest(bytes.as_slice()),
        };
        objects.insert(
            key,
            Object {
                identity: identity.clone(),
                // Remote storage retains bytes, not the client's upload lease.
                bytes: ObjectBytes::new(bytes.as_slice().to_vec(), bytes.len())?,
            },
        );
        if stage != 0 && self.failure.load(Ordering::SeqCst) == stage {
            return Err(ObjectError::OutcomeUnknown("injected reply loss".into()));
        }
        if stage == 3
            && self.fail_current_after.load(Ordering::SeqCst)
                == self.current_writes.load(Ordering::SeqCst)
        {
            return Err(ObjectError::OutcomeUnknown(
                "after CURRENT publication".into(),
            ));
        }
        Ok(identity)
    }

    async fn close(&self) {}
}
impl DataObjects for Store {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(key, bytes.bytes().clone(), WriteCondition::IfAbsent)
            .await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        let object = self.read(ReadTarget::Latest(key), length as usize).await?;
        if object.identity.length != length || object.identity.sha256 != sha256 {
            return Err(ObjectError::Corruption("immutable identity".into()));
        }
        Ok(object.identity)
    }

    fn version_bytes(&self) -> usize {
        32
    }
}
struct Fixture {
    store: Arc<Store>,
    ledger: Arc<Ledger>,
    writer: Arc<FileWriter<Store>>,
    _directory: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let store = Arc::new(Store::default());
        let ledger = Arc::new(Ledger::default());
        let directory = tempfile::tempdir().unwrap();
        let writer = FileWriter::new(
            store.clone(),
            ledger.clone(),
            FileWriteConfig {
                retry_attempts: 1,
                ..Default::default()
            },
            directory.path().into(),
            TableHistory {
                table_id: "database".into(),
                history_id: "gc-work".into(),
            },
        )
        .unwrap();
        Self {
            store,
            ledger,
            writer,
            _directory: directory,
        }
    }

    fn tree(&self) -> Tree {
        empty_work(
            "database",
            AnalyticsFormatLimits {
                directory_page: ArtifactCaps {
                    encoded: 128 << 10,
                    decoded: 1 << 20,
                },
                ..AnalyticsFormatLimits::correctness_profile()
            },
        )
        .unwrap()
        .with_reference_bound(crate::storage::analytics::ReferenceBound::new(32).unwrap())
    }

    fn empty_sweeps(&self) -> Candidate {
        empty_sweep("database", self.tree().limits().clone())
            .unwrap()
            .apply(&[], &PageSet::default(), 64 << 20)
            .unwrap()
    }

    fn empty_graph_jobs(&self) -> Candidate {
        empty_graph_job("database", self.tree().limits().clone())
            .unwrap()
            .apply(&[], &PageSet::default(), 64 << 20)
            .unwrap()
    }

    fn prepare(
        &self,
        tree: &Tree,
        pages: &PageSet,
        changes: &[Mutation],
        parent: Option<&ConfirmedRoot>,
    ) -> Commit<Store> {
        let candidate = tree.apply(changes, pages, 64 << 20).unwrap();
        Commit::prepare(
            self.store.clone(),
            self.writer.clone(),
            parent,
            "owner".into(),
            Candidates {
                sweep: self.empty_sweeps(),
                graph_job: self.empty_graph_jobs(),
                work: candidate,
                graph: empty_graph("database", tree.limits().clone())
                    .unwrap()
                    .apply(&[], &PageSet::default(), 64 << 20)
                    .unwrap(),
                source: empty_source("database", tree.limits().clone())
                    .unwrap()
                    .apply(&[], &PageSet::default(), 64 << 20)
                    .unwrap(),
            },
            GcPersistenceConfig::default(),
            Retained::new(()),
        )
        .unwrap()
    }

    async fn reopen(&self) -> Recovered {
        recover(
            self.store.as_ref(),
            &self.writer,
            "database",
            &GcPersistenceConfig::default(),
            deadline(),
        )
        .await
        .unwrap()
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

#[test]
fn gc_snapshot_requires_explicit_indexes_and_rejects_old_formats() {
    let config = GcPersistenceConfig::default();
    let snapshot = format::Snapshot::new(
        "database".into(),
        "owner".into(),
        GcRevision::next(None).unwrap(),
        AnalyticsFormatLimits::correctness_profile(),
        None,
    );
    let document: serde_json::Value =
        serde_json::from_slice(&snapshot.encode(&config).unwrap()).unwrap();
    for field in ["work", "source", "graph", "graph_job", "sweep"] {
        assert!(
            document.get(field).is_some(),
            "{field} must be explicit even when empty"
        );
        let mut missing = document.clone();
        missing.as_object_mut().unwrap().remove(field);
        let bytes =
            ObjectBytes::new(serde_json::to_vec(&missing).unwrap(), config.snapshot_bytes).unwrap();
        assert!(matches!(
            format::Snapshot::decode(&bytes, &config),
            Err(EngineError::Corruption { .. })
        ));
    }
    for old_format in [
        "kivodb.gc-work-snapshot/1",
        "kivodb.gc-source-work-snapshot/1",
        "kivodb.gc-source-work-graph-snapshot/1",
        "kivodb.gc-source-work-graph-job-snapshot/1",
    ] {
        let mut old = document.clone();
        old["format"] = serde_json::json!(old_format);
        let bytes =
            ObjectBytes::new(serde_json::to_vec(&old).unwrap(), config.snapshot_bytes).unwrap();
        assert!(matches!(
            format::Snapshot::decode(&bytes, &config),
            Err(EngineError::Unsupported { .. })
        ));
    }
}

fn changes(count: usize) -> Vec<Mutation> {
    (0..count)
        .map(|index| {
            let key = format!("rust-analytics-1/checkpoint/{index:06}");
            Mutation {
                expected: Expectation::Absent,
                key: key.as_bytes().to_vec(),
                value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                    object: ListedObject {
                        key: ObjectKey::new(key).unwrap(),
                        version: ObjectVersion("v".repeat(4096)),
                        length: 1,
                    },
                    sha256: Some([7; 32]),
                    source: WorkSource::Sweep { sweep_id: 1 },
                    state: WorkState::Unknown,
                    attempts: 2,
                    retry_at_ms: 99,
                    error_code: 1,
                }))),
            }
        })
        .collect()
}
async fn entries(
    recovered: &Recovered,
    reader: &reader::PageReader<Store>,
) -> (Vec<LeafEntry>, PageSet) {
    let mut pages = PageSet::default();
    loop {
        match recovered.work().scan(None, None, &pages, 1000) {
            Ok(entries) => return (entries, pages),
            Err(BuildError::NeedPages(references)) => {
                let decoded_bytes = references.iter().map(|page| page.decoded_bytes()).sum();
                let loaded = reader
                    .load(PageRequest {
                        references,
                        binding: recovered.work().binding().clone(),
                        decoded_bytes,
                        deadline: deadline(),
                        cancellation: ReadCancellation::default(),
                        lease: Retained::new(()),
                    })
                    .await
                    .unwrap();
                for page in loaded {
                    pages.insert(page);
                }
            }
            Err(error) => panic!("unexpected cold scan error: {error}"),
        }
    }
}

#[tokio::test]
async fn gc_snapshot_cold_reopen_completion_and_old_root_retention() {
    let fixture = Fixture::new();
    let changes = changes(160);
    let mut commit = fixture.prepare(&fixture.tree(), &PageSet::default(), &changes, None);
    let first = commit.finish(deadline()).await.unwrap();
    assert!(
        first.work().binding().level > 0,
        "exercise a multi-level persisted tree"
    );
    drop(commit);
    let reopened = fixture.reopen().await;
    let reader = reopened
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let (entries, pages) = entries(&reopened, &reader).await;
    assert_eq!(entries.len(), changes.len());
    for (entry, change) in entries.iter().zip(&changes) {
        assert_eq!(Some(&entry.value), change.value.as_ref());
    }
    let removals: Vec<_> = entries
        .into_iter()
        .map(|entry| Mutation {
            expected: Expectation::Value(entry.value),
            key: entry.key,
            value: None,
        })
        .collect();
    let mut complete =
        fixture.prepare(reopened.work(), &pages, &removals, Some(reopened.current()));
    let second = complete.finish(deadline()).await.unwrap();
    assert_eq!(second.current().revision().value(), 2);
    assert!(second.work().root().is_none());
    assert!(fixture.reopen().await.work().root().is_none());
    assert_eq!(
        first.work().scan(None, None, &pages, 1000).unwrap().len(),
        changes.len(),
        "old persisted root remains immutable"
    );
    let keys: Vec<_> = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert!(
        keys.iter()
            .all(|key| key.as_str().starts_with("rust-analytics-1/gc/"))
    );
    reader.close().await.unwrap();
    drop((first, reopened, second, complete, pages, reader));
    fixture.writer.close().await.unwrap();
    assert_eq!(fixture.ledger.used("file metadata"), 0);
    assert_eq!(fixture.ledger.used("file temporary"), 0);
}

#[tokio::test]
async fn gc_snapshot_upload_faults_keep_identity_and_publish_last() {
    for failed_phase in 1..=3 {
        let fixture = Fixture::new();
        fixture.store.failure.store(failed_phase, Ordering::SeqCst);
        let mut commit = fixture.prepare(&fixture.tree(), &PageSet::default(), &changes(10), None);
        assert!(commit.finish(deadline()).await.is_err());
        let before: HashMap<_, _> = fixture
            .store
            .objects
            .lock()
            .unwrap()
            .iter()
            .map(|(key, object)| (key.clone(), object.identity.clone()))
            .collect();
        if failed_phase < 3 {
            assert!(
                !before.keys().any(|key| phase(key) == 3),
                "CURRENT cannot precede dependency confirmation"
            );
        }
        fixture.store.failure.store(0, Ordering::SeqCst);
        let recovered = commit.finish(deadline()).await.unwrap();
        for (key, identity) in before {
            assert_eq!(
                fixture.store.objects.lock().unwrap()[&key].identity,
                identity
            );
        }
        let reader = recovered
            .reader(fixture.writer.clone(), GcPersistenceConfig::default())
            .unwrap();
        assert_eq!(entries(&fixture.reopen().await, &reader).await.0.len(), 10);
        reader.close().await.unwrap();
        drop((reader, recovered, commit));
        fixture.writer.close().await.unwrap();
        assert_eq!(fixture.ledger.used("file temporary"), 0);
    }
}

#[tokio::test]
async fn gc_snapshot_cancelled_observer_joins_original_dependency_uploads() {
    for blocked_phase in [1, 2, 4] {
        let fixture = Fixture::new();
        let tree = fixture.tree();
        let graph = empty_graph("database", tree.limits().clone())
            .unwrap()
            .apply(&graph_changes(2), &PageSet::default(), 64 << 20)
            .unwrap();
        let mut commit = fixture.prepare(&tree, &PageSet::default(), &changes(2), None);
        commit.graph = IndexCommit::new(graph).unwrap();
        commit
            .work
            .finish(&fixture.writer, deadline())
            .await
            .unwrap();
        commit
            .source
            .finish(&fixture.writer, deadline())
            .await
            .unwrap();
        let job_record = graph_job_record(0);
        let job = empty_graph_job("database", tree.limits().clone())
            .unwrap()
            .apply(
                &[Mutation {
                    key: job_record.key(),
                    expected: Expectation::Absent,
                    value: Some(LeafValue::GcGraphJob(Arc::new(job_record))),
                }],
                &PageSet::default(),
                64 << 20,
            )
            .unwrap();
        commit.graph_job = IndexCommit::new(job).unwrap();
        if blocked_phase == 4 {
            commit
                .graph
                .finish(&fixture.writer, deadline())
                .await
                .unwrap();
        }
        fixture.store.block.store(
            if blocked_phase == 4 { 1 } else { blocked_phase },
            Ordering::SeqCst,
        );
        {
            let pending = commit.finish(deadline());
            tokio::pin!(pending);
            tokio::select! {
                result = &mut pending => panic!("blocked upload returned {:?}", result.err()),
                permit = fixture.store.entered.acquire() => permit.unwrap().forget(),
            }
        }
        assert!(fixture.ledger.used("file temporary") > 0);
        assert!(
            !fixture
                .store
                .objects
                .lock()
                .unwrap()
                .keys()
                .any(|key| phase(key) == 3)
        );
        fixture.store.release.add_permits(1);
        let recovered = commit.finish(deadline()).await.unwrap();
        assert_eq!(
            fixture
                .store
                .objects
                .lock()
                .unwrap()
                .keys()
                .filter(|key| phase(key) == 2)
                .count(),
            1
        );
        assert_eq!(recovered.current().revision().value(), 1);
        let reader = recovered
            .reader(fixture.writer.clone(), GcPersistenceConfig::default())
            .unwrap();
        assert_eq!(loaded_tree(recovered.graph(), &reader).await.0.len(), 3);
        assert_eq!(loaded_tree(recovered.graph_job(), &reader).await.0.len(), 1);
        reader.close().await.unwrap();
        drop((commit, recovered, reader));
        fixture.writer.close().await.unwrap();
        assert_eq!(fixture.ledger.used("file temporary"), 0);
        assert_eq!(fixture.ledger.used("file metadata"), 0);
    }
}

#[tokio::test]
async fn gc_snapshot_reader_groups_packs_and_retains_decode_lease() {
    let fixture = Fixture::new();
    let mut commit = fixture.prepare(&fixture.tree(), &PageSet::default(), &changes(160), None);
    let recovered = commit.finish(deadline()).await.unwrap();
    let references = commit.work.packed.as_ref().unwrap().new_pages.clone();
    let distinct: std::collections::BTreeSet<_> = references
        .iter()
        .map(|page| page.pack().object().key())
        .collect();
    let packs = distinct.len();
    assert!(references.len() > packs);
    let lease = Arc::new(());
    let weak = Arc::downgrade(&lease);
    let reader = recovered
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    fixture.store.pack_reads.store(0, Ordering::SeqCst);
    let pages = reader
        .load(PageRequest {
            decoded_bytes: references.iter().map(|page| page.decoded_bytes()).sum(),
            references,
            binding: recovered.work().binding().clone(),
            deadline: deadline(),
            cancellation: ReadCancellation::default(),
            lease: Retained::from_arc(lease),
        })
        .await
        .unwrap();
    assert_eq!(fixture.store.pack_reads.load(Ordering::SeqCst), packs);
    assert!(weak.upgrade().is_some());
    reader.close().await.unwrap();
    drop(pages);
    assert!(
        weak.upgrade().is_none(),
        "the last decoded page owns the supplied lease"
    );
    drop((commit, recovered, reader));
    fixture.writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_snapshot_recovery_rejects_missing_or_corrupt_dependencies() {
    let fixture = Fixture::new();
    let mut commit = fixture.prepare(&fixture.tree(), &PageSet::default(), &changes(2), None);
    let recovered = commit.finish(deadline()).await.unwrap();
    let snapshot_key = recovered.current().snapshot().key.clone();
    let original = fixture
        .store
        .objects
        .lock()
        .unwrap()
        .remove(&snapshot_key)
        .unwrap();
    assert!(
        recover(
            fixture.store.as_ref(),
            &fixture.writer,
            "database",
            &GcPersistenceConfig::default(),
            deadline()
        )
        .await
        .is_err()
    );
    let mut corrupt = original.clone();
    corrupt.bytes = ObjectBytes::new(vec![b'x'; corrupt.bytes.len()], corrupt.bytes.len()).unwrap();
    fixture
        .store
        .objects
        .lock()
        .unwrap()
        .insert(snapshot_key.clone(), corrupt);
    assert!(
        recover(
            fixture.store.as_ref(),
            &fixture.writer,
            "database",
            &GcPersistenceConfig::default(),
            deadline()
        )
        .await
        .is_err()
    );
    fixture
        .store
        .objects
        .lock()
        .unwrap()
        .insert(snapshot_key, original.clone());
    for field in ["work", "source", "graph", "graph_job", "sweep"] {
        let mut missing: serde_json::Value =
            serde_json::from_slice(original.bytes.as_slice()).unwrap();
        missing.as_object_mut().unwrap().remove(field);
        let bytes = ObjectBytes::new(serde_json::to_vec(&missing).unwrap(), 65536).unwrap();
        assert!(format::Snapshot::decode(&bytes, &GcPersistenceConfig::default()).is_err());
    }
    for (pointer, value) in [
        ("/format", serde_json::json!("future")),
        ("/format", serde_json::json!("kivodb.gc-work-snapshot/1")),
        ("/work/level", serde_json::json!("32")),
        ("/work/offset", serde_json::json!("18446744073709551616")),
        ("/work/schema", serde_json::json!("00")),
        (
            "/work/object/key",
            serde_json::json!("rust-analytics-1/pack/foreign"),
        ),
    ] {
        let mut document: serde_json::Value =
            serde_json::from_slice(original.bytes.as_slice()).unwrap();
        *document.pointer_mut(pointer).unwrap() = value;
        let bytes = ObjectBytes::new(serde_json::to_vec(&document).unwrap(), 65536).unwrap();
        assert!(
            format::Snapshot::decode(&bytes, &GcPersistenceConfig::default()).is_err(),
            "invalid {pointer}"
        );
    }
    let reader = recovered
        .reader(fixture.writer.clone(), GcPersistenceConfig::default())
        .unwrap();
    let reference = commit.work.packed.as_ref().unwrap().root.clone().unwrap();
    let pack_key = ObjectKey::new(reference.pack().object().key()).unwrap();
    fixture.store.objects.lock().unwrap().remove(&pack_key);
    assert!(
        reader
            .load(PageRequest {
                references: vec![reference.clone()],
                binding: recovered.work().binding().clone(),
                decoded_bytes: reference.decoded_bytes(),
                deadline: deadline(),
                cancellation: ReadCancellation::default(),
                lease: Retained::new(())
            })
            .await
            .is_err()
    );
    reader.close().await.unwrap();
    drop((commit, recovered, reader));
    fixture.writer.close().await.unwrap();
}

fn source_record(ordinal: u64) -> crate::format::page::gc_source::SourceRecord {
    use crate::format::page::gc_source::{SourceRecord, Traversal};
    use crate::format::page::gc_work::CandidateOrdinal;
    let manifest = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/source").unwrap(),
        version: ObjectVersion("manifest-version".into()),
        length: 10,
        sha256: [1; 32],
    };
    SourceRecord {
        history: TableHistory {
            table_id: "table".into(),
            history_id: "history".into(),
        },
        completed_through: None,
        traversal: Some(Traversal {
            target_head: manifest.clone(),
            current: manifest,
            next_parent: None,
            next_candidate: CandidateOrdinal(ordinal),
        }),
    }
}

async fn loaded_tree(tree: &Tree, reader: &reader::PageReader<Store>) -> (Vec<LeafEntry>, PageSet) {
    let mut pages = PageSet::default();
    loop {
        match tree.scan(None, None, &pages, 1000) {
            Ok(entries) => return (entries, pages),
            Err(BuildError::NeedPages(references)) => {
                for page in reader
                    .load(PageRequest {
                        decoded_bytes: references.iter().map(|page| page.decoded_bytes()).sum(),
                        references,
                        binding: tree.binding().clone(),
                        deadline: deadline(),
                        cancellation: ReadCancellation::default(),
                        lease: Retained::new(()),
                    })
                    .await
                    .unwrap()
                {
                    pages.insert(page);
                }
            }
            Err(error) => panic!("cold index scan: {error}"),
        }
    }
}

fn graph_changes(edges: u64) -> Vec<Mutation> {
    let parent = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/graph-root").unwrap(),
        version: ObjectVersion("v".repeat(4096)),
        length: 100,
        sha256: [3; 32],
    };
    let mut records = vec![GraphRecord {
        object: parent.clone(),
        value: GraphValue::Node(Node {
            incoming: 0,
            roots: 1,
            coverage: Coverage::Complete { edges },
        }),
    }];
    records.extend((0..edges).map(|ordinal| GraphRecord {
        object: parent.clone(),
        value: GraphValue::Edge {
            ordinal: EdgeOrdinal(ordinal),
            child: ObjectIdentity {
                key: ObjectKey::new(format!("rust-analytics-1/pack/child-{ordinal:06}")).unwrap(),
                version: ObjectVersion("child-version".into()),
                length: ordinal + 1,
                sha256: [5; 32],
            },
        },
    }));
    records
        .into_iter()
        .map(|record| Mutation {
            key: record.key().unwrap(),
            expected: Expectation::Absent,
            value: Some(LeafValue::GcGraph(Arc::new(record))),
        })
        .collect()
}

fn graph_job_record(job: u64) -> GraphJobRecord {
    let root = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/graph-root").unwrap(),
        version: ObjectVersion("v".repeat(4096)),
        length: 100,
        sha256: [3; 32],
    };
    GraphJobRecord {
        transition: TransitionId::new("root-transition".into()).unwrap(),
        job: JobOrdinal(job),
        phase: JobPhase::Add,
        root: root.clone(),
        retained_root: None,
        object: root,
        next_edge: EdgeOrdinal(0),
        applied_chunk: ChunkSequence(1),
    }
}

#[path = "graph_tests.rs"]
mod graph_tests;

#[path = "sweep_tests.rs"]
mod sweep_tests;

#[path = "recovery_tests.rs"]
mod recovery_tests;

#[path = "owner_tests.rs"]
mod owner_tests;

#[path = "collector_tests.rs"]
mod collector_tests;

#[path = "collector_budget_tests.rs"]
mod collector_budget_tests;

#[path = "collector_shared_tests.rs"]
mod collector_shared_tests;

#[path = "collector_lineage_tests.rs"]
mod collector_lineage_tests;
