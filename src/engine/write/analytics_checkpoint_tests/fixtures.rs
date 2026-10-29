use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::vec::IntoIter;

use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio::{task, time};

use super::super::publication_tests::Memory;
use super::super::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};
use super::super::{analytics_tests, compaction, publication_tests};
use super::*;
use crate::api::{EngineError, QueryableTracker, Writer};
use crate::catalog::PhysicalLayoutSpec;
use crate::catalog::persistence::Limits;
use crate::checkpoint::LocalReady;
use crate::checkpoint::compaction::plan::Candidate;
use crate::checkpoint::compaction::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::common::config::{AnalyticsFormatLimits, KivoConfig};
use crate::common::identity::VersionStamp;
use crate::index::base::{
    BaseLocation, DescriptorBatch, DescriptorRequest, DescriptorSource, DescriptorStream,
    DirectorySnapshot, PkRequest, PkResults, PkSnapshot,
};
use crate::object_store::{S3Credentials, S3Store};
use crate::storage::analytics::{DirectoryKind, FileState, ObjectKind, ObjectRef};
use crate::wal::{AppendGroup, DecidedRecord, SchemaDefinition};
use crate::{authority, checkpoint};

pub(in crate::write) async fn setup(
    c: &KivoConfig,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<Memory>,
    Arc<Reader<Memory>>,
) {
    setup_with_limits(c, AnalyticsFormatLimits::correctness_profile()).await
}

pub(super) async fn setup_with_limits(
    c: &KivoConfig,
    limits: AnalyticsFormatLimits,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<Memory>,
    Arc<Reader<Memory>>,
) {
    setup_with_layout(c, limits, PhysicalLayoutSpec::default()).await
}

pub(super) async fn setup_with_layout(
    c: &KivoConfig,
    limits: AnalyticsFormatLimits,
    layout: PhysicalLayoutSpec,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<Memory>,
    Arc<Reader<Memory>>,
) {
    let (service, table, _) = analytics_tests::fixture_with_layout(c, limits, layout).await;
    let memory = publication_tests::bind(&table, c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            memory.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
        )
        .unwrap();
    (service, table, memory, reader)
}

pub(super) fn s3_store(c: &KivoConfig) -> Arc<S3Store> {
    Arc::new(
        S3Store::new(
            &c.s3,
            c.objects.clone(),
            Some(S3Credentials {
                access_key: "kivodb-rs-dev".into(),
                secret_key: "local-test-only".into(),
                token: None,
            }),
        )
        .unwrap(),
    )
}

pub(super) async fn s3_setup(
    endpoint: &str,
    dir: &tempfile::TempDir,
) -> (KivoConfig, WriteTable, Arc<S3Store>) {
    s3_setup_configured(endpoint, dir, |_| {}).await
}

pub(super) async fn s3_setup_configured(
    endpoint: &str,
    dir: &tempfile::TempDir,
    configure: impl FnOnce(&mut KivoConfig),
) -> (KivoConfig, WriteTable, Arc<S3Store>) {
    let mut c = publication_tests::configured(dir);
    c.s3.bucket = "kivodb-rs-tests".into();
    c.s3.endpoint = endpoint.into();
    c.s3.prefix = format!("analytics-s6/{}/", uuid::Uuid::new_v4());
    c.s3.force_path_style = true;
    c.s3.region = "us-east-1".into();
    c.checkpoint.retry_attempts = 1;
    c.checkpoint.retry_interval = Duration::from_millis(100);
    c.checkpoint.retry_backoff_max = Duration::from_millis(200);
    c.checkpoint.retry_round_timeout = Duration::from_secs(3);
    c.catalog.io_timeout = Duration::from_millis(100);
    c.analytics_write.retry_attempts = 1;
    c.analytics_write.retry_timeout = Duration::from_millis(300);
    configure(&mut c);
    let (_, table, _) = analytics_tests::fixture(&c).await;
    let s3 = s3_store(&c);
    let limits = Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: Default::default(),
    };
    let head = authority::initialize(s3.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    table.bind_base(&head).unwrap();
    table.bind_remote(s3.clone(), limits, head);
    let reader = Arc::new(Reader {
        objects: s3.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            s3.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader,
        )
        .unwrap();
    (c, table, s3)
}

pub(super) async fn wait_s3(mut ready: impl FnMut() -> bool) {
    time::timeout(Duration::from_secs(20), async {
        while !ready() {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("S6 S3 condition deadline");
}

pub(super) async fn persist_and_replay(table: &WriteTable, record: DecidedRecord) {
    table
        .inner
        .service
        .wal
        .submit(AppendGroup {
            identity: table.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.replay(record).unwrap();
}

pub(super) struct RecoveryFixture<S = Memory> {
    pub(super) reader: Arc<Reader<S>>,
    pub(super) snapshot: Arc<DirectorySnapshot>,
}

impl<S: MetadataObjects + 'static> RecoverySource for RecoveryFixture<S> {
    fn load(&self, request: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async move {
            assert_eq!(
                request.manifest.key.as_str(),
                self.snapshot.manifest.as_ref().unwrap().key()
            );
            assert!(request.output_bytes > 0);
            let control: serde_json::Value =
                serde_json::from_slice(request.bytes.as_slice()).unwrap();
            let schema = &control["schema"];
            let reference = ObjectRef::new(
                schema["key"].as_str().unwrap().into(),
                schema["version"].as_str().unwrap().into(),
                schema["length"].as_u64().unwrap(),
                serde_json::from_value(schema["sha256"].clone()).unwrap(),
                ObjectKind::Schema,
            )
            .unwrap();
            let object = self.reader.object(&reference).await?;
            let stored: SchemaDefinition = serde_json::from_slice(object.bytes.as_slice()).unwrap();
            assert_eq!(
                stored.definition,
                serde_json::to_value(request.schema.as_ref()).unwrap()
            );
            for (kind, root) in [
                (DirectoryKind::Primary, &self.snapshot.primary),
                (DirectoryKind::Operation, &self.snapshot.operations),
                (DirectoryKind::Revision, &self.snapshot.revisions),
            ] {
                if let Some(root) = root {
                    self.reader.page(kind, root.clone()).await?;
                }
            }
            let mut snapshot = (*self.snapshot).clone();
            if let Some(files) = &self.snapshot.files {
                snapshot.files = Some(
                    self.reader
                        .file_metadata(files, request.output_bytes, request.lease.clone())
                        .await?,
                );
            }
            snapshot.lease = Some(request.lease);
            Ok(RecoveryRoots {
                snapshot: Arc::new(snapshot),
                primary: self.reader.clone(),
                operations: self.reader.clone(),
            })
        })
    }
}

pub(super) struct FilesFixture {
    pub(super) snapshot: Arc<DirectorySnapshot>,
    pub(super) files: Vec<FileState>,
}

pub(in crate::write) struct FilesStreamFixture {
    pub(in crate::write) snapshot: Arc<DirectorySnapshot>,
    pub(in crate::write) files: IntoIter<FileState>,
    pub(in crate::write) max: usize,
    pub(in crate::write) lease: Arc<dyn Send + Sync>,
}

impl DescriptorSource for FilesFixture {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            assert_eq!(request.snapshot.manifest, self.snapshot.manifest);
            Ok(Box::new(FilesStreamFixture {
                snapshot: request.snapshot,
                files: self.files.clone().into_iter(),
                max: request.max_files,
                lease: request.lease,
            }) as Box<dyn DescriptorStream>)
        })
    }
}

impl DescriptorStream for FilesStreamFixture {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<DescriptorBatch>, EngineError>> {
        Box::pin(async move {
            let files: Vec<_> = self.files.by_ref().take(self.max).collect();
            Ok((!files.is_empty()).then(|| DescriptorBatch {
                snapshot: self.snapshot.clone(),
                files,
                lease: self.lease.clone(),
            }))
        })
    }
}

pub(super) struct RowsStreamFixture {
    pub(super) batch: Option<CompactionBatch>,
    pub(super) physical: u64,
    pub(super) live: u64,
}

impl CompactionInput for RowsStreamFixture {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            Ok(match self.batch.take() {
                Some(batch) => CompactionItem::Batch(batch),
                None => CompactionItem::End {
                    physical_rows: self.physical,
                    live_rows: self.live,
                },
            })
        })
    }
}

pub(in crate::write) async fn fixture_files<S: MetadataObjects>(
    reader: &Reader<S>,
    snapshot: Arc<DirectorySnapshot>,
) -> Vec<FileState> {
    let _ = reader;
    let mut files = snapshot
        .files
        .as_ref()
        .map_or_else(Vec::new, |files| files.files().unwrap());
    files.sort_by_key(|f| FileKey::from_file(f.data()));
    files
}

pub(super) struct BadEndSource;

impl CompactionSource for BadEndSource {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            Ok(Box::new(RowsStreamFixture {
                batch: None,
                physical: request.file.data().row_count() - 1,
                live: 0,
            }) as Box<dyn CompactionInput>)
        })
    }
}

pub(super) struct RepeatedRowInput {
    pub(super) batch: CompactionBatch,
}

impl CompactionInput for RepeatedRowInput {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async {
            Ok(CompactionItem::Batch(CompactionBatch {
                rows: self.batch.rows.slice(0, 1),
                ordinals: vec![self.batch.ordinals[0]],
                stamps: vec![self.batch.stamps[0]],
                lease: self.batch.lease.clone(),
            }))
        })
    }
}

impl CompactionSource for RepeatedRowSource {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            let mut source = CompactionSource::open(self.0.as_ref(), request).await?;
            let CompactionItem::Batch(batch) = source.next().await? else {
                panic!("fixture needs a live batch")
            };
            Ok(Box::new(RepeatedRowInput { batch }) as Box<dyn CompactionInput>)
        })
    }
}

pub(in crate::write) async fn compaction_flush_values(table: &WriteTable, values: Vec<i64>) {
    let result = table.put(batch(values)).await.unwrap();
    table.await_queryable(result.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

pub(in crate::write) async fn compaction_potential(
    table: &WriteTable,
    reader: &Reader<Memory>,
) -> (u64, usize, usize, usize) {
    use crate::checkpoint::compaction::Cursor;
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let files = fixture_files(reader, snapshot.clone()).await;
    let mut live = Vec::new();
    for file in &files {
        let mut cursor = Cursor::open(
            reader,
            CompactionRequest {
                snapshot: snapshot.clone(),
                file: file.clone(),
                schema: view.schema().clone(),
                output_bytes: 4 << 20,
                deadline: Instant::now() + Duration::from_secs(30),
                lease: Arc::new(()),
            },
        )
        .await
        .unwrap();
        while let Some((_, rows)) = cursor.next().await.unwrap() {
            live.extend(rows.into_iter().map(|row| row.cluster));
        }
    }
    let fanout = live
        .iter()
        .map(|key| {
            files
                .iter()
                .filter(|file| {
                    let (min, max) = file.data().cluster_bounds();
                    file.deleted().cardinality() < file.data().row_count()
                        && min <= key.as_slice()
                        && key.as_slice() <= max
                })
                .count()
        })
        .sum();
    (
        files.iter().map(|file| file.deleted().cardinality()).sum(),
        files.len(),
        fanout,
        live.len(),
    )
}

pub(super) struct HeldCompactionSource {
    pub(super) reader: Arc<Reader<Memory>>,
    pub(super) entered: Semaphore,
    pub(super) release: Semaphore,
}

impl CompactionSource for HeldCompactionSource {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            CompactionSource::open(self.reader.as_ref(), request).await
        })
    }
}

pub(super) async fn fixed_compaction(table: &WriteTable, candidate: Candidate) -> LocalReady {
    let service = &table.inner.service;
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let completion = table.request_compaction().unwrap();
    time::timeout(Duration::from_secs(10), async {
        loop {
            if service.compaction_queue.lock().unwrap().ready_count() == 1 {
                break;
            }
            task::yield_now().await;
        }
    })
    .await
    .unwrap();
    compaction::replace_candidate_for_test(&table.inner, candidate);
    drop(permit);
    completion.wait().await.unwrap()
}

/// A bounded fixture batch lookup for the large partition test. Each verified
/// directory leaf is decoded once per request, rather than once per key.
pub(super) struct BatchPrimaryFixture {
    pub(super) reader: Arc<Reader<Memory>>,
    pub(super) captured: Mutex<Option<Arc<BatchPrimaryCapture>>>,
}

pub(super) struct BatchPrimaryCapture {
    pub(super) snapshot: Arc<DirectorySnapshot>,
    pub(super) values: BTreeMap<Vec<u8>, BaseLocation>,
}

impl PkSnapshot for BatchPrimaryFixture {
    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            let existing = self.captured.lock().unwrap().clone();
            let captured = if let Some(captured) =
                existing.filter(|capture| capture.snapshot.primary == request.snapshot.primary)
            {
                captured
            } else {
                let files = fixture_files(&self.reader, request.snapshot.clone()).await;
                let mut pending: Vec<_> = request.snapshot.primary.iter().cloned().collect();
                let mut values = BTreeMap::new();
                while let Some(reference) = pending.pop() {
                    let verified = self.reader.page(DirectoryKind::Primary, reference).await?;
                    match verified.page().map_err(checkpoint::corrupt)?.entries() {
                        Entries::Internal(children) => {
                            pending.extend(children.iter().map(|child| child.page.clone()))
                        }
                        Entries::Leaf(entries) => {
                            for entry in entries {
                                let LeafValue::Primary(value) = &entry.value else {
                                    return Err(checkpoint::corrupt("fixture primary type"));
                                };
                                let state = files
                                    .iter()
                                    .find(|file| {
                                        FileKey::from_file(file.data()) == value.location.0
                                    })
                                    .unwrap();
                                assert_eq!(
                                    state.deleted().cardinality(),
                                    0,
                                    "partition fixture has no deleted rows"
                                );
                                assert!(value.location.1 < state.data().row_count());
                                values.insert(
                                    entry.key.clone(),
                                    BaseLocation {
                                        stamp: VersionStamp {
                                            revision: value.revision,
                                            mutation_ordinal: value.mutation_ordinal,
                                        },
                                        file_key: value.location.0.clone(),
                                        state: state.clone(),
                                        ordinal: value.location.1,
                                    },
                                );
                            }
                        }
                    }
                }
                let captured = Arc::new(BatchPrimaryCapture {
                    snapshot: request.snapshot.clone(),
                    values,
                });
                let old = self.captured.lock().unwrap().replace(captured.clone());
                drop(old);
                captured
            };
            Ok(request
                .keys
                .into_iter()
                .map(|key| {
                    let location = captured.values.get(key.as_bytes()).cloned();
                    (key, location)
                })
                .collect())
        })
    }
}

pub(super) struct BatchWindow(pub(super) Arc<AtomicUsize>);

impl Drop for BatchWindow {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) struct ChunkedRowsInput {
    pub(super) window: Arc<AtomicUsize>,
    pub(super) source: Box<dyn CompactionInput>,
    pub(super) pending: Option<CompactionBatch>,
    pub(super) offset: usize,
}

impl CompactionSource for ChunkedRowsFixture {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            let source = CompactionSource::open(self.0.as_ref(), request).await?;
            Ok(Box::new(ChunkedRowsInput {
                window: Arc::new(AtomicUsize::new(0)),
                source,
                pending: None,
                offset: 0,
            }) as Box<dyn CompactionInput>)
        })
    }
}

impl CompactionInput for ChunkedRowsInput {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            if self.pending.is_none() {
                match self.source.next().await? {
                    CompactionItem::Batch(batch) => {
                        self.pending = Some(batch);
                        self.offset = 0;
                    }
                    end => return Ok(end),
                }
            }
            let pending = self.pending.as_ref().unwrap();
            let end = (self.offset + 512).min(pending.rows.num_rows());
            let rows = arrow_select::take::take_record_batch(
                &pending.rows,
                &UInt64Array::from_iter_values(self.offset as u64..end as u64),
            )
            .unwrap();
            let active = self.window.fetch_add(1, Ordering::Relaxed) + 1;
            assert!(active <= 2, "one cursor may retain at most two batches");
            let batch = CompactionBatch {
                rows,
                ordinals: pending.ordinals[self.offset..end].to_vec(),
                stamps: pending.stamps[self.offset..end].to_vec(),
                lease: Arc::new((pending.lease.clone(), BatchWindow(self.window.clone()))),
            };
            self.offset = end;
            if end == pending.rows.num_rows() {
                self.pending = None;
            }
            Ok(CompactionItem::Batch(batch))
        })
    }
}

pub(super) struct WrongStampInput(pub(super) Box<dyn CompactionInput>);

impl CompactionInput for WrongStampInput {
    fn next(&mut self) -> BoxFuture<'_, Result<CompactionItem, EngineError>> {
        Box::pin(async move {
            let mut item = self.0.next().await?;
            if let CompactionItem::Batch(batch) = &mut item {
                for stamp in &mut batch.stamps {
                    stamp.mutation_ordinal += 1;
                }
            }
            Ok(item)
        })
    }
}

impl CompactionSource for WrongStampSource {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            let input = CompactionSource::open(self.0.as_ref(), request).await?;
            Ok(Box::new(WrongStampInput(input)) as Box<dyn CompactionInput>)
        })
    }
}

/// An unpersisted descriptor fixture. Its arrays, rather than a forged subtree
/// count, define the file membership used by the policy tests.
pub(super) fn virtual_files(
    source: &crate::storage::analytics::zonemap::Snapshot,
    entries: Vec<crate::storage::analytics::zonemap::Entry>,
    roots: std::collections::BTreeMap<String, Arc<crate::storage::analytics::SelectionRoot>>,
) -> Arc<crate::storage::analytics::zonemap::Snapshot> {
    use crate::storage::analytics::zonemap::{Directory, Shard, Snapshot, StoredShard};
    let shards = entries
        .chunks(4096)
        .map(|entries| StoredShard {
            object: source.index.clone(),
            shard: Arc::new(Shard::build(&source.layout, entries).unwrap()),
        })
        .collect();
    Arc::new(Snapshot {
        index: source.index.clone(),
        deletions: source.deletions.clone(),
        directory: Directory::new(shards).unwrap(),
        layout: source.layout.clone(),
        roots,
        retention: Arc::new(()),
    })
}
