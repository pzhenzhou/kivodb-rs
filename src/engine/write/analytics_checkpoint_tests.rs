//! Controlled readers for the analytics writer acceptance tests. No production
//! reader is installed by these fixtures; every read pins a supplied root.
use arrow_array::{Array, FixedSizeBinaryArray, StringArray, UInt8Array, UInt64Array};
use futures_util::future::BoxFuture;

use super::tests::batch;
use super::*;
use crate::catalog::MetadataObjects;
use crate::index::base::*;
use crate::object_store::*;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::{Entries, FileKey, LeafValue, VerifiedPage};
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::*;

impl DataObjects for super::publication_tests::Memory {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        let hold = self.upload_hold.lock().unwrap().clone();
        if let Some(hold) = &hold {
            let active = hold.active.fetch_add(1, Ordering::Relaxed) + 1;
            hold.peak.fetch_max(active, Ordering::Relaxed);
            hold.entered.add_permits(1);
            hold.release.acquire().await.unwrap().forget();
        }
        let result = self
            .put(
                key,
                ObjectBytes::new(bytes.bytes().as_slice().to_vec(), usize::MAX)?,
                WriteCondition::IfAbsent,
            )
            .await;
        if let Some(hold) = hold {
            hold.active.fetch_sub(1, Ordering::Relaxed);
        }
        result
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        let object = self.read(ReadTarget::Latest(key), usize::MAX).await?;
        if object.identity.length != length || object.identity.sha256 != sha256 {
            return Err(ObjectError::Corruption("fixture data identity".into()));
        }
        Ok(object.identity)
    }

    fn version_bytes(&self) -> usize {
        32
    }
}
pub(super) struct Reader<S> {
    objects: Arc<S>,
    definition: Arc<TableDef>,
    format: Arc<HistoryFormat>,
    fail: AtomicBool,
    reads: Mutex<Vec<ObjectKind>>,
    pk_reads: std::sync::atomic::AtomicUsize,
}
impl<S: MetadataObjects> Reader<S> {
    async fn object(&self, r: &ObjectRef) -> Result<Object, EngineError> {
        if self.fail.load(Ordering::Acquire) {
            return Err(EngineError::Unsupported {
                operation: "injected analytics reader",
            });
        }
        self.reads.lock().unwrap().push(r.kind());
        let expected = ObjectIdentity {
            key: ObjectKey::new(r.key())?,
            version: ObjectVersion(r.version().into()),
            length: r.length(),
            sha256: *r.digest(),
        };
        let object = self
            .objects
            .read(ReadTarget::Pinned(expected.clone()), r.length() as usize)
            .await?;
        if object.identity != expected || digest(object.bytes.as_slice()) != *r.digest() {
            return Err(crate::checkpoint::corrupt("fixture object identity"));
        }
        Ok(object)
    }

    fn binding(&self, kind: DirectoryKind, r: &PageRef) -> Result<PageSchema, EngineError> {
        let comparator = match kind {
            DirectoryKind::GcWork
            | DirectoryKind::GcSource
            | DirectoryKind::GcGraph
            | DirectoryKind::GcGraphJob
            | DirectoryKind::GcSweep => {
                return Err(crate::checkpoint::corrupt("GC directory in table fixture"));
            }
            DirectoryKind::Primary => self
                .format
                .layout()
                .primary_comparator(&self.definition)
                .unwrap()
                .identity()
                .unwrap(),
            DirectoryKind::File => self
                .format
                .layout()
                .cluster_comparator(&self.definition)
                .unwrap()
                .identity()
                .unwrap(),
            DirectoryKind::Operation => digest(b"kivodb.operation-utf8/1"),
            DirectoryKind::Revision => digest(b"kivodb.revision-u64/1"),
            DirectoryKind::Selection => digest(b"kivodb.selection-u64/1"),
        };
        for level in 0..32 {
            let b = PageSchema {
                directory: kind,
                level,
                table: self.definition.identity().table_id.clone(),
                history: self.definition.identity().history_epoch.clone(),
                comparator,
            };
            if schema_identity(&page_schema(&b).unwrap()).unwrap() == *r.schema() {
                return Ok(b);
            }
        }
        Err(crate::checkpoint::corrupt("fixture page binding"))
    }

    async fn page(
        &self,
        kind: DirectoryKind,
        r: Arc<PageRef>,
    ) -> Result<VerifiedPage, EngineError> {
        let object = self.object(r.pack().object()).await?;
        let footer = r.pack().footer();
        if digest(&object.bytes.as_slice()[footer.offset() as usize..footer.end() as usize])
            != *r.pack().footer_digest()
        {
            return Err(crate::checkpoint::corrupt("fixture footer"));
        }
        let range = r.range();
        VerifiedPage::decode(
            r.clone(),
            bytes::Bytes::copy_from_slice(
                &object.bytes.as_slice()[range.offset() as usize..range.end() as usize],
            ),
            self.binding(kind, &r)?,
            self.definition.limits().max_key_bytes,
            self.format.limits().directory_page,
        )
        .map_err(crate::checkpoint::corrupt)
    }

    async fn lookup(
        &self,
        kind: DirectoryKind,
        root: Option<Arc<PageRef>>,
        key: &[u8],
    ) -> Result<Option<LeafValue>, EngineError> {
        let Some(mut reference) = root else {
            return Ok(None);
        };
        loop {
            let decoded = self.page(kind, reference).await?;
            let page = decoded.page().map_err(crate::checkpoint::corrupt)?;
            match page.entries() {
                Entries::Leaf(rows) => {
                    return Ok(rows
                        .binary_search_by(|r| r.key.as_slice().cmp(key))
                        .ok()
                        .map(|i| rows[i].value.clone()));
                }
                Entries::Internal(children) => {
                    let i = children.partition_point(|c| {
                        c.lower.as_ref().is_none_or(|lower| lower.as_slice() <= key)
                    });
                    reference = children[i - 1].page.clone();
                }
            }
        }
    }

    async fn deleted(
        &self,
        snapshot: Arc<DirectorySnapshot>,
        file: FileState,
        number: u64,
    ) -> Result<row_selection::RowSelection, EngineError> {
        use row_selection::*;
        let domain = Domain::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            DomainKind::File(file.data().file_id().into()),
            file.data().row_count(),
        )
        .unwrap();
        let (start, end) = selection_span(file.data().row_count(), number).unwrap();
        let value = match file.deleted().mode() {
            SelectionMode::None => return Ok(RowSelection::new(domain, Membership::None).unwrap()),
            SelectionMode::All => {
                return Ok(RowSelection::new(
                    domain,
                    Membership::Ranges(Arc::new(vec![(start, end)])),
                )
                .unwrap());
            }
            SelectionMode::Paged(root) => {
                self.lookup(
                    DirectoryKind::Selection,
                    Some(root.clone()),
                    &number.to_be_bytes(),
                )
                .await?
            }
        };
        let Some(LeafValue::Selection {
            page, cardinality, ..
        }) = value
        else {
            return Ok(RowSelection::new(domain, Membership::None).unwrap());
        };
        let object = self.object(&page).await?;
        let payload = SelectionPage::decode(
            object.bytes.as_slice(),
            *page.digest(),
            PageShape {
                rows: 1,
                file_keys: 0,
                key_bytes: 0,
                object_bytes: 4096,
                selection_items: 65536,
            },
            &domain,
            number,
            self.format.limits().selection_page,
        )
        .map_err(crate::checkpoint::corrupt)?;
        assert_eq!(payload.cardinality(), cardinality);
        let local: Vec<u64> = match payload.payload() {
            SelectionPayload::All => (0..end - start).collect(),
            SelectionPayload::Ranges(r) => {
                r.iter().flat_map(|(a, b)| *a..*b).map(u64::from).collect()
            }
            SelectionPayload::Positions(p) => p.iter().copied().map(u64::from).collect(),
            SelectionPayload::Bitmap(b) => {
                roaring::RoaringBitmap::deserialize_from(&mut std::io::Cursor::new(b))
                    .unwrap()
                    .iter()
                    .map(u64::from)
                    .collect()
            }
        };
        Ok(RowSelection::new(
            domain,
            Membership::Positions(Arc::new(local.into_iter().map(|p| p + start).collect())),
        )
        .unwrap())
    }
}
impl<S: MetadataObjects> PageSource for Reader<S> {
    fn load(&self, r: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async move {
            let mut pages = Vec::new();
            for reference in r.references {
                pages.push(self.page(r.binding.directory, reference).await?);
            }
            Ok(pages)
        })
    }
}
impl<S: MetadataObjects> PkSnapshot for Reader<S> {
    fn lookup_batch(&self, r: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        self.pk_reads.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let mut results = Vec::new();
            for key in r.keys {
                let value = self
                    .lookup(
                        DirectoryKind::Primary,
                        r.snapshot.primary.clone(),
                        key.as_bytes(),
                    )
                    .await?;
                let location = if let Some(LeafValue::Primary(value)) = value {
                    let Some(LeafValue::File(state)) = self
                        .lookup(
                            DirectoryKind::File,
                            r.snapshot.files.clone(),
                            &value.location.0.encoded(),
                        )
                        .await?
                    else {
                        return Err(crate::checkpoint::corrupt("fixture missing PK file"));
                    };
                    if FileKey::from_file(state.data()) != value.location.0
                        || value.location.1 >= state.data().row_count()
                        || self
                            .deleted(r.snapshot.clone(), state.clone(), value.location.1 / 65536)
                            .await?
                            .contains(value.location.1)
                            .unwrap()
                    {
                        return Err(crate::checkpoint::corrupt("fixture invalid live PK"));
                    }
                    Some(BaseLocation {
                        stamp: crate::common::identity::VersionStamp {
                            revision: value.revision,
                            mutation_ordinal: value.mutation_ordinal,
                        },
                        file_key: value.location.0,
                        state,
                        ordinal: value.location.1,
                    })
                } else {
                    None
                };
                results.push((key, location));
            }
            Ok(results)
        })
    }
}
impl<S: MetadataObjects> DeletionSource for Reader<S> {
    fn page(
        &self,
        r: DeletionRequest,
    ) -> BoxFuture<'_, Result<row_selection::RowSelection, EngineError>> {
        Box::pin(self.deleted(r.snapshot, r.file, r.number))
    }
}
impl<S: MetadataObjects> OperationSource for Reader<S> {
    fn lookup(
        &self,
        r: OperationRequest,
    ) -> BoxFuture<'_, Result<Option<RevisionRecord>, EngineError>> {
        Box::pin(async move {
            let Some(LeafValue::Operation {
                segment,
                record_index,
                revision,
            }) = self
                .lookup(
                    DirectoryKind::Operation,
                    r.snapshot.operations.clone(),
                    r.operation.as_bytes(),
                )
                .await?
            else {
                return Ok(None);
            };
            let expected = self
                .lookup(
                    DirectoryKind::Revision,
                    r.snapshot.revisions.clone(),
                    &revision.to_be_bytes(),
                )
                .await?;
            assert!(
                matches!(expected,Some(LeafValue::Revision{segment:ref other,record_index:i,kind:ResultKind::Data,..}) if other==&segment && i==record_index)
            );
            let object = self.object(&segment).await?;
            let mut reader = arrow_ipc::reader::FileReader::try_new(
                std::io::Cursor::new(object.bytes.as_slice()),
                None,
            )
            .unwrap();
            assert_eq!(reader.schema(), result_schema());
            let batch = reader.next().unwrap().unwrap();
            assert!(reader.next().is_none());
            let n = record_index as usize;
            let integer = |i: usize| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .value(n)
            };
            let tag = |i: usize| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap()
                    .value(n)
            };
            let hash = |i: usize| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .unwrap()
                    .value(n)
                    .try_into()
                    .unwrap()
            };
            assert_eq!(tag(2), ResultKind::Data as u8);
            assert!(batch.column(3).is_null(n));
            assert_eq!(integer(0), revision);
            let operation_id = batch
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(n)
                .to_owned();
            assert_eq!(operation_id, r.operation);
            Ok(Some(
                RevisionRecord::new(
                    revision,
                    hash(1),
                    OriginalResult::Data {
                        operation_id,
                        request_digest: hash(5),
                        outcome: crate::wal::OperationResult {
                            status: status_from_tag(tag(6)).unwrap(),
                            affected_rows: integer(7),
                            revision: integer(8),
                            observed_checkpoint: integer(9),
                        },
                    },
                    self.format.limits().result_segment,
                )
                .unwrap(),
            ))
        })
    }
}

pub(super) async fn setup(
    c: &KivoConfig,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<super::publication_tests::Memory>,
    Arc<Reader<super::publication_tests::Memory>>,
) {
    setup_with_limits(
        c,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    )
    .await
}

async fn setup_with_limits(
    c: &KivoConfig,
    limits: crate::common::config::AnalyticsFormatLimits,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<super::publication_tests::Memory>,
    Arc<Reader<super::publication_tests::Memory>>,
) {
    setup_with_layout(c, limits, crate::catalog::PhysicalLayoutSpec::default()).await
}

async fn setup_with_layout(
    c: &KivoConfig,
    limits: crate::common::config::AnalyticsFormatLimits,
    layout: crate::catalog::PhysicalLayoutSpec,
) -> (
    Arc<WriteService>,
    WriteTable,
    Arc<super::publication_tests::Memory>,
    Arc<Reader<super::publication_tests::Memory>>,
) {
    let (service, table, _) = super::analytics_tests::fixture_with_layout(c, limits, layout).await;
    let memory = super::publication_tests::bind(&table, c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_unavailable_result_reader_cannot_authorize_reclamation() {
    let dir = tempfile::tempdir().unwrap();
    let c = super::publication_tests::configured(&dir);
    let (_service, table, _) = super::analytics_tests::fixture(&c).await;
    let memory = super::publication_tests::bind(&table, &c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    assert!(matches!(
        table.bind_analytics_checkpoint(
            memory.clone(),
            reader.clone(),
            reader.clone(),
            reader,
            Arc::new(UnavailableOperationSource),
        ),
        Err(EngineError::Unsupported { .. })
    ));
    let put = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(put.revision()).await.unwrap();
    assert!(matches!(
        table.request_checkpoint().unwrap().wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert!(matches!(
        table.resolve_operation(put.operation).await.unwrap().state,
        OperationState::Committed(_)
    ));
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_splits_result_segments_at_history_caps() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let mut limits = crate::common::config::AnalyticsFormatLimits::correctness_profile();
    // The single-record bound remains legal. A 128-record batch must split.
    let single = IpcBounds::for_schema(
        &result_schema(),
        PageShape {
            rows: 1,
            file_keys: 0,
            key_bytes: 0,
            object_bytes: OBJECT_STRING_CAP as u64,
            selection_items: 0,
        },
    )
    .unwrap();
    limits.result_segment = crate::common::config::ArtifactCaps {
        encoded: single.encoded,
        decoded: single.decoded,
    };
    let (_service, table, memory, _reader) = setup_with_limits(&c, limits.clone()).await;
    let mut results = Vec::new();
    for i in 0..129 {
        results.push(table.put(batch(vec![i % 3])).await.unwrap());
    }
    table
        .await_queryable(results.last().unwrap().revision())
        .await
        .unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let segments = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(key, _)| key.as_str().contains("/results-"))
        .map(|(_, value)| value.identity.length)
        .collect::<Vec<_>>();
    assert!(segments.len() > 2, "{segments:?}");
    assert!(segments.iter().all(|n| *n <= limits.result_segment.encoded));
    let checkpoint = table.read_view().unwrap().checkpoint();
    drop(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .trim_results(checkpoint),
    );
    for original in results {
        let resolved = table
            .resolve_operation(original.operation.clone())
            .await
            .unwrap();
        assert!(matches!(resolved.state, OperationState::Committed(r) if r.result == original));
    }
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_reclamation_requires_install_and_consumer_floor() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let (_service, table, memory, reader) = setup(&c).await;
    let consumer = table
        .retain_wal(RevisionToken {
            identity: table.identity().clone(),
            revision: 0,
        })
        .unwrap();
    let first = table.put(batch(vec![1, 1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    let old = table.read_view().unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert_eq!(table.read_view().unwrap().checkpoint(), 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    table.request_maintenance().unwrap();
    wait_s3(|| table.maintenance_sample().retained_view_bytes > 0).await;
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert_eq!(old.tail().records().count(), 1);
    let publications = memory.attempts.lock().unwrap().len();
    consumer.advance(first.revision()).unwrap();
    wait_s3(|| table.maintenance_sample().reclaimed_through == first.original.revision).await;
    assert_eq!(memory.attempts.lock().unwrap().len(), publications);
    let resolved = table
        .resolve_operation(first.operation.clone())
        .await
        .unwrap();
    let OperationState::Committed(result) = resolved.state else {
        panic!("lost original result")
    };
    assert_eq!(result.result, first);
    assert!(reader.reads.lock().unwrap().contains(&ObjectKind::Results));
    assert!(table.maintenance_sample().retained_view_bytes > 0);
    drop(old);
    wait_s3(|| table.maintenance_sample().retained_view_bytes == 0).await;
    drop(consumer);
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_incremental_rebase_results_and_file_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![3, 1, 3, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    let old = table.read_view().unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![2, 4])).await.unwrap();
    table.await_queryable(survivor.revision()).await.unwrap();
    let published = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(published, first.revision());
    let view = table.read_view().unwrap();
    assert_eq!(view.queryable(), survivor.original.revision);
    assert_eq!(view.roots().base_overlay().len(), 1);
    assert_eq!(old.checkpoint(), 0);
    let base = view.directories().unwrap().clone();
    let old_key = view.roots().base_overlay().keys().next().unwrap().clone();
    let Some(LeafValue::File(first_file)) = reader
        .lookup(DirectoryKind::File, base.files.clone(), &old_key.encoded())
        .await
        .unwrap()
    else {
        panic!("first file absent")
    };
    let payload = match &old
        .tail()
        .record(first.original.revision)
        .unwrap()
        .record
        .body
    {
        crate::wal::RecordBody::Data {
            payload: Some(p), ..
        } => p.clone(),
        _ => panic!("missing original payload"),
    };
    let logical =
        arrow_select::take::take_record_batch(&payload, &UInt64Array::from(vec![1, 3, 2])).unwrap();
    let expected = crate::checkpoint::analytics::data::physical(
        old.schema(),
        &logical,
        UInt64Array::from(vec![first.original.revision; 3]),
        UInt64Array::from(vec![1, 3, 2]),
    )
    .unwrap();
    let object = memory
        .read(
            ReadTarget::Latest(ObjectKey::new(first_file.data().data().key()).unwrap()),
            usize::MAX,
        )
        .await
        .unwrap();
    let codec = crate::storage::VortexCodec::new(
        crate::common::config::StorageLimits::default(),
        vortex::io::runtime::tokio::TokioRuntime::current(),
    )
    .unwrap();
    let actual = codec
        .restore(object.bytes.as_slice().to_vec(), expected.schema(), 3)
        .await
        .unwrap();
    assert_eq!(actual, expected);

    table.discard_local_checkpoint().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let next = table.read_view().unwrap();
    assert_eq!(next.checkpoint(), survivor.original.revision);
    assert!(next.roots().primary().is_empty());
    assert_ne!(base.files, next.directories().unwrap().files);
    table.discard_local_checkpoint().await.unwrap();
    let third = table.put(batch(vec![1, 1])).await.unwrap();
    table.await_queryable(third.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let last = table.read_view().unwrap();
    let Some(LeafValue::File(cumulative)) = reader
        .lookup(
            DirectoryKind::File,
            last.directories().unwrap().files.clone(),
            &old_key.encoded(),
        )
        .await
        .unwrap()
    else {
        panic!("old file lost")
    };
    assert_eq!(cumulative.data(), first_file.data());
    assert_eq!(cumulative.deleted().cardinality(), 2);

    assert_eq!(
        memory
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.as_str().contains("/data-") && !k.as_str().ends_with(".integrity"))
            .count(),
        3
    );
    assert!(!reader.reads.lock().unwrap().contains(&ObjectKind::Data));
    {
        let mut p = table.inner.publication.lock().unwrap();
        drop(p.runs.trim_results(last.checkpoint()));
    }
    let resolved = table
        .resolve_operation(first.operation.clone())
        .await
        .unwrap();
    let OperationState::Committed(result) = resolved.state else {
        panic!("missing original result")
    };
    assert_eq!(result.result, first);
    drop((old, view, next, last));
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_unknown_keeps_original_prepared_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(10);
    let (_service, table, memory, _reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(survivor.revision()).await.unwrap();
    memory.mode.store(1, Ordering::Release);
    let ticket = table.publish_checkpoint().unwrap();
    let id = ticket.publication_id.clone();
    assert!(matches!(
        ticket.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
    assert!(matches!(
        table.submit_put(batch(vec![4])),
        Err(EngineError::PublicationUnknown { .. })
    ));
    let before = memory.attempts.lock().unwrap().clone();
    memory.mode.store(0, Ordering::Release);
    table.resume_publication(&id).unwrap().wait().await.unwrap();
    assert_eq!(table.progress().unwrap().checkpoint(), first.revision());
    assert_eq!(table.progress().unwrap().queryable(), survivor.revision());
    let after = memory.attempts.lock().unwrap().clone();
    assert!(after.iter().all(|(bytes,condition)| bytes.as_slice()==before[0].0.as_slice() && matches!((condition,&before[0].1),(WriteCondition::IfVersion(a),WriteCondition::IfVersion(b)) if a==b)));
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_rebase_reader_failure_restores_owned_pause() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(10);
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(survivor.revision()).await.unwrap();
    reader.fail.store(true, Ordering::Release);
    assert!(matches!(
        table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Unsupported {
            operation: "injected analytics reader"
        })
    ));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
    assert!(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .pause
            .is_none()
    );
    reader.fail.store(false, Ordering::Release);
    table.discard_local_checkpoint().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(table.progress().unwrap().checkpoint(), survivor.revision());
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_schema_result_only_and_delete_have_complete_coverage() {
    use crate::wal::{
        DecidedRecord, OperationResult, OperationStatus, RecordBody, SchemaDefinition,
    };
    let dir = tempfile::tempdir().unwrap();
    let c = super::publication_tests::configured(&dir);
    let (service, initial, _) = super::analytics_tests::fixture(&c).await;
    let def = initial.inner.definition.clone();
    initial.close().await.unwrap();
    let table = WriteTable::prepared(def.clone(), service);
    persist_and_replay(
        &table,
        DecidedRecord {
            revision: 1,
            schema_version: 1,
            body: RecordBody::Schema {
                definition: SchemaDefinition {
                    format_version: 1,
                    definition: serde_json::to_value(def.as_ref()).unwrap(),
                },
            },
        },
    )
    .await;
    let original = OperationResult {
        status: OperationStatus::ConditionNotMet,
        revision: 2,
        observed_checkpoint: 0,
        affected_rows: 0,
    };
    persist_and_replay(
        &table,
        DecidedRecord {
            revision: 2,
            schema_version: 1,
            body: RecordBody::Data {
                operation_id: "condition".into(),
                request_digest: [7; 32],
                result: original.clone(),
                mutations: vec![],
                payload: None,
            },
        },
    )
    .await;
    let (payload, mutations, request_digest) =
        super::input::prepare(&def, batch(vec![7]).records, &c.dynamic).unwrap();
    let pk = mutations[0].primary_key.clone();
    persist_and_replay(
        &table,
        DecidedRecord {
            revision: 3,
            schema_version: 1,
            body: RecordBody::Data {
                operation_id: "put".into(),
                request_digest,
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    revision: 3,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations,
                payload: Some(payload),
            },
        },
    )
    .await;
    persist_and_replay(
        &table,
        DecidedRecord {
            revision: 4,
            schema_version: 1,
            body: RecordBody::Data {
                operation_id: "delete".into(),
                request_digest: [8; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    revision: 4,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations: vec![crate::wal::Mutation {
                    primary_key: pk,
                    kind: crate::wal::MutationKind::Delete,
                    payload_row: None,
                }],
                payload: None,
            },
        },
    )
    .await;
    let memory = super::publication_tests::bind(&table, &c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: def,
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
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
    table.activate().unwrap();
    table
        .await_queryable(RevisionToken {
            identity: table.identity().clone(),
            revision: 4,
        })
        .await
        .unwrap();
    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.utilization.winners, 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap();
    assert!(snapshot.primary.is_none());
    assert!(snapshot.files.is_none());
    assert!(
        matches!(snapshot.revisions.as_ref().unwrap().summary(),SubtreeSummary::Revisions(c) if c.fields()==[1,4,4,3,1])
    );
    {
        let mut p = table.inner.publication.lock().unwrap();
        drop(p.runs.trim_results(4));
    }
    let result = table
        .resolve_operation(OperationId::new("condition".into()).unwrap())
        .await
        .unwrap();
    assert!(
        matches!(result.state,OperationState::Committed(r) if r.result.original==original && r.request_digest==[7;32])
    );
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[path = "../../../test/e2e/support/proxy.rs"]
#[allow(dead_code)]
mod proxy;
fn s3_store(c: &KivoConfig) -> Arc<S3Store> {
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
async fn s3_setup(
    endpoint: &str,
    dir: &tempfile::TempDir,
) -> (KivoConfig, WriteTable, Arc<S3Store>) {
    s3_setup_configured(endpoint, dir, |_| {}).await
}
async fn s3_setup_configured(
    endpoint: &str,
    dir: &tempfile::TempDir,
    configure: impl FnOnce(&mut KivoConfig),
) -> (KivoConfig, WriteTable, Arc<S3Store>) {
    let mut c = super::publication_tests::configured(dir);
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
    let (_, table, _) = super::analytics_tests::fixture(&c).await;
    let s3 = s3_store(&c);
    let limits = crate::catalog::persistence::Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: Default::default(),
    };
    let head = crate::authority::initialize(s3.as_ref(), &table.inner.definition, &limits)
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
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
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
async fn wait_s3(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("S6 S3 condition deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_pre_cas_windows_recover_automatically() {
    for manifest in [false, true] {
        for status in [Some(503), Some(429), None] {
            let proxy = proxy::Proxy::start(
                std::env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into()),
            );
            let dir = tempfile::tempdir().unwrap();
            let (c, table, s3) = s3_setup(&proxy.endpoint, &dir).await;
            let put = table.put(batch(vec![1, 2, 1])).await.unwrap();
            table.await_queryable(put.revision()).await.unwrap();
            let old = table.read_view().unwrap();
            table.request_checkpoint().unwrap().wait().await.unwrap();
            let prefix = format!("/{}/{}rust-analytics-1/", c.s3.bucket, c.s3.prefix);
            if manifest {
                proxy.window_suffix(
                    prefix,
                    "/manifest.json",
                    &["PUT", "GET", "HEAD"],
                    status,
                    Duration::from_secs(15),
                );
            } else {
                proxy.window(
                    prefix,
                    false,
                    &["PUT", "GET", "HEAD"],
                    status,
                    Duration::from_secs(15),
                );
            }
            table.request_maintenance().unwrap();
            wait_s3(|| {
                table
                    .maintenance_sample()
                    .checkpoint_retry
                    .failure
                    .is_some()
            })
            .await;
            let failed = table.maintenance_sample().checkpoint_retry.failure.unwrap();
            assert!(
                matches!(failed,EngineError::RemotePublication{phase,cas_may_have_started:false,source:ObjectError::OutcomeUnknown(_),..} if phase==if manifest{RemotePhase::RemoteManifest}else{RemotePhase::Artifact}),
                "{failed:?}"
            );
            assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
            let sample = table.checkpoint_sample();
            let orphan = table.maintenance_sample().last_orphan.unwrap();
            assert!(
                orphan.outcome_unknown && orphan.possible_bytes > 0 && orphan.attempted_objects > 0
            );
            eprintln!(
                "S6 pre-CAS manifest={manifest} status={status:?} builds={} workspace={} build_us={} local_read={} upload_bytes={} cleaned={}",
                sample.builds,
                sample.utilization.workspace_bytes,
                sample.utilization.build_time.as_micros(),
                sample.local_read_bytes,
                sample.upload_attempt_bytes,
                sample.cleaned_bytes
            );
            proxy.release();
            wait_s3(|| table.progress().unwrap().checkpoint().revision == put.original.revision)
                .await;
            assert_eq!(old.checkpoint(), 0);
            assert_eq!(old.queryable(), put.original.revision);
            let report = table.close().await.unwrap();
            assert!(report.failures.is_empty(), "{report:?}");
            s3.close().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_current_fence_races_recover_automatically() {
    use proxy::Fault;
    for scenario in [
        "original_first",
        "original_wins_fence_race",
        "fence_first",
        "fence_response_lost",
        "divergent",
    ] {
        let proxy = proxy::Proxy::start(
            std::env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into()),
        );
        let dir = tempfile::tempdir().unwrap();
        let (c, table, s3) = s3_setup(&proxy.endpoint, &dir).await;
        let put = table.put(batch(vec![1, 2, 1])).await.unwrap();
        table.await_queryable(put.revision()).await.unwrap();
        let old = table.read_view().unwrap();
        let local = table.request_checkpoint().unwrap().wait().await.unwrap();
        let original = local.publication.unwrap();
        let current_key = crate::authority::current_key(table.identity()).unwrap();
        let path = format!("/{}/{}{}", c.s3.bucket, c.s3.prefix, current_key.as_str());
        proxy.arm_table(Fault::HoldBeforePut);
        let ticket = table.publish_checkpoint().unwrap();
        proxy.reached().await;
        if scenario == "original_first" || scenario == "divergent" {
            proxy.window(path, true, &["GET"], Some(503), Duration::from_secs(15));
        } else if scenario == "fence_response_lost" {
            proxy.arm_table(Fault::LoseNextPut);
        }
        assert!(
            matches!(ticket.wait().await,Err(EngineError::PublicationUnknown{publication_id,..}) if publication_id==original)
        );
        assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
        assert!(matches!(
            table.submit_put(batch(vec![3])),
            Err(EngineError::PublicationUnknown { .. })
        ));
        assert!(
            matches!(table.resolve_operation(put.operation.clone()).await.unwrap().state,OperationState::Committed(r) if r.result==put)
        );
        if scenario == "original_wins_fence_race" {
            proxy.arm_table(Fault::HoldBeforePut);
            proxy.reached().await;
            proxy.release_hold();
            wait_s3(|| proxy.writes() >= 1).await;
            proxy.release_hold();
        }
        if scenario == "divergent" {
            let mut direct = c.clone();
            direct.s3.endpoint = format!("http://{}", std::env::var("KIVODB_E2E_S3_ADDR").unwrap());
            let direct = s3_store(&direct);
            let parent = direct
                .read(ReadTarget::Latest(current_key.clone()), 65536)
                .await
                .unwrap();
            let mut foreign: serde_json::Value =
                serde_json::from_slice(parent.bytes.as_slice()).unwrap();
            foreign["publication"] = "foreign-writer".into();
            direct
                .put(
                    current_key.clone(),
                    ObjectBytes::new(serde_json::to_vec(&foreign).unwrap(), 65536).unwrap(),
                    WriteCondition::IfVersion(parent.identity.version),
                )
                .await
                .unwrap();
            proxy.end_window();
            wait_s3(|| {
                table.maintenance_sample().checkpoint_retry.class == Some(RetryClass::Terminal)
            })
            .await;
            assert_eq!(proxy.writes(), 0);
            assert_eq!(table.progress().unwrap().checkpoint().revision, 0);
            proxy.release_hold();
            wait_s3(|| proxy.writes() == 1).await;
            assert!(
                table
                    .close()
                    .await
                    .unwrap()
                    .failures
                    .iter()
                    .any(|e| matches!(e, EngineError::Corruption { .. }))
            );
            direct.close().await;
            s3.close().await;
            continue;
        }
        if scenario == "original_first" {
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
            proxy.release_hold();
            wait_s3(|| proxy.writes() >= 1).await;
            proxy.end_window();
        } else if scenario == "fence_response_lost" {
            proxy.reached().await;
            wait_s3(|| table.maintenance_sample().checkpoint_retry.rounds >= 2).await;
        }
        wait_s3(|| table.progress().unwrap().checkpoint().revision == put.original.revision).await;
        let before = s3
            .read(ReadTarget::Latest(current_key.clone()), 65536)
            .await
            .unwrap();
        let current: serde_json::Value = serde_json::from_slice(before.bytes.as_slice()).unwrap();
        assert_eq!(
            current["publication"] == original,
            scenario.starts_with("original")
        );
        if !scenario.starts_with("original") {
            let count = proxy.writes();
            proxy.release_hold();
            wait_s3(|| proxy.writes() > count).await;
            let after = s3
                .read(ReadTarget::Latest(current_key), 65536)
                .await
                .unwrap();
            assert_eq!(before.identity, after.identity);
        }
        assert_eq!(old.queryable(), put.original.revision);
        assert_eq!(old.checkpoint(), 0);
        table.put(batch(vec![3])).await.unwrap();
        let report = table.close().await.unwrap();
        assert!(report.failures.is_empty(), "{report:?}");
        s3.close().await;
    }
}

async fn persist_and_replay(table: &WriteTable, record: crate::wal::DecidedRecord) {
    table
        .inner
        .service
        .wal
        .submit(crate::wal::AppendGroup {
            identity: table.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.replay(record).unwrap();
}

struct RecoveryFixture {
    reader: Arc<Reader<super::publication_tests::Memory>>,
    snapshot: Arc<DirectorySnapshot>,
}
impl super::recovery::RecoverySource for RecoveryFixture {
    fn load(
        &self,
        request: super::recovery::RecoveryRequest,
    ) -> BoxFuture<'_, Result<super::recovery::RecoveryRoots, EngineError>> {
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
            let stored: crate::wal::SchemaDefinition =
                serde_json::from_slice(object.bytes.as_slice()).unwrap();
            assert_eq!(
                stored.definition,
                serde_json::to_value(request.schema.as_ref()).unwrap()
            );
            for (kind, root) in [
                (DirectoryKind::Primary, &self.snapshot.primary),
                (DirectoryKind::File, &self.snapshot.files),
                (DirectoryKind::Operation, &self.snapshot.operations),
                (DirectoryKind::Revision, &self.snapshot.revisions),
            ] {
                if let Some(root) = root {
                    self.reader.page(kind, root.clone()).await?;
                }
            }
            let mut snapshot = (*self.snapshot).clone();
            snapshot.lease = Some(request.lease);
            Ok(super::recovery::RecoveryRoots {
                snapshot: Arc::new(snapshot),
                primary: self.reader.clone(),
                operations: self.reader.clone(),
            })
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_roots_only_then_tail_replay_and_original_result() {
    let dir = tempfile::tempdir().unwrap();
    let c = super::publication_tests::configured(&dir);
    let (service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(tail.revision()).await.unwrap();
    let raw = table
        .read_view()
        .unwrap()
        .tail()
        .record(tail.original.revision)
        .unwrap()
        .record
        .clone();
    let limits = crate::catalog::persistence::Limits {
        catalog: c.catalog.clone(),
        objects: c.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = crate::authority::restore(memory.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    let recovered = WriteTable::prepared(table.inner.definition.clone(), service.clone());
    recovered.bind_base(&head).unwrap();
    recovered.bind_remote(memory.clone(), limits, head);
    assert!(matches!(
        recovered
            .recover_analytics(&super::recovery::UnavailableRecoverySource)
            .await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(recovered.inner.publication.lock().unwrap().runs.ingested, 0);
    reader.reads.lock().unwrap().clear();
    let source = RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    };
    assert_eq!(
        recovered.recover_analytics(&source).await.unwrap().0,
        first.original.revision
    );
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|k| **k == ObjectKind::DirectoryPack)
            .count(),
        4
    );
    assert!(!reader.reads.lock().unwrap().iter().any(|k| matches!(
        k,
        ObjectKind::Data | ObjectKind::Results | ObjectKind::Selection
    )));
    {
        let p = recovered.inner.publication.lock().unwrap();
        assert_eq!(p.runs.ingested, first.original.revision);
        assert_eq!(p.index.view.queryable(), first.original.revision);
        assert!(p.runs.results.is_empty());
    }
    recovered.replay(raw).unwrap();
    recovered.activate().unwrap();
    recovered.await_queryable(tail.revision()).await.unwrap();
    let view = recovered.read_view().unwrap();
    assert_eq!(view.checkpoint(), first.original.revision);
    assert_eq!(view.queryable(), tail.original.revision);
    assert_eq!(view.roots().base_overlay().len(), 1);
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    let _ = recovered.close().await;
    let _ = table.close().await;
}

struct FilesFixture {
    snapshot: Arc<DirectorySnapshot>,
    files: Vec<FileState>,
}
pub(super) struct FilesStreamFixture {
    pub(super) snapshot: Arc<DirectorySnapshot>,
    pub(super) files: std::vec::IntoIter<FileState>,
    pub(super) max: usize,
    pub(super) lease: Arc<dyn Send + Sync>,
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
struct RowsStreamFixture {
    batch: Option<crate::checkpoint::compaction::CompactionBatch>,
    physical: u64,
    live: u64,
}
impl crate::checkpoint::compaction::CompactionInput for RowsStreamFixture {
    fn next(
        &mut self,
    ) -> BoxFuture<'_, Result<crate::checkpoint::compaction::CompactionItem, EngineError>> {
        Box::pin(async move {
            Ok(match self.batch.take() {
                Some(batch) => crate::checkpoint::compaction::CompactionItem::Batch(batch),
                None => crate::checkpoint::compaction::CompactionItem::End {
                    physical_rows: self.physical,
                    live_rows: self.live,
                },
            })
        })
    }
}
impl<S: MetadataObjects> crate::checkpoint::compaction::CompactionSource for Reader<S> {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            let object = self.object(request.file.data().data()).await?;
            let empty =
                super::input::prepare(&request.schema, batch(vec![0]).records, &Default::default())
                    .unwrap()
                    .0
                    .slice(0, 0);
            let physical_schema = crate::checkpoint::analytics::data::physical(
                &request.schema,
                &empty,
                UInt64Array::from(vec![] as Vec<u64>),
                UInt64Array::from(vec![] as Vec<u64>),
            )
            .unwrap()
            .schema();
            let codec = crate::storage::VortexCodec::new(
                crate::common::config::StorageLimits::default(),
                vortex::io::runtime::tokio::TokioRuntime::current(),
            )
            .unwrap();
            let rows = codec
                .restore(
                    object.bytes.as_slice().to_vec(),
                    physical_schema,
                    request.file.data().row_count() as usize,
                )
                .await
                .unwrap();
            let mut ordinals = Vec::new();
            // One selection page covers 65,536 ordinals; read each page once.
            let mut page = None;
            for i in 0..rows.num_rows() {
                let index = i as u64 / 65536;
                if page.as_ref().is_none_or(|(current, _)| *current != index) {
                    let selection = self
                        .deleted(request.snapshot.clone(), request.file.clone(), index)
                        .await?;
                    page = Some((index, selection));
                }
                let (_, selection) = page.as_ref().expect("selection page");
                if !selection.contains(i as u64).unwrap() {
                    ordinals.push(i as u64);
                }
            }
            let selected =
                arrow_select::take::take_record_batch(&rows, &UInt64Array::from(ordinals.clone()))
                    .unwrap();
            let n = empty.num_columns();
            let revisions = selected
                .column(n)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let mutations = selected
                .column(n + 1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let stamps = (0..selected.num_rows())
                .map(|i| crate::common::identity::VersionStamp {
                    revision: revisions.value(i),
                    mutation_ordinal: mutations.value(i),
                })
                .collect();
            let logical =
                arrow_array::RecordBatch::try_new(empty.schema(), selected.columns()[..n].to_vec())
                    .unwrap();
            let live = logical.num_rows() as u64;
            Ok(Box::new(RowsStreamFixture {
                physical: request.file.data().row_count(),
                live,
                batch: (live > 0).then_some(crate::checkpoint::compaction::CompactionBatch {
                    rows: logical,
                    ordinals,
                    stamps,
                    lease: request.lease,
                }),
            })
                as Box<dyn crate::checkpoint::compaction::CompactionInput>)
        })
    }
}
pub(super) async fn fixture_files<S: MetadataObjects>(
    reader: &Reader<S>,
    snapshot: Arc<DirectorySnapshot>,
) -> Vec<FileState> {
    let mut pending: Vec<_> = snapshot.files.iter().cloned().collect();
    let mut files = Vec::new();
    while let Some(root) = pending.pop() {
        let page = reader.page(DirectoryKind::File, root).await.unwrap();
        match page.page().unwrap().entries() {
            Entries::Internal(children) => pending.extend(children.iter().map(|c| c.page.clone())),
            Entries::Leaf(entries) => files.extend(entries.iter().map(|e| match &e.value {
                LeafValue::File(f) => f.clone(),
                _ => panic!("file leaf"),
            })),
        }
    }
    files.sort_by_key(|f| FileKey::from_file(f.data()));
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_fixed_c_rebases_tail_and_preserves_results() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let second = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(second.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 2);
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    let third = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(third.revision()).await.unwrap();
    let before_remap = table.read_view().unwrap();
    let full_rebases = table.inner.analytics_full_rebases.load(Ordering::Relaxed);
    memory.attempts.lock().unwrap().clear();
    memory.mode.store(1, Ordering::Release);
    let publication = table.publish_checkpoint().unwrap();
    let id = publication.publication_id.clone();
    assert!(matches!(
        publication.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    assert_eq!(
        table.read_view().unwrap().checkpoint(),
        second.original.revision
    );
    memory.mode.store(0, Ordering::Release);
    super::compaction::test_commit_limits(&table.inner, [0, 0, 0]);
    assert_eq!(
        table.resume_publication(&id).unwrap().wait().await.unwrap(),
        second.revision()
    );
    let attempts = memory.attempts.lock().unwrap().clone();
    assert!(attempts.iter().all(
        |(bytes, condition)| bytes.as_slice() == attempts[0].0.as_slice()
            && matches!((condition, &attempts[0].1), (WriteCondition::IfVersion(a), WriteCondition::IfVersion(b)) if a == b)
    ));
    drop(attempts);
    let view = table.read_view().unwrap();
    let compacted = view.directories().unwrap();
    assert_eq!(view.checkpoint(), second.original.revision);
    assert_eq!(view.queryable(), third.original.revision);
    assert_eq!(compacted.generation, snapshot.generation + 1);
    assert_eq!(compacted.operations, snapshot.operations);
    assert_eq!(compacted.revisions, snapshot.revisions);
    assert_ne!(compacted.primary, snapshot.primary);
    assert_eq!(view.roots().base_overlay().len(), 1);
    assert_eq!(
        table.inner.analytics_full_rebases.load(Ordering::Relaxed),
        full_rebases
    );
    assert_eq!(
        table.inner.analytics_overlay_rows.load(Ordering::Relaxed),
        1
    );
    for (key, value) in before_remap.roots().primary() {
        assert!(Arc::ptr_eq(value, view.roots().primary().get(key).unwrap()));
    }
    let output_files = fixture_files(&reader, compacted.clone()).await;
    let mut roots = view.roots().clone();
    let mut first_charge = None;
    for _ in 0..3 {
        let lease = table
            .inner
            .service
            .resources
            .reserve(
                &mut table.inner.service.resources.lock(),
                vec![crate::resources::Claim::global(
                    "index handoff",
                    8192,
                    c.write.index_handoff_pool_bytes,
                )],
                "overlay test",
            )
            .unwrap();
        let (next, rows) = roots
            .remap_overlay(
                view.schema(),
                &output_files,
                &output_files,
                |input, ordinal| Ok((input, ordinal)),
                lease,
                8192,
            )
            .unwrap();
        assert_eq!(rows, 1);
        roots = next;
        let used = table.inner.service.resources.used("index handoff");
        if let Some(first) = first_charge {
            assert_eq!(used, first, "replaced overlay must release its remap lease");
        } else {
            first_charge = Some(used);
        }
    }
    let lease = table
        .inner
        .service
        .resources
        .reserve(
            &mut table.inner.service.resources.lock(),
            vec![crate::resources::Claim::global(
                "index handoff",
                8192,
                c.write.index_handoff_pool_bytes,
            )],
            "missing mapping test",
        )
        .unwrap();
    assert!(
        roots
            .remap_overlay(
                view.schema(),
                &output_files,
                &output_files,
                |_, _| Err(crate::checkpoint::corrupt("missing compaction mapping")),
                lease,
                8192
            )
            .is_err()
    );

    assert_eq!(old.directories().unwrap().primary, snapshot.primary);
    assert!(
        matches!(table.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result==first)
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the isolated S3 fixture"]
async fn analytics_checkpoint_s3_gc_list_and_immutable_delete() {
    let address = std::env::var("KIVODB_E2E_S3_ADDR").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let endpoint = format!("http://{address}");
    let (_c, table, store) = s3_setup(&endpoint, &dir).await;
    let prefix = ObjectKey::new("rust-analytics-1/checkpoint/gc-fixture").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut identities = Vec::new();
    for name in ["a", "b", "c"] {
        identities.push(
            store
                .put(
                    ObjectKey::new(format!("{}/{name}", prefix.as_str())).unwrap(),
                    ObjectBytes::new(vec![1, 2, 3], 3).unwrap(),
                    WriteCondition::IfAbsent,
                )
                .await
                .unwrap(),
        );
    }
    let mut after = None;
    let mut listed = Vec::new();
    loop {
        let page = MaintenanceObjects::list(store.as_ref(), prefix.clone(), after, 1)
            .await
            .unwrap();
        listed.extend(page.objects);
        match page.after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].key, identities[0].key);
    let changed = store
        .put(
            identities[0].key.clone(),
            ObjectBytes::new(vec![9], 1).unwrap(),
            WriteCondition::IfVersion(identities[0].version.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(
        MaintenanceObjects::delete(store.clone(), listed[0].clone(), deadline).await,
        Err(ObjectError::Conflict(_))
    ));
    for object in listed.into_iter().skip(1) {
        MaintenanceObjects::delete(store.clone(), object, deadline)
            .await
            .unwrap();
    }
    MaintenanceObjects::delete(
        store.clone(),
        ListedObject {
            key: changed.key,
            version: changed.version,
            length: changed.length,
        },
        deadline,
    )
    .await
    .unwrap();
    assert!(
        MaintenanceObjects::list(store.as_ref(), prefix, None, 10)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    table.close().await.unwrap();
    store.close().await;
}

struct BadEndSource;
impl crate::checkpoint::compaction::CompactionSource for BadEndSource {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            Ok(Box::new(RowsStreamFixture {
                batch: None,
                physical: request.file.data().row_count() - 1,
                live: 0,
            })
                as Box<dyn crate::checkpoint::compaction::CompactionInput>)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_full_delete_requires_exact_eof() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup(&c).await;
    for _ in 0..2 {
        let result = table.put(batch(vec![1, 2])).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let dead = files
        .iter()
        .find(|f| f.deleted().cardinality() == f.data().row_count())
        .unwrap()
        .clone();
    let request = crate::checkpoint::compaction::CompactionRequest {
        snapshot: snapshot.clone(),
        file: dead,
        schema: old.schema().clone(),
        output_bytes: 4 << 20,
        deadline: tokio::time::Instant::now() + Duration::from_secs(30),
        lease: Arc::new(()),
    };
    let mut bad = crate::checkpoint::compaction::Cursor::open(&BadEndSource, request)
        .await
        .unwrap();
    assert!(matches!(
        bad.next().await,
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    let local = table.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(local.utilization.winners, 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    assert_eq!(view.checkpoint(), old.checkpoint());
    assert_eq!(
        view.directories().unwrap().generation,
        snapshot.generation + 1
    );
    assert_eq!(view.directories().unwrap().primary, snapshot.primary);
    assert_eq!(view.directories().unwrap().operations, snapshot.operations);
    assert_eq!(
        fixture_files(&reader, view.directories().unwrap().clone())
            .await
            .len(),
        1
    );
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 2);
    table.close().await.unwrap();
}

struct RepeatedRowSource(Arc<Reader<super::publication_tests::Memory>>);
struct RepeatedRowInput {
    batch: crate::checkpoint::compaction::CompactionBatch,
}
impl crate::checkpoint::compaction::CompactionInput for RepeatedRowInput {
    fn next(
        &mut self,
    ) -> BoxFuture<'_, Result<crate::checkpoint::compaction::CompactionItem, EngineError>> {
        Box::pin(async {
            Ok(crate::checkpoint::compaction::CompactionItem::Batch(
                crate::checkpoint::compaction::CompactionBatch {
                    rows: self.batch.rows.slice(0, 1),
                    ordinals: vec![self.batch.ordinals[0]],
                    stamps: vec![self.batch.stamps[0]],
                    lease: self.batch.lease.clone(),
                },
            ))
        })
    }
}
impl crate::checkpoint::compaction::CompactionSource for RepeatedRowSource {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            let mut source =
                crate::checkpoint::compaction::CompactionSource::open(self.0.as_ref(), request)
                    .await?;
            let crate::checkpoint::compaction::CompactionItem::Batch(batch) = source.next().await?
            else {
                panic!("fixture needs a live batch")
            };
            Ok(Box::new(RepeatedRowInput { batch })
                as Box<dyn crate::checkpoint::compaction::CompactionInput>)
        })
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_rejects_repeated_ordinal_across_batches() {
    let dir = tempfile::tempdir().unwrap();
    let c = super::publication_tests::configured(&dir);
    let (_service, table, _memory, reader) = setup(&c).await;
    let result = table.put(batch(vec![1, 2, 3])).await.unwrap();
    table.await_queryable(result.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let file = fixture_files(&reader, snapshot.clone()).await.remove(0);
    let mut cursor = crate::checkpoint::compaction::Cursor::open(
        &RepeatedRowSource(reader.clone()),
        crate::checkpoint::compaction::CompactionRequest {
            snapshot,
            file,
            schema: view.schema().clone(),
            output_bytes: 4 << 20,
            deadline: tokio::time::Instant::now() + Duration::from_secs(30),
            lease: Arc::new(()),
        },
    )
    .await
    .unwrap();
    assert!(cursor.next().await.unwrap().is_some());
    assert!(matches!(
        cursor.next().await,
        Err(EngineError::Corruption { .. })
    ));
    assert!(matches!(
        table.request_compaction(),
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().checkpoint(),
        result.original.revision
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_recovery_database_startup_uses_injected_roots_and_retained_wal() {
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::database::Database;
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.gc.enabled = true;
    c.write.maintenance_bytes += 2 * c.gc.scan_bytes;
    let memory = Arc::new(super::publication_tests::Memory::default());
    let db = Database::initialize_with_analytics_recovery(
        memory.clone(),
        c.clone(),
        "recovery".into(),
        Arc::new(super::recovery::UnavailableRecoverySource),
    )
    .await
    .unwrap();
    let mut spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"events","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    spec.analytics = Some(crate::catalog::AnalyticsSpec {
        layout: Default::default(),
        limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    });
    let created = db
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
    let table = db.writer(&created.identity).unwrap();
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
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
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let tail = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(tail.revision()).await.unwrap();
    db.close().await.unwrap();
    assert!(matches!(
        Database::open(memory.clone(), c.clone(), "recovery".into()).await,
        Err(crate::catalog::CatalogError::Unsupported(_))
    ));
    reader.reads.lock().unwrap().clear();
    let source = Arc::new(RecoveryFixture {
        reader: reader.clone(),
        snapshot,
    });
    let reopened = Database::open_with_analytics_recovery(
        memory.clone(),
        c.clone(),
        "recovery".into(),
        source,
    )
    .await
    .unwrap();
    let recovered = reopened.writer(&created.identity).unwrap();
    recovered.await_queryable(tail.revision()).await.unwrap();
    assert_eq!(
        recovered.progress().unwrap().checkpoint().revision,
        first.original.revision
    );
    assert_eq!(
        recovered.progress().unwrap().ingested().revision,
        tail.original.revision
    );
    assert!(!reader.reads.lock().unwrap().contains(&ObjectKind::Data));
    assert!(
        matches!(recovered.resolve_operation(first.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == first)
    );
    reopened.close().await.unwrap();
    let before = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert!(
        Database::initialize(memory.clone(), c, "recovery".into())
            .await
            .is_err()
    );
    let after = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.as_str().ends_with("CURRENT.json"))
        .map(|(k, v)| (k.clone(), v.bytes.as_slice().to_vec()))
        .collect::<HashMap<_, _>>();
    assert_eq!(before, after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_small_files_resumes_capability() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = super::publication_tests::configured(&dir);
    c.compaction.enabled = true;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup(&c).await;
    let mut originals = Vec::new();
    for key in [1, 2] {
        let result = table.put(batch(vec![key])).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        originals.push(result);
    }
    let before = table.read_view().unwrap();
    let snapshot = before.directories().unwrap().clone();
    let files = Arc::new(FilesFixture {
        snapshot: snapshot.clone(),
        files: fixture_files(&reader, snapshot.clone()).await,
    });
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: files.clone(),
            rows: Arc::new(crate::checkpoint::compaction::UnavailableCompactionSource),
        })
        .await
        .unwrap();
    let failed = table.request_compaction().unwrap();
    assert!(matches!(
        failed.clone().wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files,
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    assert_eq!(
        fixture_files(&reader, view.directories().unwrap().clone())
            .await
            .len(),
        1
    );
    assert_eq!(view.checkpoint(), before.checkpoint());
    assert!(matches!(
        failed.wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    for result in originals {
        assert!(
            matches!(table.resolve_operation(result.operation.clone()).await.unwrap().state, OperationState::Committed(r) if r.result == result)
        );
    }
    let third = table.put(batch(vec![3])).await.unwrap();
    table.await_queryable(third.revision()).await.unwrap();
    table.close().await.unwrap();
}

#[cfg(test)]
mod startup_format_tests {
    use std::path::PathBuf;

    use super::*;
    use crate::catalog::CatalogError;
    const LOCAL: &str = "ANALYTICS.json";
    const CATALOG: &str = "rust-analytics-1/catalog/FORMAT.json";
    use crate::database::Database;
    use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};
    struct NoDecoder;
    impl RecoverySource for NoDecoder {
        fn load(
            &self,
            _: RecoveryRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<RecoveryRoots, crate::api::EngineError>>
        {
            panic!("format rejection must precede the reader")
        }
    }
    #[tokio::test]
    async fn analytics_startup_rejects_missing_old_and_unknown_markers_before_wal_or_reader() {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::write::publication_tests::configured(&dir);
        let objects = Arc::new(crate::write::publication_tests::Memory::default());
        let path = PathBuf::from(&c.wal.dir);
        std::fs::create_dir_all(&path).unwrap();
        for bytes in [
            None,
            Some(br#"{"format":1}"#.to_vec()),
            Some(br#"{"format":"kivodb.analytics-local","version":"9","database":"db"}"#.to_vec()),
        ] {
            if let Some(bytes) = bytes {
                std::fs::write(path.join(LOCAL), bytes).unwrap();
            }
            assert!(matches!(
                Database::open_with_analytics_recovery(
                    objects.clone(),
                    c.clone(),
                    "db".into(),
                    Arc::new(NoDecoder)
                )
                .await,
                Err(CatalogError::Unsupported(_))
            ));
            assert!(!path.join("STORE.json").exists());
            assert!(objects.objects.lock().unwrap().is_empty());
        }
        std::fs::write(
            path.join(LOCAL),
            encode_marker(StoreRole::Local, "db").unwrap(),
        )
        .unwrap();
        objects
            .put(
                ObjectKey::new(CATALOG).unwrap(),
                ObjectBytes::new(br#"{"format":1}"#.to_vec(), 4096).unwrap(),
                crate::object_store::WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        assert!(matches!(
            Database::open_with_analytics_recovery(objects, c, "db".into(), Arc::new(NoDecoder))
                .await,
            Err(CatalogError::Unsupported(_))
        ));
    }
}

// The fixture replaces only the file-directory summary. Put admission must not
// traverse these unrelated ranges or use their count as a resource limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backlog_accepts_put_above_former_file_limit_with_compaction_disabled() {
    let directory = tempfile::tempdir().unwrap();
    let config = super::publication_tests::configured(&directory);
    assert!(!config.compaction.enabled);
    let (_service, table, _objects, _reader) = setup(&config).await;
    let first = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let previous = table.read_view().unwrap();
    let mut snapshot = previous.directories().unwrap().as_ref().clone();
    let root = snapshot.files.as_ref().unwrap();
    snapshot.files = Some(
        PageRef::new(
            root.pack().clone(),
            root.range(),
            *root.digest(),
            *root.schema(),
            root.decoded_bytes(),
            root.entries(),
            SubtreeSummary::Files {
                count: 65537,
                cluster_min: vec![1],
                cluster_max: vec![255],
            },
        )
        .unwrap()
        .into(),
    );
    let mut replacement = previous.as_ref().clone();
    replacement.directories = Some(Arc::new(snapshot));
    let replacement = Arc::new(replacement);
    let old = {
        let mut publication = table.inner.publication.lock().unwrap();
        std::mem::replace(&mut publication.index.view, replacement)
    };
    drop(old);
    assert_eq!(table.maintenance_sample().base_files, 65537);
    let accepted = table.put(batch(vec![2])).await;
    table.close().await.unwrap();
    assert!(accepted.is_ok(), "file count rejected Put: {accepted:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_uses_independent_output_row_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    for key in 1..=4 {
        let result = table.put(batch(vec![key])).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 4);
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let outputs = fixture_files(&reader, snapshot).await;
    table.close().await.unwrap();
    assert!(outputs.len() < 4);
    assert_eq!(
        outputs
            .iter()
            .map(|file| file.data().row_count())
            .sum::<u64>(),
        4
    );
    assert!(outputs.iter().all(|file| file.data().row_count() <= 2));
    assert!(
        outputs
            .iter()
            .all(|file| file.data().data().length() <= config.compaction.target_bytes)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_f1_full_disjoint_files_are_not_candidates() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.target_rows = 2;
    let (_service, table, _objects, reader) = setup(&config).await;
    for key in 0..8 {
        let result = table
            .put(batch(vec![key * 10, key * 10 + 1]))
            .await
            .unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let readers = crate::checkpoint::compaction::Readers {
        files: Arc::new(FilesFixture {
            snapshot: snapshot.clone(),
            files,
        }),
        rows: reader,
    };
    let selected = crate::checkpoint::compaction::select(
        &readers,
        snapshot,
        &config.compaction,
        tokio::time::Instant::now() + Duration::from_secs(10),
        Arc::new(()),
    )
    .await
    .unwrap();
    table.close().await.unwrap();
    assert!(
        selected.is_empty(),
        "full disjoint files must not be rewritten"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_f7_purge_does_not_combine_across_protected_gap() {
    let directory = tempfile::tempdir().unwrap();
    let config = super::publication_tests::configured(&directory);
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [vec![1, 100], vec![150], vec![201, 300], vec![1, 300]] {
        let result = table.put(batch(values)).await.unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    // Isolate the two purge inputs and the protected live middle file.
    let files: Vec<_> = files
        .into_iter()
        .filter(|file| file.deleted().cardinality() > 0 || file.data().row_count() == 1)
        .collect();
    // This descriptor fixture represents a three-file virtual directory.
    // Keep its count consistent with the isolated leaves used by the regression.
    let mut isolated = snapshot.as_ref().clone();
    let root = snapshot.files.as_ref().unwrap();
    let SubtreeSummary::Files {
        cluster_min,
        cluster_max,
        ..
    } = root.summary()
    else {
        panic!("file summary")
    };
    isolated.files = Some(Arc::new(
        PageRef::new(
            root.pack().clone(),
            root.range(),
            *root.digest(),
            *root.schema(),
            root.decoded_bytes(),
            root.entries().min(files.len() as u64),
            SubtreeSummary::Files {
                count: files.len() as u64,
                cluster_min: cluster_min.clone(),
                cluster_max: cluster_max.clone(),
            },
        )
        .unwrap(),
    ));
    let snapshot = Arc::new(isolated);
    let readers = crate::checkpoint::compaction::Readers {
        files: Arc::new(FilesFixture {
            snapshot: snapshot.clone(),
            files,
        }),
        rows: reader,
    };
    let selected = crate::checkpoint::compaction::select(
        &readers,
        snapshot,
        &config.compaction,
        tokio::time::Instant::now() + Duration::from_secs(10),
        Arc::new(()),
    )
    .await
    .unwrap();
    table.close().await.unwrap();
    assert!(
        !(selected.len() == 2 && selected.iter().all(|file| file.deleted().cardinality() > 0)),
        "purge must not combine the two sides while leaving the middle file outside"
    );
}

pub(super) async fn compaction_flush_values(table: &WriteTable, values: Vec<i64>) {
    let result = table.put(batch(values)).await.unwrap();
    table.await_queryable(result.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

pub(super) async fn compaction_potential(
    table: &WriteTable,
    reader: &Reader<super::publication_tests::Memory>,
) -> (u64, usize, usize, usize) {
    use crate::checkpoint::compaction::{CompactionRequest, Cursor};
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
                deadline: tokio::time::Instant::now() + Duration::from_secs(30),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_fixed_example_builds_two_outputs_and_reduces_potential() {
    use crate::checkpoint::compaction::catalog::Entry;
    use crate::checkpoint::compaction::select;
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    let mut inputs = Vec::new();
    let mut previous = Vec::new();
    for (index, values) in [
        vec![3, 7, 12, 20],
        vec![25, 31, 44, 50],
        vec![5, 9, 18, 27],
        vec![33, 41, 48, 60],
        vec![1, 8, 15, 22],
        vec![29, 36, 47, 55],
        vec![2, 3, 11, 12],
        vec![57, 58],
    ]
    .into_iter()
    .enumerate()
    {
        compaction_flush_values(&table, values).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot).await;
        let added = files
            .iter()
            .find(|file| !previous.contains(&FileKey::from_file(file.data())))
            .unwrap();
        if [0, 2, 4, 6].contains(&index) {
            inputs.push(FileKey::from_file(added.data()));
        }
        previous = files
            .iter()
            .map(|file| FileKey::from_file(file.data()))
            .collect();
    }
    assert_eq!(compaction_potential(&table, &reader).await, (2, 8, 77, 28));
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let entries: Vec<_> = files
        .iter()
        .map(|file| Entry::new(file.clone(), None).unwrap())
        .collect();
    let selected: Vec<_> = entries
        .iter()
        .filter(|entry| inputs.contains(&entry.key))
        .cloned()
        .collect();
    let candidate = select::evaluate(
        selected,
        &entries,
        &config.compaction,
        4,
        false,
        &select::references(&entries, 32),
    )
    .unwrap()
    .candidate()
    .unwrap();
    assert_eq!(candidate.estimated.len(), 2);
    assert!(candidate.cuts.is_empty());
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    // Pin the specified plan after selection and before worker admission.
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let completion = table.request_compaction().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if service.compaction_queue.lock().unwrap().ready_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    super::compaction::replace_candidate_for_test(&table.inner, candidate);
    drop(permit);
    let ready = completion.wait().await.unwrap();
    let evidence = ready.compaction.as_ref().unwrap();
    assert_eq!(
        (
            evidence.input_files,
            evidence.output_files,
            evidence.removed_dead_rows
        ),
        (4, 2, 2)
    );
    assert!(evidence.read_gain > 0.0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(compaction_potential(&table, &reader).await, (0, 6, 49, 28));
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_actual_no_benefit_cleans_output_and_is_not_rebuilt() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2, 3, 4]).await;
    compaction_flush_values(&table, vec![10, 11, 12, 13]).await;
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let readers = crate::checkpoint::compaction::Readers {
        files: Arc::new(FilesFixture {
            snapshot: snapshot.clone(),
            files,
        }),
        rows: reader,
    };
    table
        .bind_analytics_compaction(readers.clone())
        .await
        .unwrap();
    let plan = super::compaction::prepare(&table.inner, snapshot.clone(), &readers)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(plan.estimated.len(), 1);
    super::compaction::replace_candidate_for_test(&table.inner, plan.clone());
    let backend = table
        .inner
        .checkpoint
        .lock()
        .unwrap()
        .analytics_backend
        .clone()
        .unwrap();
    let path = directory.path().join("no-benefit-output");
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let local = crate::checkpoint::build::Directory::reserved(path.clone(), permit);
    let mut actual = config.checkpoint.clone();
    actual.rows_per_file = 4; // Force an encoding split that the estimate did not predict.
    let input = crate::checkpoint::build::Input {
        records: table
            .pin_ingested(view.checkpoint(), view.checkpoint())
            .unwrap(),
        view,
    };
    let result = backend
        .compact(input, local, actual, Some(readers.clone()))
        .await;
    let failure = match result {
        Err(failure) => failure,
        Ok(_) => panic!("no-progress rewrite published"),
    };
    assert!(matches!(
        failure.error,
        EngineError::CompactionNoBenefit { .. }
    ));
    assert!(failure.debt.is_none() && failure.cleanup_failure.is_none());
    assert!(!path.exists());
    super::compaction::finished(&table.inner, &plan, Some(&failure.error)).unwrap();
    for _ in 0..3 {
        assert!(
            super::compaction::prepare(&table.inner, snapshot.clone(), &readers)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    // A compaction failure must not block the next ordinary flush.
    compaction_flush_values(&table, vec![100]).await;
    table.close().await.unwrap();
}

struct HeldCompactionSource {
    reader: Arc<Reader<super::publication_tests::Memory>>,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
impl crate::checkpoint::compaction::CompactionSource for HeldCompactionSource {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            crate::checkpoint::compaction::CompactionSource::open(self.reader.as_ref(), request)
                .await
        })
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_disable_during_build_abandons_owned_work() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let source = Arc::new(HeldCompactionSource {
        reader,
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: source.clone(),
        })
        .await
        .unwrap();
    let ticket = table.request_compaction().unwrap();
    source.entered.acquire().await.unwrap().forget();
    compaction_flush_values(&table, vec![100]).await;
    assert!(
        super::compaction::lock(&table.inner)
            .unwrap()
            .candidate
            .is_some(),
        "flush must retain the active compaction plan"
    );
    table.set_compaction_enabled(false).unwrap();
    source.release.add_permits(config.compaction.max_inputs);
    assert!(matches!(ticket.wait().await, Err(EngineError::Closed)));
    let state = table.checkpoint_sample();
    assert_eq!(state.phase, CheckpointPhase::Idle);
    assert_eq!(
        service.compaction_space.available_permits(),
        config.compaction.workers
    );
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation + 1
    );
    table.set_compaction_enabled(true).unwrap();
    assert!(table.maintenance_sample().compaction.enabled);
    compaction_flush_values(&table, vec![5]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_timer_checks_without_building_full_files() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![10, 11]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader,
        })
        .await
        .unwrap();
    let before = table.checkpoint_sample().builds;
    for round in 1..=3 {
        table.inner.maintenance.lock().unwrap().last_compaction =
            std::time::Instant::now() - config.compaction.interval;
        super::maintenance::turn(&table.inner).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if table.maintenance_sample().compaction.checks >= round
                    && table.checkpoint_sample().phase == CheckpointPhase::Idle
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(table.checkpoint_sample().builds, before);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_catalog_load_and_delta_match_directory_and_fail_atomically() {
    use crate::checkpoint::compaction::catalog::{Catalog, Generation};
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.max_inputs = 2;
    config.compaction.fan_in = 2;
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [vec![1, 2], vec![3, 4], vec![5, 6]] {
        compaction_flush_values(&table, values).await;
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let source = Arc::new(FilesFixture {
        snapshot: snapshot.clone(),
        files: files.clone(),
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let loaded = Catalog::load(
        source.as_ref(),
        snapshot.clone(),
        &config.compaction,
        deadline,
        Arc::new(()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(loaded.generation, Generation(snapshot.generation));
    assert_eq!(
        loaded
            .entries
            .values()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>(),
        files
    );
    let truncated = FilesFixture {
        snapshot: snapshot.clone(),
        files: files[..2].to_vec(),
    };
    assert!(
        matches!(
            Catalog::load(
                &truncated,
                snapshot.clone(),
                &config.compaction,
                deadline,
                Arc::new(()),
                None
            )
            .await,
            Err(EngineError::Corruption { .. })
        ),
        "early EOF must not install a partial catalog"
    );
    let mut tiny = config.compaction.clone();
    tiny.catalog_bytes = 1;
    assert!(matches!(
        Catalog::load(
            source.as_ref(),
            snapshot.clone(),
            &tiny,
            deadline,
            Arc::new(()),
            None
        )
        .await,
        Err(EngineError::ResourceExhausted {
            resource: "compaction catalog"
        })
    ));
    assert!(matches!(
        Catalog::load(
            source.as_ref(),
            snapshot.clone(),
            &config.compaction,
            tokio::time::Instant::now() - Duration::from_secs(1),
            Arc::new(()),
            None
        )
        .await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: source,
            rows: reader.clone(),
        })
        .await
        .unwrap();
    compaction_flush_values(&table, vec![1, 7]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let state = super::compaction::lock(&table.inner).unwrap();
    let current = state.catalog.as_ref().unwrap();
    assert_eq!(current.generation, Generation(snapshot.generation));
    assert_eq!(
        current
            .entries
            .values()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>(),
        files
    );
    assert_eq!(loaded.entries.len(), 3);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_catalog_capacity_pauses_only_compaction() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.catalog_bytes = 1;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert!(
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture { snapshot, files }),
                rows: reader
            })
            .await
            .is_err()
    );
    let sample = table.maintenance_sample().compaction;
    assert_eq!(
        sample.paused,
        Some(super::compaction::PauseReason::CatalogCapacity)
    );
    assert_eq!(sample.catalog_bytes, 0);
    assert!(sample.recovery.is_some());
    compaction_flush_values(&table, vec![3]).await;
    table.close().await.unwrap();
}

async fn fixed_compaction(
    table: &WriteTable,
    candidate: crate::checkpoint::compaction::plan::Candidate,
) -> crate::checkpoint::LocalReady {
    let service = &table.inner.service;
    let permit = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let completion = table.request_compaction().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if service.compaction_queue.lock().unwrap().ready_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    super::compaction::replace_candidate_for_test(&table.inner, candidate);
    drop(permit);
    completion.wait().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_purge_reports_capacity_then_reduces_dead_rows() {
    use crate::checkpoint::compaction::catalog::Entry;
    use crate::checkpoint::compaction::select;
    for target in [10, 50] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.compaction.target_rows = target;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, (0..100).collect()).await;
        compaction_flush_values(&table, (0..50).collect()).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let entries: Vec<_> = files
            .iter()
            .map(|file| Entry::new(file.clone(), None).unwrap())
            .collect();
        let input = entries
            .iter()
            .find(|file| file.deleted() == 50)
            .unwrap()
            .clone();
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    snapshot: snapshot.clone(),
                    files,
                }),
                rows: reader.clone(),
            })
            .await
            .unwrap();
        let builds = table.checkpoint_sample().builds;
        if target == 10 {
            assert!(
                table
                    .request_compaction()
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .publication
                    .is_none()
            );
            assert_eq!(table.checkpoint_sample().builds, builds);
            assert!(table.maintenance_sample().compaction.capacity_conflict);
            assert_eq!(
                table.read_view().unwrap().directories().unwrap().generation,
                snapshot.generation
            );
        } else {
            let plan = select::evaluate(
                vec![input],
                &entries,
                &config.compaction,
                4,
                false,
                &select::references(&entries, 32),
            )
            .unwrap()
            .candidate()
            .unwrap();
            let report = fixed_compaction(&table, plan).await;
            let evidence = report.compaction.unwrap();
            assert_eq!(
                (
                    evidence.input_files,
                    evidence.output_files,
                    evidence.removed_dead_rows
                ),
                (1, 1, 50)
            );
            table.publish_checkpoint().unwrap().wait().await.unwrap();
            assert_eq!(compaction_potential(&table, &reader).await.0, 0);
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_outputs_never_cross_protected_gap() {
    use crate::checkpoint::compaction::catalog::Entry;
    use crate::checkpoint::compaction::select;
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 8;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    for values in [
        vec![1, 10],
        vec![2, 9],
        vec![100, 110],
        vec![101, 109],
        vec![50, 60],
    ] {
        compaction_flush_values(&table, values).await;
    }
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    let entries: Vec<_> = files
        .iter()
        .map(|file| Entry::new(file.clone(), None).unwrap())
        .collect();
    let middle = entries[2].clone();
    let inputs = entries
        .iter()
        .filter(|file| file.key != middle.key)
        .cloned()
        .collect();
    let plan = select::evaluate(
        inputs,
        &entries,
        &config.compaction,
        4,
        false,
        &select::references(&entries, 32),
    )
    .unwrap()
    .candidate()
    .unwrap();
    assert_eq!(plan.protected.len(), 1);
    let gap = plan.protected[0].clone();
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    let evidence = fixed_compaction(&table, plan).await.compaction.unwrap();
    assert_eq!(evidence.output_files, 2);
    assert!(
        evidence
            .output_bounds
            .iter()
            .all(|output| !(output.min < gap.max && output.max > gap.min))
    );
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    assert_eq!(files.len(), 3);
    assert!(
        files
            .iter()
            .any(|file| FileKey::from_file(file.data()) == middle.key)
    );
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_partition_values_do_not_force_file_splits() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.target_rows = 24576;
    config.compaction.memory_bytes = 128 << 20;
    // The existing Q admission model reserves worst-case tree copies for one
    // 8192-row revision. These are quota ceilings, not measured allocations.
    config.checkpoint.memory_bytes = 64 << 20;
    config.checkpoint.resident_bytes = 128 << 20;
    config.checkpoint.temp_bytes = 256 << 20;
    config.write.index_workspace_bytes = 512 << 20;
    config.write.maintenance_bytes = 2048 << 20;
    config.write.index_retained_bytes = 8 << 30;
    config.write.index_retained_global_bytes = 16 << 30;
    config.write.index_handoff_bytes = 9 << 30;
    config.write.index_handoff_pool_bytes = 32 << 30;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, original, _source) = super::analytics_tests::fixture(&config).await;
    original.close().await.unwrap();
    let mut spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({"name":"partitioned","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","partition_key":"pk","value":{"nullable":true}})).unwrap();
    spec.analytics = Some(crate::catalog::AnalyticsSpec {
        layout: Default::default(),
        limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
    });
    let definition = Arc::new(
        spec.compile(
            LogIdentity {
                table_id: "partitioned".into(),
                history_epoch: "history".into(),
            },
            &Default::default(),
        )
        .unwrap(),
    );
    service
        .wal
        .create_history(
            definition.identity().clone(),
            crate::wal::SchemaDefinition {
                format_version: 1,
                definition: serde_json::to_value(definition.as_ref()).unwrap(),
            },
        )
        .await
        .unwrap();
    let table = WriteTable::prepared(definition, service.clone());
    table.activate().unwrap();
    let objects = super::publication_tests::bind(&table, &config).await;
    let reader = Arc::new(Reader {
        objects: objects.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            objects,
            reader.clone(),
            reader.clone(),
            Arc::new(BatchPrimaryFixture {
                reader: reader.clone(),
                captured: Mutex::new(None),
            }),
            reader.clone(),
        )
        .unwrap();
    compaction_flush_values(&table, (0..8192).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 1);
    compaction_flush_values(&table, (8192..16384).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    assert_eq!(fixture_files(&reader, snapshot).await.len(), 2);
    compaction_flush_values(&table, (16384..24576).collect()).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    assert_eq!(files.len(), 3);
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: Arc::new(ChunkedRowsFixture(reader.clone())),
        })
        .await
        .unwrap();
    let evidence = table
        .request_compaction()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .compaction
        .unwrap();
    assert_eq!(evidence.output_files, 1);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].data().row_count(), 24576);
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_unserviceable_fanout_is_health_not_put_admission() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.compaction.fan_in = 2;
    config.compaction.warn_fanout = 2;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, (0..1000).collect()).await;
    compaction_flush_values(&table, vec![10, 20]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture { snapshot, files }),
            rows: reader,
        })
        .await
        .unwrap();
    assert!(
        table
            .request_compaction()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .publication
            .is_none()
    );
    let health = table.maintenance_sample().compaction;
    assert_eq!(health.max_fanout, 2);
    assert!(health.fanout_warning && health.unserviceable);
    let accepted = table.put(batch(vec![5000])).await.unwrap();
    table.await_queryable(accepted.revision()).await.unwrap();
    table.close().await.unwrap();
}

/// A bounded fixture batch lookup for the large partition test. Each verified
/// directory leaf is decoded once per request, rather than once per key.
struct BatchPrimaryFixture {
    reader: Arc<Reader<super::publication_tests::Memory>>,
    captured: Mutex<Option<Arc<BatchPrimaryCapture>>>,
}
struct BatchPrimaryCapture {
    snapshot: Arc<DirectorySnapshot>,
    values: std::collections::BTreeMap<Vec<u8>, BaseLocation>,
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
                let mut values = std::collections::BTreeMap::new();
                while let Some(reference) = pending.pop() {
                    let verified = self.reader.page(DirectoryKind::Primary, reference).await?;
                    match verified
                        .page()
                        .map_err(crate::checkpoint::corrupt)?
                        .entries()
                    {
                        Entries::Internal(children) => {
                            pending.extend(children.iter().map(|child| child.page.clone()))
                        }
                        Entries::Leaf(entries) => {
                            for entry in entries {
                                let LeafValue::Primary(value) = &entry.value else {
                                    return Err(crate::checkpoint::corrupt("fixture primary type"));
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
                                        stamp: crate::common::identity::VersionStamp {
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

struct ChunkedRowsFixture(Arc<Reader<super::publication_tests::Memory>>);
struct BatchWindow(Arc<std::sync::atomic::AtomicUsize>);
impl Drop for BatchWindow {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
struct ChunkedRowsInput {
    window: Arc<std::sync::atomic::AtomicUsize>,
    source: Box<dyn crate::checkpoint::compaction::CompactionInput>,
    pending: Option<crate::checkpoint::compaction::CompactionBatch>,
    offset: usize,
}
impl crate::checkpoint::compaction::CompactionSource for ChunkedRowsFixture {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            let source =
                crate::checkpoint::compaction::CompactionSource::open(self.0.as_ref(), request)
                    .await?;
            Ok(Box::new(ChunkedRowsInput {
                window: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                source,
                pending: None,
                offset: 0,
            })
                as Box<dyn crate::checkpoint::compaction::CompactionInput>)
        })
    }
}
impl crate::checkpoint::compaction::CompactionInput for ChunkedRowsInput {
    fn next(
        &mut self,
    ) -> BoxFuture<'_, Result<crate::checkpoint::compaction::CompactionItem, EngineError>> {
        use crate::checkpoint::compaction::{CompactionBatch, CompactionItem};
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

// A multi-thread runtime runs the close owner while the input remains held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_close_and_drop_join_actual_build() {
    for dropping in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let source = Arc::new(HeldCompactionSource {
            reader,
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture { snapshot, files }),
                rows: source.clone(),
            })
            .await
            .unwrap();
        drop(table.request_compaction().unwrap());
        source.entered.acquire().await.unwrap().forget();
        if dropping {
            table.begin_drop("compaction-drop".into()).unwrap();
            table.commit_drop();
        }
        let closing = table.close();
        tokio::pin!(closing);
        assert!(futures_util::poll!(&mut closing).is_pending());
        super::tests::until(|| {
            table
                .inner
                .closing
                .load(std::sync::atomic::Ordering::Acquire)
        })
        .await;
        assert!(table.inner.close_done.borrow().is_none());
        assert_eq!(
            service.compaction_space.available_permits(),
            config.compaction.workers - 1
        );
        source.release.add_permits(config.compaction.max_inputs);
        closing.await.unwrap();
        assert_eq!(
            service.compaction_space.available_permits(),
            config.compaction.workers
        );
        let work = super::compaction::work(&table.inner).unwrap();
        let work = work.lock().unwrap();
        assert!(!work.active && work.bundle.is_none() && work.debt.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_commit_defers_flush_and_queued_close_releases_ticket() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, _objects, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot,
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    reader.pk_reads.store(0, Ordering::Relaxed);
    table.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(
        reader.pk_reads.load(Ordering::Relaxed),
        0,
        "build must not read PK"
    );
    table.inner.publication_hooks.arm(CheckpointPhase::Upload);
    let publication = table.publish_checkpoint().unwrap();
    super::tests::until(|| {
        table
            .inner
            .publication_hooks
            .entered
            .load(std::sync::atomic::Ordering::Acquire)
    })
    .await;
    let added = table.put(batch(vec![100])).await.unwrap();
    table.await_queryable(added.revision()).await.unwrap();
    let flush = table.request_checkpoint().unwrap();
    let waiting = flush.wait();
    tokio::pin!(waiting);
    assert!(
        futures_util::poll!(&mut waiting).is_pending(),
        "flush must not return a previous completion"
    );
    table.inner.publication_hooks.release.notify_one();
    publication.wait().await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("accepted deferred flush must resume without another caller action")
            .unwrap()
            .target,
        added.revision()
    );
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    assert_eq!(
        table.read_view().unwrap().checkpoint(),
        added.revision().revision
    );
    compaction_flush_values(&table, vec![200, 201, 202, 203]).await;
    // Occupied global capacity must not prevent closing this queued history.
    let slot = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let queued = table.request_compaction().unwrap();
    super::tests::until(|| service.compaction_queue.lock().unwrap().ready_count() == 1).await;
    table.close().await.unwrap();
    assert!(matches!(queued.wait().await, Err(EngineError::Closed)));
    assert_eq!(service.compaction_space.available_permits(), 0);
    drop(slot);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_latest_head_preserves_unrelated_flush_and_maps_new_deletes() {
    for values in [vec![100], vec![1, 10, 20], vec![5], vec![1, 2]] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, _objects, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![10, 11]).await;
        compaction_flush_values(&table, vec![20, 21]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let input_keys: Vec<_> = files
            .iter()
            .map(|file| FileKey::from_file(file.data()))
            .collect();
        let source = Arc::new(HeldCompactionSource {
            reader: reader.clone(),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    snapshot: snapshot.clone(),
                    files,
                }),
                rows: source.clone(),
            })
            .await
            .unwrap();
        let build = table.request_compaction().unwrap();
        // Both opens must overlap before either input can advance.
        tokio::select! {
            entered = source.entered.acquire_many(3) => entered.unwrap().forget(),
            completed = build.clone().wait() => panic!("build completed before three concurrent inputs: {completed:?}"),
        }
        for value in &values {
            compaction_flush_values(&table, vec![*value]).await;
        }
        let head = table.read_view().unwrap();
        source.release.add_permits(3);
        build.wait().await.unwrap();
        let result = table.publish_checkpoint().unwrap().wait().await;
        if values == vec![5] || values == vec![1, 2] {
            assert!(
                matches!(result, Err(EngineError::CompactionNoBenefit { .. })),
                "new head file protects the crossed gap: {result:?}"
            );
            assert_eq!(
                table.read_view().unwrap().directories().unwrap().generation,
                head.directories().unwrap().generation
            );
        } else {
            result.unwrap();
            let head_files = fixture_files(&reader, head.directories().unwrap().clone()).await;
            let retired = retired_manifest(&table, &reader).await;
            for file in head_files
                .iter()
                .filter(|file| input_keys.contains(&FileKey::from_file(file.data())))
            {
                for identity in retirement_selection(&reader, file).await {
                    assert!(
                        retired.contains(&identity),
                        "retirement must use the concurrent flush head"
                    );
                }
            }
            let after = table.read_view().unwrap();
            assert_eq!(after.checkpoint(), head.checkpoint());
            assert_eq!(after.queryable(), head.queryable());
            let files = fixture_files(&reader, after.directories().unwrap().clone()).await;
            assert!(
                files
                    .iter()
                    .all(|file| !input_keys.contains(&FileKey::from_file(file.data())))
            );
            assert_eq!(files.len(), 1 + values.len());
            assert_eq!(
                files
                    .iter()
                    .map(|file| file.deleted().cardinality())
                    .sum::<u64>(),
                if values.len() == 3 { 3 } else { 0 }
            );
            assert_eq!(
                files
                    .iter()
                    .map(|file| file.data().row_count() - file.deleted().cardinality())
                    .sum::<u64>(),
                if values.len() == 3 { 6 } else { 7 }
            );
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_pre_cas_drop_and_deferred_noop() {
    for dropping in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot,
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        table.inner.publication_hooks.arm(CheckpointPhase::Publish);
        memory.attempts.lock().unwrap().clear();
        let publication = table.publish_checkpoint().unwrap();
        super::tests::until(|| {
            table
                .inner
                .publication_hooks
                .entered
                .load(Ordering::Acquire)
        })
        .await;
        let deferred = if dropping {
            table.begin_drop("pre-cas-drop".into()).unwrap();
            None
        } else {
            Some(table.request_checkpoint().unwrap())
        };
        table.inner.publication_hooks.release.notify_one();
        if dropping {
            assert!(matches!(
                publication.wait().await,
                Err(EngineError::DropPending { .. })
            ));
            assert!(
                memory.attempts.lock().unwrap().is_empty(),
                "DROP before dispatch forbids CAS"
            );
        } else {
            publication.wait().await.unwrap();
            table.discard_local_checkpoint().await.unwrap();
            let ready = deferred.unwrap().wait().await.unwrap();
            assert!(
                ready.publication.is_none(),
                "deferred no-op must not build an empty flush"
            );
        }
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_commit_limits_stop_before_cas() {
    for limits in [
        [0, u64::MAX, u64::MAX],
        [u64::MAX, 0, u64::MAX],
        [u64::MAX, u64::MAX, 0],
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot: snapshot.clone(),
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        super::compaction::test_commit_limits(&table.inner, limits);
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            matches!(
                result,
                Err(EngineError::ResourceExhausted { .. })
                    | Err(EngineError::CheckpointCapacity { .. })
            ),
            "{limits:?}: {result:?}"
        );
        assert!(
            memory.attempts.lock().unwrap().is_empty(),
            "exhausted work cannot issue CAS"
        );
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().generation,
            snapshot.generation
        );
        assert!(!table.inner.checkpoint.lock().unwrap().cas_may_have_started);
        let put = table.put(batch(vec![100])).await.unwrap();
        table.await_queryable(put.revision()).await.unwrap();
        let flush = table.request_checkpoint().unwrap();
        let ready = tokio::time::timeout(Duration::from_secs(5), flush.wait())
            .await
            .expect("compaction failure must release the flush lane")
            .unwrap();
        assert_eq!(ready.target, put.revision());
        assert!(table.maintenance_sample().compaction.failure.is_some());
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_definite_cas_rejection_releases_owner() {
    {
        let directory = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&directory);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![3, 4]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    files: fixture_files(&reader, snapshot.clone()).await,
                    snapshot: snapshot.clone(),
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        memory.mode.store(6, Ordering::Release);
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            matches!(
                result,
                Err(EngineError::Object(ObjectError::ResourceExhausted))
            ),
            "{result:?}"
        );
        assert_eq!(memory.attempts.lock().unwrap().len(), 1);
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().generation,
            snapshot.generation
        );
        memory.mode.store(0, Ordering::Release);
        let put = table.put(batch(vec![100])).await.unwrap();
        table.await_queryable(put.revision()).await.unwrap();
        let flush = table.request_checkpoint().unwrap();
        let ready = tokio::time::timeout(Duration::from_secs(5), flush.wait())
            .await
            .expect("compaction failure must release the flush lane")
            .unwrap();
        assert_eq!(ready.target, put.revision());
        assert!(table.maintenance_sample().compaction.failure.is_some());
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
        table.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_close_retains_failed_cleanup_debt() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_, table, _, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    let invalid = directory.path().join("not-a-directory");
    std::fs::write(&invalid, b"fixture").unwrap();
    let work = super::compaction::work(&table.inner).unwrap();
    let original = {
        let mut state = work.lock().unwrap();
        let owned = &mut state.bundle.as_mut().unwrap().directory;
        std::mem::replace(&mut owned.path, invalid)
    };
    assert!(super::compaction::close_work(&table.inner).await.is_err());
    {
        let mut state = work.lock().unwrap();
        assert!(
            state.debt.is_some(),
            "failed cleanup must retain its reservation"
        );
        state.debt.as_mut().unwrap().path = original;
    }
    super::compaction::close_work(&table.inner).await.unwrap();
    assert!(work.lock().unwrap().debt.is_none());
    table.close().await.unwrap();
}

struct WrongStampSource(Arc<Reader<super::publication_tests::Memory>>);
struct WrongStampInput(Box<dyn crate::checkpoint::compaction::CompactionInput>);
impl crate::checkpoint::compaction::CompactionInput for WrongStampInput {
    fn next(
        &mut self,
    ) -> BoxFuture<'_, Result<crate::checkpoint::compaction::CompactionItem, EngineError>> {
        Box::pin(async move {
            let mut item = self.0.next().await?;
            if let crate::checkpoint::compaction::CompactionItem::Batch(batch) = &mut item {
                for stamp in &mut batch.stamps {
                    stamp.mutation_ordinal += 1;
                }
            }
            Ok(item)
        })
    }
}
impl crate::checkpoint::compaction::CompactionSource for WrongStampSource {
    fn open(
        &self,
        request: crate::checkpoint::compaction::CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn crate::checkpoint::compaction::CompactionInput>, EngineError>>
    {
        Box::pin(async move {
            let input =
                crate::checkpoint::compaction::CompactionSource::open(self.0.as_ref(), request)
                    .await?;
            Ok(Box::new(WrongStampInput(input))
                as Box<dyn crate::checkpoint::compaction::CompactionInput>)
        })
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_non_d_new_pk_mismatch_is_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_, table, memory, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot: snapshot.clone(),
            }),
            rows: Arc::new(WrongStampSource(reader)),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    memory.attempts.lock().unwrap().clear();
    assert!(matches!(table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Corruption { reason }) if reason.contains("conditional PK mismatch outside D_new")));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert_eq!(
        table.read_view().unwrap().directories().unwrap().generation,
        snapshot.generation
    );
    super::tests::until(|| table.checkpoint_sample().phase == CheckpointPhase::Idle).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_compaction_uploads_overlap_and_disable_drains_tickets() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&directory);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (service, table, memory, reader) = setup(&config).await;
    compaction_flush_values(&table, vec![1, 2]).await;
    compaction_flush_values(&table, vec![3, 4]).await;
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                files: fixture_files(&reader, snapshot.clone()).await,
                snapshot,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    let hold = super::publication_tests::UploadHold::new();
    *memory.upload_hold.lock().unwrap() = Some(hold.clone());
    let build = table.request_compaction().unwrap();
    tokio::time::timeout(Duration::from_secs(5), hold.entered.acquire_many(3))
        .await
        .expect("independent uploads must overlap")
        .unwrap()
        .forget();
    assert!(hold.peak.load(Ordering::Relaxed) >= 3);
    assert!(hold.peak.load(Ordering::Relaxed) <= crate::common::config::COMPACTION_UPLOADS);
    table.set_compaction_enabled(false).unwrap();
    let waiting = build.wait();
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert_eq!(service.compaction_space.available_permits(), 0);
    *memory.upload_hold.lock().unwrap() = None;
    hold.release
        .add_permits(crate::common::config::COMPACTION_UPLOADS);
    assert!(matches!(waiting.await, Err(EngineError::Closed)));
    assert_eq!(hold.active.load(Ordering::Relaxed), 0);
    assert_eq!(
        service.compaction_space.available_permits(),
        config.compaction.workers
    );
    assert!(
        super::compaction::work(&table.inner)
            .unwrap()
            .lock()
            .unwrap()
            .bundle
            .is_none()
    );
    assert_eq!(service.resources.used("file upload"), 0);
    table.close().await.unwrap();
}

async fn retired_manifest(
    table: &WriteTable,
    reader: &Reader<super::publication_tests::Memory>,
) -> Vec<ObjectIdentity> {
    let view = table.read_view().unwrap();
    let object = reader
        .object(view.directories().unwrap().manifest.as_ref().unwrap())
        .await
        .unwrap();
    let value: serde_json::Value = serde_json::from_slice(object.bytes.as_slice()).unwrap();
    serde_json::from_value(value["retired"].clone())
        .expect("manifest must contain retirement candidates")
}

fn retirement_identity(reference: &ObjectRef) -> ObjectIdentity {
    ObjectIdentity {
        key: ObjectKey::new(reference.key()).unwrap(),
        version: ObjectVersion(reference.version().into()),
        length: reference.length(),
        sha256: *reference.digest(),
    }
}

async fn retirement_selection(
    reader: &Reader<super::publication_tests::Memory>,
    file: &FileState,
) -> Vec<ObjectIdentity> {
    let SelectionMode::Paged(root) = file.deleted().mode() else {
        return Vec::new();
    };
    let mut objects = Vec::new();
    for number in 0..file.data().row_count().div_ceil(65536) {
        if let Some(LeafValue::Selection { page, .. }) = reader
            .lookup(
                DirectoryKind::Selection,
                Some(root.clone()),
                &number.to_be_bytes(),
            )
            .await
            .unwrap()
        {
            objects.push(retirement_identity(&page));
        }
    }
    objects
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retired_objects_follow_flush_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&dir);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup_with_layout(
        &config,
        crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        crate::catalog::PhysicalLayoutSpec {
            cluster_by: None,
            bloom_keys: vec![1],
        },
    )
    .await;
    compaction_flush_values(&table, vec![1, 2, 3, 4]).await;
    assert!(retired_manifest(&table, &reader).await.is_empty());
    compaction_flush_values(&table, vec![2]).await;
    assert!(retired_manifest(&table, &reader).await.is_empty());
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    let mut expected = Vec::new();
    for file in &files {
        expected.extend(retirement_selection(&reader, file).await);
    }
    assert_eq!(expected.len(), 1);
    compaction_flush_values(&table, vec![3]).await;
    assert_eq!(retired_manifest(&table, &reader).await, expected);
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    let original = files
        .iter()
        .find(|file| file.data().row_count() == 4)
        .unwrap();
    expected = retirement_selection(&reader, original).await;
    compaction_flush_values(&table, vec![1, 4]).await;
    assert_eq!(
        retired_manifest(&table, &reader).await,
        expected,
        "All must retire the old paged selection"
    );
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let before = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                snapshot,
                files: before.clone(),
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let after = fixture_files(&reader, snapshot).await;
    expected.clear();
    for file in &before {
        if after
            .iter()
            .any(|remaining| remaining.data() == file.data())
        {
            continue;
        }
        for reference in [
            file.data().data(),
            file.data().integrity(),
            file.data().metadata(),
        ] {
            expected.push(retirement_identity(reference));
        }
        let object = reader.object(file.data().metadata()).await.unwrap();
        let refs: Vec<(Option<u64>, serde_json::Value)> =
            serde_json::from_slice(object.bytes.as_slice()).unwrap();
        assert!(
            refs.iter()
                .any(|(_, reference)| reference["kind"] == "Bloom")
        );
        for (_, mut reference) in refs {
            reference.as_object_mut().unwrap().remove("kind");
            expected.push(serde_json::from_value(reference).unwrap());
        }
        expected.extend(retirement_selection(&reader, file).await);
    }
    assert!(!expected.is_empty());
    let mut actual = retired_manifest(&table, &reader).await;
    expected.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    actual.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    assert_eq!(actual, expected, "all input attachments, no shared packs");
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retired_manifest_limit_keeps_head() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = super::publication_tests::configured(&dir);
    config.checkpoint.max_manifest_bytes = 10_000;
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&config).await;
    for values in [
        vec![1, 2],
        vec![10, 11],
        vec![20, 21],
        vec![30, 31],
        vec![40, 41],
    ] {
        compaction_flush_values(&table, values).await;
    }
    let before = table.read_view().unwrap();
    let snapshot = before.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    memory.attempts.lock().unwrap().clear();
    let failure = table.publish_checkpoint().unwrap().wait().await;
    assert!(
        matches!(
            failure,
            Err(EngineError::CheckpointCapacity {
                resource: "analytics manifest",
                ..
            })
        ),
        "{failure:?}"
    );
    assert!(
        memory.attempts.lock().unwrap().is_empty(),
        "oversized manifest must not send CURRENT CAS"
    );
    let after = table.read_view().unwrap();
    assert_eq!(after.directories().unwrap().generation, snapshot.generation);
    assert_eq!(after.directories().unwrap().manifest, snapshot.manifest);
    assert_eq!(after.directories().unwrap().files, snapshot.files);
    assert_eq!(after.queryable(), before.queryable());
    assert_eq!(after.checkpoint(), before.checkpoint());
    // Definite pre-CAS rejection releases the owner and leaves flush usable.
    compaction_flush_values(&table, vec![100]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retirement_metadata_failure_prevents_cas() {
    for corrupt_bytes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = super::publication_tests::configured(&dir);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![10, 11]).await;
        compaction_flush_values(&table, vec![20, 21]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let metadata = ObjectKey::new(files[0].data().metadata().key()).unwrap();
        table
            .bind_analytics_compaction(crate::checkpoint::compaction::Readers {
                files: Arc::new(FilesFixture {
                    snapshot: snapshot.clone(),
                    files,
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        let original = {
            let mut objects = memory.objects.lock().unwrap();
            let original = objects.remove(&metadata).unwrap();
            if corrupt_bytes {
                let mut corrupt = original.clone();
                corrupt.bytes =
                    ObjectBytes::new(vec![0; original.bytes.as_slice().len()], usize::MAX).unwrap();
                objects.insert(metadata.clone(), corrupt);
            }
            original
        };
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            result.is_err(),
            "missing or corrupt attachments cannot produce partial candidates"
        );
        assert!(memory.attempts.lock().unwrap().is_empty());
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().manifest,
            snapshot.manifest
        );
        memory.objects.lock().unwrap().insert(metadata, original);
        compaction_flush_values(&table, vec![100]).await;
        table.close().await.unwrap();
    }
}

#[path = "analytics_checkpoint_graph_tests.rs"]
mod graph_tests;

#[path = "analytics_checkpoint_capacity_tests.rs"]
mod capacity_tests;
#[path = "analytics_checkpoint_gc_tests.rs"]
mod gc_tests;
#[path = "analytics_checkpoint_measure_tests.rs"]
mod measure_tests;
