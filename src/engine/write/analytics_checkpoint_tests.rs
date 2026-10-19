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
        self.put(
            key,
            ObjectBytes::new(bytes.bytes().as_slice().to_vec(), usize::MAX)?,
            WriteCondition::IfAbsent,
        )
        .await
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
struct Reader<S> {
    objects: Arc<S>,
    definition: Arc<TableDef>,
    format: Arc<HistoryFormat>,
    fail: AtomicBool,
    reads: Mutex<Vec<ObjectKind>>,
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

async fn setup(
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
    let (service, table, _) = super::analytics_tests::fixture_with_limits(c, limits).await;
    let memory = super::publication_tests::bind(&table, c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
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
            .0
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
        drop(p.0.trim_results(last.checkpoint()));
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
    assert!(table.inner.publication.lock().unwrap().2.pause.is_none());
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
    table.activate().unwrap();
    let memory = super::publication_tests::bind(&table, &c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: def,
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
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
    table.resume_indexing().unwrap();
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
        drop(p.0.trim_results(4));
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
    table.bind_base(head.current.manifest.clone());
    table.bind_remote(s3.clone(), limits, head);
    let reader = Arc::new(Reader {
        objects: s3.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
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
