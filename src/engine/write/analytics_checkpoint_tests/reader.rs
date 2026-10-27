use std::io::Cursor;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use arrow_array::RecordBatch;
use arrow_buffer::{BooleanBuffer, Buffer};
use arrow_ipc::reader::FileReader;
use bytes::Bytes;
use vortex::io::runtime::tokio::TokioRuntime;

use super::super::input;
use super::super::publication_tests::Memory;
use super::*;
use crate::api::EngineError;
use crate::checkpoint;
use crate::checkpoint::compaction::{
    CompactionBatch, CompactionInput, CompactionRequest, CompactionSource,
};
use crate::common::config::StorageLimits;
use crate::common::identity::VersionStamp;
use crate::index::base::{
    BaseLocation, DeletionRequest, DeletionSource, DirectorySnapshot, OperationRequest,
    OperationSource, PkRequest, PkResults, PkSnapshot,
};
use crate::object_store::{
    Object, ObjectError, ObjectIdentity, ObjectVersion, ReadTarget, VerifiedBytes, digest,
};
use crate::storage::VortexCodec;
use crate::storage::analytics::{
    DirectoryKind, FileState, HistoryFormat, ObjectKind, ObjectRef, OriginalResult, PageRef,
    PageSchema, PageShape, ResultKind, RevisionRecord, SelectionMode, SelectionPayload,
    page_schema, result_schema, row_selection, schema_identity, selection_span, status_from_tag,
};
use crate::wal::OperationResult;

impl DataObjects for Memory {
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

pub(in crate::write) struct Reader<S> {
    pub(super) objects: Arc<S>,
    pub(super) definition: Arc<TableDef>,
    pub(super) format: Arc<HistoryFormat>,
    pub(super) fail: AtomicBool,
    pub(super) reads: Mutex<Vec<ObjectKind>>,
    pub(super) pk_reads: AtomicUsize,
}

impl<S: MetadataObjects> Reader<S> {
    pub(super) async fn object(&self, r: &ObjectRef) -> Result<Object, EngineError> {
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
            return Err(checkpoint::corrupt("fixture object identity"));
        }
        Ok(object)
    }

    pub(super) fn binding(
        &self,
        kind: DirectoryKind,
        r: &PageRef,
    ) -> Result<PageSchema, EngineError> {
        let comparator = match kind {
            DirectoryKind::GcWork
            | DirectoryKind::GcSource
            | DirectoryKind::GcGraph
            | DirectoryKind::GcGraphJob
            | DirectoryKind::GcSweep => {
                return Err(checkpoint::corrupt("GC directory in table fixture"));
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
        Err(checkpoint::corrupt("fixture page binding"))
    }

    pub(super) async fn page(
        &self,
        kind: DirectoryKind,
        r: Arc<PageRef>,
    ) -> Result<VerifiedPage, EngineError> {
        let object = self.object(r.pack().object()).await?;
        let footer = r.pack().footer();
        if digest(&object.bytes.as_slice()[footer.offset() as usize..footer.end() as usize])
            != *r.pack().footer_digest()
        {
            return Err(checkpoint::corrupt("fixture footer"));
        }
        let range = r.range();
        VerifiedPage::decode(
            r.clone(),
            Bytes::copy_from_slice(
                &object.bytes.as_slice()[range.offset() as usize..range.end() as usize],
            ),
            self.binding(kind, &r)?,
            self.definition.limits().max_key_bytes,
            self.format.limits().directory_page,
        )
        .map_err(checkpoint::corrupt)
    }

    pub(super) async fn lookup(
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
            let page = decoded.page().map_err(checkpoint::corrupt)?;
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

    pub(super) async fn deleted(
        &self,
        snapshot: Arc<DirectorySnapshot>,
        file: FileState,
        number: u64,
    ) -> Result<row_selection::RowSelection, EngineError> {
        use row_selection::{Domain, DomainKind, Membership, RowSelection, SelectionPage};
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
        .map_err(checkpoint::corrupt)?;
        assert_eq!(payload.cardinality(), cardinality);
        let local: Vec<u64> = match payload.payload() {
            SelectionPayload::All => (0..end - start).collect(),
            SelectionPayload::Ranges(r) => {
                r.iter().flat_map(|(a, b)| *a..*b).map(u64::from).collect()
            }
            SelectionPayload::Positions(p) => p.iter().copied().map(u64::from).collect(),
            SelectionPayload::Bitmap(b) => BooleanBuffer::new(
                Buffer::from_slice_ref(b),
                0,
                crate::storage::analytics::SELECTION_PAGE_ROWS,
            )
            .set_indices()
            .map(|ordinal| ordinal as u64)
            .collect(),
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
                        return Err(checkpoint::corrupt("fixture missing PK file"));
                    };
                    if FileKey::from_file(state.data()) != value.location.0
                        || value.location.1 >= state.data().row_count()
                        || self
                            .deleted(r.snapshot.clone(), state.clone(), value.location.1 / 65536)
                            .await?
                            .contains(value.location.1)
                            .unwrap()
                    {
                        return Err(checkpoint::corrupt("fixture invalid live PK"));
                    }
                    Some(BaseLocation {
                        stamp: VersionStamp {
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
            let mut reader =
                FileReader::try_new(Cursor::new(object.bytes.as_slice()), None).unwrap();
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
                        outcome: OperationResult {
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

impl<S: MetadataObjects> CompactionSource for Reader<S> {
    fn open(
        &self,
        request: CompactionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CompactionInput>, EngineError>> {
        Box::pin(async move {
            let object = self.object(request.file.data().data()).await?;
            let empty =
                input::prepare(&request.schema, batch(vec![0]).records, &Default::default())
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
            let codec =
                VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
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
                .map(|i| VersionStamp {
                    revision: revisions.value(i),
                    mutation_ordinal: mutations.value(i),
                })
                .collect();
            let logical =
                RecordBatch::try_new(empty.schema(), selected.columns()[..n].to_vec()).unwrap();
            let live = logical.num_rows() as u64;
            Ok(Box::new(RowsStreamFixture {
                physical: request.file.data().row_count(),
                live,
                batch: (live > 0).then_some(CompactionBatch {
                    rows: logical,
                    ordinals,
                    stamps,
                    lease: request.lease,
                }),
            }) as Box<dyn CompactionInput>)
        })
    }
}

pub(super) struct RepeatedRowSource(pub(super) Arc<Reader<Memory>>);

pub(super) struct ChunkedRowsFixture(pub(super) Arc<Reader<Memory>>);

pub(super) struct WrongStampSource(pub(super) Arc<Reader<Memory>>);
