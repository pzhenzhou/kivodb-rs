//! Selection, result-segment, and retirement attachments.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{
    AttachmentReference, FreezeState, Ready, RetirementCandidates, charge, object_identity,
};
use crate::checkpoint::analytics::format_error;
use crate::checkpoint::{bound, corrupt};
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::SelectionPayload;
use crate::format::page::LeafValue;
use crate::format::records::{OriginalResult, RevisionRecord};
use crate::format::row_selection::SelectionPage;
use crate::object_store::control;
use crate::resources::Lease;
use crate::storage::analytics;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::Mutation;
use crate::storage::analytics::{
    FileState, ObjectKind, ObjectRef, SelectionMode, SelectionRoot, references, row_selection,
};
use crate::write::readers::ObjectReader;

/// One file's decoded selection stays charged through the last packed span.
#[must_use]
pub(super) struct SelectionPages {
    pages: BTreeMap<u64, SelectionPage>,
    _lease: Arc<Lease>,
}

impl SelectionPages {
    pub(super) fn replace(&mut self, page: SelectionPage) {
        self.pages.insert(page.number(), page);
    }

    pub(super) fn cardinality(&self, number: u64) -> u64 {
        self.pages
            .get(&number)
            .map_or(0, SelectionPage::cardinality)
    }

    /// Borrow the validated payload without expanding a bitmap into ranges.
    pub(super) fn page_mask(&self, number: u64) -> impl Fn(u64) -> bool + '_ {
        let payload = self.pages.get(&number).map(SelectionPage::payload);
        move |offset| match payload {
            None => false,
            Some(SelectionPayload::All) => true,
            Some(SelectionPayload::Positions(items)) => {
                items.binary_search(&(offset as u16)).is_ok()
            }
            Some(SelectionPayload::Ranges(items)) => {
                let i = items.partition_point(|&(_, end)| u64::from(end) <= offset);
                items
                    .get(i)
                    .is_some_and(|&(start, _)| u64::from(start) <= offset)
            }
            Some(SelectionPayload::Bitmap(bits)) => {
                arrow_buffer::bit_util::get_bit(bits, offset as usize)
            }
        }
    }
}

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn retire_file(
        &self,
        state: &FreezeState,
        previous: &DirectorySnapshot,
        file: &FileState,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        for reference in [file.data().data(), file.data().metadata()]
            .into_iter()
            .chain(file.patches().objects())
        {
            retired.push(self.writer.as_ref(), reference)?;
        }
        let snapshot = previous
            .files
            .as_ref()
            .ok_or_else(|| corrupt("retirement directory"))?;
        let pos = snapshot
            .directory
            .position(file.data().file_id())
            .ok_or_else(|| corrupt("retirement file"))?;
        let current = snapshot
            .directory
            .stored(pos.shard)
            .map_err(format_error)?
            .shard
            .entry(&snapshot.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
        let metadata = file.data().metadata();
        let caps = previous.format.limits().file_descriptor;
        bound(
            "retirement metadata encoded",
            metadata.length(),
            caps.encoded,
        )?;
        let allocation = metadata.length().saturating_mul(32).saturating_add(4096);
        bound("retirement metadata decoded", allocation, caps.decoded)?;
        let _lease = self.decode_lease(allocation)?;
        let bytes = self
            .writer
            .read_metadata_before(
                object_identity(metadata)?,
                caps.encoded as usize,
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing retirement deadline"))?,
            )
            .await?;
        let attachments: Vec<(Option<u64>, AttachmentReference)> =
            control::decode(bytes.bytes().as_slice(), caps.encoded as usize).map_err(corrupt)?;
        let mut sparse = false;
        let mut blooms = BTreeSet::new();
        // Original descriptors cover every layout key, including Blooms
        // invalidated by older writers. Live descriptors cover the shard exactly.
        let live = metadata
            .key()
            .ends_with(&format!("/metadata-live-{}", file.data().file_id()));
        let expected_blooms = previous.format.layout().bloom_keys();
        for (key, reference) in attachments {
            let kind = match (key, reference.kind.as_str()) {
                (None, "Sparse") if !sparse => {
                    sparse = true;
                    ObjectKind::Sparse
                }
                (Some(key), "Bloom") if expected_blooms.contains(&key) && blooms.insert(key) => {
                    ObjectKind::Bloom
                }
                _ => return Err(corrupt("retired file attachment kind or duplicate")),
            };
            let reference = ObjectRef::new(
                reference.key,
                reference.version,
                reference.length,
                reference.sha256,
                kind,
            )
            .map_err(format_error)?;
            if live
                && match key {
                    Some(id) => current.blooms.get(&id).map(AsRef::as_ref) != Some(&reference),
                    None => current.sparse.as_ref() != &reference,
                }
            {
                return Err(corrupt("retired file attachment mismatch"));
            }
            let attachment = key
                .and_then(|id| current.blooms.get(&id))
                .map_or(&reference, AsRef::as_ref);
            retired.push(self.writer.as_ref(), attachment)?;
        }
        let expected = if live {
            current.blooms.len()
        } else {
            expected_blooms.len()
        };
        if !sparse || blooms.len() != expected {
            return Err(corrupt("incomplete retired file attachments"));
        }
        self.retire_selection(state, file, None, retired).await
    }

    /// A flush visits changed spans. Removing a file or collapsing to All visits
    /// all old spans in bounded chunks. Directory packs are never candidates.
    pub(super) async fn retire_selection(
        &self,
        _state: &FreezeState,
        file: &FileState,
        _numbers: Option<&[u64]>,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        if let SelectionMode::Flat(object) = file.deleted().mode() {
            retired.push(self.writer.as_ref(), object)?;
            return Ok(());
        }
        Ok(())
    }

    pub(super) async fn output_selection(
        &self,
        state: &mut FreezeState,
        snapshot: &DirectorySnapshot,
        file: FileState,
        positions: &[u64],
    ) -> Result<FileState, EngineError> {
        if positions.is_empty() {
            return Ok(file);
        }
        let rows = file.data().row_count();
        let domain = row_selection::Domain::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_id.clone(),
            row_selection::DomainKind::File(file.data().file_id().into()),
            rows,
        )
        .map_err(format_error)?;
        let selection = row_selection::RowSelection::new(
            domain,
            row_selection::Membership::Positions(Arc::new(positions.to_vec())),
        )
        .map_err(format_error)?;
        let mode = if positions.len() as u64 == rows {
            SelectionMode::All
        } else {
            let mut selection_pages = self
                .selection_pages(
                    state.deadline,
                    &file,
                    self.decode_lease(snapshot.format.limits().zonemap.decoded)?,
                )
                .await?;
            for number in 0..rows.div_ceil(65536) {
                let Some(page) = row_selection::SelectionPage::from_selection(
                    &selection,
                    number,
                    snapshot.format.limits().selection_page,
                )
                .map_err(format_error)?
                else {
                    continue;
                };
                selection_pages.replace(page);
            }
            let (object, _) = self
                .selection_object(state, &file, &selection_pages)
                .await?;
            SelectionMode::Flat(object)
        };
        let root = SelectionRoot::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_id.clone(),
            file.data().file_id().into(),
            rows,
            positions.len() as u64,
            mode,
        )
        .map_err(format_error)?;
        FileState::new(
            &snapshot.identity.table_id,
            &snapshot.identity.history_id,
            file.data().clone(),
            Arc::new(root),
        )
        .map_err(format_error)
    }

    pub(super) async fn selection_pages(
        &self,
        deadline: Option<tokio::time::Instant>,
        file: &FileState,
        lease: Arc<Lease>,
    ) -> Result<SelectionPages, EngineError> {
        let format = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("format"))?;
        let limits = format.limits();

        let pages = match file.deleted().mode() {
            SelectionMode::None => BTreeMap::new(),
            SelectionMode::Flat(object) => {
                let caps = limits.zonemap;
                let reader = ObjectReader {
                    objects: self.writer.objects(),
                    schema: self.view.schema().clone(),
                    format: format.clone(),
                    selection_cache: None,
                };
                let pages = reader
                    .file_selection(
                        object,
                        &row_selection::Domain::from_root(file.deleted()),
                        caps,
                        deadline.ok_or_else(|| corrupt("selection deadline"))?,
                    )
                    .await?;
                if pages.values().map(SelectionPage::cardinality).sum::<u64>()
                    != file.deleted().cardinality()
                {
                    return Err(corrupt("file deletion cardinality"));
                }
                pages
            }
            SelectionMode::All => return Err(corrupt("unexpected selection format")),
        };
        Ok(SelectionPages {
            pages,
            _lease: lease,
        })
    }

    pub(super) async fn selection_object(
        &self,
        state: &mut FreezeState,
        file: &FileState,
        selection: &SelectionPages,
    ) -> Result<(Arc<ObjectRef>, u64), EngineError> {
        let (bytes, cardinality) = self.selection_bytes(selection)?;
        let caps = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("format"))?
            .limits()
            .zonemap;
        let object = self
            .object(
                state,
                &format!("selection-{}", file.data().file_id()),
                ObjectKind::Selection,
                bytes,
                caps,
            )
            .await?;
        Ok((object, cardinality))
    }

    pub(super) fn selection_bytes(
        &self,
        selection: &SelectionPages,
    ) -> Result<(Vec<u8>, u64), EngineError> {
        let limits = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("format"))?
            .limits();
        let cardinality = selection
            .pages
            .values()
            .map(SelectionPage::cardinality)
            .sum();
        let bytes = analytics::zonemap::selection::encode(
            &selection.pages,
            limits.selection_page,
            limits.zonemap,
        )
        .map_err(format_error)?;
        Ok((bytes, cardinality))
    }

    pub(super) async fn segment(
        &self,
        state: &mut FreezeState,
        records: &mut Vec<RevisionRecord>,
        segments: &mut Vec<(String, Vec<RevisionRecord>)>,
        revisions: &mut Vec<Mutation>,
        operations: &mut Vec<Mutation>,
        mutation_bytes: &mut u64,
    ) -> Result<(), EngineError> {
        let caps = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("format"))?
            .limits()
            .result_segment;
        while !records.is_empty() {
            let mut count = records.len();
            let bytes = loop {
                let encoded = analytics::records::batch(&records[..count], caps)
                    .map_err(format_error)
                    .and_then(|batch| crate::checkpoint::analytics::metadata::ipc(&batch, caps));
                match encoded {
                    Ok(bytes) => break bytes,
                    Err(EngineError::ResourceExhausted { .. }) if count > 1 => {
                        count = count.div_ceil(2);
                    }
                    Err(error) => return Err(error),
                }
            };
            let extra_bytes = records[..count]
                .iter()
                .map(|r| {
                    512 + match r.body() {
                        OriginalResult::Data { operation_id, .. } => {
                            512 + operation_id.len() as u64
                        }
                        _ => 0,
                    }
                })
                .sum::<u64>();
            charge(mutation_bytes, extra_bytes, self.config.memory_bytes)?;
            let name = format!("results-{}", records[0].csn());
            self.issue_object(state, &name, ObjectKind::Results, bytes, caps)
                .await?;
            segments.push((name, records.drain(..count).collect()));
            if segments.len() >= self.metadata_width() {
                self.finish_segments(state, segments, revisions, operations)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn finish_segments(
        &self,
        state: &mut FreezeState,
        segments: &mut Vec<(String, Vec<RevisionRecord>)>,
        revisions: &mut Vec<Mutation>,
        operations: &mut Vec<Mutation>,
    ) -> Result<(), EngineError> {
        state.finish_uploads().await?;
        for (name, records) in segments.drain(..) {
            let reference = state.receipt(&name)?;
            let children = records
                .iter()
                .filter_map(|record| match record.body() {
                    OriginalResult::Schema { definition } => Some(references::identity(definition)),
                    OriginalResult::Data { .. } => None,
                })
                .collect::<Result<Vec<_>, _>>()?;
            self.output
                .confirmed(references::identity(&reference)?, children)?;
            for (index, record) in records.into_iter().enumerate() {
                if let OriginalResult::Data { operation_id, .. } = record.body() {
                    operations.push(Mutation {
                        expected: crate::storage::analytics::tree::Expectation::Absent,
                        key: operation_id.as_bytes().to_vec(),
                        value: Some(LeafValue::Operation {
                            segment: reference.clone(),
                            record_index: index as u64,
                            csn: record.csn(),
                        }),
                    });
                }
                revisions.push(Mutation {
                    expected: Default::default(),
                    key: record.csn().to_be_bytes().to_vec(),
                    value: Some(LeafValue::Revision {
                        segment: reference.clone(),
                        record_index: index as u64,
                        kind: record.kind(),
                        schema: *record.schema(),
                    }),
                });
            }
        }
        Ok(())
    }
}

#[test]
fn selection_masks_match_page_membership_and_release_workspace() {
    use row_selection::{Domain, DomainKind, Membership, RowSelection};

    use crate::common::config::AnalyticsFormatLimits;
    use crate::resources::{Claim, Ledger};

    let limits = AnalyticsFormatLimits::correctness_profile();
    let cap = limits.zonemap.decoded;
    let ledger = Arc::new(Ledger::default());
    let lease = ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::global("file metadata", cap, cap)],
            "selection",
        )
        .unwrap();
    let mut pages = SelectionPages {
        pages: BTreeMap::new(),
        _lease: Arc::new(lease),
    };
    let domain = Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), 65536).unwrap();
    assert!(!pages.page_mask(0)(0));
    for membership in [
        Membership::All,
        Membership::Positions(Arc::new(vec![0, 17, 65535])),
        Membership::Ranges(Arc::new(vec![(4, 2000), (3000, 65536)])),
        Membership::Positions(Arc::new((0..65536).step_by(2).collect())),
    ] {
        let selection = RowSelection::new(domain.clone(), membership).unwrap();
        pages.replace(
            SelectionPage::from_selection(&selection, 0, limits.selection_page)
                .unwrap()
                .unwrap(),
        );
        let deleted = pages.page_mask(0);
        for ordinal in 0..65536 {
            assert_eq!(deleted(ordinal), selection.contains(ordinal).unwrap());
        }
    }
    assert_eq!(ledger.used("file metadata"), cap);
    drop(pages);
    assert_eq!(ledger.used("file metadata"), 0);
}

#[cfg(test)]
#[tokio::test]
async fn multi_page_file_selection_checkpoint_and_compaction_agree() {
    use row_selection::{Domain, DomainKind, Membership, RowSelection};

    use crate::api::{IndexTracker, Writer};
    use crate::database::Database;
    use crate::format::DataFileRef;
    use crate::object_store::{MetadataObjects, ObjectBytes, ObjectKey, WriteCondition};
    use crate::resources::{Retained, WorkLimit};
    use crate::write::publication_tests::{Memory, configured, create_table};
    use crate::write::tests::batch;

    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), configured(&dir), "db".into())
        .await
        .unwrap();
    let writer = create_table(&db, "pages").await;
    let put = writer.put(batch(vec![1])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = writer.read_view().unwrap();
    let snapshot = view.directories().unwrap().clone();
    let limits = snapshot.format.limits();
    let id = &snapshot.identity;
    // Exercise both sides of a page boundary without writing 65K data rows.
    let rows = 65538;
    let domain = Domain::new(
        id.table_id.clone(),
        id.history_id.clone(),
        DomainKind::File("f".into()),
        rows,
    )
    .unwrap();
    let expected = Arc::new(vec![0, 65535, 65536]);
    let selection =
        RowSelection::new(domain.clone(), Membership::Positions(expected.clone())).unwrap();
    let pages = (0..2)
        .map(|n| {
            (
                n,
                SelectionPage::from_selection(&selection, n, limits.selection_page)
                    .unwrap()
                    .unwrap(),
            )
        })
        .collect();
    let bytes =
        analytics::zonemap::selection::encode(&pages, limits.selection_page, limits.zonemap)
            .unwrap();
    let stored = objects
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/test/selection-f").unwrap(),
            ObjectBytes::new(bytes, limits.zonemap.encoded as usize).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let object = Arc::new(
        ObjectRef::new(
            stored.key.as_str().into(),
            stored.version.0,
            stored.length,
            stored.sha256,
            ObjectKind::Selection,
        )
        .unwrap(),
    );
    let reader = ObjectReader {
        objects,
        schema: view.schema().clone(),
        format: snapshot.format.clone(),
        selection_cache: None,
    };
    tokio::time::pause();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    assert_eq!(
        reader
            .file_selection(&object, &domain, limits.zonemap, deadline)
            .await
            .unwrap(),
        pages
    );
    let reference = |kind| {
        Arc::new(
            ObjectRef::new(
                "rust-analytics-1/checkpoint/test/data-f".into(),
                "1".into(),
                64,
                [0; 32],
                kind,
            )
            .unwrap(),
        )
    };
    let data = DataFileRef::new(
        "f".into(),
        reference(ObjectKind::Data),
        rows,
        *view.schema().fingerprint(),
        1,
        [0; 32],
        vec![0],
        vec![1],
        reference(ObjectKind::FileMetadata),
        64,
    )
    .unwrap();
    let root = SelectionRoot::new(
        id.table_id.clone(),
        id.history_id.clone(),
        "f".into(),
        rows,
        expected.len() as u64,
        SelectionMode::Flat(object),
    )
    .unwrap();
    let file =
        FileState::new(&id.table_id, &id.history_id, Arc::new(data), Arc::new(root)).unwrap();
    let deleted = crate::checkpoint::compaction::commit::deleted(
        &reader,
        snapshot,
        file,
        deadline,
        Retained::new(()),
        &WorkLimit::new("two pages", 2),
    )
    .await
    .unwrap();
    tokio::time::resume();
    assert_eq!(deleted, *expected);
    drop(view);
    db.close().await.unwrap();
}
