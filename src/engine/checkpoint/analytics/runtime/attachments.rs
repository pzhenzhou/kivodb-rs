//! Selection, result-segment, and retirement attachments.
use std::collections::BTreeSet;
use std::sync::Arc;

use super::{
    AttachmentReference, FreezeState, Ready, RetirementCandidates, charge, object_identity,
};
use crate::api::EngineError;
use crate::catalog::persistence;
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::{bound, corrupt};
use crate::index::base::DirectorySnapshot;
use crate::storage::analytics;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::records::{OriginalResult, RevisionRecord};
use crate::storage::analytics::tree::{Expectation, Mutation};
use crate::storage::analytics::{
    DirectoryKind, FileState, ObjectKind, ObjectRef, SelectionMode, SelectionRoot, read,
    references, row_selection, selection_span,
};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn retire_file(
        &self,
        state: &FreezeState,
        file: &FileState,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        for reference in [
            file.data().data(),
            file.data().integrity(),
            file.data().metadata(),
        ] {
            retired.push(self.writer.as_ref(), reference)?;
        }
        let metadata = file.data().metadata();
        let caps = self
            .view
            .directories()
            .expect("captured directories")
            .format
            .limits()
            .file_descriptor;
        bound(
            "retirement metadata encoded",
            metadata.length(),
            caps.encoded,
        )?;
        let allocation = metadata.length().saturating_mul(32).saturating_add(4096);
        bound("retirement metadata decoded", allocation, caps.decoded)?;
        let _lease = self.writer.reserve_artifact_metadata(allocation)?;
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
            persistence::decode(bytes.bytes().as_slice(), caps.encoded as usize)
                .map_err(corrupt)?;
        let mut statistics = false;
        let mut sparse = false;
        let mut blooms = BTreeSet::new();
        let expected_blooms = self
            .view
            .directories()
            .expect("captured directories")
            .format
            .layout()
            .bloom_keys();
        for (key, reference) in attachments {
            let kind = match (key, reference.kind.as_str()) {
                (None, "FileMetadata") if !statistics => {
                    statistics = true;
                    ObjectKind::FileMetadata
                }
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
            retired.push(self.writer.as_ref(), &reference)?;
        }
        if !statistics || !sparse || blooms.len() != expected_blooms.len() {
            return Err(corrupt("incomplete retired file attachments"));
        }
        self.retire_selection(state, file, None, retired).await
    }

    /// A flush visits changed spans. Removing a file or collapsing to All visits
    /// all old spans in bounded chunks. Directory packs are never candidates.
    pub(super) async fn retire_selection(
        &self,
        state: &FreezeState,
        file: &FileState,
        numbers: Option<&[u64]>,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        let SelectionMode::Paged(root) = file.deleted().mode() else {
            return Ok(());
        };
        let mut tree = self.tree(DirectoryKind::Selection, Some(root.clone()))?;
        tree.work_limit = state.page_work.clone();
        let count = numbers.map_or(file.data().row_count().div_ceil(65536), |n| n.len() as u64);
        for start in (0..count).step_by(64) {
            let keys: Vec<_> = (start..(start + 64).min(count))
                .map(|index| {
                    numbers
                        .map_or(index, |n| n[index as usize])
                        .to_be_bytes()
                        .to_vec()
                })
                .collect();
            let values = self
                .scheduler
                .lookup(
                    &tree,
                    &keys,
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing retirement deadline"))?,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            for value in values {
                match value {
                    Some(LeafValue::Selection { page, .. }) => {
                        retired.push(self.writer.as_ref(), &page)?
                    }
                    None => {}
                    _ => return Err(corrupt("retired selection value")),
                }
            }
        }
        Ok(())
    }

    pub(super) async fn output_selection(
        &self,
        state: &mut FreezeState,
        snapshot: &DirectorySnapshot,
        file: FileState,
        positions: &roaring::RoaringTreemap,
    ) -> Result<FileState, EngineError> {
        if positions.is_empty() {
            return Ok(file);
        }
        let rows = file.data().row_count();
        let domain = row_selection::Domain::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            row_selection::DomainKind::File(file.data().file_id().into()),
            rows,
        )
        .map_err(format_error)?;
        let selection = row_selection::RowSelection::new(
            domain,
            row_selection::Membership::Bitmap(Arc::new(positions.clone())),
        )
        .map_err(format_error)?;
        let mode = if positions.len() == rows {
            SelectionMode::All
        } else {
            let mut changes = Vec::new();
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
                let (bytes, _) = page
                    .encode(snapshot.format.limits().selection_page)
                    .map_err(format_error)?;
                let object = self
                    .object(
                        state,
                        &format!("relocated-delete-{}-{number}", file.data().file_id()),
                        ObjectKind::Selection,
                        bytes,
                        snapshot.format.limits().selection_page,
                    )
                    .await?;
                let (start, end) = selection_span(rows, number).map_err(format_error)?;
                changes.push(Mutation {
                    expected: Expectation::Absent,
                    key: number.to_be_bytes().to_vec(),
                    value: Some(LeafValue::Selection {
                        page: object,
                        span_start: start,
                        span_end: end,
                        cardinality: page.cardinality(),
                    }),
                });
            }
            let tree = self.tree(DirectoryKind::Selection, None)?;
            SelectionMode::Paged(
                self.directory(
                    state,
                    &format!("relocated-selection-{}", file.data().file_id()),
                    tree,
                    changes,
                )
                .await?
                .ok_or_else(|| corrupt("missing output selection"))?,
            )
        };
        let root = SelectionRoot::new(
            snapshot.identity.table_id.clone(),
            snapshot.identity.history_epoch.clone(),
            file.data().file_id().into(),
            rows,
            positions.len(),
            mode,
        )
        .map_err(format_error)?;
        FileState::new(
            &snapshot.identity.table_id,
            &snapshot.identity.history_epoch,
            file.data().clone(),
            Arc::new(root),
        )
        .map_err(format_error)
    }

    pub(super) async fn segment(
        &self,
        state: &mut FreezeState,
        records: &mut Vec<RevisionRecord>,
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
                    .and_then(|batch| super::super::metadata::ipc(&batch, caps));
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
            let reference = self
                .object(
                    state,
                    &format!("results-{}", records[0].revision()),
                    ObjectKind::Results,
                    bytes,
                    caps,
                )
                .await?;
            let children = records[..count]
                .iter()
                .filter_map(|record| match record.body() {
                    OriginalResult::Schema { definition } => Some(references::identity(definition)),
                    OriginalResult::Data { .. } => None,
                })
                .collect::<Result<Vec<_>, _>>()?;
            self.output
                .confirmed(references::identity(&reference)?, children)?;
            for (index, record) in records.drain(..count).enumerate() {
                if let OriginalResult::Data { operation_id, .. } = record.body() {
                    operations.push(Mutation {
                        expected: Default::default(),
                        key: operation_id.as_bytes().to_vec(),
                        value: Some(LeafValue::Operation {
                            segment: reference.clone(),
                            record_index: index as u64,
                            revision: record.revision(),
                        }),
                    });
                }
                revisions.push(Mutation {
                    expected: Default::default(),
                    key: record.revision().to_be_bytes().to_vec(),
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
