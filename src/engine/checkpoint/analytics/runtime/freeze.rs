//! Freeze one proposal against the current visible directories.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::task;

use super::{FreezeState, Frozen, Proposal, Ready, Relocation, RetirementCandidates, charge};
use crate::api::EngineError;
use crate::catalog::{CatalogError, persistence};
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::compaction::fanout::Bounds;
use crate::checkpoint::{bound, corrupt};
use crate::common::config::AnalyticsFormatLimits;
use crate::index::KeyCodec;
use crate::index::base::{DeletionRequest, DirectorySnapshot};
use crate::object_store::ObjectIdentity;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::{FileKey, LeafValue, PrimaryValue};
use crate::storage::analytics::records::{OriginalResult, RevisionRecord};
use crate::storage::analytics::tree::{Expectation, Mutation};
use crate::storage::analytics::{
    Coverage, DataFileRef, DirectoryKind, FileState, ObjectKind, ObjectRef, PageRef, SelectionMode,
    SelectionRoot, SubtreeSummary, read, row_selection, selection_span,
};
use crate::wal::{RecordBody, SchemaDefinition};
use crate::write;
use crate::write::{ReadView, WriteTable};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn freeze_inner(
        &self,
        state: &mut FreezeState,
        head: Arc<ReadView>,
    ) -> Result<Frozen, EngineError> {
        let deadline = state
            .deadline
            .ok_or_else(|| corrupt("missing publication deadline"))?;
        let previous = head
            .directories()
            .ok_or_else(|| corrupt("missing captured directories"))?
            .clone();
        previous.validate(self.view.schema())?;
        let target = if self.physical_rewrite() {
            previous.checkpoint
        } else {
            self.view.queryable()
        };
        let commit_lease = self.commit_lease.clone();
        let commit = if let Some(mapping) = &self.mapping {
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            let policy = write::compaction::lock(&table)?;
            let candidate = policy
                .candidate
                .as_ref()
                .ok_or_else(|| corrupt("compaction candidate absent at commit"))?;
            let catalog = policy
                .catalog
                .as_ref()
                .ok_or_else(|| corrupt("compaction catalog absent at commit"))?;
            let outputs = state
                .data
                .files
                .iter()
                .map(|file| {
                    (
                        Bounds {
                            min: file.cluster_min.clone(),
                            max: file.cluster_max.clone(),
                        },
                        file.data.rows(),
                    )
                })
                .collect();
            Some(
                crate::checkpoint::compaction::commit::prepare(
                    mapping.clone(),
                    candidate,
                    self.view
                        .directories()
                        .expect("captured directories")
                        .clone(),
                    previous.clone(),
                    catalog,
                    outputs,
                    self.deletions.as_ref(),
                    &self.table()?.compaction_config(),
                    deadline,
                    commit_lease.clone().expect("commit lease"),
                    state.page_work.clone().expect("compaction page allowance"),
                )
                .await?,
            )
        } else {
            None
        };
        let mut expectations = BTreeMap::new();
        let mut expected_skips = BTreeSet::new();
        let mut output_states = Vec::new();
        let format = previous.format.clone();
        let generation = previous
            .generation
            .checked_add(1)
            .ok_or_else(|| corrupt("checkpoint generation exhausted"))?;
        let manifest_limit = (format
            .limits()
            .manifest
            .encoded
            .min(format.limits().manifest.decoded.saturating_sub(4096) / 32)
            as usize)
            .min(self.config.max_manifest_bytes);
        let mut retired = RetirementCandidates::new(manifest_limit);
        let caps = format.limits().file_descriptor;
        let schema_bytes = serde_json::to_vec(&SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(self.view.schema().as_ref()).map_err(corrupt)?,
        })
        .map_err(corrupt)?;
        let schema = self
            .object(
                state,
                "schema",
                ObjectKind::Schema,
                schema_bytes,
                format.limits().schema,
            )
            .await?;
        if !self.removed.is_empty() {
            let table = WriteTable {
                inner: self.table.upgrade().ok_or(EngineError::Closed)?,
            };
            table.check_compaction_enabled()?;
            let evidence = self
                .evidence
                .as_ref()
                .ok_or_else(|| corrupt("compaction output proof missing"))?;
            if evidence.input_files != self.removed.len()
                || evidence.output_files != state.data.files.len()
                || evidence.output_files > evidence.input_files
            {
                return Err(corrupt("compaction output proof shape"));
            }
        }
        let mut mutation_bytes = 0;
        let mut file_changes = Vec::new();
        let mut primary_changes = BTreeMap::new();
        let sorted = state
            .data
            .sorted
            .open(self.config.analytics_sort_chunk_bytes())?;
        let mut sorted = sorted;
        for i in 0..state.data.files.len() {
            let file = state.data.files[i].clone();
            let data_name = format!("data-{}", file.id);
            let (data, integrity) = if let (Some(data), Some(integrity)) = (
                state.objects.get(&data_name),
                state.objects.get(&format!("integrity-{}", file.id)),
            ) {
                (data.clone(), integrity.clone())
            } else {
                let uploaded = self
                    .writer
                    .upload_before(
                        file.data.clone(),
                        self.key(&data_name)?,
                        deadline,
                        Some(self.output.clone()),
                    )?
                    .wait()
                    .await?;
                let integrity = uploaded.integrity.descriptor().clone();
                state
                    .objects
                    .insert(data_name.clone(), uploaded.data.clone());
                state
                    .objects
                    .insert(format!("integrity-{}", file.id), integrity.clone());
                (uploaded.data, integrity)
            };
            let mut refs = Vec::new();
            let mut artifacts = vec![
                (
                    format!("stats-{}", file.id),
                    ObjectKind::FileMetadata,
                    file.statistics.clone(),
                    None,
                ),
                (
                    format!("sparse-{}", file.id),
                    ObjectKind::Sparse,
                    file.sparse.clone(),
                    None,
                ),
            ];
            artifacts.extend(file.blooms.iter().map(|(key, bytes)| {
                (
                    format!("bloom-{}-{key}", file.id),
                    ObjectKind::Bloom,
                    bytes.clone(),
                    Some(*key),
                )
            }));
            for (name, kind, bytes, key) in artifacts {
                let reference = if let Some(object) = state.objects.get(&name) {
                    object.clone()
                } else {
                    let object = self
                        .writer
                        .upload_object_owned(
                            bytes,
                            self.key(&name)?,
                            kind,
                            Some(deadline),
                            Some(self.output.clone()),
                        )?
                        .wait()
                        .await?;
                    state.objects.insert(name, object.clone());
                    object
                };
                refs.push((key, reference));
            }
            // This descriptor contains only object identities. Statistics and
            // Bloom payloads stay in their binary artifacts.
            let metadata = self
                .object(
                    state,
                    &format!("metadata-{}", file.id),
                    ObjectKind::FileMetadata,
                    serde_json::to_vec(&refs).map_err(corrupt)?,
                    caps,
                )
                .await?;
            let descriptor = Arc::new(
                DataFileRef::new(
                    file.id.clone(),
                    data,
                    file.data.rows(),
                    *self.view.schema().fingerprint(),
                    1,
                    format
                        .layout()
                        .cluster_comparator(self.view.schema())
                        .and_then(|c| c.identity())
                        .map_err(corrupt)?,
                    file.cluster_min.clone(),
                    file.cluster_max.clone(),
                    integrity,
                    metadata,
                    self.view.schema().limits().max_key_bytes,
                )
                .map_err(format_error)?,
            );
            let file_key = FileKey::from_file(&descriptor);
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    file.id,
                    file.data.rows(),
                    0,
                    SelectionMode::None,
                )
                .map_err(format_error)?,
            );
            let file_state = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                descriptor,
                deleted,
            )
            .map_err(format_error)?;
            let file_state = if let Some(commit) = &commit {
                self.output_selection(state, &previous, file_state, &commit.deleted[i])
                    .await?
            } else {
                file_state
            };
            output_states.push(file_state.clone());
            charge(
                &mut mutation_bytes,
                4096 + file_key.encoded().len() as u64,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: file_key.encoded(),
                value: Some(LeafValue::File(file_state)),
            });
            for ordinal in 0..file.data.rows() {
                let row = sorted
                    .next()?
                    .ok_or_else(|| corrupt("missing final file row"))?;
                if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                    return Err(corrupt("final cluster extent"));
                }
                charge(
                    &mut mutation_bytes,
                    (row.primary.len() + file_key.encoded().len() + 256) as u64,
                    self.config.memory_bytes,
                )?;
                if let (Some(commit), Some(mapping)) = (&commit, &self.mapping) {
                    let origin = commit
                        .origins
                        .get(&(i, ordinal))
                        .ok_or_else(|| corrupt("missing output origin"))?;
                    expectations.insert(
                        row.primary.clone(),
                        Expectation::Value(LeafValue::Primary(PrimaryValue {
                            revision: row.revision,
                            mutation_ordinal: row.mutation,
                            location: (
                                FileKey::from_file(mapping.inputs[origin.input].data()),
                                origin.ordinal,
                            ),
                        })),
                    );
                    if origin.deleted {
                        expected_skips.insert(row.primary.clone());
                    }
                }
                if primary_changes
                    .insert(
                        row.primary,
                        Some(LeafValue::Primary(PrimaryValue {
                            revision: row.revision,
                            mutation_ordinal: row.mutation,
                            location: (file_key.clone(), ordinal),
                        })),
                    )
                    .is_some()
                {
                    return Err(corrupt("duplicate PK winner"));
                }
            }
        }
        if sorted.next()?.is_some() {
            return Err(corrupt("unassigned final row"));
        }
        let codec = KeyCodec::new(self.view.schema().limits());
        for (key, winner) in self.view.roots().primary() {
            if winner.location.is_none() {
                let physical = codec
                    .physical_primary(self.view.schema(), format.layout(), key)
                    .map_err(super::super::super::key_error)?;
                charge(
                    &mut mutation_bytes,
                    physical.as_bytes().len() as u64 + 256,
                    self.config.memory_bytes,
                )?;
                primary_changes.insert(physical.as_bytes().to_vec(), None);
            }
        }
        for key in &self.removed {
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 256,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: key.encoded(),
                value: None,
            });
        }
        let file_tree = self.tree(DirectoryKind::File, previous.files.clone())?;
        // Resolve removed files against head, including concurrent flush selections.
        let mut removed_keys: Vec<_> = self.removed.iter().map(FileKey::encoded).collect();
        removed_keys.sort();
        let mut retirement_tree = file_tree.clone();
        retirement_tree.work_limit = state.page_work.clone();
        for keys in removed_keys.chunks(64) {
            let files = self
                .scheduler
                .lookup(
                    &retirement_tree,
                    keys,
                    deadline,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            for file in files {
                let Some(LeafValue::File(file)) = file else {
                    return Err(corrupt("retired input absent from head"));
                };
                self.retire_file(state, &file, &mut retired).await?;
            }
        }
        for (key, overlay) in self.view.roots().base_overlay() {
            let old = self
                .scheduler
                .lookup(
                    &file_tree,
                    &[key.encoded()],
                    state
                        .deadline
                        .ok_or_else(|| corrupt("missing publication deadline"))?,
                    &read::ReadCancellation::default(),
                )
                .await
                .map_err(schedule_error)?;
            let Some(Some(LeafValue::File(file))) = old.into_iter().next() else {
                return Err(corrupt("overlay file absent from captured directory"));
            };
            if FileKey::from_file(file.data()) != *key {
                return Err(corrupt("overlay FileID"));
            }
            let old_root = match file.deleted().mode() {
                SelectionMode::Paged(root) => Some(root.clone()),
                SelectionMode::None => None,
                SelectionMode::All => return Err(corrupt("live PK in fully deleted file")),
            };
            let selection_tree = self.tree(DirectoryKind::Selection, old_root)?;
            bound(
                "selection directory mutations",
                overlay.pages.len() as u64 * 512 + mutation_bytes,
                self.config.memory_bytes,
            )?;
            let mut changes = Vec::new();
            for (number, overlay_page) in &overlay.pages {
                let (start, end) =
                    selection_span(file.data().row_count(), *number).map_err(format_error)?;
                let prior = if matches!(file.deleted().mode(), SelectionMode::None) {
                    row_selection::RowSelection::new(
                        overlay.domain.clone(),
                        row_selection::Membership::None,
                    )
                    .map_err(format_error)?
                } else {
                    self.deletions
                        .page(DeletionRequest {
                            snapshot: previous.clone(),
                            file: file.clone(),
                            number: *number,
                            output_bytes: format.limits().selection_page.decoded,
                            deadline: state
                                .deadline
                                .ok_or_else(|| corrupt("missing publication deadline"))?,
                            lease: self.writer.reserve_artifact_metadata(
                                format.limits().selection_page.decoded,
                            )?,
                        })
                        .await?
                };
                if prior.domain() != &overlay.domain || prior.cardinality() > end - start {
                    return Err(corrupt("deletion source domain"));
                }
                let mut positions = Vec::new();
                let mut prior_count = 0;
                for ordinal in start..end {
                    let deleted = prior.contains(ordinal).map_err(format_error)?;
                    prior_count += u64::from(deleted);
                    if deleted
                        || overlay_page
                            .contains(ordinal - start)
                            .map_err(format_error)?
                    {
                        positions.push(ordinal);
                    }
                }
                if prior_count != prior.cardinality() {
                    return Err(corrupt("deletion source page extent"));
                }
                let merged = row_selection::RowSelection::new(
                    overlay.domain.clone(),
                    row_selection::Membership::Positions(Arc::new(positions)),
                )
                .map_err(format_error)?;
                let page = row_selection::SelectionPage::from_selection(
                    &merged,
                    *number,
                    format.limits().selection_page,
                )
                .map_err(format_error)?
                .ok_or_else(|| corrupt("empty changed deletion page"))?;
                let (bytes, _) = page
                    .encode(format.limits().selection_page)
                    .map_err(format_error)?;
                let object = self
                    .object(
                        state,
                        &format!("deleted-{}-{number}", key.file_id()),
                        ObjectKind::Selection,
                        bytes,
                        format.limits().selection_page,
                    )
                    .await?;
                changes.push(Mutation {
                    expected: Default::default(),
                    key: number.to_be_bytes().to_vec(),
                    value: Some(LeafValue::Selection {
                        page: object,
                        span_start: start,
                        span_end: end,
                        cardinality: page.cardinality(),
                    }),
                });
            }
            let root = self
                .directory(
                    state,
                    &format!("selection-{}", key.file_id()),
                    selection_tree,
                    changes,
                )
                .await?
                .ok_or_else(|| corrupt("missing deletion directory"))?;
            let SubtreeSummary::Count(cardinality) = root.summary() else {
                return Err(corrupt("deletion summary"));
            };
            if *cardinality == file.data().row_count() {
                self.retire_selection(state, &file, None, &mut retired)
                    .await?;
            } else {
                let numbers: Vec<_> = overlay.pages.keys().copied().collect();
                self.retire_selection(state, &file, Some(&numbers), &mut retired)
                    .await?;
            }
            let mode = if *cardinality == file.data().row_count() {
                SelectionMode::All
            } else {
                SelectionMode::Paged(root.clone())
            };
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    key.file_id().into(),
                    file.data().row_count(),
                    *cardinality,
                    mode,
                )
                .map_err(format_error)?,
            );
            let file = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                file.data().clone(),
                deleted,
            )
            .map_err(format_error)?;
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 4096,
                self.config.memory_bytes,
            )?;
            file_changes.push(Mutation {
                expected: Default::default(),
                key: key.encoded(),
                value: Some(LeafValue::File(file)),
            });
        }
        let mut revision_changes = Vec::new();
        let mut operation_changes = Vec::new();
        let mut expected = self.view.checkpoint() + 1;
        let mut records = Vec::new();
        for raw in self.view.tail().records() {
            if raw.record.revision != expected {
                return Err(corrupt("checkpoint result gap"));
            }
            expected += 1;
            let body = match &raw.record.body {
                RecordBody::Schema { definition } => {
                    let reference = self
                        .object(
                            state,
                            &format!("schema-revision-{}", raw.record.revision),
                            ObjectKind::Schema,
                            serde_json::to_vec(definition).map_err(corrupt)?,
                            format.limits().schema,
                        )
                        .await?;
                    OriginalResult::Schema {
                        definition: reference,
                    }
                }
                RecordBody::Data {
                    operation_id,
                    request_digest,
                    result,
                    ..
                } => OriginalResult::Data {
                    operation_id: operation_id.clone(),
                    request_digest: *request_digest,
                    outcome: result.clone(),
                },
            };
            records.push(
                RevisionRecord::new(
                    raw.record.revision,
                    *self.view.schema().fingerprint(),
                    body,
                    format.limits().result_segment,
                )
                .map_err(format_error)?,
            );
            if records.len() == 128 {
                self.segment(
                    state,
                    &mut records,
                    &mut revision_changes,
                    &mut operation_changes,
                    &mut mutation_bytes,
                )
                .await?;
            }
        }
        if expected != self.view.queryable() + 1 {
            return Err(corrupt("incomplete result coverage"));
        }
        if !records.is_empty() {
            self.segment(
                state,
                &mut records,
                &mut revision_changes,
                &mut operation_changes,
                &mut mutation_bytes,
            )
            .await?;
        }
        operation_changes.sort_by(|a, b| a.key.cmp(&b.key));
        if operation_changes.windows(2).any(|w| w[0].key == w[1].key) {
            return Err(corrupt("operation result duplicate"));
        }
        let operation_tree = self.tree(DirectoryKind::Operation, previous.operations.clone())?;
        let keys: Vec<_> = operation_changes.iter().map(|m| m.key.clone()).collect();
        if self
            .scheduler
            .lookup(
                &operation_tree,
                &keys,
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing publication deadline"))?,
                &read::ReadCancellation::default(),
            )
            .await
            .map_err(schedule_error)?
            .iter()
            .any(Option::is_some)
        {
            return Err(corrupt("operation already in base"));
        }
        let primary = self
            .directory(
                state,
                "primary",
                self.tree(DirectoryKind::Primary, previous.primary.clone())?,
                primary_changes
                    .into_iter()
                    .map(|(key, value)| Mutation {
                        expected: expectations.remove(&key).unwrap_or_default(),
                        key,
                        value,
                    })
                    .collect(),
            )
            .await?;
        let skipped: BTreeSet<_> = state
            .mismatches
            .iter()
            .map(|mismatch| mismatch.key.clone())
            .collect();
        if skipped != expected_skips || skipped.len() != state.mismatches.len() {
            return Err(corrupt("compaction conditional PK mismatch outside D_new"));
        }
        if let (Some(commit), Some(mapping), Some(evidence)) =
            (&commit, &self.mapping, &self.evidence)
        {
            let survives = evidence.live_overlap.as_ref().is_some_and(|witness| {
                crate::checkpoint::compaction::commit::live_overlap(
                    &commit.live_inputs,
                    &witness.cluster,
                ) && mapping
                    .inputs
                    .iter()
                    .position(|file| FileKey::from_file(file.data()) == witness.file)
                    .is_some_and(|input| {
                        commit.origins.values().any(|origin| {
                            origin.input == input
                                && origin.ordinal == witness.ordinal
                                && !origin.deleted
                        })
                    })
            });
            if evidence.removed_dead_rows == 0
                && state.data.files.len() == mapping.inputs.len()
                && !survives
            {
                let policy = write::compaction::lock(
                    self.table.upgrade().ok_or(EngineError::Closed)?.as_ref(),
                )?;
                return Err(EngineError::CompactionNoBenefit {
                    plan: policy
                        .candidate
                        .as_ref()
                        .ok_or_else(|| corrupt("missing compaction plan"))?
                        .identity
                        .clone(),
                });
            }
        }
        let catalog = self.table.upgrade().and_then(|table| {
            write::compaction::prepare_catalog(
                &table,
                previous.generation,
                generation,
                &file_changes,
            )
        });
        let files = self
            .directory(state, "files", file_tree, file_changes)
            .await?;
        let operations = self
            .directory(state, "operations", operation_tree, operation_changes)
            .await?;
        let revisions = self
            .directory(
                state,
                "revisions",
                self.tree(DirectoryKind::Revision, previous.revisions.clone())?,
                revision_changes,
            )
            .await?;
        let coverage = match revisions.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Revisions(c)) => *c,
            _ => return Err(corrupt("missing revision coverage")),
        };
        let operations_count = match operations.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Count(n)) => *n,
            None => 0,
            _ => return Err(corrupt("operation count")),
        };
        coverage
            .check_root(target, operations_count)
            .map_err(format_error)?;
        #[derive(serde::Serialize)]
        struct Manifest<'a> {
            format: &'static str,
            table: &'a str,
            history: &'a str,
            generation: u64,
            checkpoint: u64,
            publication: &'a str,
            parent: Option<&'a ObjectIdentity>,
            retired: &'a [ObjectIdentity],
            schema: &'a ObjectRef,
            primary: &'a Option<Arc<PageRef>>,
            files: &'a Option<Arc<PageRef>>,
            operations: &'a Option<Arc<PageRef>>,
            revisions: &'a Option<Arc<PageRef>>,
            coverage: Coverage,
            operation_count: u64,
            limits: &'a AnalyticsFormatLimits,
        }
        let manifest = Manifest {
            format: "kivodb.manifest/analytics-1",
            table: &previous.identity.table_id,
            history: &previous.identity.history_epoch,
            generation,
            checkpoint: target,
            publication: self.output.publication(),
            parent: head.base_manifest(),
            retired: &retired.objects,
            schema: &schema,
            primary: &primary,
            files: &files,
            operations: &operations,
            revisions: &revisions,
            coverage,
            operation_count: operations_count,
            limits: format.limits(),
        };
        let bytes = persistence::encode(&manifest, manifest_limit).map_err(|e| match e {
            CatalogError::ResourceExhausted => super::super::super::capacity(
                "analytics manifest",
                manifest_limit as u64 + 1,
                manifest_limit as u64,
            ),
            e => corrupt(e),
        })?;
        let root_bytes = [&primary, &files, &operations, &revisions]
            .into_iter()
            .flatten()
            .map(|p| {
                let summary = match p.summary() {
                    SubtreeSummary::Files {
                        cluster_min,
                        cluster_max,
                        ..
                    } => cluster_min.len() + cluster_max.len(),
                    _ => 0,
                };
                (p.pack().object().key().len() + p.pack().object().version().len() + summary + 512)
                    as u64
            })
            .sum::<u64>()
            + (64 << 10);
        let mut inputs = Vec::new();
        for view in [&self.view, &head] {
            let root = view
                .protection
                .clone()
                .ok_or_else(|| corrupt("missing input root capability"))?;
            if !inputs.iter().any(|old| Arc::ptr_eq(old, &root)) {
                inputs.push(root);
            }
        }
        let output = self.output.clone();
        let manifest_bytes = bytes.clone();
        let construction = task::spawn_blocking(move || output.seal(&manifest_bytes, inputs))
            .await
            .map_err(super::super::super::worker_error)??;
        Ok(Frozen {
            construction,
            upload_work: state.upload_work.clone(),
            relocation: self.mapping.clone().map(|mapping| Relocation {
                page_work: state.page_work.clone().expect("compaction page allowance"),
                mapping,
                outputs: output_states,
                deleted: commit.as_ref().expect("relocation commit").deleted.clone(),
            }),
            catalog,
            snapshot: DirectorySnapshot {
                identity: previous.identity.clone(),
                manifest: None,
                generation,
                checkpoint: target,
                primary,
                files,
                operations,
                revisions,
                format,
                lease: Some(self.writer.reserve_artifact_metadata(root_bytes)?),
            },
            bytes: self.output.hold_bytes(bytes)?,
        })
    }
}
